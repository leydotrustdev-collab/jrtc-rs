//! A single task serializes allocation, heartbeats and retirement. No caller
//! owns an in-flight mutation, so cancelling a waiter cannot drop its evidence.

use super::{
    Binding, Config, Error, Intent, Phase, Snapshot,
    link::{Link, failure},
};
use crate::{
    protocol::{Operation, Reply, SessionId},
    transaction::{Kind, Outcome, Pending},
    transport::{Failure, TransportError},
};
use tokio::{
    sync::watch,
    time::{Instant, sleep_until, timeout_at},
};

type Control = watch::Receiver<Intent>;
type State = watch::Sender<Snapshot>;

fn fence(state: &State) {
    state.send_modify(|s| {
        s.phase = Phase::Closing;
        s.next_keepalive = None;
        s.valid_until = None;
    });
}

async fn closing(control: &mut Control) -> Result<Instant, Error> {
    match control.wait_for(|v| matches!(v, Intent::Close(_))).await {
        Ok(v) => match *v {
            Intent::Close(d) => Ok(d),
            _ => unreachable!(),
        },
        Err(_) => Err(Error::Dropped),
    }
}

// Checking a backlog can yield. Re-read ownership before publishing or sending.
fn requested_close(control: &Control) -> Result<Option<Instant>, Error> {
    if let Intent::Close(deadline) = *control.borrow() {
        Ok(Some(deadline))
    } else if control.has_changed().is_err() {
        Err(Error::Dropped)
    } else {
        Ok(None)
    }
}

pub(super) async fn run(
    mut link: Link,
    config: Config,
    generation: u64,
    mut control: Control,
    state: State,
) {
    let result = lifecycle(&mut link, config, generation, &mut control, &state).await;
    fence(&state);
    let shutdown = link.shutdown().await;
    let repair = link.repair();
    state.send_modify(|s| {
        s.repair = repair;
        s.phase = match shutdown.and(result) {
            Ok(()) => Phase::Closed,
            Err(e) => Phase::Lost(e),
        };
    });
}

async fn lifecycle(
    link: &mut Link,
    config: Config,
    generation: u64,
    control: &mut Control,
    state: &State,
) -> Result<(), Error> {
    let intent = *control
        .wait_for(|v| !matches!(v, Intent::Idle))
        .await
        .map_err(|_| Error::Dropped)?;
    let Intent::Open { deadline, .. } = intent else {
        return Ok(());
    };
    state.send_modify(|s| s.phase = Phase::Creating);
    let (transport, connection) = tokio::select! {
        biased;
        close = closing(control) => return close.map(|_| ()),
        opened = timeout_at(deadline, link.open()) => opened.map_err(|_|
            Error::Request(Kind::Create, TransportError::Unsent(Failure::Timeout))
        )??,
    };
    let sent = Instant::now();
    let allocation = link
        .submit(connection, Operation::Create, deadline)
        .map_err(|e| failure(Kind::Create, e))?;
    let result = allocation_result(link, allocation, control, state).await?;
    let Outcome::Completed(r) = result else {
        return Err(Error::Worker);
    };
    let Reply::Success { id: Some(id), .. } = r.reply() else {
        return Err(Error::Worker);
    };
    let session_id = SessionId::new(id.get()).map_err(|_| Error::Worker)?;
    drop(r);
    let binding = Binding {
        transport,
        generation,
        connection,
        session_id,
    };
    state.send_modify(|s| s.binding = Some(binding));
    let deadline = maintain(link, config, binding, sent, control, state).await?;
    fence(state);
    // Close has already revoked outstanding plugin commands. An uncertain
    // mutation must keep its repair and cannot be followed by a destroy.
    if link.repair().is_some() {
        return Err(Error::Request(
            Kind::Destroy,
            TransportError::Unsent(Failure::Cancelled),
        ));
    }
    if let Link::Http(client) = link {
        client
            .wait_for_slot(deadline)
            .await
            .map_err(|e| failure(Kind::Destroy, e))?;
    }
    // Close can win a select while loss detection yields behind a foreign
    // notification. Recheck after any HTTP slot wait, before issuing a ticket.
    link.check_queued(binding).await?;
    let destroy = link
        .submit(connection, Operation::Destroy { session_id }, deadline)
        .map_err(|e| failure(Kind::Destroy, e))?;
    match destroy
        .wait()
        .await
        .map_err(|e| failure(Kind::Destroy, e))?
    {
        Outcome::Completed(_) => Ok(()),
        _ => Err(Error::Worker),
    }
}

// Close during creation waits only within both budgets. If it runs out,
// stop the transport before consuming the decision. This preserves the
// original ticket's unsent/unknown distinction, including a racing reply.
async fn allocation_result(
    link: &mut Link,
    pending: Pending,
    control: &mut Control,
    state: &State,
) -> Result<Outcome, Error> {
    let wait = pending.wait();
    tokio::pin!(wait);
    let result = tokio::select! {
        biased;
        result = &mut wait => result,
        close = closing(control) => {
            fence(state);
            if let Ok(deadline) = close && let Ok(result) = timeout_at(deadline, &mut wait).await {
                result
            } else {
                link.shutdown().await?;
                wait.await
            }
        }
    };
    result.map_err(|e| failure(Kind::Create, e))
}

async fn maintain(
    link: &mut Link,
    config: Config,
    binding: Binding,
    mut sent: Instant,
    control: &mut Control,
    state: &State,
) -> Result<Instant, Error> {
    let mut acks = 0;
    let mut valid_until = sent + config.session_timeout;
    loop {
        // A correlated success alone cannot override an earlier expiry. This
        // check also precedes the close-during-create path below.
        link.check_queued(binding).await?;
        // Bound liveness from dispatch, not from a potentially delayed ACK.
        let expires = sent + config.session_timeout;
        let now = Instant::now();
        if now >= valid_until {
            return Err(Error::Liveness);
        }
        if let Some(deadline) = requested_close(control)? {
            return Ok(deadline.min(expires));
        }
        let factor = f64::from(fastrand::u32(900..=1100)) / 1000.0;
        let due = (now + config.keepalive_interval.mul_f64(factor))
            .min(expires - config.keepalive_timeout);
        state.send_modify(|s| {
            s.phase = Phase::Active;
            s.keepalives = acks;
            s.next_keepalive = Some(due);
            s.valid_until = Some(expires);
        });

        tokio::select! {
            biased;
            loss = link.loss(binding) => return Err(loss),
            trigger = control.wait_for(|v| match v {
                Intent::Open { pulse, .. } => *pulse > acks,
                _ => true,
            }) => {
                if let Intent::Close(deadline) = *trigger.map_err(|_| Error::Dropped)? {
                    return Ok(deadline.min(expires));
                }
            }
            _ = sleep_until(due) => {}
        }

        link.check_queued(binding).await?;
        sent = Instant::now();
        if sent >= expires {
            return Err(Error::Liveness);
        }
        if let Some(deadline) = requested_close(control)? {
            return Ok(deadline.min(expires));
        }
        // Keep the old fence until both the ACK and queued events are checked.
        valid_until = (sent + config.keepalive_timeout).min(expires);
        state.send_modify(|s| {
            s.next_keepalive = None;
            s.valid_until = Some(valid_until);
        });
        let beat = link
            .submit(
                binding.connection,
                Operation::Keepalive {
                    session_id: binding.session_id,
                },
                valid_until,
            )
            .map_err(|e| failure(Kind::Keepalive, e))?;
        tokio::select! {
            biased;
            loss = link.loss(binding) => return Err(loss),
            result = beat.wait() => match result.map_err(|e| failure(Kind::Keepalive, e))? {
                Outcome::Acknowledged(_) => acks += 1,
                _ => return Err(Error::Worker),
            },
            close = closing(control) => return Ok(close?.min(valid_until)),
        }
    }
}
