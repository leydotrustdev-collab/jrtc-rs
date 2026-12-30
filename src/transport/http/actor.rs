//! A single supervisor owns command futures and exactly one GET per active ID.

use super::{Auth, Config, Error, Event, GENERATION, io};
use crate::{
    protocol::{self, Operation, Poll, PollReply, Reply, Response, SessionId},
    transaction::{Direct, Table, Ticket},
    transport::{Failure, Prepared, Route},
};
use futures_util::{StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::{HashMap, HashSet},
    future::poll_fn,
    sync::{Arc, OnceLock},
    task::Poll as TaskPoll,
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    time::{Instant, sleep, timeout, timeout_at},
};

const SESSIONS: usize = 32;

#[derive(Clone, Copy)]
pub(super) enum Purpose {
    Create,
    Claim(SessionId),
    Destroy(SessionId),
    Ordinary,
}
impl Purpose {
    pub fn of(op: &Operation) -> Self {
        match *op {
            Operation::Create => Self::Create,
            Operation::Claim { session_id } => Self::Claim(session_id),
            Operation::Destroy { session_id } => Self::Destroy(session_id),
            _ => Self::Ordinary,
        }
    }
}

pub(super) struct Command {
    pub wire: Prepared<'static>,
    pub ticket: Ticket,
    pub deadline: Instant,
    pub purpose: Purpose,
    pub cancel: oneshot::Receiver<()>,
    pub _permit: OwnedSemaphorePermit,
}

struct Finished {
    ticket: Ticket,
    purpose: Purpose,
    result: Result<Response, Failure>,
    _permit: OwnedSemaphorePermit,
}

async fn command(config: Arc<Config>, cmd: Command) -> Finished {
    let Command {
        ticket,
        purpose,
        wire,
        deadline,
        cancel,
        _permit,
    } = cmd;
    let result = tokio::select! {
        biased;
        Ok(()) = cancel => Err(Failure::Cancelled),
        result = timeout_at(deadline, io::exchange(&config, wire, Some(&ticket))) => match result {
            Err(_) => Err(Failure::Timeout),
            Ok(Err(Error::Limit)) => Err(Failure::Protocol(protocol::Error::Limit)),
            Ok(Err(Error::Protocol(e))) => Err(Failure::Protocol(e)),
            Ok(Err(_)) => Err(Failure::Disconnected),
            Ok(Ok(bytes)) => Response::decode(&bytes).map_err(Failure::Protocol),
        }
    };
    Finished {
        ticket,
        purpose,
        result,
        _permit,
    }
}

type Get = BoxFuture<'static, Result<PollReply, Error>>;

pub(super) struct Actor {
    config: Arc<Config>,
    auth: watch::Receiver<Arc<Auth>>,
    table: Arc<Table>,
    events: mpsc::Sender<Event>,
    space: Arc<Semaphore>,
    terminal: Arc<OnceLock<Error>>,
    polls: HashMap<SessionId, Get>,
    retired: HashSet<SessionId>,
    claims: HashSet<SessionId>,
    creating: usize,
    rid: u64,
}

impl Actor {
    pub fn new(
        config: Config,
        auth: watch::Receiver<Arc<Auth>>,
        table: Arc<Table>,
        events: mpsc::Sender<Event>,
        terminal: Arc<OnceLock<Error>>,
    ) -> Self {
        Self {
            space: Arc::new(Semaphore::new(config.event_bytes)),
            config: Arc::new(config),
            auth,
            table,
            events,
            terminal,
            polls: HashMap::new(),
            retired: HashSet::new(),
            claims: HashSet::new(),
            creating: 0,
            rid: 0,
        }
    }

    pub async fn run(mut self, rx: mpsc::Receiver<Command>, stop: oneshot::Receiver<()>) {
        let table = self.table.clone();
        let reason = tokio::select! {
            biased;
            _ = stop => Error::Closed,
            _ = table.deadlines() => unreachable!(),
            Err(e) = self.serve(rx) => e,
        };
        self.terminal.get_or_init(|| reason);
    }

    async fn serve(&mut self, mut rx: mpsc::Receiver<Command>) -> Result<(), Error> {
        let mut sends = FuturesUnordered::new();
        loop {
            tokio::select! {
                incoming = rx.recv() => {
                    let cmd = incoming.ok_or(Error::Closed)?;
                    if let Err(failure) = self.admit(&cmd) {
                        cmd.ticket.fail(failure);
                    } else {
                        sends.push(command(self.config.clone(), cmd));
                    }
                }
                Some(done) = sends.next(), if !sends.is_empty() => self.finish(done)?,
                (session, batch) = next_poll(&mut self.polls) => {
                    self.deliver(session, batch?)?;
                }
            }
            // Always repoll shutdown and the shared absolute deadline timer.
            tokio::task::yield_now().await;
        }
    }

    fn admit(&mut self, cmd: &Command) -> Result<(), Failure> {
        let full =
            self.polls.len() + self.retired.len() + self.creating + self.claims.len() >= SESSIONS;
        match cmd.purpose {
            Purpose::Create | Purpose::Claim(_) if full => return Err(Failure::Overloaded),
            Purpose::Create => self.creating += 1,
            Purpose::Claim(id) => {
                if self.polls.contains_key(&id)
                    || self.retired.contains(&id)
                    || !self.claims.insert(id)
                {
                    return Err(Failure::Protocol(protocol::Error::InvalidId));
                }
            }
            _ => {
                if let Route::Session(s) | Route::Handle(s, _) = cmd.wire.route()
                    && !self.polls.contains_key(&s)
                {
                    return Err(Failure::Disconnected);
                }
            }
        }
        Ok(())
    }

    fn finish(&mut self, done: Finished) -> Result<(), Error> {
        // Release the HTTP slot before a waker can submit a successor.
        drop(done._permit);
        match done.purpose {
            Purpose::Create => self.creating -= 1,
            Purpose::Claim(id) => {
                self.claims.remove(&id);
            }
            _ => {}
        }
        let response = match done.result {
            Ok(r) => r,
            Err(f) => {
                done.ticket.fail(f);
                return Ok(());
            }
        };
        let created = match response.reply() {
            Reply::Success { id: Some(id), .. } => Some(SessionId::new(id.get()).unwrap()),
            _ => None,
        };
        // Fail before publishing success if the node reused an ID. Never let
        // an already-cancelled exchange replace an active poller.
        if matches!(done.purpose, Purpose::Create)
            && let Some(id) = created
            && (self.polls.contains_key(&id)
                || self.retired.contains(&id)
                || self.claims.contains(&id))
        {
            if done
                .ticket
                .fail(Failure::Protocol(protocol::Error::InvalidId))
            {
                return Err(Error::DuplicateSession);
            }
            return Ok(());
        }
        // Only the winning exchange may install or retire a poll. The actor
        // handles this before examining any newly queued commands.
        match done.ticket.direct(GENERATION, response) {
            Direct::Missing(id) => self.retire(id),
            Direct::Other => {}
            Direct::Completed => match done.purpose {
                Purpose::Create => {
                    self.renew(created.expect("validated create response"), false)?
                }
                Purpose::Claim(id) => self.renew(id, false)?,
                Purpose::Destroy(id) => self.retire(id),
                Purpose::Ordinary => {}
            },
        }
        Ok(())
    }

    fn retire(&mut self, id: SessionId) {
        if self.polls.remove(&id).is_some() {
            self.retired.insert(id);
            self.table.retire(id);
        }
    }

    fn renew(&mut self, id: SessionId, idle: bool) -> Result<(), Error> {
        self.rid = self.rid.checked_add(1).ok_or(Error::Limit)?;
        let config = self.config.clone();
        let poll = Poll::new(id, self.rid, config.max_events).map_err(Error::Protocol)?;
        let auth = self.auth.clone();
        self.polls.insert(
            id,
            Box::pin(async move {
                // Avoid a tight loop against a peer returning instant idle replies.
                if idle {
                    sleep(Duration::from_millis(10)).await;
                }
                let snapshot = auth.borrow().clone();
                let prepared = poll.prepare(&snapshot.borrow());
                let bytes = timeout(config.poll_timeout, io::exchange(&config, prepared, None))
                    .await
                    .map_err(|_| Error::PollTimeout)??;
                let batch = PollReply::decode(&bytes).map_err(|err| match err {
                    protocol::Error::Limit => Error::Limit,
                    other => Error::Protocol(other),
                })?;
                if batch.items().len() > usize::from(config.max_events) {
                    return Err(Error::Limit);
                }
                Ok(batch)
            }),
        );
        Ok(())
    }

    fn deliver(&mut self, session: SessionId, batch: PollReply) -> Result<(), Error> {
        let mut idle = true;
        for response in batch.into_items() {
            if response.session_id().is_some_and(|s| s != session) {
                return Err(Error::Protocol(protocol::Error::InvalidId));
            }
            if matches!(response.reply(), Reply::Keepalive) {
                continue;
            }
            idle = false;
            if response.session_id().is_none()
                && !matches!(response.reply(), Reply::Error(_) | Reply::Timeout)
            {
                return Err(Error::Protocol(protocol::Error::InvalidId));
            }
            // An error without a transaction describes the GET itself. A
            // correlated 458 must win the table's scope and completion checks.
            let poll_ended = match response.reply() {
                Reply::Timeout => true,
                Reply::Error(e) if response.transaction().is_none() => {
                    if e.code != 458 {
                        return Err(Error::Protocol(protocol::Error::InvalidMessage));
                    }
                    true
                }
                _ => false,
            };
            // Correlate before applying the transport queue's encoding limit.
            // A managed handle has its own explicit delivery and gap policy.
            let wire = response.encode();
            let delivery = self.table.poll(GENERATION, session, response);
            let ended = poll_ended || delivery.matched_missing(session);
            if delivery.notify || ended {
                let wire = wire.map_err(Error::Protocol)?;
                let budget = self
                    .space
                    .clone()
                    .try_acquire_many_owned(wire.as_bytes().len() as u32)
                    .map_err(|_| Error::Overloaded)?;
                self.events
                    .try_send((wire, budget))
                    .map_err(|_| Error::Overloaded)?;
            }
            if ended {
                self.retire(session);
                return Ok(());
            }
        }
        self.renew(session, idle)
    }
}

impl Drop for Actor {
    fn drop(&mut self) {
        self.terminal.get_or_init(|| Error::Worker);
        self.table.disconnect();
    }
}

// Poll in place. A losing select branch never discards a live HTTP request.
// Removing a session drops its driver immediately, with no detached tasks.
async fn next_poll(polls: &mut HashMap<SessionId, Get>) -> (SessionId, Result<PollReply, Error>) {
    poll_fn(|cx| {
        for (&id, get) in polls.iter_mut() {
            if let TaskPoll::Ready(result) = get.as_mut().poll(cx) {
                return TaskPoll::Ready((id, result));
            }
        }
        TaskPoll::Pending
    })
    .await
}
