use super::{
    Config, Error, Failure, Frame, Link, Monitor, Permit, Phase, Side, State, TransportError,
    Write,
    handshake::{self, Stream},
};
use crate::protocol::{self, Response};
use futures_util::{
    SinkExt, StreamExt,
    stream::{SplitSink, SplitStream},
};
use std::time::Duration;
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{Instant, sleep, sleep_until, timeout, timeout_at},
};
use tokio_websockets::Message;

type Events = mpsc::Sender<(Frame, Permit)>;

pub(super) async fn run(
    config: Config,
    link: watch::Sender<Link>,
    events: Events,
    mut cancelled: oneshot::Receiver<()>,
    monitor: Monitor,
) {
    let _task = monitor.task();
    let reason = tokio::select! {
        biased;
        _ = &mut cancelled => None,
        error = supervise(&config, &link, &events, &monitor) => Some(error),
    };
    // The select drops all I/O futures and queued writes before publishing stop.
    let generation = link.borrow().state.generation;
    link.send_replace(Link {
        state: State {
            generation,
            phase: Phase::Stopped(reason),
        },
        writes: None,
    });
}

fn jitter(base: Duration, retry: u8) -> Duration {
    let ceiling = base
        .saturating_mul(1u32 << retry.min(31))
        .min(Duration::from_secs(5));
    Duration::from_nanos(fastrand::u64(0..=ceiling.as_nanos() as u64))
}

async fn supervise(
    config: &Config,
    link: &watch::Sender<Link>,
    events: &Events,
    monitor: &Monitor,
) -> Error {
    let mut generation = 0;
    let mut retries = 0;
    loop {
        let error = match timeout(config.open_timeout, handshake::open(config)).await {
            Err(_) => Error::OpenTimeout,
            Ok(Err(e)) => e,
            Ok(Ok(socket)) => {
                // Fresh channel per successful upgrade. At most 256 attempts.
                generation += 1;
                let (tx, rx) = mpsc::channel(config.outbound.items);
                let (control, commands) = mpsc::channel(8);
                let (mut sink, stream) = socket.split();
                let mut in_flight = None;
                let workers = monitor.workers();
                link.send_replace(Link {
                    state: State {
                        generation,
                        phase: Phase::Open,
                    },
                    writes: Some(tx),
                });
                let result = tokio::select! {
                    result = read(stream, generation, events, control, config, monitor) => result,
                    e = write(&mut sink, rx, commands, config.write_timeout, &mut in_flight) => Err(e),
                };
                drop(workers);
                match result {
                    Err(error) => error,
                    Ok(()) => {
                        // The writer and its receiver are gone. The codec queued
                        // one Close reply behind any bytes already in flight.
                        // Flushing it must never extend an existing write deadline.
                        let limit =
                            Instant::now() + config.write_timeout.min(Duration::from_secs(5));
                        let deadline = in_flight.map_or(limit, |d| d.min(limit));
                        if deadline <= Instant::now()
                            || timeout_at(deadline, sink.flush()).await.is_err()
                        {
                            Error::WriteTimeout
                        } else {
                            Error::Disconnected
                        }
                    }
                }
            }
        };
        if retries >= config.reconnects
            || !matches!(
                error,
                Error::Disconnected | Error::OpenTimeout | Error::PingTimeout | Error::WriteTimeout
            )
        {
            return error;
        }
        link.send_replace(Link {
            state: State {
                generation,
                phase: Phase::Backoff(error),
            },
            writes: None,
        });
        monitor.retry();
        sleep(jitter(config.backoff, retries)).await;
        retries += 1;
        link.send_replace(Link {
            state: State {
                generation,
                phase: Phase::Opening,
            },
            writes: None,
        });
    }
}

enum Control {
    Ping([u8; 8]),
    Flush,
}

// Only a valid peer Close needs a final flush by the supervisor.
async fn read(
    mut stream: SplitStream<Stream>,
    generation: u64,
    events: &Events,
    control: mpsc::Sender<Control>,
    config: &Config,
    monitor: &Monitor,
) -> Result<(), Error> {
    let mut expected = None;
    let mut due = Instant::now() + config.ping_interval;
    loop {
        let next = tokio::select! {
            biased;
            _ = sleep_until(due) => {
                if expected.is_some() {
                    return Err(Error::PingTimeout);
                }
                let token = fastrand::u64(..).to_be_bytes();
                if control.try_send(Control::Ping(token)).is_err() {
                    return Err(Error::Overloaded);
                }
                expected = Some(token);
                due = Instant::now() + config.ping_timeout;
                continue;
            }
            msg = stream.next() => msg,
        };
        let msg = match next {
            Some(Ok(msg)) => msg,
            Some(Err(tokio_websockets::Error::PayloadTooLong { .. })) => {
                return Err(Error::Protocol(protocol::Error::Limit));
            }
            Some(Err(tokio_websockets::Error::Protocol(_))) => return Err(Error::InvalidFrame),
            _ => return Err(Error::Disconnected),
        };
        if msg.is_close() {
            return Ok(());
        }
        if msg.is_ping() {
            // The codec queues the automatic pong. Limit outstanding control
            // frames even when the peer stops reading.
            if control.try_send(Control::Flush).is_err() {
                return Err(Error::Overloaded);
            }
        } else if msg.is_pong() {
            if expected
                .as_ref()
                .is_some_and(|token| &msg.as_payload()[..] == token)
            {
                expected = None;
                due = Instant::now() + config.ping_interval;
            }
        } else if msg.is_text() {
            let bytes = &msg.as_payload()[..];
            let Some(permit) = monitor.reserve(Side::Inbound, bytes.len(), config.inbound) else {
                return Err(Error::Overloaded);
            };
            Response::decode(bytes).map_err(Error::Protocol)?;
            // Retain only the exact wire allocation, not a parsed tree or a slice
            // of a larger receive buffer. Never wait for a consumer on this path.
            let frame = Frame {
                generation,
                bytes: bytes.into(),
            };
            if events.try_send((frame, permit)).is_err() {
                return Err(Error::Overloaded);
            }
        } else {
            return Err(Error::InvalidFrame);
        }
        // Ready streams must yield even when fed entirely from a codec buffer.
        tokio::task::yield_now().await;
    }
}

async fn write(
    sink: &mut SplitSink<Stream, Message>,
    mut rx: mpsc::Receiver<Write>,
    mut control: mpsc::Receiver<Control>,
    budget: Duration,
    in_flight: &mut Option<Instant>,
) -> Error {
    loop {
        tokio::select! {
            Some(command) = control.recv() => {
                let flush = async {
                    match command {
                        Control::Ping(n) => sink.send(Message::ping(n.to_vec())).await,
                        Control::Flush => sink.flush().await,
                    }
                };
                let deadline = Instant::now() + budget;
                *in_flight = Some(deadline);
                match timeout_at(deadline, flush).await {
                    Err(_) => return Error::WriteTimeout,
                    Ok(Err(_)) => return Error::Disconnected,
                    Ok(Ok(())) => {}
                }
            }
            Some(mut w) = rx.recv() => {
                let now = Instant::now();
                if w.deadline <= now {
                    w.finish(Err(TransportError::Unsent(Failure::Timeout)));
                } else if w.receipt.as_ref().is_some_and(|r| !r.is_closed()) {
                    let deadline = w.deadline.min(now + budget);
                    *in_flight = Some(deadline);
                    let payload = String::from(std::mem::take(&mut w.payload));
                    w.started = true;
                    match timeout_at(deadline, sink.send(Message::text(payload))).await {
                        Ok(Ok(())) => w.finish(Ok(())),
                        Ok(Err(_)) => return Error::Disconnected,
                        Err(_) => {
                            w.finish(Err(TransportError::UnknownOutcome(Failure::Timeout)));
                            return Error::WriteTimeout;
                        }
                    }
                }
            }
        }
        *in_flight = None;
        tokio::task::yield_now().await;
    }
}
