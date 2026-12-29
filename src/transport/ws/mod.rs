//! A bounded WebSocket connection. One task owns all connection attempts.
//!
//! A write receipt establishes local flush only. No transaction matching,
//! session recovery or automatic replay occurs here.

mod actor;
mod handshake;
mod metrics;

pub use metrics::{Monitor, Snapshot, Usage};
use metrics::{Permit, Side};

use super::{Failure, Prepared, Route, TransportError};
use crate::protocol::{self, MAX_BYTES};
use crate::transaction::{Table, Ticket};
use http::Uri;
use std::{
    net::IpAddr,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};
use tokio_rustls::rustls::{RootCertStore, pki_types::CertificateDer};

/// Queue ceilings. Both must be nonzero and no greater than the defaults.
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Maximum simultaneous messages.
    pub items: usize,
    /// Maximum total wire payload in bytes.
    pub bytes: usize,
}

const IN: Limits = Limits {
    items: 256,
    bytes: 8 * MAX_BYTES,
};
const OUT: Limits = Limits {
    items: 128,
    bytes: 4 * MAX_BYTES,
};

impl Limits {
    fn within(self, max: Self) -> bool {
        (1..=max.items).contains(&self.items) && (1..=max.bytes).contains(&self.bytes)
    }
}

/// Endpoint and finite budgets. Timers must be positive and at most one hour.
pub struct Config {
    uri: Uri,
    roots: RootCertStore,
    /// Maximum wire payload of one message, including all fragments.
    pub max_message_bytes: usize,
    /// Inbound queue budget.
    pub inbound: Limits,
    /// Writer budget, including an in-progress send.
    pub outbound: Limits,
    /// Absolute budget for DNS, TCP, TLS and HTTP upgrade together.
    pub open_timeout: Duration,
    /// Maximum duration of a single write or control flush.
    pub write_timeout: Duration,
    /// Delay to the next WebSocket control ping.
    pub ping_interval: Duration,
    /// Maximum time from scheduling a ping to its matching pong.
    pub ping_timeout: Duration,
    /// Total retry allowance across the supervisor lifetime. Zero disables retry.
    pub reconnects: u8,
    /// Starting upper bound for full-jitter delays, capped at five seconds.
    pub backoff: Duration,
}

redacted!(Config);

impl Config {
    /// Use WebPKI roots. Cleartext is restricted to literal loopback IPs.
    /// Credentials, queries, fragments and redirects are disallowed.
    pub fn new(endpoint: &str) -> Result<Self, Error> {
        if endpoint.len() > 4096 || endpoint.contains(['#', '?']) {
            return Err(Error::Configuration);
        }
        let uri: Uri = endpoint.parse().map_err(|_| Error::Configuration)?;
        let authority = uri.authority().ok_or(Error::Configuration)?;
        let host = authority.host().trim_matches(['[', ']']);
        if host.is_empty()
            || authority.as_str().contains('@')
            || (authority.as_str() != authority.host()
                && !matches!(authority.port_u16(), Some(1..)))
        {
            return Err(Error::Configuration);
        }
        match uri.scheme_str() {
            Some("wss") => {}
            Some("ws") if host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) => {}
            _ => return Err(Error::Configuration),
        }
        Ok(Self {
            uri,
            roots: RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned()),
            max_message_bytes: MAX_BYTES,
            inbound: IN,
            outbound: OUT,
            open_timeout: Duration::from_secs(10),
            write_timeout: Duration::from_secs(15),
            ping_interval: Duration::from_secs(20),
            ping_timeout: Duration::from_secs(20),
            reconnects: 0,
            backoff: Duration::from_millis(250),
        })
    }

    /// Replace public trust anchors with one DER-encoded private trust anchor.
    /// Certificate chain and hostname checks remain mandatory.
    pub fn with_root(mut self, der: Vec<u8>) -> Result<Self, Error> {
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(der))
            .map_err(|_| Error::Configuration)?;
        self.roots = roots;
        Ok(self)
    }

    fn validate(&self) -> Result<(), Error> {
        if !self.inbound.within(IN)
            || !self.outbound.within(OUT)
            || !(1..=MAX_BYTES).contains(&self.max_message_bytes)
            || self.backoff > Duration::from_secs(5)
            || [
                self.backoff,
                self.open_timeout,
                self.write_timeout,
                self.ping_interval,
                self.ping_timeout,
            ]
            .iter()
            .any(|d| d.is_zero() || *d > Duration::from_secs(3600))
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
}

/// Sanitised connection failures with no URI, headers, reasons or payloads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// Invalid endpoint, limits, trust anchor or missing Tokio runtime.
    Configuration,
    /// The absolute open deadline expired.
    OpenTimeout,
    /// Certificate verification or TLS negotiation failed.
    Tls,
    /// Invalid upgrade response or subprotocol.
    Handshake,
    /// Malformed WebSocket frame or unsupported binary message.
    InvalidFrame,
    /// Invalid or excessive Janus input.
    Protocol(protocol::Error),
    /// The peer or connection was lost.
    Disconnected,
    /// The matching pong was late or absent.
    PingTimeout,
    /// An in-progress write could not finish within budget.
    WriteTimeout,
    /// Input/control capacity was exhausted. The generation is lost.
    Overloaded,
    /// Supervisor termination was abnormal.
    Worker,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "WebSocket transport failure ({self:?})")
    }
}
impl std::error::Error for Error {}

/// Current lifecycle state. Intermediate states may coalesce.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    /// Opening a new socket.
    Opening,
    /// Upgrade complete. A peer Close fences writes before the final
    /// state transition while the acknowledgement is being flushed.
    Open,
    /// Waiting to retry after a transient failure.
    Backoff(Error),
    /// Final reason, or None for requested shutdown.
    Stopped(Option<Error>),
}

/// Atomically published generation and connection state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct State {
    /// Local to this supervisor. Zero until the first completed upgrade.
    pub generation: u64,
    /// Current status.
    pub phase: Phase,
}

struct Link {
    state: State,
    writes: Option<mpsc::Sender<Write>>,
}

/// A validated frame. Check the generation before routing queued messages.
pub struct Frame {
    /// Generation that produced the message.
    pub generation: u64,
    bytes: Box<[u8]>,
}
redacted!(Frame);
impl Frame {
    /// Sensitive validated Janus JSON, without transport framing.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
}

pub(crate) enum WriteTarget {
    Receipt(oneshot::Sender<Result<(), TransportError>>),
    Transaction(Ticket),
}

impl WriteTarget {
    fn claim(&self) -> bool {
        match self {
            Self::Receipt(tx) => !tx.is_closed(),
            Self::Transaction(ticket) => ticket.claim(),
        }
    }
}

struct Write {
    target: Option<WriteTarget>,
    payload: Box<str>,
    deadline: Instant,
    started: bool,
    _budget: Permit,
}

impl Write {
    fn finish(&mut self, result: Result<(), TransportError>) {
        match self.target.take() {
            Some(WriteTarget::Transaction(ticket)) => ticket.finish(result),
            Some(WriteTarget::Receipt(receipt)) => {
                let _ = receipt.send(result);
            }
            None => {}
        }
    }
}

impl Drop for Write {
    fn drop(&mut self) {
        let error = if self.started {
            TransportError::UnknownOutcome(Failure::Disconnected)
        } else {
            TransportError::Unsent(Failure::Disconnected)
        };
        self.finish(Err(error));
    }
}

/// Completion of a single local send. This never confirms a remote mutation.
pub struct Receipt(oneshot::Receiver<Result<(), TransportError>>);
redacted!(Receipt);

impl Receipt {
    /// Await local flush. Dropping a receipt cannot prove that a send was cancelled.
    pub async fn wait(self) -> Result<(), TransportError> {
        self.0
            .await
            .unwrap_or(Err(TransportError::UnknownOutcome(Failure::Disconnected)))
    }
}

/// Nonblocking admission handle. Clones do not own or extend the socket lifetime.
#[derive(Clone)]
pub struct Writer {
    link: watch::Receiver<Link>,
    closing: Arc<AtomicBool>,
    monitor: Monitor,
    limits: Limits,
    max: usize,
}
redacted!(Writer);

impl Writer {
    /// Admit a prepared WS frame only for the current open generation.
    /// A stale, expired or overloaded request never enters the writer.
    pub fn try_send(
        &self,
        generation: u64,
        message: Prepared<'static>,
        deadline: Instant,
    ) -> Result<Receipt, TransportError> {
        let (ack, rx) = oneshot::channel();
        self.enqueue(generation, message, deadline, WriteTarget::Receipt(ack))?;
        Ok(Receipt(rx))
    }

    pub(crate) fn enqueue(
        &self,
        generation: u64,
        message: Prepared<'static>,
        deadline: Instant,
        target: WriteTarget,
    ) -> Result<(), TransportError> {
        use TransportError::Unsent;
        if deadline <= Instant::now() {
            return Err(Unsent(Failure::Timeout));
        }
        if message.route() != Route::WebSocket {
            return Err(Unsent(Failure::Protocol(protocol::Error::InvalidMessage)));
        }
        let payload = message
            .body()
            .and_then(|body| std::str::from_utf8(body).ok())
            .ok_or(Unsent(Failure::Protocol(protocol::Error::InvalidMessage)))?;
        let size = payload.len();
        if size > self.max {
            return Err(Unsent(Failure::Protocol(protocol::Error::Limit)));
        }
        let tx = {
            let link = self.link.borrow();
            link.writes
                .as_ref()
                .filter(|tx| {
                    link.state.generation == generation
                        && !self.closing.load(Ordering::Acquire)
                        && !tx.is_closed()
                })
                .ok_or(Unsent(Failure::Disconnected))?
                .clone()
        };
        let budget = self
            .monitor
            .reserve(Side::Outbound, size, self.limits)
            .ok_or(Unsent(Failure::Overloaded))?;
        tx.try_send(Write {
            target: Some(target),
            payload: payload.into(),
            deadline,
            started: false,
            _budget: budget,
        })
        .map_err(|e| match e {
            mpsc::error::TrySendError::Closed(_) => Unsent(Failure::Disconnected),
            mpsc::error::TrySendError::Full(_) => Unsent(Failure::Overloaded),
        })
    }
}

/// Owner of the only spawned task and the bounded frame consumer.
pub struct Connection {
    writer: Writer,
    incoming: mpsc::Receiver<(Frame, Permit)>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}
redacted!(Connection);

impl Connection {
    /// Start on a Tokio runtime with time and network drivers enabled.
    pub fn start(config: Config) -> Result<Self, Error> {
        Self::with_table(config, None)
    }

    pub(crate) fn with_table(config: Config, table: Option<Arc<Table>>) -> Result<Self, Error> {
        config.validate()?;
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Error::Configuration)?;
        let (tx, link) = watch::channel(Link {
            state: State {
                generation: 0,
                phase: Phase::Opening,
            },
            writes: None,
        });
        let (events, incoming) = mpsc::channel(config.inbound.items);
        let (stop, cancelled) = oneshot::channel();
        let monitor = Monitor::default();
        let writer = Writer {
            link,
            closing: Arc::new(AtomicBool::new(false)),
            monitor: monitor.clone(),
            limits: config.outbound,
            max: config.max_message_bytes,
        };
        let task = runtime.spawn(actor::run(config, tx, events, cancelled, monitor, table));
        Ok(Self {
            writer,
            incoming,
            stop: Some(stop),
            task: Some(task),
        })
    }
    /// Obtain a nonblocking sender.
    pub fn writer(&self) -> Writer {
        self.writer.clone()
    }
    /// Obtain connection-local resource counters.
    pub fn monitor(&self) -> Monitor {
        self.writer.monitor.clone()
    }
    /// Observe the latest state without waiting.
    pub fn state(&self) -> State {
        let closed = self.writer.link.has_changed().is_err();
        let mut state = self.writer.link.borrow().state;
        if closed && !matches!(state.phase, Phase::Stopped(_)) {
            state.phase = Phase::Stopped(Some(Error::Worker));
        }
        state
    }
    /// Wait for a state change or termination.
    pub async fn changed(&mut self) -> State {
        let _ = self.writer.link.changed().await;
        self.state()
    }
    /// Wait for an open generation or a terminal failure.
    pub async fn wait_open(&mut self) -> Result<u64, Error> {
        loop {
            if let Phase::Stopped(error) = self.state().phase {
                return Err(error.unwrap_or(Error::Disconnected));
            }
            // A peer Close drops the receiver before the bounded reply flush.
            {
                let link = self.writer.link.borrow();
                if link.writes.as_ref().is_some_and(|tx| !tx.is_closed()) {
                    return Ok(link.state.generation);
                }
            }
            let _ = self.writer.link.changed().await;
        }
    }
    /// Drain admitted frames in wire order, including any from a lost generation.
    pub async fn recv(&mut self) -> Option<Frame> {
        self.incoming.recv().await.map(|(frame, _)| frame)
    }

    pub(crate) fn queued_notifications(&self) -> usize {
        self.incoming.len()
    }
    /// Stop even during opening, backoff or blocked I/O and join the supervisor.
    /// Safe to await again after cancellation. Pending input is discarded.
    pub async fn shutdown(&mut self) -> Result<(), Error> {
        self.writer.closing.store(true, Ordering::Release);
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(task) = &mut self.task {
            let result = match tokio::time::timeout(Duration::from_secs(5), &mut *task).await {
                Ok(result) => result.map_err(|_| Error::Worker),
                Err(_) => {
                    task.abort();
                    let _ = task.await;
                    Err(Error::Worker)
                }
            };
            self.task = None;
            while self.incoming.try_recv().is_ok() {}
            result?;
        }
        Ok(())
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        self.writer.closing.store(true, Ordering::Release);
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
