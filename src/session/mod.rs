//! One Janus session on one dedicated transport. Share [Session] with an
//! [std::sync::Arc]. Calls to create and close coalesce. A lost or closed
//! owner never adopts another connection or replays a mutation.
//!
//! Keep an [Observer] to inspect the final result even after owner drop.
//! An explicit [Session::close] joins local work. Dropping the owner alone
//! requests local shutdown and cannot establish remote cleanup.
//!
//! ```no_run
//! use jrtc_rs::{auth::Credentials, session::{Config, Error, Session}, transport::ws};
//! # async fn example(transport: ws::Config) -> Result<(), Error> {
//! let owner = Session::websocket(transport, &Credentials::default(), Config::default())?;
//! let observer = owner.observer();
//! let allocation = owner.create().await;
//! let cleanup = owner.close().await;
//! let final_state = observer.finished().await;
//! // Preserve any final_state.repair for authoritative reconciliation.
//! allocation?;
//! cleanup
//! # }
//! ```

mod actor;
#[cfg(test)]
#[path = "../../tests/session/inflight.rs"]
mod inflight;
mod link;

use crate::{
    auth::Credentials,
    protocol::SessionId,
    transaction::{Kind, Repair},
    transport::{Transport, TransportError, http, ws},
};
use link::Link;
use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};
use tokio::{
    sync::{Mutex, watch},
    task::JoinHandle,
    time::Instant,
};

/// Session timings. Choose a liveness budget within the node's actual timeout.
/// All durations must be at least one millisecond.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// From the first create call through connection and allocation (at most 15 s).
    pub create_timeout: Duration,
    /// Mean delay after success. Each delay varies by up to ten percent.
    pub keepalive_interval: Duration,
    /// Maximum time to receive a heartbeat ACK (at most 15 s).
    pub keepalive_timeout: Duration,
    /// First close call through any outstanding allocation and destroy (at most 5 s).
    pub close_timeout: Duration,
    /// Maximum age since dispatch of the last confirmed refresh (at most one day).
    pub session_timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            create_timeout: Duration::from_secs(10),
            keepalive_interval: Duration::from_secs(25),
            keepalive_timeout: Duration::from_secs(5),
            close_timeout: Duration::from_secs(5),
            session_timeout: Duration::from_secs(60),
        }
    }
}

impl Config {
    fn validate(self) -> Result<(), Error> {
        let min = Duration::from_millis(1);
        if [
            self.create_timeout,
            self.keepalive_interval,
            self.keepalive_timeout,
            self.close_timeout,
            self.session_timeout,
        ]
        .into_iter()
        .any(|v| v < min)
            || self.create_timeout > Duration::from_secs(15)
            || self.keepalive_timeout > Duration::from_secs(15)
            || self.close_timeout > Duration::from_secs(5)
            || self.session_timeout > Duration::from_secs(86400)
            || self.keepalive_interval >= self.session_timeout
            || self.keepalive_interval.mul_f64(1.1) + self.keepalive_timeout >= self.session_timeout
        {
            return Err(Error::Configuration);
        }
        Ok(())
    }
}

/// Failure without endpoints, credentials, transaction IDs or server text.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    /// Invalid timing, unsupported reconnect policy or credential budget.
    Configuration,
    /// Closing or already closed.
    Closed,
    /// The owner was dropped without requesting remote cleanup.
    Dropped,
    /// The confirmed liveness window elapsed.
    Liveness,
    /// The server announced expiry or a missing session.
    Expired,
    /// WebSocket setup or generation loss.
    WebSocket(ws::Error),
    /// HTTP setup or poll loss.
    Http(http::Error),
    /// The operation failed before handoff or with an unknown outcome.
    Request(Kind, TransportError),
    /// Correlated Janus rejection, with only the numeric error code.
    Rejected(Kind, i64),
    /// The supervisor terminated unexpectedly or violated an internal invariant.
    Worker,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Janus session failure ({self:?})")
    }
}
impl std::error::Error for Error {}

/// Identity of one immutable allocation. Compare the whole binding, including
/// the process-local owner generation, even when remote IDs match.
#[derive(Clone, Copy, Eq, PartialEq)]
pub struct Binding {
    /// Transport used to create the session.
    pub transport: Transport,
    /// Unique in this process across session owners.
    pub generation: u64,
    /// Transport-local generation, scoped to this owner.
    pub connection: u64,
    /// Janus session ID.
    pub session_id: SessionId,
}

/// Terminal states never return to active.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    /// No allocation requested.
    New,
    /// Opening or awaiting a create result.
    Creating,
    /// Confirmed allocation with scheduled heartbeat.
    Active,
    /// Fenced during cleanup.
    Closing,
    /// No allocation was requested or remote destroy succeeded.
    Closed,
    /// Stopped without confirmation of successful cleanup.
    Lost(Error),
}

impl Phase {
    fn terminal(self) -> bool {
        matches!(self, Self::Closed | Self::Lost(_))
    }
}

/// Latest lifecycle facts. Historical bindings do not grant permission to send.
#[derive(Clone)]
pub struct Snapshot {
    /// Current published state.
    pub phase: Phase,
    /// Last allocation if known, retained after loss for reconciliation.
    pub binding: Option<Binding>,
    /// Unresolved create, plugin command or destroy, retained on termination.
    pub repair: Option<Repair>,
    /// Number of correlated heartbeat ACKs.
    pub keepalives: u64,
    /// Next scheduled heartbeat, absent while one is in flight.
    pub next_keepalive: Option<Instant>,
    /// Local fence including any outstanding heartbeat deadline.
    pub valid_until: Option<Instant>,
}

#[derive(Clone, Copy)]
enum Intent {
    Idle,
    Open { deadline: Instant, pulse: u64 },
    Close(Instant),
}

/// Read-only observation. Clones do not prolong transport ownership.
#[derive(Clone)]
pub struct Observer {
    expiry: crate::transaction::Expiry,
    intent: watch::Receiver<Intent>,
    state: watch::Receiver<Snapshot>,
}

/// Single-use session owner. It owns the transport and uses fixed credentials.
pub struct Session {
    pub(crate) plugins: crate::plugin::Port,
    config: Config,
    intent: watch::Sender<Intent>,
    view: Observer,
    task: Mutex<Option<JoinHandle<()>>>,
}
redacted!(Session, Observer, Binding, Snapshot);

impl Observer {
    /// The latest snapshot. An interrupted supervisor can never report success.
    pub fn snapshot(&self) -> Snapshot {
        let stopped = self.state.has_changed().is_err();
        let mut s = self.state.borrow().clone();
        if stopped && !s.phase.terminal() {
            s.phase = Phase::Lost(Error::Worker);
            s.valid_until = None;
            s.next_keepalive = None;
        } else if s.phase == Phase::Active && (self.expiry.expired() || self.expiry.disconnected())
        {
            // Ingress can fence the scope before the supervisor is polled.
            // Only the supervisor may publish terminal cleanup evidence.
            s.phase = Phase::Closing;
            s.valid_until = None;
            s.next_keepalive = None;
        }
        s
    }

    /// Current scope for handles. Revoked on close intent, owner drop,
    /// observed loss or deadline expiry, even if a caller kept an older snapshot.
    pub fn current(&self) -> Option<Binding> {
        let state = self.snapshot();
        if state.phase == Phase::Active
            && state
                .valid_until
                .is_some_and(|deadline| Instant::now() < deadline)
            && self.intent.has_changed().is_ok()
            && matches!(*self.intent.borrow(), Intent::Open { .. })
        {
            state.binding
        } else {
            None
        }
    }

    /// Check a saved binding before using any handle owned by it.
    pub fn is_current(&self, binding: Binding) -> bool {
        self.current() == Some(binding)
    }

    async fn observe(&self, mut ready: impl FnMut(&Snapshot) -> bool) -> Snapshot {
        let mut rx = self.state.clone();
        match rx.wait_for(|s| s.phase.terminal() || ready(s)).await {
            Ok(s) => s.clone(),
            Err(_) => self.snapshot(),
        }
    }

    /// Wait for terminal local shutdown and any unresolved mutation evidence.
    pub async fn finished(&self) -> Snapshot {
        self.observe(|_| false).await
    }
}

impl Session {
    /// Start a dedicated supervised WebSocket. Automatic reconnect must be off.
    /// Use a fresh owner after loss. Combined credentials are capped at 1024 bytes.
    pub fn websocket(
        transport: ws::Config,
        auth: &Credentials<'_>,
        config: Config,
    ) -> Result<Self, Error> {
        config.validate()?;
        Self::start(Link::websocket(transport, auth)?, config)
    }

    /// Start a dedicated HTTP client. The existing transport owns its single GET.
    /// Explicit heartbeat ACKs supply a separate, bounded liveness check.
    pub fn http(
        transport: http::Config,
        auth: &Credentials<'_>,
        config: Config,
    ) -> Result<Self, Error> {
        config.validate()?;
        Self::start(Link::http(transport, auth)?, config)
    }

    fn start(link: Link, config: Config) -> Result<Self, Error> {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let generation = NEXT
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| Error::Worker)?;
        let (intent, rx) = watch::channel(Intent::Idle);
        let (state, view) = watch::channel(Snapshot {
            phase: Phase::New,
            binding: None,
            repair: None,
            keepalives: 0,
            next_keepalive: None,
            valid_until: None,
        });
        let observer = Observer {
            expiry: link.session_expiry(),
            intent: rx.clone(),
            state: view,
        };
        let plugins = link.plugin_port();
        let task = tokio::spawn(actor::run(link, config, generation, rx, state));
        Ok(Self {
            plugins,
            config,
            intent,
            view: observer,
            task: Mutex::new(Some(task)),
        })
    }

    /// Retain observation and reconciliation evidence independently of the owner.
    pub fn observer(&self) -> Observer {
        self.view.clone()
    }

    /// Request allocation once. Cancelling a waiter leaves the owned operation
    /// running. Concurrent callers share its absolute deadline.
    pub async fn create(&self) -> Result<Binding, Error> {
        self.intent.send_if_modified(|intent| {
            if matches!(intent, Intent::Idle) {
                *intent = Intent::Open {
                    deadline: Instant::now() + self.config.create_timeout,
                    pulse: 0,
                };
                true
            } else {
                false
            }
        });
        let s = self.view.observe(|s| s.phase == Phase::Active).await;
        match s.phase {
            Phase::Lost(e) => return Err(e),
            // Orderly shutdown also ends the WebSocket generation.
            Phase::Closed => return Err(Error::Closed),
            _ => {}
        }
        self.view.current().ok_or_else(|| {
            if self.view.expiry.expired() {
                Error::Expired
            } else if self.view.expiry.disconnected() {
                Error::WebSocket(ws::Error::Disconnected)
            } else {
                Error::Closed
            }
        })
    }

    /// Request a heartbeat now and wait for its ACK. Overlapping callers may
    /// share an in-flight heartbeat. Only valid for an active binding.
    pub async fn keepalive(&self) -> Result<(), Error> {
        let before = self.view.snapshot().keepalives;
        self.view.current().ok_or(Error::Closed)?;
        self.intent.send_if_modified(|i| match i {
            Intent::Open { pulse, .. } if *pulse <= before => {
                *pulse = before + 1;
                true
            }
            _ => false,
        });
        let s = self.view.observe(|s| s.keepalives > before).await;
        match s.phase {
            _ if s.keepalives > before => Ok(()),
            Phase::Lost(e) => Err(e),
            _ => Err(Error::Closed),
        }
    }

    /// Permanently revoke use, request at most one destroy and join the worker.
    /// All callers share the first deadline, including after waiter cancellation.
    /// Inspect [Observer::finished] for any required external reconciliation.
    pub async fn close(&self) -> Result<(), Error> {
        self.plugins.stop();
        self.intent.send_if_modified(|i| {
            if matches!(i, Intent::Close(_)) {
                return false;
            }
            *i = Intent::Close(Instant::now() + self.config.close_timeout);
            true
        });
        let terminal = self.view.finished().await;
        let mut task = self.task.lock().await;
        if let Some(handle) = task.as_mut() {
            let joined = handle.await;
            *task = None;
            joined.map_err(|_| Error::Worker)?;
        }
        match terminal.phase {
            Phase::Closed => Ok(()),
            Phase::Lost(e) => Err(e),
            _ => Err(Error::Worker),
        }
    }
}
