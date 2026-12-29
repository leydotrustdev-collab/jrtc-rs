//! REST transport for one Janus endpoint and security principal.
//!
//! Successful creates and opted-in claims start a single long poll per session.
//! Never share ownership with another client. A poll gap closes this generation.
//! Inspect [Client::unresolved] before replacing it. No replay, session recovery
//! or live interoperability guarantee. Live HTTP verification belongs to JR-10.

mod actor;
mod io;

use crate::{
    auth::Credentials,
    protocol::{self, MAX_BYTES, MAX_EVENTS, Operation, Response, Transaction},
    transaction::{self, Completion, Limits, Pending, Repair, Snapshot, Table},
    transport::{Failure, Transport, TransportError},
};
use http::Uri;
use std::{
    net::IpAddr,
    sync::{Arc, OnceLock},
    time::Duration,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot, watch},
    task::JoinHandle,
    time::Instant,
};
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, crypto,
    pki_types::{CertificateDer, ServerName},
};

pub(crate) const GENERATION: u64 = 1;
const COMMANDS: usize = 8;
const ITEMS: usize = 256;
const BYTES: usize = 8 * MAX_BYTES;
const POLL: Duration = Duration::from_secs(35);

/// Endpoint and finite budgets. No redirects, proxy discovery or automatic retries.
pub struct Config {
    uri: Uri,
    tls: Option<Arc<ClientConfig>>,
    /// Absolute budget per GET, in (0, 35 seconds].
    pub poll_timeout: Duration,
    /// Maximum events per poll, from one through 16.
    pub max_events: u8,
    /// Allow explicit ownership claims. Disabled by default.
    pub allow_claim: bool,
    /// Maximum simultaneous commands, including outstanding HTTP responses (1–8).
    pub commands: usize,
    /// Maximum queued notifications (1–256).
    pub event_items: usize,
    /// Maximum aggregate queued JSON size (1 byte through 8 MiB).
    pub event_bytes: usize,
}
redacted!(Config);

impl Config {
    /// Construct a verified HTTPS endpoint. HTTP is confined to literal loopback.
    /// Supply the ordinary Janus base path without a query, fragment or userinfo.
    pub fn new(endpoint: &str) -> Result<Self, Error> {
        if endpoint.len() > 4096 || endpoint.contains(['?', '#', '\\']) {
            return Err(Error::Configuration);
        }
        let uri: Uri = endpoint.parse().map_err(|_| Error::Configuration)?;
        let authority = uri.authority().ok_or(Error::Configuration)?;
        let host = authority.host().trim_matches(['[', ']']);
        if host.is_empty()
            || authority.as_str().contains('@')
            || (authority.as_str() != authority.host()
                && !matches!(authority.port_u16(), Some(1..)))
            || uri.path().contains("//")
            || uri.path().split('/').any(|s| matches!(s, "." | ".."))
            || !uri
                .path()
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"/._~-".contains(&b))
        {
            return Err(Error::Configuration);
        }
        let tls = match uri.scheme_str() {
            Some("https") => {
                ServerName::try_from(host).map_err(|_| Error::Configuration)?;
                Some(tls_config(RootCertStore::from_iter(
                    webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
                ))?)
            }
            Some("http") if host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()) => None,
            _ => return Err(Error::Configuration),
        };
        Ok(Self {
            uri,
            tls,
            poll_timeout: POLL,
            max_events: MAX_EVENTS,
            allow_claim: false,
            commands: COMMANDS,
            event_items: ITEMS,
            event_bytes: BYTES,
        })
    }

    /// Replace public roots with a private DER trust anchor, retaining hostname checks.
    pub fn with_root(mut self, der: Vec<u8>) -> Result<Self, Error> {
        if self.tls.is_none() {
            return Err(Error::Configuration);
        }
        let mut roots = RootCertStore::empty();
        roots
            .add(CertificateDer::from(der))
            .map_err(|_| Error::Configuration)?;
        self.tls = Some(tls_config(roots)?);
        Ok(self)
    }
}

fn tls_config(roots: RootCertStore) -> Result<Arc<ClientConfig>, Error> {
    #[expect(deprecated, reason = "use the same pinned ring provider as WSS")]
    let provider = crypto::ring::default_provider();
    Ok(Arc::new(
        ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .map_err(|_| Error::Configuration)?
            .with_root_certificates(roots)
            .with_no_client_auth(),
    ))
}

/// Safe transport diagnostics. Never includes an endpoint, body or credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// Invalid endpoint, capacity, trust anchor or missing runtime.
    Configuration,
    /// TLS authentication or negotiation failed.
    Tls,
    /// TCP or HTTP exchange ended unexpectedly.
    Disconnected,
    /// A redirect was refused.
    Redirect,
    /// Unexpected HTTP status without its reason or body.
    Status(u16),
    /// Bad message or unexpected resource scope.
    Protocol(protocol::Error),
    /// Payload, poll count or credential budget exceeded.
    Limit,
    /// Poll deadline elapsed. Events may have been lost.
    PollTimeout,
    /// Notification capacity exhausted.
    Overloaded,
    /// A session ID was reused within this generation.
    DuplicateSession,
    /// The owner stopped the transport.
    Closed,
    /// Supervisor terminated unexpectedly.
    Worker,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Janus HTTP failure ({self:?})")
    }
}
impl std::error::Error for Error {}

#[derive(Default)]
struct Auth {
    token: Option<String>,
    secret: Option<String>,
}
impl Auth {
    fn borrow(&self) -> Credentials<'_> {
        Credentials {
            token: self.token.as_deref(),
            secret: self.secret.as_deref(),
        }
    }
}

type Event = (protocol::Wire, OwnedSemaphorePermit);

// Submission only. A plugin cannot own a second poller or change credentials.
struct Dispatch {
    table: Arc<Table>,
    auth: watch::Sender<Arc<Auth>>,
    permits: Arc<Semaphore>,
    commands: mpsc::Sender<actor::Command>,
    allow_claim: bool,
    terminal: Arc<OnceLock<Error>>,
}

/// One supervised HTTP generation. Use a fresh client after a poll gap.
/// The default event queue holds at most 256 messages and 8 MiB of wire data.
pub struct Client {
    table: Arc<Table>,
    auth: watch::Sender<Arc<Auth>>,
    permits: Arc<Semaphore>,
    commands: mpsc::Sender<actor::Command>,
    events: mpsc::Receiver<Event>,
    allow_claim: bool,
    terminal: Arc<OnceLock<Error>>,
    stop: Option<oneshot::Sender<()>>,
    task: Option<JoinHandle<()>>,
}
redacted!(Client);

fn unsent(f: Failure) -> transaction::Error {
    TransportError::Unsent(f).into()
}

impl Client {
    /// Start on a Tokio runtime with networking and time enabled.
    pub fn start(config: Config) -> Result<Self, Error> {
        if config.poll_timeout.is_zero()
            || config.poll_timeout > POLL
            || !(1..=MAX_EVENTS).contains(&config.max_events)
            || !(1..=COMMANDS).contains(&config.commands)
            || !(1..=ITEMS).contains(&config.event_items)
            || !(1..=BYTES).contains(&config.event_bytes)
        {
            return Err(Error::Configuration);
        }
        let handle = tokio::runtime::Handle::try_current().map_err(|_| Error::Configuration)?;
        let table = Table::new(Limits::default()).map_err(|_| Error::Configuration)?;
        table.activate(GENERATION);
        let (commands, rx) = mpsc::channel(config.commands);
        let (tx, events) = mpsc::channel(config.event_items);
        let (auth, credentials) = watch::channel(Arc::new(Auth::default()));
        let (stop, cancel) = oneshot::channel();
        let terminal = Arc::new(OnceLock::new());
        let permits = Arc::new(Semaphore::new(config.commands));
        let allow_claim = config.allow_claim;
        let actor = actor::Actor::new(config, credentials, table.clone(), tx, terminal.clone());
        let task = handle.spawn(actor.run(rx, cancel));
        Ok(Self {
            table,
            auth,
            permits,
            commands,
            events,
            allow_claim,
            terminal,
            stop: Some(stop),
            task: Some(task),
        })
    }

    /// Rotate ordinary credentials for subsequent commands and poll renewals.
    /// In-flight exchanges retain their snapshot. Use a new client to change principals.
    pub fn set_credentials(&self, auth: &Credentials<'_>) -> Result<(), Error> {
        // Bound the worst-case percent-encoded query plus the endpoint path.
        if auth.token.map_or(0, str::len) + auth.secret.map_or(0, str::len) > 1024 {
            return Err(Error::Limit);
        }
        self.auth.send_replace(Arc::new(Auth {
            token: auth.token.map(str::to_owned),
            secret: auth.secret.map(str::to_owned),
        }));
        Ok(())
    }

    // A dedicated session may cancel a heartbeat immediately before destroy.
    // Wait for its I/O slot to be returned. Exclusive access prevents a competing
    // submit until the session submits its own command. No ticket is issued here.
    pub(crate) async fn wait_for_slot(
        &mut self,
        deadline: Instant,
    ) -> Result<(), transaction::Error> {
        let _slot = tokio::time::timeout_at(deadline, self.permits.acquire())
            .await
            .map_err(|_| unsent(Failure::Timeout))?
            .map_err(|_| unsent(Failure::Disconnected))?;
        Ok(())
    }

    /// Register and enqueue without waiting for network I/O. The absolute deadline
    /// spans the POST and asynchronous reply, capped at 15 seconds. Only sessions
    /// created or explicitly claimed on this client may receive scoped commands.
    pub fn submit(
        &self,
        op: Operation,
        completion: Completion,
        deadline: Instant,
    ) -> Result<Pending, transaction::Error> {
        self.dispatch().submit(op, completion, deadline)
    }
    fn dispatch(&self) -> Dispatch {
        Dispatch {
            table: self.table.clone(),
            auth: self.auth.clone(),
            permits: self.permits.clone(),
            commands: self.commands.clone(),
            allow_claim: self.allow_claim,
            terminal: self.terminal.clone(),
        }
    }
    pub(crate) fn plugin_port(&self) -> crate::plugin::Port {
        let tx = self.dispatch();
        crate::plugin::Port::new(
            self.table.clone(),
            Box::new(move |_, op, policy, deadline| tx.submit(op, policy, deadline)),
        )
    }
}

impl Dispatch {
    fn submit(
        &self,
        op: Operation,
        completion: Completion,
        deadline: Instant,
    ) -> Result<Pending, transaction::Error> {
        if self.terminal.get().is_some() {
            return Err(unsent(Failure::Disconnected));
        }
        if matches!(op, Operation::Claim { .. }) && !self.allow_claim {
            return Err(transaction::Error::InvalidPolicy);
        }
        let permit = self
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| unsent(Failure::Overloaded))?;
        let purpose = actor::Purpose::of(&op);
        let auth = self.auth.borrow().clone();
        let (mut pending, wire, ticket, deadline) = self.table.prepare(
            GENERATION,
            op,
            &auth.borrow(),
            completion,
            deadline,
            Transport::Rest,
        )?;
        let cancel = pending.cancellation();
        let cmd = actor::Command {
            wire,
            ticket,
            deadline,
            purpose,
            cancel,
            _permit: permit,
        };
        self.commands.try_send(cmd).map_err(|e| {
            unsent(if matches!(e, mpsc::error::TrySendError::Closed(_)) {
                Failure::Disconnected
            } else {
                Failure::Overloaded
            })
        })?;
        Ok(pending)
    }
}

impl Client {
    /// Receive ordered notifications. A terminal error after draining indicates a
    /// gap or shutdown. Late events may still be notifications.
    pub async fn recv(&mut self) -> Result<Response, Error> {
        match self.events.recv().await {
            Some((wire, _permit)) => Response::decode(wire.as_bytes()).map_err(Error::Protocol),
            None => Err(self.terminal.get().copied().unwrap_or(Error::Worker)),
        }
    }

    pub(crate) fn queued_notifications(&self) -> usize {
        self.events.len()
    }

    pub(crate) fn session_expiry(&self) -> transaction::Expiry {
        self.table.session_expiry()
    }

    /// Observe the terminal reason without waiting for notifications.
    pub fn stopped(&self) -> Option<Error> {
        self.terminal.get().copied()
    }

    /// Pending counts, bytes, repair records and correlation counters.
    pub fn snapshot(&self) -> Snapshot {
        self.table.snapshot()
    }

    /// Mutations with unknown outcome, retained across shutdown.
    pub fn unresolved(&self) -> Vec<Repair> {
        self.table.repairs()
    }

    /// Release a fence after authoritative reconciliation. Never retries.
    pub fn reconciled(&self, id: &Transaction) -> bool {
        self.table.reconciled(id)
    }

    fn close(&mut self) {
        self.terminal.get_or_init(|| Error::Closed);
        self.table.stop();
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }

    /// Stop all polling and sends, join the supervisor and discard remaining events.
    /// May be awaited again if the caller cancels during the join.
    pub async fn shutdown(&mut self) -> Result<(), Error> {
        self.close();
        if let Some(task) = &mut self.task {
            let result = tokio::time::timeout(Duration::from_secs(5), &mut *task).await;
            let joined = match result {
                Ok(joined) => joined.map_err(|_| Error::Worker),
                Err(_) => {
                    task.abort();
                    let _ = task.await;
                    Err(Error::Worker)
                }
            };
            self.task = None;
            while self.events.try_recv().is_ok() {}
            joined?;
        }
        Ok(())
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.close();
        if let Some(task) = &self.task {
            task.abort();
        }
    }
}
