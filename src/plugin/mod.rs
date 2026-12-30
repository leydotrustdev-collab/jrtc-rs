//! Generic, generation-bound plugin operations for a managed [Session].
//!
//! Obtain a slot with [Session::plugin], subscribe before attaching to catch
//! immediate events, then explicitly detach or close the session. Looking up the
//! same package returns the same slot. Dropping a view never proves cleanup.
//! Only one plugin command may be outstanding per session. A cancelled write
//! with an unknown outcome fences further commands and requires reconciliation.

mod registry;
use crate::{
    protocol::{HandleId, Jsep, Object, Operation, Reply, Response, Trickle, Wire},
    session::{Binding, Session},
    transaction::{self, Completion, Outcome, Pending, Table},
    transport::TransportError,
};
pub(crate) use registry::Registry;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, Ordering},
};
use tokio::{
    sync::{Notify, mpsc},
    time::Instant,
};

/// Failure categories omit untrusted payloads and credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// The session, generation or handle is no longer usable.
    Stale,
    /// This package already has an allocation or subscriber.
    Duplicate,
    /// A different plugin command holds this session's mutation slot.
    Busy,
    /// A previous command needs authoritative reconciliation.
    Uncertain,
    /// Invalid package, body or completion policy.
    Invalid,
    /// The finite session slot budget is full.
    Limit,
    /// Event delivery lost continuity. Retire the session.
    Lagged,
    /// Transport failure, distinguishing unsent and unknown outcomes.
    Transport(TransportError),
    /// Janus rejected the envelope with this code.
    Janus(i64),
    /// The application adapter rejected the plugin result.
    Plugin,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Plugin operation failed ({self:?})")
    }
}
impl std::error::Error for Error {}
impl From<transaction::Error> for Error {
    fn from(e: transaction::Error) -> Self {
        match e {
            transaction::Error::Transport(t) => Self::Transport(t),
            transaction::Error::InvalidPolicy => Self::Invalid,
            transaction::Error::Fenced => Self::Stale,
            transaction::Error::Janus(r) => match r.reply() {
                Reply::Error(detail) => Self::Janus(detail.code),
                _ => Self::Invalid,
            },
        }
    }
}

/// Package-specific interpretation stays with the caller.
pub trait Plugin {
    /// The package required by this adapter.
    const PACKAGE: &'static str;
    /// A serializable JSON object.
    type Body: serde::Serialize;
    /// The adapter's application result.
    type Output;
    /// Decode a terminal response on the caller's task. Return None on rejection.
    fn decode(response: &Response) -> Option<Self::Output>;
}

/// Terminal rule for a message. ACK alone never fulfills these rules.
pub enum Mode {
    /// Wait for synchronous plugin data.
    Synchronous,
    /// Wait for the package event, optionally matching one data string field.
    Event(Option<(String, String)>),
}
redacted!(Mode);

type Submit = dyn Fn(u64, Operation, Completion, Instant) -> Result<Pending, transaction::Error>
    + Send
    + Sync;
pub(crate) struct Port {
    pub(crate) registry: Arc<Registry>,
    table: Arc<Table>,
    submit: Box<Submit>,
}
impl Port {
    pub(crate) fn new(table: Arc<Table>, submit: Box<Submit>) -> Self {
        let registry = Arc::new(Registry::default());
        table.install_plugins(&registry);
        Self {
            registry,
            table,
            submit,
        }
    }
    pub(crate) fn stop(&self) {
        self.registry.closing.store(true, Ordering::Release);
        self.table.cancel_plugins();
        self.registry.changed.notify_waiters();
    }
}

#[derive(Default)]
pub(crate) struct Slot {
    package: String,
    id: OnceLock<HandleId>,
    pub(crate) retired: AtomicBool,
    lagged: AtomicBool,
    lag_notice: Notify,
    events: OnceLock<mpsc::Sender<Wire>>,
}
impl Slot {
    pub(crate) fn receive(
        &self,
        response: &Response,
    ) -> Option<Result<Wire, crate::protocol::Error>> {
        if self.events.get().is_none()
            || self.retired.load(Ordering::Acquire)
            || matches!(response.reply(), Reply::Event { plugin, .. } if plugin.plugin != self.package)
        {
            return None;
        }
        Some(response.encode())
    }
    pub(crate) fn publish(&self, wire: Result<Wire, crate::protocol::Error>) {
        if let Some(tx) = self.events.get()
            && !tx.is_closed()
            && !matches!(
                wire.map(|w| tx.try_send(w)),
                Ok(Ok(()) | Err(mpsc::error::TrySendError::Closed(_)))
            )
        {
            self.lagged.store(true, Ordering::Release);
            self.retired.store(true, Ordering::Release);
            // An encoding failure queues no frame. Keep a permit for the sole
            // subscriber even if it is between checking the flags and waiting.
            self.lag_notice.notify_one();
        }
    }
}

/// A borrowed capability for a single package on one immutable allocation.
pub struct Handle<'a> {
    owner: &'a Session,
    binding: Binding,
    slot: Arc<Slot>,
}
/// One consumer, with capacity for one frame of at most one MiB.
/// A missed frame retires the slot and reports [Error::Lagged].
pub struct Subscription<'a> {
    handle: Handle<'a>,
    events: mpsc::Receiver<Wire>,
}
redacted!(Handle<'_>, Subscription<'_>);

impl Session {
    /// Look up one of at most sixteen single-use package slots on an active session.
    /// A detached package requires a fresh session, even if its ID is reused.
    pub fn plugin(&self, package: &str) -> Result<Handle<'_>, Error> {
        let binding = self.observer().current().ok_or(Error::Stale)?;
        let slot = self.plugins.registry.slot(package)?;
        Ok(Handle {
            owner: self,
            binding,
            slot,
        })
    }
}

impl<'a> Handle<'a> {
    /// The immutable session identity. This alone does not authorize operations.
    pub fn binding(&self) -> Binding {
        self.binding
    }
    fn check(&self) -> Result<(), Error> {
        let registry = &self.owner.plugins.registry;
        if self.slot.lagged.load(Ordering::Acquire) {
            return Err(Error::Lagged);
        }
        if registry.uncertain.load(Ordering::Acquire) {
            return Err(Error::Uncertain);
        }
        if !self.owner.observer().is_current(self.binding)
            || registry.closing.load(Ordering::Acquire)
            || self.slot.retired.load(Ordering::Acquire)
        {
            return Err(Error::Stale);
        }
        Ok(())
    }
    /// Current remote ID, available only while the allocation is usable.
    pub fn id(&self) -> Result<HandleId, Error> {
        // Observe publication before checking retirement. An early detach
        // can be recorded immediately before the ID is installed.
        let id = self.slot.id.get().copied();
        self.check()?;
        id.ok_or(Error::Stale)
    }
    /// Whether this allocation can still be used.
    pub fn is_current(&self) -> bool {
        self.id().is_ok()
    }
    /// Reserve the slot's single subscription, including before attach.
    pub fn subscribe(&self) -> Result<Subscription<'a>, Error> {
        self.check()?;
        let (tx, events) = mpsc::channel(1);
        self.slot.events.set(tx).map_err(|_| Error::Duplicate)?;
        Ok(Subscription {
            handle: Handle {
                owner: self.owner,
                binding: self.binding,
                slot: self.slot.clone(),
            },
            events,
        })
    }
    async fn run(
        &self,
        op: Operation,
        policy: Completion,
        deadline: Instant,
    ) -> Result<Box<Response>, Error> {
        let port = &self.owner.plugins;
        let _guard = port.registry.gate.try_lock().map_err(|_| Error::Busy)?;
        self.check()?;
        if matches!(op, Operation::Attach { .. }) {
            if self.slot.id.get().is_some() {
                return Err(Error::Duplicate);
            }
            port.registry.attaching(&self.slot);
        }
        let until = self
            .owner
            .observer()
            .snapshot()
            .valid_until
            .ok_or(Error::Stale)?;
        let pending = (port.submit)(self.binding.connection, op, policy, deadline.min(until))?;
        match pending.wait().await? {
            Outcome::Completed(r) | Outcome::Acknowledged(r) => Ok(r),
        }
    }
    /// Allocate once. A concurrent attempt returns Busy and a repeat returns Duplicate.
    pub async fn attach(
        &self,
        opaque_id: Option<String>,
        deadline: Instant,
    ) -> Result<HandleId, Error> {
        self.run(
            Operation::Attach {
                session_id: self.binding.session_id,
                plugin: self.slot.package.clone(),
                opaque_id,
            },
            Completion::Automatic,
            deadline,
        )
        .await?;
        self.id()
    }
    /// Request admission only. The returned ACK confirms receipt and exposes
    /// its transaction for correlation. Subscribe first to observe later events.
    pub async fn admit(
        &self,
        body: Object,
        jsep: Option<Jsep>,
        deadline: Instant,
    ) -> Result<Box<Response>, Error> {
        self.run(
            Operation::Message {
                session_id: self.binding.session_id,
                handle_id: self.id()?,
                body,
                jsep,
            },
            Completion::Admission,
            deadline,
        )
        .await
    }

    /// Send a raw object and optional JSEP, returning the terminal envelope.
    pub async fn message(
        &self,
        body: Object,
        jsep: Option<Jsep>,
        mode: Mode,
        deadline: Instant,
    ) -> Result<Box<Response>, Error> {
        let package = self.slot.package.clone();
        let policy = match mode {
            Mode::Synchronous => Completion::Synchronous(package),
            Mode::Event(field) => Completion::Event {
                plugin: package,
                field,
            },
        };
        self.run(
            Operation::Message {
                session_id: self.binding.session_id,
                handle_id: self.id()?,
                body,
                jsep,
            },
            policy,
            deadline,
        )
        .await
    }
    /// Serialize a typed request and interpret its terminal response outside I/O.
    /// Duplicate object fields return [Error::Invalid] before dispatch.
    pub async fn send<P: Plugin>(
        &self,
        body: &P::Body,
        jsep: Option<Jsep>,
        mode: Mode,
        deadline: Instant,
    ) -> Result<P::Output, Error> {
        if self.slot.package != P::PACKAGE {
            return Err(Error::Invalid);
        }
        let body = Wire::checked_object(body).map_err(|_| Error::Invalid)?;
        let response = self.message(body, jsep, mode, deadline).await?;
        P::decode(&response).ok_or(Error::Plugin)
    }
    /// Send one candidate, an ordered batch, or completion. Only confirms ACK.
    pub async fn trickle(&self, ice: Trickle, deadline: Instant) -> Result<(), Error> {
        self.run(
            Operation::Trickle {
                session_id: self.binding.session_id,
                handle_id: self.id()?,
                ice,
            },
            Completion::Automatic,
            deadline,
        )
        .await
        .map(drop)
    }
    /// Hang up media without releasing the handle.
    pub async fn hangup(&self, deadline: Instant) -> Result<(), Error> {
        self.run(
            Operation::Hangup {
                session_id: self.binding.session_id,
                handle_id: self.id()?,
            },
            Completion::Automatic,
            deadline,
        )
        .await
        .map(drop)
    }
    /// Release this handle. A detached notification alone cannot acknowledge this request.
    pub async fn detach(&self, deadline: Instant) -> Result<(), Error> {
        self.run(
            Operation::Detach {
                session_id: self.binding.session_id,
                handle_id: self.id()?,
            },
            Completion::Automatic,
            deadline,
        )
        .await
        .map(drop)
    }
}

impl Subscription<'_> {
    fn decode(&self, wire: Wire) -> Result<Response, Error> {
        let response = Response::decode(wire.as_bytes()).map_err(|_| Error::Invalid)?;
        if !matches!(response.reply(), Reply::Detached) {
            self.handle.check()?;
        }
        Ok(response)
    }

    /// Receive a scoped event. Stop on loss, expiry, detach or overflow.
    pub async fn recv(&mut self) -> Result<Response, Error> {
        let view = self.handle.owner.observer();
        loop {
            let changed = self.handle.owner.plugins.registry.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if let Ok(wire) = self.events.try_recv() {
                return self.decode(wire);
            }
            self.handle.check()?;
            tokio::select! {
                _ = changed => {},
                _ = self.handle.slot.lag_notice.notified() => return Err(Error::Lagged),
                _ = view.finished() => return Err(Error::Stale),
                event = self.events.recv() => return self.decode(event.ok_or(Error::Stale)?),
            }
        }
    }
}
