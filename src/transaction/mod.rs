//! Generation-bound ordinary Janus transactions.
//!
//! A [Client] owns the connection. Clone its [Sender] to issue concurrent requests.
//! Each [Pending] has one terminal result. Dropping it cancels local interest,
//! but only [TransportError::Unsent] proves that the writer never started.

mod policy;
mod table;
pub use policy::{Completion, Kind};
pub(crate) use table::{Direct, Expiry, Table, Ticket};

use crate::{
    auth::Credentials,
    protocol::{HandleId, MAX_BYTES, Operation, Request, Response, SessionId, Transaction},
    transport::{Failure, Prepared, Transport, TransportError, ws},
};
use policy::Scope;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::oneshot, time::Instant};

/// Pending requests per connection. Both limits must be in 1..=their defaults.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Maximum simultaneously registered requests.
    pub items: usize,
    /// Aggregate encoded request and variable match-rule bytes.
    pub bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            items: 256,
            bytes: 8 * MAX_BYTES,
        }
    }
}

/// An unresolved request's current local state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// Registered and still revocable.
    Queued,
    /// Granted to the writer. Delivery is now uncertain.
    Writing,
    /// Locally flushed, no terminal response yet.
    Sent,
    /// Intermediate ACK observed. The original deadline still applies.
    Acknowledged,
}

/// Result of a matched exchange. The application interprets opaque plugin data.
#[derive(Debug)]
pub enum Outcome {
    /// Terminal ACK for a heartbeat, trickle or explicit admission-only message.
    Acknowledged(Box<Response>),
    /// Matching ordinary reply, synchronous result or selected event.
    Completed(Box<Response>),
}

/// Request failure. Server text is never included in diagnostics.
#[derive(Debug)]
pub enum Error {
    /// Unsent or uncertain. Never automatically retry an uncertain mutation.
    Transport(TransportError),
    /// Correlated Janus error with the original, sensitive response.
    Janus(Box<Response>),
    /// The rule was invalid or inappropriate for this operation.
    InvalidPolicy,
    /// The managed session expired or an overlapping mutation awaits reconciliation.
    Fenced,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Transport(e) => e.fmt(f),
            Self::Janus(_) => f.write_str("Janus rejected the transaction"),
            Self::InvalidPolicy => f.write_str("invalid completion policy"),
            Self::Fenced => f.write_str("owner reconciliation required"),
        }
    }
}
impl std::error::Error for Error {}
impl From<TransportError> for Error {
    fn from(e: TransportError) -> Self {
        Self::Transport(e)
    }
}

fn unsent(reason: Failure) -> Error {
    TransportError::Unsent(reason).into()
}

/// Compact owner handoff after losing a definitive mutation result.
#[derive(Clone)]
pub struct Repair {
    /// Locally scoped connection generation.
    pub generation: u64,
    /// Original opaque transaction, never reused.
    pub transaction: Transaction,
    /// Operation requiring inspection or retirement.
    pub kind: Kind,
    /// Expected session where applicable.
    pub session: Option<SessionId>,
    /// Expected handle where applicable.
    pub handle: Option<HandleId>,
}
redacted!(Repair);

/// Connection-local counters. No request contents or identifiers.
#[derive(Clone, Copy, Debug, Default)]
pub struct Snapshot {
    /// Current number of registered requests.
    pub pending: usize,
    /// Outstanding encoded bytes and match rules.
    pub bytes: usize,
    /// Maximum registered requests.
    pub peak_pending: usize,
    /// Maximum charged pending bytes.
    pub peak_bytes: usize,
    /// Unresolved mutations, excluding active requests.
    pub repairs: usize,
    /// One-time grants to the writer, including ambiguous writes.
    pub grants: u64,
    /// Late, duplicate, mismatched or unclaimed correlated frames.
    pub ignored: u64,
}

type ResultSlot = Result<Outcome, Error>;

// Publish the decision before releasing the table lock. A racing cancel can
// then take the winner even if the one-shot wake has not been delivered yet.
#[derive(Clone, Default)]
struct Decision(Arc<Mutex<Option<ResultSlot>>>);

impl Decision {
    fn publish(&self, result: ResultSlot) {
        *self.0.lock().unwrap() = Some(result);
    }

    fn take(&self) -> ResultSlot {
        self.0.lock().unwrap().take().unwrap_or_else(lost)
    }
}

/// Single-use, cancellation-safe interest in a registered transaction.
pub struct Pending {
    table: Arc<Table>,
    id: Transaction,
    decision: Decision,
    receiver: oneshot::Receiver<()>,
    abort: Option<oneshot::Sender<()>>,
}
redacted!(Pending);

impl Pending {
    /// The generated identifier. Treat this as sensitive.
    pub fn transaction(&self) -> &Transaction {
        &self.id
    }
    /// Observe progress. None means that a terminal decision was made.
    pub fn stage(&self) -> Option<Stage> {
        self.table.stage(&self.id)
    }
    /// Wait for the one terminal outcome. Cancelling the future revokes interest.
    pub async fn wait(mut self) -> ResultSlot {
        let _ = (&mut self.receiver).await;
        self.decision.take()
    }
    /// Revoke a queued write, or report uncertainty after handoff.
    /// If the response already won the race, return that result instead.
    pub fn cancel(mut self) -> ResultSlot {
        self.revoke();
        self.decision.take()
    }

    pub(crate) fn cancellation(&mut self) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        self.abort = Some(tx);
        rx
    }

    fn revoke(&mut self) {
        if self.table.cancel(&self.id)
            && let Some(abort) = self.abort.take()
        {
            let _ = abort.send(());
        }
    }
}

fn lost() -> ResultSlot {
    Err(TransportError::UnknownOutcome(Failure::Disconnected).into())
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.revoke();
    }
}

/// A cloneable, nonblocking admission handle. Does not keep the socket alive.
#[derive(Clone)]
pub struct Sender {
    writer: ws::Writer,
    table: Arc<Table>,
}
redacted!(Sender);

impl Sender {
    /// Encode a fresh request for exactly this generation. The absolute deadline
    /// includes encoding and admission and is capped at 15 seconds from entry.
    /// The client never replays a write or reuses a transaction.
    pub fn submit(
        &self,
        generation: u64,
        operation: Operation,
        auth: &Credentials<'_>,
        policy: Completion,
        deadline: Instant,
    ) -> Result<Pending, Error> {
        let (pending, wire, ticket, deadline) = self.table.prepare(
            generation,
            operation,
            auth,
            policy,
            deadline,
            Transport::WebSocket,
        )?;
        if let Err(e) = self.writer.enqueue(
            generation,
            wire,
            deadline,
            ws::WriteTarget::Transaction(ticket),
        ) {
            self.table.reject(&pending.id);
            return Err(e.into());
        }
        Ok(pending)
    }
}

impl Table {
    // Register before handing the prepared bytes to either transport.
    pub(crate) fn prepare(
        self: &Arc<Self>,
        generation: u64,
        operation: Operation,
        auth: &Credentials<'_>,
        mut policy: Completion,
        deadline: Instant,
        transport: Transport,
    ) -> Result<(Pending, Prepared<'static>, Ticket, Instant), Error> {
        let now = Instant::now();
        if deadline <= now {
            return Err(unsent(Failure::Timeout));
        }
        let deadline = deadline.min(now + Duration::from_secs(15));
        let scope = Scope::of(&operation);
        let cost = scope.check(&mut policy)?;
        let id = self.allocate(generation)?;
        let request = Request {
            transaction: id.clone(),
            operation,
        };
        let wire = request
            .encode(transport, auth)
            .map_err(|e| unsent(Failure::Protocol(e)))?;
        let bytes = cost + wire.body().map_or(0, <[u8]>::len);
        let (reply, receiver) = oneshot::channel();
        let decision = Decision::default();
        let entry = table::Entry {
            scope,
            policy,
            bytes,
            deadline,
            decision: decision.clone(),
            reply,
            stage: Stage::Queued,
        };
        self.register(generation, &id, entry)?;
        let ticket = Ticket::new(self, &id);
        let pending = Pending {
            table: self.clone(),
            id,
            decision,
            receiver,
            abort: None,
        };
        Ok((pending, wire, ticket, deadline))
    }
}

impl Sender {
    /// Observe counts even after connection shutdown.
    pub fn snapshot(&self) -> Snapshot {
        self.table.snapshot()
    }

    /// Retained uncertainty across generations. Keep a sender until handoff.
    pub fn unresolved(&self) -> Vec<Repair> {
        self.table.repairs()
    }

    /// Release a fence only after authoritative reconciliation or controlled
    /// retirement by the owner. This does no network I/O and never replays work.
    pub fn reconciled(&self, id: &Transaction) -> bool {
        self.table.reconciled(id)
    }
}

/// Owner of a supervised WebSocket with transaction correlation enabled.
pub struct Client {
    socket: ws::Connection,
    pub(crate) table: Arc<Table>,
}
redacted!(Client);

impl Client {
    /// Start the existing WebSocket supervisor with bounded transaction state.
    pub fn start(config: ws::Config, limits: Limits) -> Result<Self, ws::Error> {
        let table = Table::new(limits)?;
        let socket = ws::Connection::with_table(config, Some(table.clone()))?;
        Ok(Self { socket, table })
    }
    /// Get a handle for concurrent commands and owner reconciliation.
    pub fn sender(&self) -> Sender {
        Sender {
            writer: self.socket.writer(),
            table: self.table.clone(),
        }
    }
    /// Wait for an open transport generation.
    pub async fn wait_open(&mut self) -> Result<u64, ws::Error> {
        self.socket.wait_open().await
    }
    /// Observe current transport state.
    pub fn state(&self) -> ws::State {
        self.socket.state()
    }
    /// Wait for a transport state change.
    pub async fn changed(&mut self) -> ws::State {
        self.socket.changed().await
    }
    /// Observe worker and queue usage.
    pub fn monitor(&self) -> ws::Monitor {
        self.socket.monitor()
    }
    /// Receive notifications, including correlated events after matching.
    /// Check generation before routing. Overflow ends the generation.
    pub async fn recv(&mut self) -> Option<ws::Frame> {
        self.socket.recv().await
    }
    pub(crate) fn queued_notifications(&self) -> usize {
        self.socket.queued_notifications()
    }
    pub(crate) fn session_expiry(&self) -> Expiry {
        self.table.session_expiry()
    }
    /// Stop admission, terminate all waiters and join the transport.
    pub async fn shutdown(&mut self) -> Result<(), ws::Error> {
        self.table.stop();
        self.socket.shutdown().await
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        self.table.stop();
    }
}
