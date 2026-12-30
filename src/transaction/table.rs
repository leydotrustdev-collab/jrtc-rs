//! All transitions are serialized in one short critical section. No network
//! poll, encoding, user matcher, async wait or waiter wake runs with the book locked.

use super::{
    Completion, Decision, Error, Limits, Repair, ResultSlot, Snapshot, Stage,
    policy::{Action, Scope},
    unsent,
};
use crate::{
    events::Prepared,
    plugin::{Registry, Slot},
    protocol::{self, HandleId, Reply, Response, SessionId, Transaction},
    transport::{Failure, TransportError, ws},
};
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::{Notify, oneshot},
    time::{Instant, sleep_until},
};

pub(super) struct Entry {
    pub scope: Scope,
    pub policy: Completion,
    pub deadline: Instant,
    pub bytes: usize,
    pub stage: Stage,
    pub decision: Decision,
    pub reply: oneshot::Sender<()>,
}

#[derive(Default)]
struct Notifications {
    replies: Vec<oneshot::Sender<()>>,
    plugins: Option<Arc<Registry>>,
    event: Option<(Arc<Slot>, Prepared)>,
}

impl Notifications {
    fn resolve(&mut self, entry: Entry, result: ResultSlot) {
        entry.decision.publish(result);
        self.replies.push(entry.reply);
    }
}

// Only a dedicated, single-use session opts in. Observers keep these flags
// after shutdown, without keeping a sender, the table or its payloads alive.
#[derive(Clone, Default)]
pub(crate) struct Expiry(Arc<Signals>);

#[derive(Default)]
struct Signals {
    expired: AtomicBool,
    disconnected: AtomicBool,
}

impl Expiry {
    pub(crate) fn expired(&self) -> bool {
        self.0.expired.load(Ordering::Acquire)
    }

    pub(crate) fn disconnected(&self) -> bool {
        self.0.disconnected.load(Ordering::Acquire)
    }
}

#[derive(Default)]
struct Managed {
    binding: Option<(u64, SessionId)>,
    expiry: Expiry,
}

impl Managed {
    fn invalidate(&self, generation: u64, session: Option<SessionId>) {
        if let Some((g, id)) = self.binding
            && g == generation
            && session.is_none_or(|s| s == id)
        {
            self.expiry.0.expired.store(true, Ordering::Release);
        }
    }
}

#[derive(Default)]
struct Book {
    plugins: std::sync::Weak<Registry>,
    active: Option<u64>,
    managed: Option<Managed>,
    stopped: bool,
    sequence: u64,
    entries: HashMap<Transaction, Entry>,
    repairs: HashMap<Transaction, (u64, Scope)>,
    stats: Snapshot,
}

impl Book {
    fn plugin(scope: Scope) -> bool {
        scope.handle.is_some() || scope.kind == super::Kind::Attach
    }

    fn fenced(&self, scope: Scope) -> bool {
        if Self::plugin(scope)
            && let Some(registry) = self.plugins.upgrade()
            && !registry.accepts(scope.handle)
        {
            return true;
        }
        // Registration and the last revocable writer grant both run under
        // the same lock as invalidation. Never revoke an already granted write.
        if let Some(managed) = &self.managed
            && managed.binding == self.active.zip(scope.session)
            && managed.expiry.expired()
        {
            return true;
        }
        scope.mutation()
            && self
                .repairs
                .values()
                .any(|(_, prior)| prior.conflicts(scope))
    }

    fn take(&mut self, id: &Transaction) -> Option<Entry> {
        let e = self.entries.remove(id)?;
        self.stats.pending -= 1;
        self.stats.bytes -= e.bytes;
        Some(e)
    }

    fn fail(&mut self, id: &Transaction, reason: Failure, ready: &mut Notifications) {
        let Some(e) = self.take(id) else { return };
        let error = if e.stage == Stage::Queued {
            TransportError::Unsent(reason)
        } else {
            if e.scope.mutation() {
                if Self::plugin(e.scope)
                    && let Some(registry) = self.plugins.upgrade()
                {
                    registry.uncertain.store(true, Ordering::Release);
                    ready.plugins = Some(registry);
                }
                let generation = self.active.expect("entries belong to an open generation");
                self.repairs.insert(id.clone(), (generation, e.scope));
                self.stats.repairs = self.repairs.len();
            }
            TransportError::UnknownOutcome(reason)
        };
        ready.resolve(e, Err(error.into()));
    }

    fn close(&mut self, reason: Failure, ready: &mut Notifications) {
        if let Some(registry) = self.plugins.upgrade() {
            registry.closing.store(true, Ordering::Release);
            ready.plugins = Some(registry);
        }
        let ids: Vec<_> = self.entries.keys().cloned().collect();
        for id in ids {
            self.fail(&id, reason, ready);
        }
        self.active = None;
    }

    fn expire(&mut self, now: Instant, ready: &mut Notifications) -> Option<Instant> {
        let mut due = Vec::new();
        let mut earliest = None;
        for (id, e) in &self.entries {
            if e.deadline <= now {
                due.push(id.clone());
            } else {
                earliest = Some(earliest.map_or(e.deadline, |d: Instant| d.min(e.deadline)));
            }
        }
        for id in due {
            self.fail(&id, Failure::Timeout, ready);
        }
        earliest
    }

    fn check_generation(&self, generation: u64) -> Result<(), Error> {
        if self.active != Some(generation) || self.stopped {
            return Err(unsent(Failure::Disconnected));
        }
        Ok(())
    }
}

pub(crate) struct Table {
    limits: Limits,
    prefix: u128,
    book: Mutex<Book>,
    changed: Notify,
}

impl Table {
    pub(crate) fn new(limits: Limits) -> Result<Arc<Self>, ws::Error> {
        use ring::rand::{SecureRandom, SystemRandom};
        let max = Limits::default();
        if !(1..=max.items).contains(&limits.items) || !(1..=max.bytes).contains(&limits.bytes) {
            return Err(ws::Error::Configuration);
        }
        let mut nonce = [0; 16];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| ws::Error::Configuration)?;
        Ok(Arc::new(Self {
            limits,
            prefix: u128::from_be_bytes(nonce),
            book: Mutex::default(),
            changed: Notify::new(),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, Book> {
        self.book.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(crate) fn session_expiry(&self) -> Expiry {
        self.lock().managed.get_or_insert_default().expiry.clone()
    }

    pub(crate) fn install_plugins(&self, registry: &Arc<Registry>) {
        self.lock().plugins = Arc::downgrade(registry);
    }

    pub(crate) fn cancel_plugins(&self) {
        self.update(|book, ready| {
            let ids: Vec<_> = book
                .entries
                .iter()
                .filter(|(_, e)| Book::plugin(e.scope))
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                book.fail(&id, Failure::Cancelled, ready);
            }
        });
    }

    // A one-shot send can immediately run a waiter that re-enters the table.
    // Commit the whole batch first, including on early returns from change.
    fn update<T>(&self, change: impl FnOnce(&mut Book, &mut Notifications) -> T) -> T {
        let mut ready = Notifications::default();
        let (result, wake) = {
            let mut book = self.lock();
            let result = change(&mut book, &mut ready);
            // Release any transaction charge and commit its outcome first.
            // Fence a gap before another writer grant or a re-entrant wake.
            let wake = ready
                .event
                .take()
                .and_then(|(slot, event)| slot.publish(event));
            (result, wake)
        };
        for reply in ready.replies {
            let _ = reply.send(());
        }
        if let Some(registry) = ready.plugins {
            registry.signal();
        }
        if let Some(sink) = wake {
            sink.changed.notify_one();
        }
        result
    }

    pub(crate) fn open(&self, generation: u64) -> Generation<'_> {
        self.activate(generation);
        Generation(self)
    }

    pub(crate) fn activate(&self, generation: u64) {
        let mut b = self.lock();
        if !b.stopped {
            b.active = Some(generation);
        }
    }

    pub(crate) fn stop(&self) {
        self.update(|b, ready| {
            b.stopped = true;
            b.close(Failure::Cancelled, ready);
        });
    }

    pub(crate) fn disconnect(&self) {
        self.update(|b, ready| b.close(Failure::Disconnected, ready));
    }

    pub(crate) fn retire(&self, session: SessionId) {
        self.update(|b, ready| {
            let ids: Vec<_> = b
                .entries
                .iter()
                .filter(|(_, e)| e.scope.session == Some(session))
                .map(|(id, _)| id.clone())
                .collect();
            for id in ids {
                b.fail(&id, Failure::Disconnected, ready);
            }
        });
    }

    pub(super) fn allocate(&self, generation: u64) -> Result<Transaction, Error> {
        let mut b = self.lock();
        b.check_generation(generation)?;
        b.sequence = b
            .sequence
            .checked_add(1)
            .ok_or_else(|| unsent(Failure::Overloaded))?;
        // Never reset the sequence, even on failed admission or reconnect.
        Ok(
            Transaction::new(format!("{:032x}-{:016x}", self.prefix, b.sequence))
                .expect("fixed-width transaction"),
        )
    }

    pub(super) fn register(
        &self,
        generation: u64,
        id: &Transaction,
        entry: Entry,
    ) -> Result<(), Error> {
        self.update(|b, ready| {
            b.check_generation(generation)?;
            let now = Instant::now();
            b.expire(now, ready);
            if entry.deadline <= now {
                return Err(unsent(Failure::Timeout));
            }
            if b.fenced(entry.scope) {
                return Err(Error::Fenced);
            }
            // Reserve space for every possible uncertain outcome. Repairs contain
            // no rule, request body, credentials or caller-supplied strings.
            if b.stats.pending + b.stats.repairs >= self.limits.items
                || entry.bytes > self.limits.bytes - b.stats.bytes
            {
                return Err(unsent(Failure::Overloaded));
            }
            let stats = &mut b.stats;
            stats.pending += 1;
            stats.bytes += entry.bytes;
            stats.peak_pending = stats.peak_pending.max(stats.pending);
            stats.peak_bytes = stats.peak_bytes.max(stats.bytes);
            b.entries.insert(id.clone(), entry);
            Ok(())
        })?;
        self.changed.notify_one();
        Ok(())
    }

    pub(super) fn cancel(&self, id: &Transaction) -> bool {
        self.fail(id, Failure::Cancelled)
    }

    fn fail(&self, id: &Transaction, reason: Failure) -> bool {
        self.update(|b, ready| {
            b.fail(id, reason, ready);
            !ready.replies.is_empty()
        })
    }
    pub(super) fn reject(&self, id: &Transaction) {
        let removed = self.lock().take(id);
        drop(removed);
    }
    pub(super) fn stage(&self, id: &Transaction) -> Option<Stage> {
        self.lock().entries.get(id).map(|e| e.stage)
    }
    pub(crate) fn snapshot(&self) -> Snapshot {
        self.lock().stats
    }
    pub(crate) fn repairs(&self) -> Vec<Repair> {
        self.lock()
            .repairs
            .iter()
            .map(|(id, (generation, scope))| Repair {
                generation: *generation,
                transaction: id.clone(),
                kind: scope.kind,
                session: scope.session,
                handle: scope.handle,
            })
            .collect()
    }
    pub(crate) fn reconciled(&self, id: &Transaction) -> bool {
        let mut b = self.lock();
        let removed = b.repairs.remove(id).is_some();
        b.stats.repairs = b.repairs.len();
        removed
    }

    // One timer in the supervisor, including when nobody polls a Pending.
    pub(crate) async fn deadlines(&self) {
        loop {
            let next = self.update(|b, ready| b.expire(Instant::now(), ready));
            if let Some(d) = next {
                tokio::select! { _=sleep_until(d)=>{}, _=self.changed.notified()=>{} }
            } else {
                self.changed.notified().await;
            }
        }
    }

    // True means also offer this notification to the existing bounded queue.
    pub(crate) fn route(&self, generation: u64, response: Response) -> bool {
        self.deliver(generation, Source::WebSocket, response).notify
    }

    pub(crate) fn poll(&self, generation: u64, session: SessionId, response: Response) -> Delivery {
        self.deliver(generation, Source::Poll(session), response)
    }

    fn deliver(&self, generation: u64, source: Source<'_>, response: Response) -> Delivery {
        use super::{Kind, Outcome};
        let notify = !matches!(
            response.reply(),
            Reply::Ack
                | Reply::Pong
                | Reply::Success { .. }
                | Reply::Error(_)
                | Reply::ServerInfo(_)
        );
        // Stage only handle notifications. Session expiry must always reach
        // the supervisor, even if the peer included a sender on a timeout.
        let event = if notify
            && !matches!(response.reply(), Reply::Timeout | Reply::Keepalive)
            && let Some(sender) = response.sender()
        {
            let book = self.lock();
            let target = book
                .managed
                .as_ref()
                .and_then(|m| m.binding)
                .filter(|&(g, id)| {
                    g == generation
                        && response.session_id() == Some(id)
                        && matches!(source, Source::WebSocket | Source::Poll(_))
                        && !matches!(source, Source::Poll(s) if s != id)
                })
                .and_then(|_| book.plugins.upgrade())
                .and_then(|registry| registry.find(sender));
            drop(book);
            target.map(|slot| {
                let prepared = slot.prepare(&response);
                (slot, prepared)
            })
        } else {
            None
        };
        let mut result = Delivery {
            notify,
            direct: Direct::Other,
        };
        self.update(|b, ready| {
            if b.active != Some(generation) {
                result.notify = false;
                return;
            }
            if let Some((slot, prepared)) = event {
                // The dedicated session has no other handle consumer. Avoid
                // charging the transport FIFO for a redundant second copy.
                result.notify = false;
                ready.event = prepared.map(|item| (slot, item));
            }
            if matches!(response.reply(), Reply::Detached)
                && let Some(sender) = response.sender()
                && let Some((g, session)) = b.managed.as_ref().and_then(|m| m.binding)
                && g == generation
                && response.session_id() == Some(session)
                && (matches!(source, Source::WebSocket)
                    || matches!(source, Source::Poll(s) if s == session))
                && let Some(registry) = b.plugins.upgrade()
            {
                if let Some(slot) = registry.find(sender) {
                    // A subscribed slot retires atomically with FIFO admission.
                    if ready.event.is_none() {
                        slot.retire();
                        ready.plugins = Some(registry);
                    }
                } else if b.entries.values().any(|e| e.scope.kind == Kind::Attach) {
                    registry.withdrawn(sender);
                    ready.plugins = Some(registry);
                }
            }
            // Record expiry before notification enqueue, even without a
            // transaction. Only a GET-level 458 may bypass correlation.
            if let Some(managed) = &b.managed {
                match source {
                    Source::WebSocket if matches!(response.reply(), Reply::Timeout) => {
                        managed.invalidate(generation, response.session_id());
                    }
                    Source::Poll(session)
                        if matches!(response.reply(), Reply::Timeout)
                            || (response.transaction().is_none()
                                && matches!(response.reply(), Reply::Error(e) if e.code == 458)) =>
                    {
                        managed.invalidate(generation, Some(session));
                    }
                    _ => {}
                }
            }
            let id = match source {
                Source::Direct(id) => id,
                _ => match response.transaction() {
                    Some(id) => id,
                    None => return,
                },
            };
            let Some(entry) = b.entries.get(id) else {
                b.stats.ignored += 1;
                return;
            };
            // A GET cannot answer a POST on another session, even if a
            // correlated error omits session_id. Direct replies own one slot.
            if let Source::Poll(session) = source
                && (entry.scope.session != Some(session)
                    || !matches!(response.reply(), Reply::Event { .. } | Reply::Error(_)))
            {
                b.stats.ignored += 1;
                return;
            }
            if entry.deadline <= Instant::now() {
                b.fail(id, Failure::Timeout, ready);
                b.stats.ignored += 1;
                return;
            }
            let direct = matches!(source, Source::Direct(_));
            let action = if entry.stage == Stage::Queued
                || (direct && entry.scope.kind != Kind::Info && response.transaction() != Some(id))
            {
                Action::Ignore
            } else {
                entry.scope.classify(&entry.policy, &response)
            };
            match action {
                Action::Ignore if direct => b.fail(
                    id,
                    Failure::Protocol(protocol::Error::InvalidMessage),
                    ready,
                ),
                Action::Ignore => b.stats.ignored += 1,
                Action::Progress if entry.stage == Stage::Acknowledged => b.stats.ignored += 1,
                Action::Progress => b.entries.get_mut(id).unwrap().stage = Stage::Acknowledged,
                Action::Admit | Action::Complete | Action::Reject => {
                    result.direct = match (&action, response.reply(), entry.scope.session) {
                        (Action::Complete, _, _) => Direct::Completed,
                        (Action::Reject, Reply::Error(e), Some(s)) if e.code == 458 => {
                            Direct::Missing(s)
                        }
                        _ => Direct::Other,
                    };
                    let entry = b.take(id).expect("matched pending entry");
                    if let Some(registry) = b.plugins.upgrade() {
                        match (entry.scope.kind, response.reply()) {
                            (Kind::Attach, Reply::Success { id: Some(id), .. }) => {
                                registry.attached(HandleId::new(id.get()).expect("nonzero ID"));
                                ready.plugins = Some(registry);
                            }
                            (Kind::Detach, Reply::Success { .. })
                            | (_, Reply::Error(protocol::JanusError { code: 459, .. })) => {
                                if let Some(slot) =
                                    entry.scope.handle.and_then(|id| registry.find(id))
                                {
                                    slot.retire();
                                    ready.plugins = Some(registry);
                                }
                            }
                            _ => {}
                        }
                    }
                    // Bind before waking the create waiter. A timeout received
                    // before the reply is covered by the session's FIFO scan.
                    if let Some(managed) = &mut b.managed {
                        match (&result.direct, entry.scope.kind, response.reply()) {
                            (
                                Direct::Completed,
                                Kind::Create,
                                Reply::Success { id: Some(id), .. },
                            ) => {
                                managed.binding =
                                    SessionId::new(id.get()).ok().map(|s| (generation, s));
                            }
                            (Direct::Missing(id), _, _) => {
                                managed.invalidate(generation, Some(*id));
                                ready.plugins = b.plugins.upgrade();
                            }
                            _ => {}
                        }
                    }
                    let reply = Box::new(response);
                    let outcome = match action {
                        Action::Admit => Ok(Outcome::Acknowledged(reply)),
                        Action::Complete => Ok(Outcome::Completed(reply)),
                        _ => Err(Error::Janus(reply)),
                    };
                    ready.resolve(entry, outcome);
                }
            }
        });
        result
    }
}

enum Source<'a> {
    WebSocket,
    Direct(&'a Transaction),
    Poll(SessionId),
}

pub(crate) struct Delivery {
    pub(crate) notify: bool,
    direct: Direct,
}

impl Delivery {
    pub(crate) fn matched_missing(&self, session: SessionId) -> bool {
        matches!(self.direct, Direct::Missing(id) if id == session)
    }
}

pub(crate) enum Direct {
    Completed,
    Missing(SessionId),
    Other,
}

// The transport drops this guard before the Close exchange or retry delay,
// including on cancellation, worker panic and owner abort.
pub(crate) struct Generation<'a>(&'a Table);
impl Drop for Generation<'_> {
    fn drop(&mut self) {
        // The WebSocket generation ends before the owner can necessarily
        // drain notifications. Revoke visibility before waking any waiters.
        self.0.update(|book, ready| {
            if let Some(managed) = &book.managed {
                managed.expiry.0.disconnected.store(true, Ordering::Release);
            }
            book.close(Failure::Disconnected, ready);
        });
    }
}

pub(crate) struct Ticket {
    table: Arc<Table>,
    id: Transaction,
}

impl Ticket {
    // A late direct response cannot activate a poller after cancellation.
    pub(crate) fn direct(&self, generation: u64, response: Response) -> Direct {
        self.table
            .deliver(generation, Source::Direct(&self.id), response)
            .direct
    }

    pub(crate) fn fail(&self, reason: Failure) -> bool {
        self.table.fail(&self.id, reason)
    }

    pub(super) fn new(table: &Arc<Table>, id: &Transaction) -> Self {
        Self {
            table: table.clone(),
            id: id.clone(),
        }
    }

    // The one point at which local cancellation stops proving non-delivery.
    pub(crate) fn claim(&self) -> bool {
        self.table.update(|b, ready| {
            b.expire(Instant::now(), ready);
            let Some(entry) = b.entries.get(&self.id) else {
                return false;
            };
            if entry.deadline <= Instant::now() {
                b.fail(&self.id, Failure::Timeout, ready);
                return false;
            }
            if entry.stage != Stage::Queued {
                return false;
            }
            // Expiry or an uncertain write can fence a still-queued command.
            if b.fenced(entry.scope) {
                let revoked = b.take(&self.id).expect("queued ticket");
                ready.resolve(revoked, Err(Error::Fenced));
                return false;
            }
            b.entries.get_mut(&self.id).unwrap().stage = Stage::Writing;
            b.stats.grants += 1;
            true
        })
    }

    pub(crate) fn finish(&self, result: Result<(), TransportError>) {
        self.table.update(|b, ready| match result {
            Ok(()) => {
                if let Some(entry) = b.entries.get_mut(&self.id)
                    && entry.stage == Stage::Writing
                {
                    entry.stage = Stage::Sent;
                }
            }
            Err(TransportError::Unsent(f) | TransportError::UnknownOutcome(f)) => {
                b.fail(&self.id, f, ready)
            }
        });
    }
}
