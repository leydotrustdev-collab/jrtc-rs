//! All transitions are serialized in one short critical section. No network
//! poll, encoding, user matcher or async wait runs with the book locked.

use super::{
    Completion, Error, Limits, Repair, ResultSlot, Snapshot, Stage,
    policy::{Action, Scope},
    unsent,
};
use crate::{
    protocol::{Reply, Response, Transaction},
    transport::{Failure, TransportError, ws},
};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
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
    pub reply: oneshot::Sender<ResultSlot>,
}

#[derive(Default)]
struct Book {
    active: Option<u64>,
    stopped: bool,
    sequence: u64,
    entries: HashMap<Transaction, Entry>,
    repairs: HashMap<Transaction, (u64, Scope)>,
    stats: Snapshot,
}

impl Book {
    fn fenced(&self, scope: Scope) -> bool {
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

    fn fail(&mut self, id: &Transaction, reason: Failure) {
        let Some(e) = self.take(id) else { return };
        let error = if e.stage == Stage::Queued {
            TransportError::Unsent(reason)
        } else {
            if e.scope.mutation() {
                let generation = self.active.expect("entries belong to an open generation");
                self.repairs.insert(id.clone(), (generation, e.scope));
                self.stats.repairs = self.repairs.len();
            }
            TransportError::UnknownOutcome(reason)
        };
        let _ = e.reply.send(Err(error.into()));
    }

    fn close(&mut self, reason: Failure) {
        let ids: Vec<_> = self.entries.keys().cloned().collect();
        for id in ids {
            self.fail(&id, reason);
        }
        self.active = None;
    }

    fn expire(&mut self, now: Instant) -> Option<Instant> {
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
            self.fail(&id, Failure::Timeout);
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
    pub(super) fn new(limits: Limits) -> Result<Arc<Self>, ws::Error> {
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

    pub(crate) fn open(&self, generation: u64) -> Generation<'_> {
        let mut b = self.lock();
        if !b.stopped {
            b.active = Some(generation);
        }
        Generation(self)
    }

    pub(super) fn stop(&self) {
        let mut b = self.lock();
        b.stopped = true;
        b.close(Failure::Cancelled);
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
        let mut b = self.lock();
        b.check_generation(generation)?;
        let now = Instant::now();
        b.expire(now);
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
        drop(b);
        self.changed.notify_one();
        Ok(())
    }

    pub(super) fn cancel(&self, id: &Transaction) {
        self.lock().fail(id, Failure::Cancelled);
    }
    pub(super) fn reject(&self, id: &Transaction) {
        self.lock().take(id);
    }
    pub(super) fn stage(&self, id: &Transaction) -> Option<Stage> {
        self.lock().entries.get(id).map(|e| e.stage)
    }
    pub(super) fn snapshot(&self) -> Snapshot {
        self.lock().stats
    }
    pub(super) fn repairs(&self) -> Vec<Repair> {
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
    pub(super) fn reconciled(&self, id: &Transaction) -> bool {
        let mut b = self.lock();
        let removed = b.repairs.remove(id).is_some();
        b.stats.repairs = b.repairs.len();
        removed
    }

    // One timer in the supervisor, including when nobody polls a Pending.
    pub(crate) async fn deadlines(&self) {
        loop {
            let next = self.lock().expire(Instant::now());
            if let Some(d) = next {
                tokio::select! { _=sleep_until(d)=>{}, _=self.changed.notified()=>{} }
            } else {
                self.changed.notified().await;
            }
        }
    }

    // True means also offer this notification to the existing bounded queue.
    pub(crate) fn route(&self, generation: u64, response: Response) -> bool {
        use super::Outcome;
        let notify = !matches!(
            response.reply(),
            Reply::Ack
                | Reply::Pong
                | Reply::Success { .. }
                | Reply::Error(_)
                | Reply::ServerInfo(_)
        );
        let mut b = self.lock();
        if b.active != Some(generation) {
            return false;
        }
        let Some(id) = response.transaction() else {
            return notify;
        };
        let Some(entry) = b.entries.get(id) else {
            b.stats.ignored += 1;
            return notify;
        };
        if entry.deadline <= Instant::now() {
            b.fail(id, Failure::Timeout);
            b.stats.ignored += 1;
            return notify;
        }
        let action = if entry.stage == Stage::Queued {
            Action::Ignore
        } else {
            entry.scope.classify(&entry.policy, &response)
        };
        match action {
            Action::Ignore => b.stats.ignored += 1,
            Action::Progress if entry.stage == Stage::Acknowledged => b.stats.ignored += 1,
            Action::Progress => b.entries.get_mut(id).unwrap().stage = Stage::Acknowledged,
            Action::Admit | Action::Complete | Action::Reject => {
                let entry = b.take(id).expect("matched pending entry");
                let reply = Box::new(response);
                let outcome = match action {
                    Action::Admit => Ok(Outcome::Acknowledged(reply)),
                    Action::Complete => Ok(Outcome::Completed(reply)),
                    _ => Err(Error::Janus(reply)),
                };
                let _ = entry.reply.send(outcome);
            }
        }
        notify
    }
}

// The transport drops this guard before the Close exchange or retry delay,
// including on cancellation, worker panic and owner abort.
pub(crate) struct Generation<'a>(&'a Table);
impl Drop for Generation<'_> {
    fn drop(&mut self) {
        self.0.lock().close(Failure::Disconnected);
    }
}

pub(crate) struct Ticket {
    table: Arc<Table>,
    id: Transaction,
}

impl Ticket {
    pub(super) fn new(table: &Arc<Table>, id: &Transaction) -> Self {
        Self {
            table: table.clone(),
            id: id.clone(),
        }
    }

    // The one point at which local cancellation stops proving non-delivery.
    pub(crate) fn claim(&self) -> bool {
        let mut b = self.table.lock();
        b.expire(Instant::now());
        let Some(entry) = b.entries.get(&self.id) else {
            return false;
        };
        if entry.deadline <= Instant::now() {
            b.fail(&self.id, Failure::Timeout);
            return false;
        }
        if entry.stage != Stage::Queued {
            return false;
        }
        // A different write can become uncertain while this one is queued.
        if b.fenced(entry.scope) {
            let revoked = b.take(&self.id).expect("queued ticket");
            let _ = revoked.reply.send(Err(Error::Fenced));
            return false;
        }
        b.entries.get_mut(&self.id).unwrap().stage = Stage::Writing;
        b.stats.grants += 1;
        true
    }

    pub(crate) fn finish(&self, result: Result<(), TransportError>) {
        let mut b = self.table.lock();
        match result {
            Ok(()) => {
                if let Some(entry) = b.entries.get_mut(&self.id)
                    && entry.stage == Stage::Writing
                {
                    entry.stage = Stage::Sent;
                }
            }
            Err(TransportError::Unsent(f) | TransportError::UnknownOutcome(f)) => {
                b.fail(&self.id, f)
            }
        }
    }
}
