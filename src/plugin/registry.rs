//! One session owns a finite set of single-use slots. No callback or waiter
//! wake occurs under the transaction lock.
use super::{Error, Slot};
use crate::protocol::HandleId;
use std::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::Notify;

#[derive(Default)]
struct Slots {
    all: Vec<Arc<Slot>>,
    attaching: Option<Arc<Slot>>,
    withdrawn: Vec<HandleId>,
}

#[derive(Default)]
pub(crate) struct Registry {
    slots: Mutex<Slots>,
    pub(super) gate: tokio::sync::Mutex<()>,
    pub(crate) closing: AtomicBool,
    pub(crate) uncertain: AtomicBool,
    pub(crate) changed: Notify,
}

impl Registry {
    // A blocked consumer may never poll again. Release the session's queues
    // on a terminal fence, then wake waiters without holding any locks.
    pub(crate) fn signal(&self) {
        if self.closing.load(Ordering::Acquire) || self.uncertain.load(Ordering::Acquire) {
            for slot in &self.slots().all {
                if let Some(events) = slot.events.get() {
                    events.close();
                }
            }
        }
        self.changed.notify_waiters();
    }

    fn slots(&self) -> MutexGuard<'_, Slots> {
        self.slots.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn slot(&self, package: &str) -> Result<Arc<Slot>, Error> {
        if package.is_empty() || package.len() > 256 || package.contains('\0') {
            return Err(Error::Invalid);
        }
        let mut slots = self.slots();
        if let Some(slot) = slots.all.iter().find(|s| s.package == package) {
            return Ok(slot.clone());
        }
        if slots.all.len() >= 16 {
            return Err(Error::Limit);
        }
        let slot = Arc::new(Slot {
            package: package.to_owned(),
            ..Slot::default()
        });
        slots.all.push(slot.clone());
        Ok(slot)
    }

    pub(super) fn attaching(&self, slot: &Arc<Slot>) {
        let mut slots = self.slots();
        slots.withdrawn.clear();
        slots.attaching = Some(slot.clone());
    }

    // A poll or WebSocket notification can beat the allocation reply.
    // Remember only distinct senders during this single outstanding attach.
    pub(crate) fn withdrawn(&self, id: HandleId) {
        let mut slots = self.slots();
        if !slots.withdrawn.contains(&id) {
            if slots.withdrawn.len() == 16 {
                self.closing.store(true, Ordering::Release);
            } else {
                slots.withdrawn.push(id);
            }
        }
    }

    // A late completion can win against future cancellation. Commit its ID
    // under the book lock so the same package can still find its allocation.
    pub(crate) fn attached(&self, id: HandleId) {
        let mut slots = self.slots();
        let Some(slot) = slots.attaching.take() else {
            return;
        };
        if slots.withdrawn.contains(&id) {
            slot.retire();
        }
        if slots.all.iter().any(|s| s.id.get() == Some(&id)) || slot.id.set(id).is_err() {
            // Wire events cannot distinguish two uses of the same numeric ID.
            self.closing.store(true, Ordering::Release);
        }
    }
    pub(crate) fn find(&self, id: HandleId) -> Option<Arc<Slot>> {
        self.slots()
            .all
            .iter()
            .find(|s| s.id.get() == Some(&id))
            .cloned()
    }
    pub(crate) fn accepts(&self, id: Option<HandleId>) -> bool {
        !self.closing.load(Ordering::Acquire)
            && !self.uncertain.load(Ordering::Acquire)
            && id.is_none_or(|id| {
                self.find(id)
                    .is_some_and(|s| !s.retired.load(Ordering::Acquire))
            })
    }
}
