use super::{Binding, Class, Envelope, HandleId, Limits, MAX_BYTES, Response, Snapshot};
use crate::{plugin::Error, protocol::Reply};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::Notify;

/// Staging never touches the FIFO. Preserve a failed encoding so even an
/// unrepresentable critical notification has an explicit disposition.
pub(crate) struct Prepared {
    sender: HandleId,
    class: Class,
    detached: bool,
    bytes: Option<Arc<[u8]>>,
}

fn classify(response: &Response) -> Class {
    // A transaction, negotiation data or an unknown extension changes the
    // meaning of a sample. Be conservative even for a recognized discriminator.
    if matches!(response.reply(), Reply::SlowLink { .. })
        && response.fields().as_object().is_some_and(|fields| {
            fields.iter().all(|(k, v)| match k.as_str() {
                "janus" | "session_id" | "sender" | "uplink" | "lost" | "mid" => true,
                "media" => v.is_string(),
                _ => false,
            })
        })
    {
        Class::Diagnostic
    } else {
        Class::Critical
    }
}

struct Queue {
    items: VecDeque<Envelope>,
    stats: Snapshot,
    closed: bool,
    remote_end: bool,
}

impl Queue {
    fn discard(&mut self) {
        let stats = &mut self.stats;
        stats.discarded = stats.discarded.saturating_add(self.items.len() as u64);
        self.items.clear();
        stats.queued_items = 0;
        stats.queued_bytes = 0;
    }
}

/// Only the transaction owner produces. The consumer never holds this lock
/// while decoding, checking the session, running user code or sleeping.
pub(crate) struct Sink {
    binding: Binding,
    limits: Limits,
    queue: Mutex<Queue>,
    pub(crate) changed: Notify,
}

impl Sink {
    pub(crate) fn new(binding: Binding, limits: Limits) -> Result<Self, Error> {
        if !(1..=64).contains(&limits.items) || !(1..=MAX_BYTES).contains(&limits.bytes) {
            return Err(Error::Invalid);
        }
        Ok(Self {
            binding,
            limits,
            queue: Mutex::new(Queue {
                items: VecDeque::with_capacity(limits.items),
                stats: Snapshot::default(),
                closed: false,
                remote_end: false,
            }),
            changed: Notify::new(),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub(crate) fn snapshot(&self) -> Snapshot {
        self.lock().stats
    }

    pub(crate) fn close(&self) {
        let mut queue = self.lock();
        queue.closed = true;
        queue.discard();
    }

    pub(crate) fn prepare(&self, response: &Response) -> Option<Prepared> {
        if self.lock().closed || response.session_id() != Some(self.binding.session_id) {
            return None;
        }
        Some(Prepared {
            sender: response.sender()?,
            class: classify(response),
            detached: matches!(response.reply(), Reply::Detached),
            bytes: response.encode().ok().map(|w| Arc::from(w.as_bytes())),
        })
    }

    // Called only after the transaction decision. Return whether to wake the
    // consumer once the transaction lock has also been released.
    pub(crate) fn push(&self, event: Prepared, retired: &AtomicBool) -> bool {
        let mut q = self.lock();
        if event.detached {
            retired.store(true, Ordering::Release);
            q.remote_end = true;
        }
        if q.closed {
            return false;
        }
        let stats = q.stats;
        let sequence = stats
            .admitted
            .checked_add(stats.dropped_diagnostics)
            .and_then(|n| n.checked_add(1));
        let fits = event.bytes.filter(|b| {
            stats.queued_items < self.limits.items
                && b.len() <= self.limits.bytes - stats.queued_bytes
        });
        let (Some(bytes), Some(sequence)) = (fits, sequence) else {
            if event.class == Class::Diagnostic && sequence.is_some() {
                q.stats.dropped_diagnostics = stats.dropped_diagnostics.saturating_add(1);
                return false;
            }
            q.stats.critical_overflows = 1;
            q.closed = true;
            q.discard();
            retired.store(true, Ordering::Release);
            return true;
        };
        let size = bytes.len();
        q.items.push_back(Envelope {
            binding: self.binding,
            sender: event.sender,
            sequence,
            class: event.class,
            bytes,
        });
        let s = &mut q.stats;
        s.admitted += 1;
        s.queued_items += 1;
        s.queued_bytes += size;
        s.peak_items = s.peak_items.max(s.queued_items);
        s.peak_bytes = s.peak_bytes.max(s.queued_bytes);
        true
    }

    pub(crate) fn pop(&self, retired: &AtomicBool) -> Result<Option<Envelope>, Error> {
        let mut q = self.lock();
        if q.stats.critical_overflows != 0 {
            return Err(Error::Lagged);
        }
        // A remote detach is itself the final FIFO element. A local release
        // or a missing handle instead revokes any unread data immediately.
        if retired.load(Ordering::Acquire) && (!q.remote_end || q.items.is_empty()) {
            q.discard();
            return Err(Error::Stale);
        }
        let Some(item) = q.items.pop_front() else {
            return Ok(None);
        };
        q.stats.queued_items -= 1;
        q.stats.queued_bytes -= item.encoded_len();
        q.stats.delivered += 1;
        Ok(Some(item))
    }
}
