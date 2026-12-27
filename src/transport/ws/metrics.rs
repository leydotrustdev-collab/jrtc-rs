use super::Limits;
use std::sync::{Arc, Mutex};

/// Admitted wire payload, including a write in progress.
#[derive(Clone, Copy, Debug, Default)]
pub struct Usage {
    /// Current entries.
    pub items: usize,
    /// Current encoded bytes.
    pub bytes: usize,
    /// Maximum simultaneous entries since start.
    pub peak_items: usize,
    /// Maximum simultaneous encoded bytes since start.
    pub peak_bytes: usize,
}

/// Connection-local gauges and counters. No endpoint, IDs or payloads.
#[derive(Clone, Copy, Debug, Default)]
pub struct Snapshot {
    /// Live supervisor tasks.
    pub tasks: usize,
    /// High-water mark for supervisor tasks.
    pub peak_tasks: usize,
    /// Live scoped reader and writer futures.
    pub workers: usize,
    /// High-water mark for scoped workers.
    pub peak_workers: usize,
    /// Frames waiting for the consumer.
    pub inbound: Usage,
    /// Pending and in-flight writes.
    pub outbound: Usage,
    /// Count or byte budget refusals.
    pub overloads: u64,
    /// Reconnect delays scheduled.
    pub retries: u64,
}

/// A read-only handle that can outlive the connection to verify termination.
#[derive(Clone, Default)]
pub struct Monitor(Arc<Mutex<Snapshot>>);

impl Monitor {
    /// Read a consistent snapshot, without awaiting the network.
    pub fn snapshot(&self) -> Snapshot {
        self.update(|s| *s)
    }

    fn update<T>(&self, f: impl FnOnce(&mut Snapshot) -> T) -> T {
        f(&mut self.0.lock().unwrap_or_else(|e| e.into_inner()))
    }

    pub(super) fn retry(&self) {
        self.update(|s| s.retries += 1);
    }

    pub(super) fn task(&self) -> Activity {
        self.update(|s| {
            s.tasks += 1;
            s.peak_tasks = s.peak_tasks.max(s.tasks);
        });
        Activity(self.clone(), ActivityKind::Supervisor)
    }

    pub(super) fn workers(&self) -> Activity {
        self.update(|s| {
            s.workers += 2;
            s.peak_workers = s.peak_workers.max(s.workers);
        });
        Activity(self.clone(), ActivityKind::Pair)
    }

    pub(super) fn reserve(&self, side: Side, size: usize, limit: Limits) -> Option<Permit> {
        self.update(|s| {
            let usage = side.usage(s);
            if usage.items >= limit.items || size > limit.bytes - usage.bytes {
                s.overloads = s.overloads.saturating_add(1);
                return None;
            }
            usage.items += 1;
            usage.bytes += size;
            usage.peak_items = usage.peak_items.max(usage.items);
            usage.peak_bytes = usage.peak_bytes.max(usage.bytes);
            Some(Permit {
                monitor: self.clone(),
                side,
                size,
            })
        })
    }
}

enum ActivityKind {
    Supervisor,
    Pair,
}
pub(super) struct Activity(Monitor, ActivityKind);

impl Drop for Activity {
    fn drop(&mut self) {
        self.0.update(|s| match self.1 {
            ActivityKind::Supervisor => s.tasks -= 1,
            ActivityKind::Pair => s.workers -= 2,
        });
    }
}

#[derive(Clone, Copy)]
pub(super) enum Side {
    Inbound,
    Outbound,
}

impl Side {
    fn usage(self, s: &mut Snapshot) -> &mut Usage {
        match self {
            Self::Inbound => &mut s.inbound,
            Self::Outbound => &mut s.outbound,
        }
    }
}

// A cancelled or failed enqueue, send or read releases both budgets.
pub(super) struct Permit {
    monitor: Monitor,
    side: Side,
    size: usize,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.monitor.update(|s| {
            let usage = self.side.usage(s);
            usage.items -= 1;
            usage.bytes -= self.size;
        });
    }
}
