//! Ordered notifications for a managed plugin handle.
//!
//! Use [Handle::subscribe_with](crate::plugin::Handle::subscribe_with) to choose
//! both limits. Each slot has one consumer. A pending receive may be cancelled.
//! Only a plain, uncorrelated slow-link sample is disposable. Losing anything
//! else ends this allocation with [crate::plugin::Error::Lagged]. Close the
//! session and reconcile before using a fresh owner. There is no replay.

mod sink;
pub(crate) use sink::{Prepared, Sink};

use crate::{
    protocol::{self, HandleId, MAX_BYTES, Response},
    session::Binding,
};
use std::sync::Arc;

/// Hard bounds on retained events, independently enforced per handle.
/// The default retains the original one-frame subscription.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// Maximum number of entries, from 1 to 64.
    pub items: usize,
    /// Maximum sum of encoded JSON lengths, from 1 to one MiB.
    pub bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            items: 1,
            bytes: MAX_BYTES,
        }
    }
}

/// Delivery policy for a validated notification.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Class {
    /// Negotiation, lifecycle, plugin data and all unrecognized extensions.
    Critical,
    /// A plain slow-link measurement. May be dropped on exhaustion.
    Diagnostic,
}

/// Immutable, shareable event. Clones share exactly one encoded payload.
/// The queue releases its charge on removal. Bound any copies kept by callers.
#[derive(Clone)]
pub struct Envelope {
    binding: Binding,
    sender: HandleId,
    sequence: u64,
    class: Class,
    bytes: Arc<[u8]>,
}
redacted!(Envelope);

impl Envelope {
    /// Session ownership at delivery. Recheck ownership before issuing commands.
    pub fn binding(&self) -> Binding {
        self.binding
    }

    /// Sender within this allocation.
    pub fn sender(&self) -> HandleId {
        self.sender
    }

    /// One-based order in this subscription. Counted diagnostic drops leave gaps.
    pub fn sequence(&self) -> u64 {
        self.sequence
    }

    /// Loss policy for the event.
    pub fn class(&self) -> Class {
        self.class
    }

    /// Exact queue charge for the encoded payload.
    pub fn encoded_len(&self) -> usize {
        self.bytes.len()
    }

    /// Parse the validated frame on the caller's task. Keep its contents private.
    pub fn response(&self) -> Result<Response, protocol::Error> {
        Response::decode(&self.bytes)
    }
}

/// Payload-free gauges and cumulative, saturating counts for one subscription.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Snapshot {
    /// Current number of waiting events.
    pub queued_items: usize,
    /// Current encoded payload bytes.
    pub queued_bytes: usize,
    /// Highest simultaneous count.
    pub peak_items: usize,
    /// Highest simultaneous encoded payload bytes.
    pub peak_bytes: usize,
    /// Successfully queued notifications.
    pub admitted: u64,
    /// Notifications removed by the consumer.
    pub delivered: u64,
    /// Incoming diagnostic samples dropped at capacity or on encoding loss.
    pub dropped_diagnostics: u64,
    /// Critical gaps. The first gap permanently retires the handle.
    pub critical_overflows: u64,
    /// Queued events invalidated by a gap or abandoned on closure.
    pub discarded: u64,
}
