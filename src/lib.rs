//! Native Rust library for the ordinary Janus API.
//!
//! Build an ordinary [protocol::Request] and encode it for a [transport::Transport].
//! Linking the crate starts no tasks and requires no external services.
//!
//! ```
//! use jrtc_rs::{auth::Credentials, protocol::{Operation, Request, Transaction}, transport::Transport};
//! let request = Request { operation: Operation::Create, transaction: Transaction::new("t1")? };
//! let frame = request.encode(Transport::WebSocket, &Credentials::default())?;
//! assert!(frame.body().is_some());
//! # Ok::<(), jrtc_rs::protocol::Error>(())
//! ```

#![forbid(unsafe_code)]
#![deny(missing_docs)]

// Opaque fields may contain credentials, server text, SDP or other private data.
macro_rules! redacted {
    ($($ty:ty),+ $(,)?) => {$(
        impl std::fmt::Debug for $ty {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(concat!(stringify!($ty), " [redacted]"))
            }
        }
    )+};
}

pub mod auth;
pub mod events;
pub mod plugin;
pub mod protocol;
pub mod session;
pub mod transaction;
pub mod transport;
