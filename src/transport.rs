//! Ordinary WebSocket and HTTP transports.

pub mod http;
pub mod ws;

use crate::{
    auth::Credentials,
    protocol::{HandleId, SessionId, Wire},
};

/// Ordinary WebSocket subprotocol.
pub const SUBPROTOCOL: &str = "janus-protocol";

/// Wire mapping for an ordinary request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// A JSON text frame.
    WebSocket,
    /// HTTP GET or POST.
    Rest,
}

/// Destination relative to the configured Janus endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Route {
    /// Send a frame over the ordinary subprotocol.
    WebSocket,
    /// GET the public info resource.
    Info,
    /// POST to the base path.
    Root,
    /// POST to the session path.
    Session(SessionId),
    /// POST to the handle path.
    Handle(SessionId, HandleId),
    /// GET events on the session path.
    Poll {
        /// Session to read.
        session_id: SessionId,
        /// Caller-assigned cache buster.
        rid: u64,
        /// Maximum number of events requested.
        maxev: u8,
    },
}

/// Encoded, sensitive send material. Never log the body or query.
pub struct Prepared<'a> {
    pub(crate) route: Route,
    pub(crate) body: Option<Wire>,
    pub(crate) query: Credentials<'a>,
}

redacted!(Prepared<'_>);

impl Prepared<'_> {
    /// HTTP target or frame.
    pub fn route(&self) -> Route {
        self.route
    }

    /// Expose sensitive bytes for the sender. GETs have no body.
    pub fn body(&self) -> Option<&[u8]> {
        self.body.as_ref().map(Wire::as_bytes)
    }

    /// Supply secret GET parameters to a percent-encoding query builder.
    /// Only a session poll can populate these parameters.
    pub fn visit_query_credentials(&self, mut append: impl FnMut(&str, &str)) {
        if let Some(token) = self.query.token {
            append("token", token);
        }
        if let Some(secret) = self.query.secret {
            append("apisecret", secret);
        }
    }
}

/// Failure classification without underlying URLs or server text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    /// No capacity for this request.
    Overloaded,
    /// A deadline elapsed.
    Timeout,
    /// Connection lost or closed.
    Disconnected,
    /// Caller or owner cancelled.
    Cancelled,
    /// Invalid wire input.
    Protocol(crate::protocol::Error),
}

/// What can be proven about a failed mutation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportError {
    /// The request provably never reached the writer.
    Unsent(Failure),
    /// It may have executed. Reconcile before attempting another mutation.
    UnknownOutcome(Failure),
}

impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Janus transport failure ({self:?})")
    }
}

impl std::error::Error for TransportError {}
