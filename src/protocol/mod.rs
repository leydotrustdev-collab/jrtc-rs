//! Ordinary Janus messages. All wire entry points enforce size and depth limits.

mod request;
mod response;
mod wire;

pub use request::{Operation, Poll, Request, Trickle};
pub use response::{
    Component, JanusError, Media, PluginData, PollReply, Reply, Response, ServerInfo,
};
pub use wire::Wire;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::num::NonZeroU64;

/// Maximum bytes per frame or aggregate HTTP body.
pub const MAX_BYTES: usize = 1024 * 1024;
/// Maximum number of nested JSON containers, including the envelope.
pub const MAX_DEPTH: usize = 64;
/// Maximum candidates in one ordered batch.
pub const MAX_CANDIDATES: usize = 256;
/// Maximum events in a poll response.
pub const MAX_EVENTS: u8 = 16;

/// Safe local errors. No source error, payload or user-supplied text escapes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// Invalid JSON, duplicate field or malformed message.
    InvalidMessage,
    /// Core identifiers must be positive integers.
    InvalidId,
    /// Transaction missing, empty or too long.
    InvalidTransaction,
    /// A supplied credential was invalid.
    InvalidCredentials,
    /// A byte, depth or collection limit was exceeded.
    Limit,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Janus protocol error ({self:?})")
    }
}
impl std::error::Error for Error {}

type Result<T> = std::result::Result<T, Error>;
/// A generic object, opaque to the core protocol.
pub type Object = Map<String, Value>;

macro_rules! identifier {
    ($name:ident, $doc:literal) => {
        #[doc = $doc]
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(NonZeroU64);

        impl $name {
            /// Reject zero.
            pub fn new(id: u64) -> Result<Self> {
                NonZeroU64::new(id).map(Self).ok_or(Error::InvalidId)
            }
            /// Exact numeric value for the ordinary API.
            pub fn get(self) -> u64 {
                self.0.get()
            }
        }
    };
}

identifier!(SessionId, "A nonzero session identifier.");
identifier!(HandleId, "A nonzero handle identifier.");

/// Opaque correlation string, 1 to 256 Unicode scalar values.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Transaction(String);

impl Transaction {
    /// Preserve the supplied string without normalization.
    pub fn new(value: impl Into<String>) -> Result<Self> {
        let value = value.into();
        if value.is_empty()
            || value.len() > 1024
            || value.chars().count() > 256
            || value.contains('\0')
        {
            return Err(Error::InvalidTransaction);
        }
        Ok(Self(value))
    }
    /// Borrow the sensitive correlation value.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Session description type. Only offers and answers can be sent.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SdpType {
    /// Offer.
    Offer,
    /// Answer.
    Answer,
    /// Provisional answer, inbound only.
    Pranswer,
    /// Rollback, inbound only.
    Rollback,
}

/// Session description and optional negotiation flags.
#[derive(Serialize, Deserialize)]
pub struct Jsep {
    /// Wire type.
    #[serde(rename = "type", deserialize_with = "sdp_type")]
    pub kind: SdpType,
    /// Sensitive, opaque session description.
    pub sdp: String,
    /// Explicit trickle setting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trickle: Option<bool>,
    /// Explicit restart setting.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub restart: Option<bool>,
}

// Unit variants also accept an externally tagged object by default. Janus
// requires a string even when the object would identify the same variant.
fn sdp_type<'de, D: serde::Deserializer<'de>>(d: D) -> std::result::Result<SdpType, D::Error> {
    let name = String::deserialize(d)?;
    SdpType::deserialize(serde::de::value::StringDeserializer::new(name))
}

/// One ICE candidate. On send, supply at least one media identifier.
#[derive(Serialize, Deserialize)]
pub struct Candidate {
    /// Opaque candidate line.
    pub candidate: String,
    /// Media stream identification.
    #[serde(rename = "sdpMid", skip_serializing_if = "Option::is_none")]
    pub sdp_mid: Option<String>,
    /// Zero-based media line index.
    #[serde(rename = "sdpMLineIndex", skip_serializing_if = "Option::is_none")]
    pub sdp_mline_index: Option<u64>,
}

impl Candidate {
    fn validate(&self, outbound: bool) -> Result<()> {
        if self.candidate.is_empty()
            || self.candidate.contains('\0')
            || self
                .sdp_mid
                .as_deref()
                .is_some_and(|mid| mid.is_empty() || mid.contains('\0'))
            || (outbound && self.sdp_mid.is_none() && self.sdp_mline_index.is_none())
        {
            return Err(Error::InvalidMessage);
        }
        Ok(())
    }
}

redacted!(Transaction, Jsep, Candidate);

fn field<T: serde::de::DeserializeOwned>(value: &Value) -> Result<T> {
    T::deserialize(value).map_err(|_| Error::InvalidMessage)
}
