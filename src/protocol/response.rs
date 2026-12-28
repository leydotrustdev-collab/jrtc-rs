use super::{
    Candidate, Error, HandleId, Jsep, MAX_EVENTS, Object, Result, SessionId, Transaction, Trickle,
    Wire, field, wire,
};
use serde::{Deserialize, de::DeserializeOwned};
use serde_json::Value;
use std::{collections::BTreeMap, num::NonZeroU64};

/// Janus-level error. Its reason may contain arbitrary sensitive text.
#[derive(Deserialize)]
pub struct JanusError {
    /// Server-supplied code.
    pub code: i64,
    /// Untrusted reason. Never include this in diagnostics.
    pub reason: String,
}

impl std::fmt::Display for JanusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Janus error {}", self.code)
    }
}
impl std::error::Error for JanusError {}

/// Opaque data from a generic plugin.
#[derive(Deserialize)]
pub struct PluginData {
    /// Package identifier.
    pub plugin: String,
    /// Raw object, interpreted outside the core.
    pub data: Object,
}

/// Transport or plugin advertised by a node.
#[derive(Deserialize)]
pub struct Component {
    /// Component name.
    pub name: String,
    /// Component author.
    pub author: Option<String>,
    /// Component description.
    pub description: Option<String>,
    /// Numeric component version.
    pub version: Option<u64>,
    /// Human-readable version.
    pub version_string: Option<String>,
}

/// Common server-info fields. Additional fields remain available on the response.
#[derive(Deserialize)]
pub struct ServerInfo {
    /// Server name.
    pub name: String,
    /// Server author.
    pub author: String,
    /// Numeric version.
    pub version: u64,
    /// Human-readable version.
    pub version_string: String,
    /// Data channel support.
    pub data_channels: bool,
    /// IPv6 support, when advertised.
    pub ipv6: Option<bool>,
    /// ICE TCP support.
    #[serde(rename = "ice-tcp")]
    pub ice_tcp: bool,
    /// Transport descriptors.
    pub transports: BTreeMap<String, Component>,
    /// Plugin descriptors.
    pub plugins: BTreeMap<String, Component>,
}

/// Media type for a media event.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Media {
    /// Audio.
    Audio,
    /// Video.
    Video,
    /// Application data.
    Data,
}

/// Typed projection of an incoming message. No implied transaction completion.
pub enum Reply {
    /// Direct success, with an assigned ID or opaque data where applicable.
    Success {
        /// Assigned resource ID. The initiating request determines its type.
        id: Option<NonZeroU64>,
        /// Synchronous plugin result.
        plugin: Option<PluginData>,
    },
    /// Request acknowledged.
    Ack,
    /// Probe reply.
    Pong,
    /// Idle poll reply.
    Keepalive,
    /// Server failure.
    Error(JanusError),
    /// Node metadata.
    ServerInfo(ServerInfo),
    /// An asynchronous or unsolicited plugin event.
    Event {
        /// Opaque plugin data.
        plugin: PluginData,
        /// Optional negotiation data.
        jsep: Option<Jsep>,
    },
    /// Remote ICE candidate or completion.
    Trickle(Trickle),
    /// Peer connection established.
    WebrtcUp,
    /// Media reception changed.
    Media {
        /// Stream type.
        kind: Media,
        /// Reception state.
        receiving: bool,
        /// Stream identifier.
        mid: Option<String>,
    },
    /// Packet loss indication.
    SlowLink {
        /// Direction flag.
        uplink: bool,
        /// Packet count.
        lost: u64,
        /// Stream identifier.
        mid: Option<String>,
    },
    /// Media ended. Reason is untrusted.
    Hangup(Option<String>),
    /// Handle detached.
    Detached,
    /// Session expired.
    Timeout,
    /// Unrecognized discriminator, retained without assigning success semantics.
    Unknown(String),
}

/// Immutable typed projection plus the original JSON fields, including extensions.
pub struct Response {
    session_id: Option<SessionId>,
    sender: Option<HandleId>,
    transaction: Option<Transaction>,
    reply: Reply,
    original: Value,
}

/// An object or ordered event list from one GET.
pub struct PollReply {
    array: bool,
    items: Vec<Response>,
}

redacted!(
    JanusError, PluginData, Component, ServerInfo, Reply, Response, PollReply
);

fn required<'a>(value: &'a Value, name: &str) -> Result<&'a Value> {
    value.get(name).ok_or(Error::InvalidMessage)
}

fn optional<T: DeserializeOwned>(value: &Value, name: &str) -> Result<Option<T>> {
    value.get(name).map(field).transpose()
}

fn object<T: DeserializeOwned>(value: &Value) -> Result<T> {
    if !value.is_object() {
        return Err(Error::InvalidMessage);
    }
    field(value)
}

fn plugin(value: &Value) -> Result<PluginData> {
    let plugin: String = field(required(value, "plugin")?)?;
    if plugin.is_empty() {
        return Err(Error::InvalidMessage);
    }
    // Keep opaque data verbatim, including keys that look like Serde markers.
    let data = required(value, "data")?
        .as_object()
        .ok_or(Error::InvalidMessage)?
        .clone();
    Ok(PluginData { plugin, data })
}

fn ice(value: &Value) -> Result<Trickle> {
    if let Some(completed) = value.get("completed") {
        if completed != true
            || ["candidate", "sdpMid", "sdpMLineIndex"]
                .iter()
                .any(|k| value.get(k).is_some())
        {
            return Err(Error::InvalidMessage);
        }
        return Ok(Trickle::Complete);
    }
    let c: Candidate = object(value)?;
    c.validate(false)?;
    Ok(Trickle::Single(c))
}

impl Response {
    /// Decode one WS frame or direct REST reply. Reject malformed known fields.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        Self::from_value(wire::parse(bytes)?)
    }

    fn from_value(value: Value) -> Result<Self> {
        let session_id = optional(&value, "session_id")?;
        let sender = optional(&value, "sender")?;
        let transaction = optional::<String>(&value, "transaction")?
            .map(Transaction::new)
            .transpose()?;
        let tag = required(&value, "janus")?
            .as_str()
            .ok_or(Error::InvalidMessage)?;
        let get = |name| required(&value, name);
        if matches!(
            tag,
            "event" | "trickle" | "webrtcup" | "media" | "slowlink" | "hangup" | "detached"
        ) && sender.is_none()
        {
            return Err(Error::InvalidMessage);
        }

        let reply = match tag {
            name if name.trim().is_empty() || name.contains('\0') => {
                return Err(Error::InvalidMessage);
            }
            "success" => {
                let id = match value.get("data") {
                    None => None,
                    Some(data) if data.is_object() => optional(data, "id")?,
                    _ => return Err(Error::InvalidMessage),
                };
                let plugin = value.get("plugindata").map(plugin).transpose()?;
                if plugin.is_some() && sender.is_none() {
                    return Err(Error::InvalidMessage);
                }
                Reply::Success { id, plugin }
            }
            "ack" => Reply::Ack,
            "pong" => Reply::Pong,
            "keepalive" => Reply::Keepalive,
            "error" => {
                let error: JanusError = object(get("error")?)?;
                if error.reason.is_empty() {
                    return Err(Error::InvalidMessage);
                }
                Reply::Error(error)
            }
            "server_info" => {
                for name in ["transports", "plugins"] {
                    let entries = get(name)?.as_object().ok_or(Error::InvalidMessage)?;
                    if entries.values().any(|entry| !entry.is_object()) {
                        return Err(Error::InvalidMessage);
                    }
                }
                Reply::ServerInfo(field(&value)?)
            }
            "event" => Reply::Event {
                plugin: plugin(get("plugindata")?)?,
                jsep: value.get("jsep").map(object).transpose()?,
            },
            "trickle" => Reply::Trickle(ice(get("candidate")?)?),
            "webrtcup" => Reply::WebrtcUp,
            "media" => Reply::Media {
                kind: {
                    let kind = get("type")?;
                    if !kind.is_string() {
                        return Err(Error::InvalidMessage);
                    }
                    field(kind)?
                },
                receiving: field(get("receiving")?)?,
                mid: optional(&value, "mid")?,
            },
            "slowlink" => Reply::SlowLink {
                uplink: field(get("uplink")?)?,
                lost: field(get("lost")?)?,
                mid: optional(&value, "mid")?,
            },
            "hangup" => Reply::Hangup(optional(&value, "reason")?),
            "detached" => Reply::Detached,
            "timeout" => Reply::Timeout,
            other => Reply::Unknown(other.to_owned()),
        };
        Ok(Self {
            session_id,
            sender,
            transaction,
            reply,
            original: value,
        })
    }

    /// Re-encode the entire JSON object including unrecognized fields.
    pub fn encode(&self) -> Result<Wire> {
        Wire::encode(&self.original)
    }
    /// Session identifier when supplied.
    pub fn session_id(&self) -> Option<SessionId> {
        self.session_id
    }
    /// Sending handle when supplied.
    pub fn sender(&self) -> Option<HandleId> {
        self.sender
    }
    /// Correlation ID when supplied.
    pub fn transaction(&self) -> Option<&Transaction> {
        self.transaction.as_ref()
    }
    /// Typed reply or notification.
    pub fn reply(&self) -> &Reply {
        &self.reply
    }
    /// Inspect sensitive original fields, including extensions. Never log these.
    pub fn fields(&self) -> &Value {
        &self.original
    }
}

impl PollReply {
    /// Decode an object or a nonempty bounded array without changing its order.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        match wire::parse(bytes)? {
            Value::Array(values) => {
                if values.is_empty() || values.len() > usize::from(MAX_EVENTS) {
                    return Err(Error::Limit);
                }
                Ok(Self {
                    array: true,
                    items: values
                        .into_iter()
                        .map(Response::from_value)
                        .collect::<Result<_>>()?,
                })
            }
            single => Ok(Self {
                array: false,
                items: vec![Response::from_value(single)?],
            }),
        }
    }

    /// Borrow messages in wire order.
    pub fn items(&self) -> &[Response] {
        &self.items
    }

    pub(crate) fn into_items(self) -> Vec<Response> {
        self.items
    }

    /// Preserve the object versus array distinction, including a singleton array.
    pub fn encode(&self) -> Result<Wire> {
        if self.array {
            Wire::encode(&self.items.iter().map(Response::fields).collect::<Vec<_>>())
        } else {
            self.items[0].encode()
        }
    }
}
