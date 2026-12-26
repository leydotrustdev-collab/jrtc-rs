use super::{
    Candidate, Error, HandleId, Jsep, MAX_CANDIDATES, MAX_DEPTH, MAX_EVENTS, Object, Result,
    SdpType, SessionId, Transaction, Wire, field, wire,
};
use crate::{
    auth::Credentials,
    transport::{Prepared, Route, Transport},
};
use serde::{Serialize, Serializer, de::DeserializeOwned, ser::SerializeMap};
use serde_json::Value;

/// Either one candidate, a nonempty ordered batch or a distinct completion.
pub enum Trickle {
    /// One candidate.
    Single(Candidate),
    /// Ordered list without completion markers.
    Batch(Vec<Candidate>),
    /// End of candidates.
    Complete,
}

/// The ordinary request set. Routing fields are mandatory at their respective scopes.
pub enum Operation {
    /// Read server info.
    Info,
    /// Probe a node.
    Ping,
    /// Create a session.
    Create,
    /// Refresh a session.
    Keepalive {
        /// Target session.
        session_id: SessionId,
    },
    /// Claim a session.
    Claim {
        /// Target session.
        session_id: SessionId,
    },
    /// Destroy a session.
    Destroy {
        /// Target session.
        session_id: SessionId,
    },
    /// Attach a generic plugin.
    Attach {
        /// Target session.
        session_id: SessionId,
        /// Package identifier.
        plugin: String,
        /// Optional caller identifier.
        opaque_id: Option<String>,
    },
    /// Detach a handle.
    Detach {
        /// Owning session.
        session_id: SessionId,
        /// Target handle.
        handle_id: HandleId,
    },
    /// Hang up media.
    Hangup {
        /// Owning session.
        session_id: SessionId,
        /// Target handle.
        handle_id: HandleId,
    },
    /// Send an opaque object and optional session description.
    Message {
        /// Owning session.
        session_id: SessionId,
        /// Target handle.
        handle_id: HandleId,
        /// Plugin-specific data.
        body: Object,
        /// Negotiation data.
        jsep: Option<Jsep>,
    },
    /// Send trickle ICE.
    Trickle {
        /// Owning session.
        session_id: SessionId,
        /// Target handle.
        handle_id: HandleId,
        /// Candidate payload.
        ice: Trickle,
    },
}

/// An ordinary request without credentials.
pub struct Request {
    /// Caller-supplied transaction.
    pub transaction: Transaction,
    /// Operation and scope.
    pub operation: Operation,
}
redacted!(Trickle, Operation, Request);

fn take<T: DeserializeOwned>(map: &mut Object, name: &str) -> Result<T> {
    serde_json::from_value(map.remove(name).ok_or(Error::InvalidMessage)?)
        .map_err(|_| Error::InvalidMessage)
}

fn strict<T: DeserializeOwned>(value: &Value, allowed: &[&str]) -> Result<T> {
    let obj = value.as_object().ok_or(Error::InvalidMessage)?;
    if obj
        .iter()
        .any(|(k, v)| !allowed.contains(&k.as_str()) || v.is_null())
    {
        return Err(Error::InvalidMessage);
    }
    field(value)
}

fn candidate(value: &Value) -> Result<Candidate> {
    strict(value, &["candidate", "sdpMid", "sdpMLineIndex"])
}

fn trickle(map: &mut Object) -> Result<Trickle> {
    match (map.remove("candidate"), map.remove("candidates")) {
        (Some(Value::Object(obj)), None)
            if obj.len() == 1 && obj.get("completed") == Some(&Value::Bool(true)) =>
        {
            Ok(Trickle::Complete)
        }
        (Some(value), None) => Ok(Trickle::Single(candidate(&value)?)),
        (None, Some(Value::Array(values))) if values.len() <= MAX_CANDIDATES => Ok(Trickle::Batch(
            values.iter().map(candidate).collect::<Result<_>>()?,
        )),
        _ => Err(Error::InvalidMessage),
    }
}

impl Request {
    /// Parse a credential-free WebSocket request. Extra fields and explicit null
    /// optionals outside the opaque body are rejected.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let Value::Object(mut map) = wire::parse(bytes)? else {
            return Err(Error::InvalidMessage);
        };
        let transaction = Transaction::new(take::<String>(&mut map, "transaction")?)?;
        let operation = match take::<String>(&mut map, "janus")?.as_str() {
            "info" => Operation::Info,
            "ping" => Operation::Ping,
            "create" => Operation::Create,
            "keepalive" => Operation::Keepalive {
                session_id: take(&mut map, "session_id")?,
            },
            "claim" => Operation::Claim {
                session_id: take(&mut map, "session_id")?,
            },
            "destroy" => Operation::Destroy {
                session_id: take(&mut map, "session_id")?,
            },
            "attach" => Operation::Attach {
                session_id: take(&mut map, "session_id")?,
                plugin: take(&mut map, "plugin")?,
                opaque_id: map.remove("opaque_id").as_ref().map(field).transpose()?,
            },
            "detach" => Operation::Detach {
                session_id: take(&mut map, "session_id")?,
                handle_id: take(&mut map, "handle_id")?,
            },
            "hangup" => Operation::Hangup {
                session_id: take(&mut map, "session_id")?,
                handle_id: take(&mut map, "handle_id")?,
            },
            "message" => Operation::Message {
                session_id: take(&mut map, "session_id")?,
                handle_id: take(&mut map, "handle_id")?,
                // Move the checked JSON without deserializing opaque numbers or keys again.
                body: match map.remove("body") {
                    Some(Value::Object(body)) => body,
                    _ => return Err(Error::InvalidMessage),
                },
                jsep: map
                    .remove("jsep")
                    .map(|v| strict(&v, &["type", "sdp", "trickle", "restart"]))
                    .transpose()?,
            },
            "trickle" => Operation::Trickle {
                session_id: take(&mut map, "session_id")?,
                handle_id: take(&mut map, "handle_id")?,
                ice: trickle(&mut map)?,
            },
            _ => return Err(Error::InvalidMessage),
        };
        if !map.is_empty() {
            return Err(Error::InvalidMessage);
        }
        operation.validate()?;
        Ok(Self {
            transaction,
            operation,
        })
    }

    /// Validate and encode for dispatch. Public probes omit credentials.
    /// REST info is a bodyless GET with a server-assigned transaction.
    pub fn encode(
        &self,
        transport: Transport,
        credentials: &Credentials<'_>,
    ) -> Result<Prepared<'static>> {
        self.operation.validate()?;
        let (tag, scope) = self.operation.target();
        let route = match transport {
            Transport::WebSocket => Route::WebSocket,
            Transport::Rest => scope,
        };
        let body = if route == Route::Info {
            None
        } else {
            let auth = if matches!(self.operation, Operation::Info | Operation::Ping) {
                Credentials::default()
            } else {
                *credentials
            };
            Some(Wire::encode(&Envelope {
                request: self,
                tag,
                scope,
                transport,
                auth,
            })?)
        };
        Ok(Prepared {
            route,
            body,
            query: Credentials::default(),
        })
    }
}

impl Operation {
    fn validate(&self) -> Result<()> {
        match self {
            Self::Attach {
                plugin, opaque_id, ..
            } => {
                if plugin.trim().is_empty()
                    || plugin.contains('\0')
                    || opaque_id.as_ref().is_some_and(|id| id.contains('\0'))
                {
                    return Err(Error::InvalidMessage);
                }
            }
            Self::Message { body, jsep, .. } => {
                if let Some(jsep) = jsep
                    && (!matches!(jsep.kind, SdpType::Offer | SdpType::Answer)
                        || jsep.sdp.is_empty()
                        || jsep.sdp.contains('\0'))
                {
                    return Err(Error::InvalidMessage);
                }
                wire::check_fields(body, MAX_DEPTH - 2)?;
            }
            Self::Trickle { ice, .. } => match ice {
                Trickle::Complete => {}
                Trickle::Single(c) => c.validate(true)?,
                Trickle::Batch(items) => {
                    if items.is_empty() {
                        return Err(Error::InvalidMessage);
                    }
                    if items.len() > MAX_CANDIDATES {
                        return Err(Error::Limit);
                    }
                    for c in items {
                        c.validate(true)?;
                    }
                }
            },
            _ => {}
        }
        Ok(())
    }

    fn target(&self) -> (&'static str, Route) {
        match *self {
            Self::Info => ("info", Route::Info),
            Self::Ping => ("ping", Route::Root),
            Self::Create => ("create", Route::Root),
            Self::Keepalive { session_id } => ("keepalive", Route::Session(session_id)),
            Self::Claim { session_id } => ("claim", Route::Session(session_id)),
            Self::Destroy { session_id } => ("destroy", Route::Session(session_id)),
            Self::Attach { session_id, .. } => ("attach", Route::Session(session_id)),
            Self::Detach {
                session_id,
                handle_id,
            } => ("detach", Route::Handle(session_id, handle_id)),
            Self::Hangup {
                session_id,
                handle_id,
            } => ("hangup", Route::Handle(session_id, handle_id)),
            Self::Message {
                session_id,
                handle_id,
                ..
            } => ("message", Route::Handle(session_id, handle_id)),
            Self::Trickle {
                session_id,
                handle_id,
                ..
            } => ("trickle", Route::Handle(session_id, handle_id)),
        }
    }
}

// Serialize directly into the capped writer, without cloning opaque bodies or secrets.
struct Envelope<'a> {
    request: &'a Request,
    tag: &'static str,
    scope: Route,
    transport: Transport,
    auth: Credentials<'a>,
}

impl Serialize for Envelope<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("janus", self.tag)?;
        map.serialize_entry("transaction", self.request.transaction.as_str())?;
        if self.transport == Transport::WebSocket {
            if let Route::Session(s) | Route::Handle(s, _) = self.scope {
                map.serialize_entry("session_id", &s)?;
            }
            if let Route::Handle(_, h) = self.scope {
                map.serialize_entry("handle_id", &h)?;
            }
        }
        if let Some(token) = self.auth.token {
            map.serialize_entry("token", token)?;
        }
        if let Some(secret) = self.auth.secret {
            map.serialize_entry("apisecret", secret)?;
        }
        match &self.request.operation {
            Operation::Attach {
                plugin, opaque_id, ..
            } => {
                map.serialize_entry("plugin", plugin)?;
                if let Some(id) = opaque_id {
                    map.serialize_entry("opaque_id", id)?;
                }
            }
            Operation::Message { body, jsep, .. } => {
                map.serialize_entry("body", body)?;
                if let Some(jsep) = jsep {
                    map.serialize_entry("jsep", jsep)?;
                }
            }
            Operation::Trickle { ice, .. } => match ice {
                Trickle::Single(value) => map.serialize_entry("candidate", value)?,
                Trickle::Batch(values) => map.serialize_entry("candidates", values)?,
                Trickle::Complete => {
                    map.serialize_entry("candidate", &serde_json::json!({"completed":true}))?
                }
            },
            _ => {}
        }
        map.end()
    }
}

/// Parameters for one REST poll. Scheduling belongs to the caller.
pub struct Poll(Route);

impl Poll {
    /// Validate the poll event count.
    pub fn new(session_id: SessionId, rid: u64, maxev: u8) -> Result<Self> {
        if !(1..=MAX_EVENTS).contains(&maxev) {
            return Err(Error::Limit);
        }
        Ok(Self(Route::Poll {
            session_id,
            rid,
            maxev,
        }))
    }

    /// Prepare a GET with separately held query credentials.
    pub fn prepare<'a>(&self, auth: &Credentials<'a>) -> Prepared<'a> {
        Prepared {
            route: self.0,
            body: None,
            query: *auth,
        }
    }
}
