//! Match only the terminal shape and resource scope specified by the request.

use super::Error;
use crate::protocol::{HandleId, Operation, Reply, Response, SessionId};

/// The caller decides what constitutes a reply to an opaque message.
/// Non-message operations always use the frozen automatic policy.
pub enum Completion {
    /// Use the request-specific ordinary Janus rule.
    Automatic,
    /// Stop at the message ACK. This confirms admission only.
    Admission,
    /// Require a synchronous success from this package.
    Synchronous(String),
    /// Require an event from this package, optionally with one exact string field.
    Event {
        /// Expected package identifier, at most 256 bytes.
        plugin: String,
        /// Optional top-level key and value in plugin data, at most 256 bytes each.
        field: Option<(String, String)>,
    },
}
redacted!(Completion);

/// Operation family retained for owner reconciliation. Contains no request data.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// Server information.
    Info,
    /// Node probe.
    Ping,
    /// Session creation.
    Create,
    /// Session ownership change.
    Claim,
    /// Session heartbeat.
    Keepalive,
    /// Session destruction.
    Destroy,
    /// Handle creation.
    Attach,
    /// Handle removal.
    Detach,
    /// Media hangup.
    Hangup,
    /// Generic message.
    Message,
    /// ICE delivery.
    Trickle,
}

#[derive(Clone, Copy)]
pub(super) struct Scope {
    pub kind: Kind,
    pub session: Option<SessionId>,
    pub handle: Option<HandleId>,
}

impl Scope {
    pub fn of(operation: &Operation) -> Self {
        use Operation::*;
        let (kind, session, handle) = match *operation {
            Info => (Kind::Info, None, None),
            Ping => (Kind::Ping, None, None),
            Create => (Kind::Create, None, None),
            Claim { session_id } => (Kind::Claim, Some(session_id), None),
            Keepalive { session_id } => (Kind::Keepalive, Some(session_id), None),
            Destroy { session_id } => (Kind::Destroy, Some(session_id), None),
            Attach { session_id, .. } => (Kind::Attach, Some(session_id), None),
            Detach {
                session_id,
                handle_id,
            } => (Kind::Detach, Some(session_id), Some(handle_id)),
            Hangup {
                session_id,
                handle_id,
            } => (Kind::Hangup, Some(session_id), Some(handle_id)),
            Message {
                session_id,
                handle_id,
                ..
            } => (Kind::Message, Some(session_id), Some(handle_id)),
            Trickle {
                session_id,
                handle_id,
                ..
            } => (Kind::Trickle, Some(session_id), Some(handle_id)),
        };
        Self {
            kind,
            session,
            handle,
        }
    }

    pub fn mutation(self) -> bool {
        !matches!(self.kind, Kind::Info | Kind::Ping | Kind::Keepalive)
    }

    pub fn conflicts(self, other: Self) -> bool {
        self.session == other.session
            && (self.handle.is_none() || other.handle.is_none() || self.handle == other.handle)
    }

    pub fn check(self, policy: &mut Completion) -> Result<usize, Error> {
        fn bounded(s: &mut String) -> Result<usize, Error> {
            if s.is_empty() || s.len() > 256 || s.contains('\0') {
                return Err(Error::InvalidPolicy);
            }
            s.shrink_to_fit();
            Ok(s.len())
        }
        match (self.kind, policy) {
            (Kind::Message, Completion::Automatic) => Err(Error::InvalidPolicy),
            (_, Completion::Automatic) | (Kind::Message, Completion::Admission) => Ok(0),
            (Kind::Message, Completion::Synchronous(pkg)) => bounded(pkg),
            (Kind::Message, Completion::Event { plugin, field }) => {
                let mut n = bounded(plugin)?;
                if let Some((k, v)) = field {
                    n += bounded(k)? + bounded(v)?;
                }
                Ok(n)
            }
            _ => Err(Error::InvalidPolicy),
        }
    }

    pub fn classify(self, policy: &Completion, r: &Response) -> Action {
        use Action::*;
        use Kind::*;
        // Janus can reject an envelope before resolving the target session.
        if r.sender().is_some() && r.sender() != self.handle {
            return Ignore;
        }
        if matches!(r.reply(), Reply::Error(_)) && r.session_id().is_none() {
            return Reject;
        }
        if r.session_id() != self.session {
            return Ignore;
        }
        match (self.kind, r.reply()) {
            (_, Reply::Error(_)) => Reject,
            (Info, Reply::ServerInfo(_)) | (Ping, Reply::Pong) => Complete,
            (Keepalive | Trickle, Reply::Ack) => Admit,
            (
                Create | Attach,
                Reply::Success {
                    id: Some(_),
                    plugin: None,
                },
            ) => Complete,
            (
                Claim | Destroy | Detach | Hangup,
                Reply::Success {
                    id: None,
                    plugin: None,
                },
            ) => Complete,
            (Message, Reply::Ack) if matches!(policy, Completion::Admission) => Admit,
            (Message, Reply::Ack) => Progress,
            (
                Message,
                Reply::Success {
                    id: None,
                    plugin: Some(data),
                },
            ) if r.sender() == self.handle
                && matches!(policy, Completion::Synchronous(pkg) if data.plugin == *pkg) =>
            {
                Complete
            }
            (Message, Reply::Event { plugin: data, .. }) if r.sender() == self.handle => {
                if let Completion::Event { plugin, field } = policy
                    && data.plugin == *plugin
                    && field.as_ref().is_none_or(|(k, v)| {
                        data.data.get(k).and_then(|x| x.as_str()) == Some(v.as_str())
                    })
                {
                    Complete
                } else {
                    Ignore
                }
            }
            _ => Ignore,
        }
    }
}

pub(super) enum Action {
    Ignore,
    Progress,
    Admit,
    Complete,
    Reject,
}
