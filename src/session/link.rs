//! The owner is the only caller of its transport. No raw writer or authority
//! to issue work on another connection escapes this module.

use super::{Binding, Error};
use crate::{
    auth::Credentials,
    protocol::{Operation, Reply, Response},
    transaction::{self, Completion, Kind, Limits, Pending, Repair},
    transport::{Transport, http, ws},
};
use tokio::time::Instant;

pub(super) enum Link {
    Ws {
        client: transaction::Client,
        token: Option<String>,
        secret: Option<String>,
    },
    Http(http::Client),
}

impl Link {
    pub fn plugin_port(&self) -> crate::plugin::Port {
        match self {
            Self::Ws {
                client,
                token,
                secret,
            } => {
                let sender = client.sender();
                let (token, secret) = (token.clone(), secret.clone());
                crate::plugin::Port::new(
                    client.table.clone(),
                    Box::new(move |generation, op, policy, deadline| {
                        sender.submit(
                            generation,
                            op,
                            &Credentials {
                                token: token.as_deref(),
                                secret: secret.as_deref(),
                            },
                            policy,
                            deadline,
                        )
                    }),
                )
            }
            Self::Http(client) => client.plugin_port(),
        }
    }
    pub fn websocket(config: ws::Config, auth: &Credentials<'_>) -> Result<Self, Error> {
        if config.reconnects != 0
            || auth.token.map_or(0, str::len) + auth.secret.map_or(0, str::len) > 1024
        {
            return Err(Error::Configuration);
        }
        Ok(Self::Ws {
            client: transaction::Client::start(config, Limits::default())
                .map_err(Error::WebSocket)?,
            token: auth.token.map(str::to_owned),
            secret: auth.secret.map(str::to_owned),
        })
    }

    pub fn http(config: http::Config, auth: &Credentials<'_>) -> Result<Self, Error> {
        let client = http::Client::start(config).map_err(Error::Http)?;
        client.set_credentials(auth).map_err(Error::Http)?;
        Ok(Self::Http(client))
    }

    pub async fn open(&mut self) -> Result<(Transport, u64), Error> {
        match self {
            Self::Ws { client, .. } => client
                .wait_open()
                .await
                .map(|g| (Transport::WebSocket, g))
                .map_err(Error::WebSocket),
            // A dedicated REST client has exactly one transport generation.
            Self::Http(_) => Ok((Transport::Rest, http::GENERATION)),
        }
    }

    pub fn submit(
        &self,
        connection: u64,
        op: Operation,
        deadline: Instant,
    ) -> Result<Pending, transaction::Error> {
        match self {
            Self::Ws {
                client,
                token,
                secret,
            } => client.sender().submit(
                connection,
                op,
                &Credentials {
                    token: token.as_deref(),
                    secret: secret.as_deref(),
                },
                Completion::Automatic,
                deadline,
            ),
            Self::Http(client) => client.submit(op, Completion::Automatic, deadline),
        }
    }

    pub fn session_expiry(&self) -> transaction::Expiry {
        match self {
            Self::Ws { client, .. } => client.session_expiry(),
            Self::Http(client) => client.session_expiry(),
        }
    }

    // Replies and notifications have separate delivery paths. Before committing
    // a lifecycle decision, inspect the entire FIFO prefix already admitted.
    // We are the sole consumer. The count is bounded and later arrivals cannot
    // extend this check, even if recv yields for cooperative scheduling.
    pub async fn check_queued(&mut self, binding: Binding) -> Result<(), Error> {
        let queued = match self {
            Self::Ws { client, .. } => client.queued_notifications(),
            Self::Http(client) => client.queued_notifications(),
        };
        for _ in 0..queued {
            self.check_next(binding).await?;
        }
        // The reader may have received a matching expiry during the scan.
        // Consult the one-way signal without extending the bounded batch.
        let signal = self.session_expiry();
        if signal.expired() {
            return Err(Error::Expired);
        }
        if let Self::Ws { client, .. } = self
            && signal.disconnected()
        {
            return Err(Self::ws_loss(client));
        }
        Ok(())
    }

    fn ws_loss(client: &transaction::Client) -> Error {
        Error::WebSocket(match client.state().phase {
            ws::Phase::Stopped(Some(e)) => e,
            _ => ws::Error::Disconnected,
        })
    }

    async fn check_next(&mut self, binding: Binding) -> Result<(), Error> {
        let response = match self {
            Self::Ws { client, .. } => {
                let Some(frame) = client.recv().await else {
                    return Err(Self::ws_loss(client));
                };
                if frame.generation != binding.connection {
                    return Err(Error::WebSocket(ws::Error::Disconnected));
                }
                Response::decode(frame.as_bytes())
                    .map_err(|e| Error::WebSocket(ws::Error::Protocol(e)))?
            }
            Self::Http(client) => client.recv().await.map_err(Error::Http)?,
        };
        if response
            .session_id()
            .is_none_or(|id| id == binding.session_id)
            && (matches!(response.reply(), Reply::Timeout)
                || matches!(response.reply(), Reply::Error(e) if e.code == 458))
        {
            return Err(Error::Expired);
        }
        Ok(())
    }

    pub async fn loss(&mut self, binding: Binding) -> Error {
        loop {
            if let Err(loss) = self.check_next(binding).await {
                return loss;
            }
            // Keep the independent close signal and timers pollable under load.
            tokio::task::yield_now().await;
        }
    }

    pub fn repair(&self) -> Option<Repair> {
        // Create and destroy are serialized. A lost create forbids destroy.
        match self {
            Self::Ws { client, .. } => client.sender().unresolved(),
            Self::Http(client) => client.unresolved(),
        }
        .pop()
    }

    pub async fn shutdown(&mut self) -> Result<(), Error> {
        match self {
            Self::Ws { client, .. } => client.shutdown().await.map_err(Error::WebSocket),
            Self::Http(client) => client.shutdown().await.map_err(Error::Http),
        }
    }
}

pub(super) fn failure(kind: Kind, e: transaction::Error) -> Error {
    match e {
        transaction::Error::Fenced => Error::Expired,
        transaction::Error::Transport(reason) => Error::Request(kind, reason),
        transaction::Error::Janus(r) => match r.reply() {
            Reply::Error(detail) => Error::Rejected(kind, detail.code),
            _ => Error::Worker,
        },
        _ => Error::Worker,
    }
}
