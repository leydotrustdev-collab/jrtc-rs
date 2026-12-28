//! One HTTP/1.1 exchange per connection. Drive the connection and its body
//! together so dropping the exchange also drops DNS/TCP/TLS and the driver.

use super::{Config, Error};
use crate::{
    protocol::{self, MAX_BYTES},
    transaction::Ticket,
    transport::{Prepared, Route},
};
use http::{Request, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::{body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use std::fmt::Write;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
};
use tokio_rustls::{TlsConnector, rustls::pki_types::ServerName};

type Body = Full<Bytes>;

fn request(config: &Config, message: Prepared<'_>) -> Result<Request<Body>, Error> {
    let base = config.uri.path().trim_end_matches('/');
    let mut path = match message.route() {
        Route::Root => {
            if base.is_empty() {
                "/".into()
            } else {
                base.to_owned()
            }
        }
        Route::Session(s) => format!("{base}/{}", s.get()),
        Route::Handle(s, h) => format!("{base}/{}/{}", s.get(), h.get()),
        Route::Info => format!("{base}/info"),
        Route::Poll {
            session_id,
            rid,
            maxev,
        } => format!("{base}/{}?rid={rid}&maxev={maxev}", session_id.get()),
        Route::WebSocket => return Err(Error::Configuration),
    };
    // Only Poll::prepare can supply query credentials. Encode UTF-8 bytes,
    // including reserved delimiters, whitespace and literal percent signs.
    message.visit_query_credentials(|name, value| {
        write!(path, "&{name}=").unwrap();
        for b in value.bytes() {
            match b {
                b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                    path.push(char::from(b))
                }
                _ => write!(path, "%{b:02X}").unwrap(),
            }
        }
    });
    if path.len() > 8192 {
        return Err(Error::Limit);
    }
    let mut builder = Request::builder()
        .uri(path)
        .header(header::HOST, config.uri.authority().unwrap().as_str())
        .header(header::CONNECTION, "close")
        .header(header::ACCEPT, "application/json");
    let body = if let Some(bytes) = message.body() {
        builder = builder
            .method("POST")
            .header(header::CONTENT_TYPE, "application/json");
        Bytes::copy_from_slice(bytes)
    } else {
        Bytes::new()
    };
    builder
        .body(Full::new(body))
        .map_err(|_| Error::Configuration)
}

pub(super) async fn exchange(
    config: &Config,
    prepared: Prepared<'_>,
    ticket: Option<&Ticket>,
) -> Result<Vec<u8>, Error> {
    let req = request(config, prepared)?;
    let host = config.uri.host().unwrap().trim_matches(['[', ']']);
    let port = config
        .uri
        .port_u16()
        .unwrap_or(if config.tls.is_some() { 443 } else { 80 });
    let socket = TcpStream::connect((host, port))
        .await
        .map_err(|_| Error::Disconnected)?;
    if let Some(tls) = &config.tls {
        let name = ServerName::try_from(host.to_owned()).map_err(|_| Error::Configuration)?;
        let stream = TlsConnector::from(tls.clone())
            .connect(name, socket)
            .await
            .map_err(|_| Error::Tls)?;
        send(stream, req, ticket).await
    } else {
        send(socket, req, ticket).await
    }
}

async fn send<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    req: Request<Body>,
    ticket: Option<&Ticket>,
) -> Result<Vec<u8>, Error> {
    let (mut tx, driver) = http1::Builder::new()
        .max_buf_size(16 * 1024)
        .max_headers(64)
        .handshake(TokioIo::new(stream))
        .await
        .map_err(|_| Error::Disconnected)?;
    let receive = async {
        // Until this point no HTTP request bytes can have been sent.
        if ticket.is_some_and(|t| !t.claim()) {
            return Err(Error::Closed);
        }
        let response = tx
            .send_request(req)
            .await
            .map_err(|_| Error::Disconnected)?;
        if let Some(t) = ticket {
            t.finish(Ok(()));
        }
        if response.status().is_redirection() {
            return Err(Error::Redirect);
        }
        if response.status() != StatusCode::OK {
            return Err(Error::Status(response.status().as_u16()));
        }
        let headers = response.headers();
        if headers.contains_key(header::CONTENT_ENCODING)
            || (headers.contains_key(header::TRANSFER_ENCODING)
                && headers.contains_key(header::CONTENT_LENGTH))
        {
            return Err(Error::Protocol(protocol::Error::InvalidMessage));
        }
        if let Some(length) = headers.get(header::CONTENT_LENGTH)
            && !matches!(
                length.to_str().ok().and_then(|s| s.parse::<usize>().ok()),
                Some(0..=MAX_BYTES)
            )
        {
            return Err(Error::Limit);
        }
        let mut body = response.into_body();
        let mut bytes = Vec::new();
        while let Some(chunk) = body.frame().await {
            let data = chunk
                .map_err(|_| Error::Disconnected)?
                .into_data()
                .map_err(|_| Error::Protocol(protocol::Error::InvalidMessage))?;
            if data.len() > MAX_BYTES - bytes.len() {
                return Err(Error::Limit);
            }
            bytes.extend_from_slice(&data);
        }
        Ok(bytes)
    };
    // A completed driver may already have buffered the final body or error.
    tokio::pin!(receive);
    tokio::select! {
        result = &mut receive => result,
        _ = driver => receive.await,
    }
}
