use super::{Config, Error};
use crate::transport::SUBPROTOCOL;
use base64::{Engine, engine::general_purpose::STANDARD};
use ring::{
    digest,
    rand::{SecureRandom, SystemRandom},
};
use std::sync::Arc;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
};
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, crypto, pki_types::ServerName},
};
use tokio_websockets::{ClientBuilder, WebSocketStream};

pub(super) trait Socket: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Socket for T {}
pub(super) type Stream = WebSocketStream<BufReader<Box<dyn Socket>>>;

pub(super) async fn open(config: &Config) -> Result<Stream, Error> {
    let host = config
        .uri
        .host()
        .ok_or(Error::Configuration)?
        .trim_matches(['[', ']']);
    let secure = config.uri.scheme_str() == Some("wss");
    let port = config
        .uri
        .port_u16()
        .unwrap_or(if secure { 443 } else { 80 });
    let tcp = TcpStream::connect((host, port))
        .await
        .map_err(|_| Error::Disconnected)?;
    tcp.set_nodelay(true).map_err(|_| Error::Disconnected)?;
    let io: Box<dyn Socket> = if secure {
        #[expect(
            deprecated,
            reason = "pinned ring provider supports conventional TLS only"
        )]
        let provider = crypto::ring::default_provider();
        let tls = ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .map_err(|_| Error::Configuration)?
            .with_root_certificates(config.roots.clone())
            .with_no_client_auth();
        let name = ServerName::try_from(host.to_owned()).map_err(|_| Error::Configuration)?;
        Box::new(
            TlsConnector::from(Arc::new(tls))
                .connect(name, tcp)
                .await
                .map_err(|_| Error::Tls)?,
        )
    } else {
        Box::new(tcp)
    };

    // Limit the upgrade independently from WebSocket frames, reject repeated
    // selections before header-map normalization, and retain any coalesced frame.
    let mut io = BufReader::new(io);
    let mut nonce = [0u8; 16];
    SystemRandom::new()
        .fill(&mut nonce)
        .map_err(|_| Error::Handshake)?;
    let key = STANDARD.encode(nonce);
    let authority = config.uri.authority().ok_or(Error::Configuration)?;
    let path = config.uri.path();
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {authority}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Protocol: {SUBPROTOCOL}\r\n\r\n"
    );
    io.write_all(request.as_bytes())
        .await
        .map_err(|_| Error::Disconnected)?;
    io.flush().await.map_err(|_| Error::Disconnected)?;
    let mut limited = (&mut io).take(16 * 1024);
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        if limited
            .read_until(b'\n', &mut bytes)
            .await
            .map_err(|_| Error::Disconnected)?
            == 0
        {
            return Err(if limited.limit() == 0 {
                Error::Handshake
            } else {
                Error::Disconnected
            });
        }
    }
    verify(&bytes, &key)?;
    let limits =
        tokio_websockets::Limits::default().max_payload_len(Some(config.max_message_bytes));
    Ok(ClientBuilder::new().limits(limits).take_over(io))
}

fn verify(bytes: &[u8], key: &str) -> Result<(), Error> {
    let mut fields = [httparse::EMPTY_HEADER; 64];
    let mut reply = httparse::Response::new(&mut fields);
    if reply.parse(bytes).map_err(|_| Error::Handshake)? != httparse::Status::Complete(bytes.len())
        || reply.version != Some(1)
        || reply.code != Some(101)
        || reply
            .headers
            .iter()
            .any(|h| h.name.eq_ignore_ascii_case("Sec-WebSocket-Extensions"))
    {
        return Err(Error::Handshake);
    }
    let unique = |name: &str| {
        let mut matches = reply
            .headers
            .iter()
            .filter(|h| h.name.eq_ignore_ascii_case(name));
        let value = matches.next().ok_or(Error::Handshake)?.value;
        if matches.next().is_some() {
            return Err(Error::Handshake);
        }
        Ok(value)
    };
    // RFC 6455 section 4.2.2 specifies SHA-1 for the upgrade challenge.
    // Authentication and peer identity are provided by TLS.
    let challenge = format!("{key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    let accept = STANDARD.encode(digest::digest(
        &digest::SHA1_FOR_LEGACY_USE_ONLY,
        challenge.as_bytes(),
    ));
    if !unique("Upgrade")?.eq_ignore_ascii_case(b"websocket")
        || !unique("Connection")?
            .split(|b| *b == b',')
            .any(|t| t.trim_ascii().eq_ignore_ascii_case(b"upgrade"))
        || unique("Sec-WebSocket-Protocol")? != SUBPROTOCOL.as_bytes()
        || unique("Sec-WebSocket-Accept")? != accept.as_bytes()
    {
        return Err(Error::Handshake);
    }
    Ok(())
}
