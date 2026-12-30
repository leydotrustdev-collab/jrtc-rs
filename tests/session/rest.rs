//! HTTP lifecycle cases.

use super::*;
#[path = "../plugin/http.rs"]
mod plugin;
#[path = "../events/rest.rs"]
mod routing;
use jrtc_rs::transport::http;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn read(io: &mut (impl tokio::io::AsyncRead + Unpin)) -> (String, Value) {
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        assert!(header.len() < 16384);
        header.push(io.read_u8().await.unwrap());
    }
    let head = String::from_utf8(header).unwrap();
    let len = head
        .lines()
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.eq_ignore_ascii_case("content-length"))
        .map_or(0, |(_, v)| v.trim().parse::<usize>().unwrap());
    let mut bytes = vec![0; len];
    io.read_exact(&mut bytes).await.unwrap();
    let body = if len == 0 {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap()
    };
    (head.lines().next().unwrap().to_owned(), body)
}

async fn accept(listener: &TcpListener) -> (TcpStream, String, Value) {
    timeout(WAIT, async {
        let mut io = listener.accept().await.unwrap().0;
        let (line, body) = read(&mut io).await;
        (io, line, body)
    })
    .await
    .unwrap()
}

async fn reply(io: &mut (impl tokio::io::AsyncWrite + Unpin), body: Value) {
    let body = body.to_string();
    let msg = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    io.write_all(msg.as_bytes()).await.unwrap();
    io.flush().await.unwrap();
}

async fn start(config: Config) -> (TcpListener, Session, Binding, TcpStream) {
    let server = listener().await;
    let mut transport =
        http::Config::new(&format!("http://{}/janus/", server.local_addr().unwrap())).unwrap();
    transport.commands = 1;
    let owner = Session::http(transport, &Credentials::default(), config).unwrap();
    let (a, b, poll) = tokio::join!(owner.create(), owner.create(), async {
        let (mut post, path, body) = accept(&server).await;
        assert_eq!(path, "POST /janus HTTP/1.1");
        assert_eq!(body["janus"], "create");
        reply(&mut post, created(&body["transaction"])).await;
        let (poll, url, empty) = accept(&server).await;
        assert!(url.starts_with("GET /janus/101?rid=1&maxev=16"));
        assert_eq!(empty, Value::Null);
        poll
    });
    let binding = a.unwrap();
    assert_eq!(binding, b.unwrap());
    assert_eq!(binding.transport, Transport::Rest);
    assert!(owner.observer().is_current(binding));
    (server, owner, binding, poll)
}

async fn command(server: &TcpListener, kind: &str) -> (TcpStream, Value) {
    let (io, path, request) = accept(server).await;
    assert_eq!(path, "POST /janus/101 HTTP/1.1");
    assert_eq!(request["janus"], kind);
    assert!(request.get("session_id").is_none());
    (io, request["transaction"].clone())
}

async fn stopped(mut io: TcpStream) {
    let result = timeout(WAIT, io.read(&mut [0; 1])).await.unwrap();
    assert!(matches!(result, Ok(0) | Err(_)));
}

#[tokio::test]
async fn one_poll_survives_shared_heartbeat_and_stops_on_destroy() {
    let (server, c, id, poll) = start(Config::default()).await;
    let (first, second, ()) = tokio::join!(c.keepalive(), c.keepalive(), async {
        let (mut post, t) = command(&server, "keepalive").await;
        reply(&mut post, keepalive(&t)).await;
    });
    first.unwrap();
    second.unwrap();
    assert_eq!(c.observer().snapshot().keepalives, 1);
    let (first, second, ()) = tokio::join!(c.close(), c.close(), async {
        let (mut post, t) = command(&server, "destroy").await;
        assert!(!c.observer().is_current(id));
        reply(&mut post, destroyed(&t)).await;
    });
    first.unwrap();
    second.unwrap();
    stopped(poll).await;
    assert_eq!(c.observer().snapshot().phase, Phase::Closed);
    println!(
        "HTTP one command slot, paired create, keepalive and close callers each shared one POST, GET stopped"
    );
}

#[tokio::test]
async fn timeout_on_poll_fences_session_without_destroy() {
    let (server, c, id, mut poll) = start(Config::default()).await;
    reply(&mut poll, json!([{"janus":"timeout","session_id":101}])).await;
    let view = c.observer();
    let terminal = timeout(WAIT, view.finished()).await.unwrap();
    assert_eq!(terminal.phase, Phase::Lost(Error::Expired));
    assert!(!view.is_current(id));
    assert_eq!(c.close().await, Err(Error::Expired));
    assert!(terminal.repair.is_none());
    assert!(server.accept().now_or_never().is_none());
}

#[tokio::test]
async fn lost_destroy_response_retains_http_repair() {
    let (server, c, id, poll) = start(Config::default()).await;
    let (result, t) = tokio::join!(c.close(), async {
        let (post, t) = command(&server, "destroy").await;
        drop(post);
        t
    });
    assert!(matches!(
        result,
        Err(Error::Request(
            Kind::Destroy,
            TransportError::UnknownOutcome(_)
        ))
    ));
    let view = c.observer();
    let record = view.finished().await.repair.unwrap();
    assert_eq!(record.kind, Kind::Destroy);
    assert_eq!(record.session, Some(id.session_id));
    assert_eq!(record.transaction.as_str(), t.as_str().unwrap());
    assert!(!view.is_current(id));
    assert_eq!(c.close().await, result);
    stopped(poll).await;
    assert!(server.accept().now_or_never().is_none());
    println!(
        "HTTP lost destroy response, retained one matching repair, poll stopped and no replay"
    );
}

#[tokio::test]
async fn close_preempts_heartbeat_with_one_http_slot() {
    let (server, c, id, poll) = start(Config::default()).await;
    let mut beat = Box::pin(c.keepalive());
    assert!(beat.as_mut().now_or_never().is_none());
    let (post, _) = command(&server, "keepalive").await;
    let ((), ()) = tokio::join!(async { c.close().await.unwrap() }, async {
        let (mut cleanup, t) = command(&server, "destroy").await;
        assert!(!c.observer().is_current(id));
        reply(&mut cleanup, destroyed(&t)).await;
    });
    assert_eq!(beat.await, Err(Error::Closed));
    stopped(post).await;
    stopped(poll).await;
}

#[tokio::test]
async fn missed_ack_revokes_http_scope_and_cancels_poll() {
    let (server, c, id, poll) = start(Config {
        keepalive_timeout: Duration::from_secs(1),
        ..Config::default()
    })
    .await;
    let mut beat = Box::pin(c.keepalive());
    assert!(beat.as_mut().now_or_never().is_none());
    let (post, _) = command(&server, "keepalive").await;
    pause();
    advance(Duration::from_secs(2)).await;
    let result = beat.await;
    resume();
    assert_eq!(
        result,
        Err(Error::Request(
            Kind::Keepalive,
            TransportError::UnknownOutcome(Failure::Timeout)
        ))
    );
    assert!(!c.observer().is_current(id));
    assert!(c.observer().finished().await.repair.is_none());
    stopped(post).await;
    stopped(poll).await;
}
