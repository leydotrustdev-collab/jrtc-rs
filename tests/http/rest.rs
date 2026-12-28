use jrtc_rs::{
    protocol::{Operation, Reply, SessionId},
    transaction::{Completion, Outcome},
    transport::http::{Client, Config},
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Instant, timeout},
};

#[path = "cases.rs"]
mod cases;
#[path = "fixtures.rs"]
mod fixtures;
#[path = "security.rs"]
mod security;

const WAIT: Duration = Duration::from_secs(5);

async fn local() -> (TcpListener, Config) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cfg = Config::new(&format!("http://{}/janus/", listener.local_addr().unwrap())).unwrap();
    (listener, cfg)
}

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

fn submit(client: &Client, op: Operation) -> jrtc_rs::transaction::Pending {
    client
        .submit(op, Completion::Automatic, Instant::now() + WAIT)
        .unwrap()
}

fn sid() -> SessionId {
    SessionId::new(101).unwrap()
}

async fn create(listener: &TcpListener, c: &Client) -> TcpStream {
    let p = submit(c, Operation::Create);
    let (mut post, path, body) = accept(listener).await;
    assert_eq!(path, "POST /janus HTTP/1.1");
    assert_eq!(body["transaction"], p.transaction().as_str());
    reply(
        &mut post,
        json!({"janus":"success","transaction":body["transaction"],"data":{"id":101}}),
    )
    .await;
    assert!(matches!(
        timeout(WAIT, p.wait()).await.unwrap(),
        Ok(Outcome::Completed(_))
    ));
    let (poll, url, empty) = accept(listener).await;
    assert!(url.starts_with("GET /janus/101?rid=1&maxev=16"));
    assert_eq!(empty, Value::Null);
    poll
}

#[tokio::test]
async fn info_matches_its_get_and_sync_post_matches_transaction() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let a = submit(&c, Operation::Info);
    let (mut get, url, body) = accept(&server).await;
    assert_eq!(url, "GET /janus/info HTTP/1.1");
    assert_eq!(body, Value::Null);
    let info: Value =
        serde_json::from_str(include_str!("../../docs/baseline/fixtures/v1/info.json")).unwrap();
    reply(&mut get, info["REST"]["deliveries"][0]["payload"].clone()).await;
    assert!(
        matches!(a.wait().await, Ok(Outcome::Completed(r)) if matches!(r.reply(),Reply::ServerInfo(_)))
    );
    let _poll = create(&server, &c).await;
    let b = submit(&c, Operation::Keepalive { session_id: sid() });
    let (mut post, path, body) = accept(&server).await;
    assert_eq!(path, "POST /janus/101 HTTP/1.1");
    assert!(body.get("session_id").is_none());
    reply(
        &mut post,
        json!({"janus":"ack","session_id":101,"transaction":body["transaction"]}),
    )
    .await;
    assert!(matches!(b.wait().await, Ok(Outcome::Acknowledged(_))));
    c.shutdown().await.unwrap();
}
