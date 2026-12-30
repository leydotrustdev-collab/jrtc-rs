//! Managed WebSocket routing through the public API. All identifiers are synthetic.
#[path = "events/routing.rs"]
mod routing;
#[path = "events/storm.rs"]
mod storm;
use futures_util::{FutureExt, SinkExt, StreamExt};
use jrtc_rs::{
    auth::Credentials,
    plugin::{Error, Handle, Mode},
    protocol::Reply,
    session::{Config, Session},
    transport::{SUBPROTOCOL, ws},
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Instant, timeout},
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

type Peer = WebSocketStream<TcpStream>;
const PACKAGE: &str = "test.invalid.events";
const WAIT: Duration = Duration::from_secs(5);

fn deadline() -> Instant {
    Instant::now() + WAIT
}

async fn command(peer: &mut Peer, name: &str) -> Value {
    let frame = timeout(WAIT, peer.next()).await.unwrap().unwrap().unwrap();
    let request: Value = serde_json::from_slice(&frame.into_data()).unwrap();
    assert_eq!(request["janus"], name);
    request
}

async fn emit(peer: &mut Peer, value: Value) {
    peer.send(Message::text(value.to_string())).await.unwrap();
}

async fn barrier(peer: &mut Peer) {
    peer.send(Message::Ping(vec![7, 1].into())).await.unwrap();
    assert!(matches!(timeout(WAIT, peer.next()).await.unwrap(),
        Some(Ok(Message::Pong(v))) if v.as_ref() == [7, 1]));
}

async fn open() -> (Session, Peer) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let net = ws::Config::new(&format!("ws://{}/janus", server.local_addr().unwrap())).unwrap();
    let c = Session::websocket(net, &Credentials::default(), Config::default()).unwrap();
    let (created, peer) = tokio::join!(c.create(), async {
        let mut p = accept_hdr_async(
            server.accept().await.unwrap().0,
            |_: &Request, mut r: Response| {
                r.headers_mut()
                    .insert("sec-websocket-protocol", SUBPROTOCOL.parse().unwrap());
                Ok(r)
            },
        )
        .await
        .unwrap();
        let v = command(&mut p, "create").await;
        emit(
            &mut p,
            json!({"janus":"success","transaction":v["transaction"],"data":{"id":101}}),
        )
        .await;
        p
    });
    created.unwrap();
    (c, peer)
}

async fn attach<'a>(c: &'a Session, p: &mut Peer, package: &str, id: u64) -> Handle<'a> {
    let h = c.plugin(package).unwrap();
    let (r, ()) = tokio::join!(h.attach(None, deadline()), async {
        let v = command(p, "attach").await;
        assert_eq!(v["plugin"], package);
        emit(p,json!({"janus":"success","transaction":v["transaction"],"session_id":101,"data":{"id":id}})).await;
    });
    assert_eq!(r.unwrap().get(), id);
    h
}

async fn close(c: &Session, p: &mut Peer) {
    let (r, ()) = tokio::join!(c.close(), async {
        let v = command(p, "destroy").await;
        emit(
            p,
            json!({"janus":"success","session_id":101,"transaction":v["transaction"]}),
        )
        .await;
    });
    r.unwrap();
    assert!(c.observer().finished().await.repair.is_none());
}

fn diagnostic(lost: u64) -> Value {
    json!({"janus":"slowlink","session_id":101,"sender":202,"media":"audio","uplink":false,"lost":lost})
}

#[tokio::test]
async fn blocked_diagnostic_reader_does_not_lose_the_handle() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p, PACKAGE, 202).await;
    let mut q = h.subscribe().unwrap();
    for n in 1..=3 {
        emit(&mut p, diagnostic(n)).await;
    }
    barrier(&mut p).await;
    assert!(h.is_current(), "replaceable diagnostics retired the handle");
    assert!(matches!(
        q.recv().await.unwrap().reply(),
        Reply::SlowLink { lost: 1, .. }
    ));
    close(&c, &mut p).await;
}
