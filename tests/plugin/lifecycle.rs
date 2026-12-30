#[path = "failures.rs"]
mod failures;
#[path = "regressions.rs"]
mod regressions;

use futures_util::{FutureExt, SinkExt, StreamExt};
use jrtc_rs::{
    auth::Credentials,
    plugin::{Error, Mode},
    protocol::{Reply, Trickle},
    session::{Config, Session},
    transaction::Kind,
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
const PACKAGE: &str = "example.invalid.fixture";
fn deadline() -> Instant {
    Instant::now() + Duration::from_secs(4)
}
async fn recv(p: &mut Peer, kind: &str) -> Value {
    let frame = timeout(Duration::from_secs(5), p.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let v: Value = serde_json::from_slice(&frame.into_data()).unwrap();
    assert_eq!(v["janus"], kind);
    if kind != "create" {
        assert_eq!(v["session_id"], 101)
    }
    v
}
async fn emit(p: &mut Peer, v: Value) {
    p.send(Message::text(v.to_string())).await.unwrap();
}
async fn success(p: &mut Peer, v: &Value) {
    let mut r = json!({"janus":"success","transaction":v["transaction"],"session_id":101});
    if v["janus"] == "attach" {
        r["data"] = json!({"id":202});
    }
    emit(p, r).await
}
async fn open() -> (Session, Peer) {
    let s = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c = Session::websocket(
        ws::Config::new(&format!("ws://{}/janus", s.local_addr().unwrap())).unwrap(),
        &Credentials::default(),
        Config::default(),
    )
    .unwrap();
    let (a, p) = tokio::join!(c.create(), async {
        let mut p = accept_hdr_async(
            s.accept().await.unwrap().0,
            |_: &Request, mut r: Response| {
                r.headers_mut()
                    .insert("sec-websocket-protocol", SUBPROTOCOL.parse().unwrap());
                Ok(r)
            },
        )
        .await
        .unwrap();
        let v = recv(&mut p, "create").await;
        emit(
            &mut p,
            json!({"janus":"success","transaction":v["transaction"],"data":{"id":101}}),
        )
        .await;
        p
    });
    a.unwrap();
    (c, p)
}
async fn attach<'a>(c: &'a Session, p: &mut Peer) -> jrtc_rs::plugin::Handle<'a> {
    let h = c.plugin(PACKAGE).unwrap();
    let (id, ()) = tokio::join!(h.attach(None, deadline()), async {
        let v = recv(p, "attach").await;
        assert_eq!(v["plugin"], PACKAGE);
        success(p, &v).await;
    });
    assert_eq!(id.unwrap().get(), 202);
    h
}
async fn close(c: &Session, p: &mut Peer) {
    let (r, ()) = tokio::join!(c.close(), async {
        let v = recv(p, "destroy").await;
        success(p, &v).await;
    });
    r.unwrap();
}
#[tokio::test]
async fn duplicate_and_detach_races_are_local() {
    let (c, mut p) = open().await;
    let h = c.plugin(PACKAGE).unwrap();
    let copy = c.plugin(PACKAGE).unwrap();
    let mut first = Box::pin(h.attach(None, deadline()));
    assert!(first.as_mut().now_or_never().is_none());
    let a = recv(&mut p, "attach").await;
    assert!(matches!(
        copy.attach(None, deadline()).await,
        Err(Error::Busy)
    ));
    success(&mut p, &a).await;
    first.await.unwrap();
    assert!(matches!(
        copy.attach(None, deadline()).await,
        Err(Error::Duplicate)
    ));
    let mut detach = Box::pin(copy.detach(deadline()));
    assert!(detach.as_mut().now_or_never().is_none());
    let d = recv(&mut p, "detach").await;
    assert!(matches!(h.hangup(deadline()).await, Err(Error::Busy)));
    success(&mut p, &d).await;
    detach.await.unwrap();
    assert!(matches!(
        h.attach(None, deadline()).await,
        Err(Error::Stale)
    ));
    assert!(matches!(h.hangup(deadline()).await, Err(Error::Stale)));
    close(&c, &mut p).await;
}
#[tokio::test]
async fn cancelled_attach_keeps_repair_and_never_replays() {
    let (c, mut p) = open().await;
    let h = c.plugin(PACKAGE).unwrap();
    let mut f = Box::pin(h.attach(None, deadline()));
    assert!(f.as_mut().now_or_never().is_none());
    let v = recv(&mut p, "attach").await;
    drop(f);
    success(&mut p, &v).await;
    assert!(matches!(
        h.attach(None, deadline()).await,
        Err(Error::Uncertain)
    ));
    assert!(c.close().await.is_err());
    let r = c.observer().finished().await.repair.unwrap();
    assert_eq!(r.kind, Kind::Attach);
    assert_eq!(r.transaction.as_str(), v["transaction"].as_str().unwrap());
    assert!(!matches!(p.next().await, Some(Ok(Message::Text(_)))));
}
#[tokio::test]
async fn detached_and_reused_ids_do_not_restore_a_handle() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p).await;
    let mut sub = h.subscribe().unwrap();
    emit(
        &mut p,
        json!({"janus":"detached","session_id":101,"sender":202}),
    )
    .await;
    assert!(matches!(sub.recv().await.unwrap().reply(), Reply::Detached));
    assert!(!h.is_current());
    let (new, mut peer) = open().await;
    let replacement = attach(&new, &mut peer).await;
    assert_ne!(h.binding().generation, replacement.binding().generation);
    assert!(matches!(
        h.trickle(Trickle::Complete, deadline()).await,
        Err(Error::Stale)
    ));
    assert!(replacement.is_current());
    close(&c, &mut p).await;
    close(&new, &mut peer).await;
    assert!(!replacement.is_current());
}
#[tokio::test]
async fn ack_is_not_terminal_and_event_is_scoped() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p).await;
    let mut stream = h.subscribe().unwrap();
    let mut msg = Box::pin(h.message(Default::default(), None, Mode::Event(None), deadline()));
    assert!(msg.as_mut().now_or_never().is_none());
    let v = recv(&mut p, "message").await;
    emit(
        &mut p,
        json!({"janus":"ack","session_id":101,"transaction":v["transaction"]}),
    )
    .await;
    for sender in [303, 202] {
        let event = json!({
            "janus":"event","transaction":v["transaction"],"session_id":101,"sender":sender,
            "plugindata":{"plugin":PACKAGE,"data":{"ok":true}}
        });
        emit(&mut p, event).await;
        if sender == 303 {
            failures::barrier(&mut p).await;
            assert!(msg.as_mut().now_or_never().is_none());
        }
    }
    assert!(matches!(msg.await.unwrap().reply(), Reply::Event { .. }));
    assert_eq!(stream.recv().await.unwrap().sender().unwrap().get(), 202);
    let (ack, ()) = tokio::join!(h.admit(Default::default(), None, deadline()), async {
        let v = recv(&mut p, "message").await;
        emit(
            &mut p,
            json!({"janus":"ack","session_id":101,"transaction":v["transaction"]}),
        )
        .await;
    });
    assert!(matches!(ack.unwrap().reply(), Reply::Ack));
    close(&c, &mut p).await;
}

#[tokio::test(flavor = "current_thread")]
async fn cancellation_before_writer_leaves_no_ticket_or_wire_request() {
    let (c, mut p) = open().await;
    let h = c.plugin(PACKAGE).unwrap();
    // The transport cannot poll between this first poll and the drop.
    assert!(
        h.attach(Some("cancelled".into()), deadline())
            .now_or_never()
            .is_none()
    );
    let (attached, ()) = tokio::join!(h.attach(Some("live".into()), deadline()), async {
        let v = recv(&mut p, "attach").await;
        assert_eq!(v["opaque_id"], "live");
        success(&mut p, &v).await;
    });
    assert_eq!(attached.unwrap().get(), 202);
    close(&c, &mut p).await;
    assert!(c.observer().finished().await.repair.is_none());
}
