use futures_util::{FutureExt, SinkExt, StreamExt};
use jrtc_rs::{
    auth::Credentials,
    protocol::HandleId,
    session::{Binding, Config, Error, Phase, Session},
    transaction::Kind,
    transport::{Failure, SUBPROTOCOL, Transport, TransportError, ws},
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    time::{Instant, advance, pause, resume, timeout},
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

#[path = "expiry.rs"]
mod expiry;
#[path = "rest.rs"]
mod rest;

type Peer = WebSocketStream<TcpStream>;
const WAIT: Duration = Duration::from_secs(6);

async fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

fn socket(server: &TcpListener) -> ws::Config {
    ws::Config::new(&format!("ws://{}/janus", server.local_addr().unwrap())).unwrap()
}

fn new_session(server: &TcpListener, config: Config) -> Arc<Session> {
    Arc::new(Session::websocket(socket(server), &Credentials::default(), config).unwrap())
}

async fn peer(server: &TcpListener) -> Peer {
    timeout(WAIT, async {
        let socket = server.accept().await.unwrap().0;
        accept_hdr_async(socket, |req: &Request, mut response: Response| {
            assert_eq!(req.headers()["sec-websocket-protocol"], SUBPROTOCOL);
            response
                .headers_mut()
                .insert("sec-websocket-protocol", SUBPROTOCOL.parse().unwrap());
            Ok(response)
        })
        .await
        .unwrap()
    })
    .await
    .unwrap()
}

async fn request(p: &mut Peer, kind: &str) -> Value {
    let msg = timeout(WAIT, p.next()).await.unwrap().unwrap().unwrap();
    let v: Value = serde_json::from_slice(&msg.into_data()).unwrap();
    assert_eq!(v["janus"], kind);
    if kind != "create" {
        assert_eq!(v["session_id"], 101);
    }
    v["transaction"].clone()
}

async fn send(p: &mut Peer, v: Value) {
    p.send(Message::text(v.to_string())).await.unwrap();
}

fn created(t: &Value) -> Value {
    json!({"janus":"success","transaction":t,"data":{"id":101}})
}

fn destroyed(t: &Value) -> Value {
    json!({"janus":"success","session_id":101,"transaction":t})
}

fn keepalive(t: &Value) -> Value {
    json!({"janus":"ack","session_id":101,"transaction":t})
}

async fn open(server: &TcpListener, owner: &Session) -> (Peer, Binding) {
    let (binding, p) = tokio::join!(owner.create(), async {
        let mut p = peer(server).await;
        let t = request(&mut p, "create").await;
        send(&mut p, created(&t)).await;
        p
    });
    let binding = binding.unwrap();
    assert_eq!(binding.session_id.get(), 101);
    assert_eq!(binding.transport, Transport::WebSocket);
    assert!(owner.observer().is_current(binding));
    (p, binding)
}

async fn end(p: &mut Peer) {
    let read = timeout(WAIT, p.next()).await.expect("client did not stop");
    assert!(
        matches!(read, None | Some(Err(_)) | Some(Ok(Message::Close(_)))),
        "unexpected extra request"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_creators_and_closers_share_one_exchange() {
    let server = listener().await;
    let c = new_session(&server, Config::default());
    let mut starts = Vec::new();
    for _ in 0..32 {
        let s = c.clone();
        starts.push(tokio::spawn(async move { s.create().await }));
    }
    let mut p = peer(&server).await;
    let t = request(&mut p, "create").await;
    send(&mut p, created(&t)).await;
    let id = c.create().await.unwrap();
    for task in starts {
        assert_eq!(task.await.unwrap().unwrap(), id);
    }
    let mut closes = Vec::new();
    for _ in 0..32 {
        let s = c.clone();
        closes.push(tokio::spawn(async move { s.close().await }));
    }
    let d = request(&mut p, "destroy").await;
    assert_ne!(d, t);
    assert!(!c.observer().is_current(id));
    send(&mut p, destroyed(&d)).await;
    for task in closes {
        task.await.unwrap().unwrap();
    }
    end(&mut p).await;
    c.close().await.unwrap();
    assert_eq!(c.create().await.unwrap_err(), Error::Closed);
    assert_eq!(c.observer().snapshot().phase, Phase::Closed);
    println!("32 create callers, 32 close callers, one create and one destroy, terminal Closed");
}

#[tokio::test]
async fn close_during_create_survives_cancelled_callers() {
    let server = listener().await;
    let c = new_session(&server, Config::default());
    let starter = tokio::spawn({
        let s = c.clone();
        async move { s.create().await }
    });
    let mut p = peer(&server).await;
    let t = request(&mut p, "create").await;
    starter.abort();
    let _ = starter.await;
    let mut first = Box::pin(c.close());
    assert!(first.as_mut().now_or_never().is_none());
    drop(first);
    send(&mut p, created(&t)).await;
    let d = request(&mut p, "destroy").await;
    assert!(c.observer().current().is_none());
    send(&mut p, destroyed(&d)).await;
    c.close().await.unwrap();
    end(&mut p).await;
    assert_eq!(c.create().await.unwrap_err(), Error::Closed);
    println!("close won during create, cancelled waiters, late allocation destroyed exactly once");
}

#[tokio::test]
async fn jittered_keepalive_deadline_fences_the_binding() {
    let server = listener().await;
    let config = Config {
        keepalive_interval: Duration::from_secs(4),
        keepalive_timeout: Duration::from_secs(1),
        ..Config::default()
    };
    let c = new_session(&server, config);
    let (mut p, id) = open(&server, &c).await;
    let view = c.observer();
    let started = Instant::now();
    let due = view.snapshot().next_keepalive.unwrap();
    let delay = due.duration_since(started);
    assert!(delay >= Duration::from_millis(3300) && delay <= Duration::from_millis(4400));
    pause();
    advance(delay + Duration::from_millis(2)).await;
    resume();
    let t = request(&mut p, "keepalive").await;
    send(&mut p, keepalive(&t)).await;
    timeout(WAIT, async {
        while view.snapshot().keepalives == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let next = view.snapshot().next_keepalive.unwrap();
    pause();
    advance(next.saturating_duration_since(Instant::now()) + Duration::from_millis(2)).await;
    resume();
    let k = request(&mut p, "keepalive").await;
    assert_ne!(t, k);
    pause();
    advance(Duration::from_secs(2)).await;
    let terminal = view.finished().await;
    resume();
    assert_eq!(
        terminal.phase,
        Phase::Lost(Error::Request(
            Kind::Keepalive,
            TransportError::UnknownOutcome(Failure::Timeout)
        ))
    );
    assert!(!view.is_current(id));
    assert_eq!(terminal.keepalives, 1);
    assert!(terminal.repair.is_none());
    assert!(c.close().await.is_err());
    end(&mut p).await;
    println!(
        "jittered heartbeat after {delay:?}, one ACK, second expired, binding fenced, no destroy"
    );
}

#[tokio::test]
async fn dropped_owner_cannot_claim_remote_cleanup() {
    let server = listener().await;
    let c = new_session(&server, Config::default());
    let (mut p, id) = open(&server, &c).await;
    let view = c.observer();
    drop(c);
    assert!(!view.is_current(id));
    assert_eq!(
        timeout(WAIT, view.finished()).await.unwrap().phase,
        Phase::Lost(Error::Dropped)
    );
    end(&mut p).await;
}

#[tokio::test]
async fn unknown_destroy_is_retained_across_numeric_reuse() {
    let server = listener().await;
    let old = new_session(&server, Config::default());
    let (mut p, first) = open(&server, &old).await;
    let before = (first, HandleId::new(202).unwrap());
    send(
        &mut p,
        json!({"janus":"webrtcup","session_id":101,"sender":before.1.get()}),
    )
    .await;
    let closing = tokio::spawn({
        let s = old.clone();
        async move { s.close().await }
    });
    let t = request(&mut p, "destroy").await;
    drop(p);
    let failure = Error::Request(
        Kind::Destroy,
        TransportError::UnknownOutcome(Failure::Disconnected),
    );
    assert_eq!(closing.await.unwrap(), Err(failure));
    let previous = old.observer();
    let record = previous.finished().await;
    assert_eq!(record.phase, Phase::Lost(failure));
    let repair = record.repair.unwrap();
    assert_eq!(repair.kind, Kind::Destroy);
    assert_eq!(repair.generation, first.connection);
    assert_eq!(repair.session, Some(first.session_id));
    assert_eq!(repair.transaction.as_str(), t.as_str().unwrap());
    let fresh = new_session(&server, Config::default());
    let (mut q, second) = open(&server, &fresh).await;
    let after = (second, HandleId::new(202).unwrap());
    send(
        &mut q,
        json!({"janus":"webrtcup","session_id":101,"sender":after.1.get()}),
    )
    .await;
    assert_eq!(before.0.session_id, after.0.session_id);
    assert_eq!(before.1, after.1);
    assert_ne!(before.0.generation, after.0.generation);
    assert!(!fresh.observer().is_current(before.0));
    assert!(!previous.is_current(before.0));
    assert_eq!(old.close().await, Err(failure));
    assert!(old.create().await.is_err());
    drop(old);
    send(&mut q, destroyed(&t)).await;
    let (heartbeat, ()) = tokio::join!(fresh.keepalive(), async {
        let k = request(&mut q, "keepalive").await;
        assert_ne!(k, t);
        send(&mut q, keepalive(&k)).await;
    });
    heartbeat.unwrap();
    assert!(fresh.observer().is_current(second));
    assert_eq!(
        previous.snapshot().repair.unwrap().transaction.as_str(),
        t.as_str().unwrap()
    );
    let (result, ()) = tokio::join!(fresh.close(), async {
        let d = request(&mut q, "destroy").await;
        assert_ne!(d, t);
        send(&mut q, destroyed(&d)).await;
    });
    result.unwrap();
    end(&mut q).await;
    println!(
        "R05 peer A session=101 handle=202 owner={} destroy reply lost, one repair. Peer B session=101 handle=202 owner={} ignored old success, heartbeat ACK, only own destroy",
        first.generation, second.generation
    );
}

#[tokio::test]
async fn expiry_revokes_all_scopes_during_heartbeat() {
    let server = listener().await;
    let c = new_session(&server, Config::default());
    let (mut p, id) = open(&server, &c).await;
    let scopes = [
        (id, HandleId::new(202).unwrap()),
        (id, HandleId::new(203).unwrap()),
    ];
    let view = c.observer();
    send(&mut p, json!({"janus":"timeout","session_id":102})).await;
    let (result, ()) = tokio::join!(c.keepalive(), async {
        let _ = request(&mut p, "keepalive").await;
        assert!(scopes.iter().all(|(scope, _)| view.is_current(*scope)));
        send(&mut p, json!({"janus":"timeout","session_id":101})).await;
    });
    assert_eq!(result, Err(Error::Expired));
    assert!(scopes.iter().all(|(scope, _)| !view.is_current(*scope)));
    assert_eq!(c.close().await, Err(Error::Expired));
    assert_eq!(c.create().await, Err(Error::Expired));
    assert_eq!(view.snapshot().keepalives, 0);
    end(&mut p).await;
    println!(
        "ignored foreign expiry, timeout for 101 revoked both saved handle scopes before any close"
    );
}

#[tokio::test]
async fn close_before_create_is_terminal_and_sends_no_mutation() {
    let server = listener().await;
    let c = new_session(&server, Config::default());
    let mut p = peer(&server).await;
    c.close().await.unwrap();
    assert_eq!(c.create().await, Err(Error::Closed));
    assert_eq!(c.keepalive().await, Err(Error::Closed));
    assert!(c.observer().snapshot().binding.is_none());
    end(&mut p).await;
}

#[tokio::test]
async fn shared_close_deadline_bounds_an_unanswered_create() {
    let server = listener().await;
    let c = new_session(
        &server,
        Config {
            close_timeout: Duration::from_secs(1),
            ..Config::default()
        },
    );
    let creating = tokio::spawn({
        let s = c.clone();
        async move { s.create().await }
    });
    let mut p = peer(&server).await;
    let t = request(&mut p, "create").await;
    pause();
    let mut closing = Box::pin(c.close());
    assert!(closing.as_mut().now_or_never().is_none());
    advance(Duration::from_secs(2)).await;
    let failure = Error::Request(
        Kind::Create,
        TransportError::UnknownOutcome(Failure::Cancelled),
    );
    assert_eq!(
        timeout(Duration::from_secs(1), closing).await.unwrap(),
        Err(failure)
    );
    resume();
    assert_eq!(creating.await.unwrap(), Err(failure));
    let record = c.observer().snapshot().repair.unwrap();
    assert_eq!(record.kind, Kind::Create);
    assert_eq!(record.transaction.as_str(), t.as_str().unwrap());
    assert!(record.session.is_none());
    end(&mut p).await;
}

#[tokio::test]
async fn cancelled_close_waiter_does_not_extend_destroy_timeout() {
    let server = listener().await;
    let c = new_session(
        &server,
        Config {
            close_timeout: Duration::from_secs(1),
            ..Config::default()
        },
    );
    let (mut p, binding) = open(&server, &c).await;
    let mut closing = Box::pin(c.close());
    assert!(closing.as_mut().now_or_never().is_none());
    drop(closing);
    let t = request(&mut p, "destroy").await;
    send(&mut p, keepalive(&t)).await;
    pause();
    advance(Duration::from_secs(2)).await;
    let stopped = c.observer().finished().await;
    resume();
    let lost = Error::Request(
        Kind::Destroy,
        TransportError::UnknownOutcome(Failure::Timeout),
    );
    assert_eq!(stopped.phase, Phase::Lost(lost));
    assert_eq!(
        stopped.repair.unwrap().transaction.as_str(),
        t.as_str().unwrap()
    );
    assert!(!c.observer().is_current(binding));
    assert_eq!(c.close().await, Err(lost));
    end(&mut p).await;
    println!(
        "destroy ACK was nonterminal, deadline expired once, repair retained after cancelled waiter"
    );
}

#[tokio::test]
async fn create_and_destroy_rejections_are_definitive_and_redacted() {
    for kind in [Kind::Create, Kind::Destroy] {
        let server = listener().await;
        let c = new_session(&server, Config::default());
        let error = Error::Rejected(kind, 490);
        let (result, mut p) = tokio::join!(
            async {
                if kind == Kind::Destroy {
                    c.create().await.unwrap();
                    c.close().await
                } else {
                    c.create().await.map(|_| ())
                }
            },
            async {
                let mut p = peer(&server).await;
                let mut t = request(&mut p, "create").await;
                if kind == Kind::Destroy {
                    send(&mut p, created(&t)).await;
                    t = request(&mut p, "destroy").await;
                }
                let rejection = json!({
                    "janus":"error", "transaction":t,
                    "error":{"code":490,"reason":"private-fixture"}
                });
                send(&mut p, rejection).await;
                p
            }
        );
        assert_eq!(result, Err(error));
        let view = c.observer();
        assert_eq!(c.close().await, Err(error));
        assert!(view.snapshot().repair.is_none());
        assert!(!format!("{error} {result:?} {view:?} {c:?}").contains("private-fixture"));
        end(&mut p).await;
    }
}

#[tokio::test]
async fn invalid_budgets_and_automatic_reconnect_are_rejected() {
    let server = listener().await;
    for config in [
        Config {
            create_timeout: Duration::ZERO,
            ..Config::default()
        },
        Config {
            keepalive_interval: Duration::MAX,
            ..Config::default()
        },
        Config {
            close_timeout: Duration::from_secs(6),
            ..Config::default()
        },
        Config {
            session_timeout: Duration::from_secs(30),
            ..Config::default()
        },
        Config {
            keepalive_timeout: Duration::from_secs(16),
            ..Config::default()
        },
    ] {
        assert_eq!(
            Session::websocket(socket(&server), &Credentials::default(), config).unwrap_err(),
            Error::Configuration
        );
    }
    let mut transport = socket(&server);
    transport.reconnects = 1;
    assert_eq!(
        Session::websocket(transport, &Credentials::default(), Config::default()).unwrap_err(),
        Error::Configuration
    );
}

#[tokio::test]
async fn lost_liveness_window_does_not_send_a_late_heartbeat() {
    let server = listener().await;
    // Keep the independent WebSocket control ping outside this clock jump.
    let mut transport = socket(&server);
    transport.ping_interval = Duration::from_secs(120);
    let c = Session::websocket(transport, &Credentials::default(), Config::default()).unwrap();
    let (mut p, id) = open(&server, &c).await;
    pause();
    advance(Duration::from_secs(65)).await;
    assert!(!c.observer().is_current(id));
    let terminal = c.observer().finished().await;
    resume();
    assert_eq!(terminal.phase, Phase::Lost(Error::Liveness));
    assert!(terminal.repair.is_none());
    end(&mut p).await;
}

#[tokio::test]
async fn create_deadline_preserves_uncertain_allocation() {
    let server = listener().await;
    let c = new_session(
        &server,
        Config {
            create_timeout: Duration::from_secs(2),
            ..Config::default()
        },
    );
    let mut first = Box::pin(c.create());
    assert!(first.as_mut().now_or_never().is_none());
    let mut p = peer(&server).await;
    let t = request(&mut p, "create").await;
    pause();
    advance(Duration::from_secs(3)).await;
    let result = first.await;
    resume();
    let error = Error::Request(
        Kind::Create,
        TransportError::UnknownOutcome(Failure::Timeout),
    );
    assert_eq!(result, Err(error));
    assert_eq!(c.create().await, Err(error));
    assert_eq!(c.close().await, Err(error));
    let stopped = c.observer().finished().await;
    assert!(stopped.binding.is_none());
    let repair = stopped.repair.unwrap();
    assert_eq!(repair.kind, Kind::Create);
    assert_eq!(repair.transaction.as_str(), t.as_str().unwrap());
    end(&mut p).await;
}

#[tokio::test]
async fn disconnect_fences_an_idle_active_session() {
    let server = listener().await;
    let c = new_session(&server, Config::default());
    let (p, binding) = open(&server, &c).await;
    let observer = c.observer();
    drop(p);
    let outcome = timeout(WAIT, observer.finished()).await.unwrap();
    assert!(matches!(outcome.phase, Phase::Lost(Error::WebSocket(_))));
    assert!(!observer.is_current(binding));
    assert_eq!(c.keepalive().await, Err(Error::Closed));
    assert!(c.close().await.is_err());
    assert!(server.accept().now_or_never().is_none());
}
