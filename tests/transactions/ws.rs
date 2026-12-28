use futures_util::{SinkExt, StreamExt};
use jrtc_rs::{
    auth::Credentials,
    protocol::{HandleId, Object, Operation, Reply, Request, SessionId},
    transaction::{Client, Completion, Error, Limits, Outcome, Pending, Sender, Stage},
    transport::{Failure, SUBPROTOCOL, TransportError, ws},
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
        handshake::server::{Request as Upgrade, Response as UpgradeReply},
    },
};

#[path = "wake.rs"]
mod wake;

type Peer = WebSocketStream<TcpStream>;
const WAIT: Duration = Duration::from_secs(8);
const PACKAGE: &str = "example.invalid.fixture";

async fn local() -> (TcpListener, ws::Config) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config =
        ws::Config::new(&format!("ws://{}/janus", listener.local_addr().unwrap())).unwrap();
    (listener, config)
}

async fn accept(listener: &TcpListener, client: &mut Client) -> (Peer, u64) {
    timeout(WAIT, async {
        let socket = listener.accept().await.unwrap().0;
        let peer = accept_hdr_async(socket, |req: &Upgrade, mut reply: UpgradeReply| {
            assert_eq!(req.headers()["sec-websocket-protocol"], SUBPROTOCOL);
            reply
                .headers_mut()
                .insert("sec-websocket-protocol", SUBPROTOCOL.parse().unwrap());
            Ok(reply)
        })
        .await
        .unwrap();
        (peer, client.wait_open().await.unwrap())
    })
    .await
    .unwrap()
}

async fn pair() -> (Client, Peer, Sender) {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg, Limits::default()).unwrap();
    let (p, g) = accept(&server, &mut c).await;
    assert_eq!(g, 1);
    let s = c.sender();
    (c, p, s)
}

fn handle() -> Operation {
    Operation::Message {
        session_id: SessionId::new(101).unwrap(),
        handle_id: HandleId::new(202).unwrap(),
        body: Object::new(),
        jsep: None,
    }
}

fn rule() -> Completion {
    Completion::Event {
        plugin: PACKAGE.into(),
        field: Some(("state".into(), "ready".into())),
    }
}

fn submit(s: &Sender, op: Operation, rule: Completion) -> Pending {
    s.submit(1, op, &Credentials::default(), rule, Instant::now() + WAIT)
        .unwrap()
}

async fn sent(peer: &mut Peer, pending: &Pending) -> String {
    let msg = timeout(WAIT, peer.next()).await.unwrap().unwrap().unwrap();
    let r = Request::decode(&msg.into_data()).unwrap();
    assert_eq!(&r.transaction, pending.transaction());
    r.transaction.as_str().to_owned()
}

async fn send(peer: &mut Peer, msg: Value) {
    timeout(WAIT, peer.send(Message::text(msg.to_string())))
        .await
        .unwrap()
        .unwrap();
}

fn ack(t: &str) -> Value {
    json!({"janus":"ack","session_id":101,"transaction":t})
}

fn event(t: &str) -> Value {
    json!({"janus":"event","transaction":t,"session_id":101,"sender":202,"plugindata":{"plugin":PACKAGE,"data":{"state":"ready"}}})
}

async fn until(test: impl Fn() -> bool) {
    timeout(WAIT, async {
        while !test() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("condition never reached");
}

async fn clean(c: &mut Client, s: &Sender) {
    timeout(WAIT, c.shutdown()).await.unwrap().unwrap();
    let v = s.snapshot();
    assert_eq!((v.pending, v.bytes), (0, 0));
    let stats = c.monitor().snapshot();
    assert_eq!(
        (
            stats.tasks,
            stats.workers,
            stats.inbound.bytes,
            stats.outbound.bytes
        ),
        (0, 0, 0, 0)
    );
}

fn failed<T>(r: Result<T, Error>, expected: TransportError) {
    assert!(matches!(r,Err(Error::Transport(actual)) if actual==expected));
}

#[tokio::test]
async fn ack_then_scoped_event_and_late_duplicates() {
    let (mut c, mut p, s) = pair().await;
    let a = submit(&s, handle(), rule());
    let t = sent(&mut p, &a).await;
    send(&mut p, ack(&t)).await;
    until(|| a.stage() == Some(Stage::Acknowledged)).await;
    send(&mut p, ack(&t)).await;
    for (path, wrong) in [
        ("/session_id", json!(100)),
        ("/sender", json!(203)),
        ("/plugindata/plugin", json!("other")),
        ("/plugindata/data/state", json!("pending")),
    ] {
        let mut msg = event(&t);
        *msg.pointer_mut(path).unwrap() = wrong;
        send(&mut p, msg).await;
    }
    send(&mut p,json!({"janus":"success","transaction":t,"session_id":101,"sender":202,"plugindata":{"plugin":PACKAGE,"data":{}}})).await;
    until(|| s.snapshot().ignored >= 6).await;
    assert_eq!(a.stage(), Some(Stage::Acknowledged));
    send(&mut p, event(&t)).await;
    assert!(
        matches!(a.wait().await.unwrap(),Outcome::Completed(r) if matches!(r.reply(),Reply::Event{..}))
    );
    let b = submit(&s, handle(), rule());
    let u = sent(&mut p, &b).await;
    assert_ne!(t, u);
    send(&mut p, event(&t)).await;
    send(&mut p, ack(&t)).await;
    send(&mut p, ack(&u)).await;
    until(|| b.stage() == Some(Stage::Acknowledged)).await;
    assert_eq!(s.snapshot().pending, 1);
    send(&mut p, event(&u)).await;
    assert!(
        matches!(b.wait().await.unwrap(),Outcome::Completed(r) if r.transaction().unwrap().as_str()==u)
    );
    println!(
        "ack -> duplicate ack + 5 mismatches -> event -> new request -> late event/ack -> own event; wire_sends=2 {:?}",
        s.snapshot()
    );
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn newly_uncertain_mutation_blocks_already_queued_conflict() {
    let (mut c, mut p, s) = pair().await;
    let first = submit(&s, handle(), rule());
    sent(&mut p, &first).await;
    let queued = submit(&s, handle(), rule());
    assert_eq!(queued.stage(), Some(Stage::Queued));
    failed(
        first.cancel(),
        TransportError::UnknownOutcome(Failure::Cancelled),
    );
    assert!(matches!(
        timeout(Duration::from_secs(2), queued.wait()).await,
        Ok(Err(Error::Fenced))
    ));
    assert_eq!(s.snapshot().grants, 1);
    assert!(timeout(Duration::from_millis(60), p.next()).await.is_err());
    println!(
        "cancel granted write -> fence queued conflict before handoff {:?}",
        s.snapshot()
    );
    clean(&mut c, &s).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn full_table_reverse_delivery_and_cancelled_wait_futures() {
    let (mut c, mut p, s) = pair().await;
    let mut pending = Vec::new();
    for _ in 0..256 {
        let a = submit(&s, Operation::Ping, Completion::Automatic);
        let id = sent(&mut p, &a).await;
        pending.push((id, a));
    }
    let full = s.snapshot();
    assert_eq!(full.pending, 256);
    failed(
        s.submit(
            1,
            Operation::Ping,
            &Credentials::default(),
            Completion::Automatic,
            Instant::now() + WAIT,
        ),
        TransportError::Unsent(Failure::Overloaded),
    );
    let mut replies = Vec::new();
    for (i, (id, a)) in pending.into_iter().enumerate().rev() {
        if i % 2 == 0 {
            tokio::select! {
                biased;
                _=a.wait()=>panic!("no reply sent yet"),
                _=std::future::ready(())=>{}
            }
        } else {
            replies.push((id.clone(), a));
        }
        send(&mut p, json!({"janus":"pong","transaction":id})).await;
    }
    for (id, a) in replies {
        assert!(
            matches!(a.wait().await,Ok(Outcome::Completed(r)) if r.transaction().unwrap().as_str()==id)
        );
    }
    until(|| s.snapshot().ignored == 128).await;
    assert_eq!(s.snapshot().pending, 0);
    assert_eq!(s.snapshot().repairs, 0);
    assert_eq!(c.monitor().snapshot().inbound.peak_items, 0);
    assert_eq!(c.monitor().snapshot().peak_tasks, 1);
    println!(
        "256 wire sends, 257th rejected, 128 cancelled futures, 128 reverse replies {:?}",
        s.snapshot()
    );
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn all_frozen_ws_exchanges_with_fresh_ids() {
    let (mut c, mut p, s) = pair().await;
    let fixtures =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/baseline/fixtures/v1");
    let mut counts = [0; 3];
    for file in std::fs::read_dir(fixtures).unwrap() {
        let file = file.unwrap();
        let trace: Value = serde_json::from_slice(&std::fs::read(file.path()).unwrap()).unwrap();
        let ws = &trace["WebSocket"];
        let Some(input) = ws.get("request") else {
            continue;
        };
        let op = Request::decode(input.to_string().as_bytes())
            .unwrap()
            .operation;
        let name = file.file_name();
        let mode = match name.to_str().unwrap() {
            "message.json" | "message-error.json" => Completion::Event {
                plugin: PACKAGE.into(),
                field: None,
            },
            "message-sync.json" => Completion::Synchronous(PACKAGE.into()),
            _ => Completion::Automatic,
        };
        let pending = submit(&s, op, mode);
        let t = sent(&mut p, &pending).await;
        let mut last = Value::Null;
        for frame in ws["deliveries"].as_array().unwrap() {
            last = frame["payload"].clone();
            last["transaction"] = json!(t);
            send(&mut p, last.clone()).await;
        }
        let result = timeout(WAIT, pending.wait()).await.unwrap();
        let response = match (last["janus"].as_str().unwrap(), result) {
            ("error", Err(Error::Janus(r))) => {
                counts[2] += 1;
                r
            }
            ("ack", Ok(Outcome::Acknowledged(r))) => {
                counts[1] += 1;
                r
            }
            ("success" | "event" | "server_info" | "pong", Ok(Outcome::Completed(r))) => {
                counts[0] += 1;
                r
            }
            _ => panic!("wrong terminal shape for {name:?}"),
        };
        assert_eq!(response.fields(), &last);
        assert_eq!(s.snapshot().pending, 0);
    }
    assert_eq!(counts, [10, 4, 1]);
    println!(
        "frozen WS completed={} admitted={} rejected={} {:?}",
        counts[0],
        counts[1],
        counts[2],
        s.snapshot()
    );
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn reverse_order_error_event_before_ack_and_explicit_admission() {
    let (mut c, mut p, s) = pair().await;
    let a = submit(&s, handle(), rule());
    let b = submit(&s, handle(), rule());
    let t = sent(&mut p, &a).await;
    let u = sent(&mut p, &b).await;
    send(&mut p, event(&u)).await;
    send(&mut p, ack(&u)).await;
    send(&mut p, ack(&t)).await;
    until(|| a.stage() == Some(Stage::Acknowledged)).await;
    assert!(matches!(b.cancel(),Ok(Outcome::Completed(r)) if r.transaction().unwrap().as_str()==u));
    let mut rejection = json!({"janus":"error","session_id":101,"sender":203,"transaction":t,"error":{"code":458,"reason":"private-text"}});
    send(&mut p, rejection.clone()).await;
    rejection["sender"] = json!(202);
    send(&mut p, rejection).await;
    let e = a.wait().await.unwrap_err();
    assert!(matches!(&e,Error::Janus(r) if r.sender().unwrap().get()==202));
    assert!(!format!("{e:?} {e}").contains("private-text"));
    let admission = submit(&s, handle(), Completion::Admission);
    let t = sent(&mut p, &admission).await;
    send(&mut p, ack(&t)).await;
    assert!(matches!(
        admission.wait().await,
        Ok(Outcome::Acknowledged(_))
    ));
    assert_eq!(s.snapshot().repairs, 0);
    assert!(s.snapshot().ignored >= 2);
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn saturated_event_queue_resolves_first_then_fails_closed() {
    let (listener, mut cfg) = local().await;
    cfg.inbound.items = 1;
    let mut c = Client::start(cfg, Limits::default()).unwrap();
    let (mut p, _) = accept(&listener, &mut c).await;
    let s = c.sender();
    let active = submit(&s, handle(), rule());
    let other = submit(&s, Operation::Ping, Completion::Automatic);
    let t = sent(&mut p, &active).await;
    sent(&mut p, &other).await;
    send(
        &mut p,
        json!({"janus":"webrtcup","session_id":101,"sender":202}),
    )
    .await;
    until(|| c.monitor().snapshot().inbound.items == 1).await;
    send(&mut p, ack(&t)).await;
    until(|| active.stage() == Some(Stage::Acknowledged)).await;
    // Even with a full event queue a direct reply never needs an event permit.
    let direct = submit(&s, Operation::Ping, Completion::Automatic);
    let u = sent(&mut p, &direct).await;
    send(&mut p, json!({"janus":"pong","transaction":u})).await;
    assert!(matches!(direct.wait().await, Ok(Outcome::Completed(_))));
    send(&mut p, event(&t)).await;
    assert!(matches!(active.wait().await, Ok(Outcome::Completed(_))));
    failed(
        other.wait().await,
        TransportError::UnknownOutcome(Failure::Disconnected),
    );
    until(|| c.state().phase == ws::Phase::Stopped(Some(ws::Error::Overloaded))).await;
    assert_eq!(c.monitor().snapshot().overloads, 1);
    assert_eq!(s.snapshot().pending, 0);
    assert_eq!(s.snapshot().repairs, 0);
    let notification = c.recv().await.unwrap();
    assert_eq!(notification.generation, 1);
    println!(
        "stalled event queue peak=1 direct pong and matched event won before overload {:?}",
        s.snapshot()
    );
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn disconnect_reconnect_stale_frames_never_replay() {
    let (listener, mut cfg) = local().await;
    cfg.reconnects = 1;
    cfg.backoff = Duration::from_millis(10);
    let mut c = Client::start(cfg, Limits::default()).unwrap();
    let s = c.sender();
    let (mut p, g) = accept(&listener, &mut c).await;
    let a = submit(&s, handle(), rule());
    let t = sent(&mut p, &a).await;
    send(&mut p, ack(&t)).await;
    until(|| a.stage() == Some(Stage::Acknowledged)).await;
    drop(p);
    failed(
        a.wait().await,
        TransportError::UnknownOutcome(Failure::Disconnected),
    );
    assert_eq!(s.snapshot().pending, 0);
    let (mut p, h) = accept(&listener, &mut c).await;
    assert_eq!(h, g + 1);
    let request = |g| {
        s.submit(
            g,
            handle(),
            &Credentials::default(),
            rule(),
            Instant::now() + WAIT,
        )
    };
    failed(request(g), TransportError::Unsent(Failure::Disconnected));
    assert!(matches!(request(h), Err(Error::Fenced)));
    assert!(timeout(Duration::from_millis(75), p.next()).await.is_err());
    let repair = s.unresolved().pop().unwrap();
    assert_eq!(
        (repair.generation, repair.transaction.as_str()),
        (g, t.as_str())
    );
    assert!(s.reconciled(&repair.transaction));
    let b = request(h).unwrap();
    let u = sent(&mut p, &b).await;
    assert_ne!(t, u);
    send(&mut p, event(&t)).await;
    send(&mut p, ack(&u)).await;
    until(|| b.stage() == Some(Stage::Acknowledged)).await;
    send(&mut p, event(&u)).await;
    assert!(
        matches!(b.wait().await,Ok(Outcome::Completed(r)) if r.transaction().unwrap().as_str()==u)
    );
    println!(
        "generation {g} -> {h} unresolved until owner confirmation, replay=0 {:?}",
        s.snapshot()
    );
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn deadline_is_absolute_and_unpolled_waiters_expire() {
    let (mut c, mut p, s) = pair().await;
    let auth = Credentials::default();
    failed(
        s.submit(1, handle(), &auth, rule(), Instant::now()),
        TransportError::Unsent(Failure::Timeout),
    );
    tokio::time::pause();
    let before = s
        .submit(
            1,
            handle(),
            &auth,
            rule(),
            Instant::now() + Duration::from_secs(1),
        )
        .unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    failed(
        before.wait().await,
        TransportError::Unsent(Failure::Timeout),
    );
    tokio::time::resume();
    assert_eq!(s.snapshot().grants, 0);
    let after = submit(&s, handle(), rule());
    let t = sent(&mut p, &after).await;
    until(|| after.stage() == Some(Stage::Sent)).await;
    send(&mut p, ack(&t)).await;
    until(|| after.stage() == Some(Stage::Acknowledged)).await;
    tokio::time::pause();
    tokio::time::advance(WAIT + Duration::from_secs(1)).await;
    until(|| s.snapshot().pending == 0).await;
    tokio::time::resume();
    failed(
        after.wait().await,
        TransportError::UnknownOutcome(Failure::Timeout),
    );
    assert_eq!(s.snapshot().repairs, 1);
    assert_eq!(s.snapshot().grants, 1);
    send(&mut p, event(&t)).await;
    until(|| s.snapshot().ignored == 1).await;
    assert_eq!(s.snapshot().repairs, 1);
    println!(
        "expired queued -> unsent; sent -> ack -> unpolled timeout -> unknown -> late event {:?}",
        s.snapshot()
    );
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn count_bytes_writer_rollback_and_reserved_repair_capacity() {
    for case in 0..3 {
        let (listener, mut cfg) = local().await;
        let mut limits = Limits::default();
        match case {
            0 => limits.items = 1,
            1 => limits.bytes = 200,
            _ => cfg.outbound.items = 1,
        }
        let mut c = Client::start(cfg, limits).unwrap();
        let (mut p, _) = accept(&listener, &mut c).await;
        let s = c.sender();
        let a = submit(&s, handle(), rule());
        let next = || {
            s.submit(
                1,
                Operation::Ping,
                &Credentials::default(),
                Completion::Automatic,
                Instant::now() + WAIT,
            )
        };
        failed(next(), TransportError::Unsent(Failure::Overloaded));
        let cost = s.snapshot().bytes;
        assert!(cost > 0 && cost <= limits.bytes);
        assert_eq!(s.snapshot().pending, 1);
        sent(&mut p, &a).await;
        failed(
            a.cancel(),
            TransportError::UnknownOutcome(Failure::Cancelled),
        );
        assert_eq!(s.snapshot().bytes, 0);
        if case == 0 {
            failed(next(), TransportError::Unsent(Failure::Overloaded));
            assert_eq!(s.unresolved().len(), 1);
        }
        assert!(s.reconciled(&s.unresolved()[0].transaction));
        let b = next().unwrap();
        let u = sent(&mut p, &b).await;
        send(&mut p, json!({"janus":"pong","transaction":u})).await;
        b.wait().await.unwrap();
        assert!(s.snapshot().peak_pending <= limits.items);
        assert!(s.snapshot().peak_bytes <= limits.bytes);
        println!("limit case={case} {limits:?} {:?}", s.snapshot());
        clean(&mut c, &s).await;
    }
}

#[tokio::test]
async fn invalid_config_policy_and_encoding_never_register() {
    for limits in [
        Limits { items: 0, bytes: 1 },
        Limits {
            items: 257,
            bytes: 1,
        },
        Limits { items: 1, bytes: 0 },
        Limits {
            items: 1,
            bytes: 8 * 1024 * 1024 + 1,
        },
    ] {
        let (_, cfg) = local().await;
        assert!(matches!(
            Client::start(cfg, limits),
            Err(ws::Error::Configuration)
        ));
    }
    let (mut c, _p, s) = pair().await;
    for (op, mode) in [
        (handle(), Completion::Automatic),
        (Operation::Ping, rule()),
        (handle(), Completion::Synchronous("x".repeat(257))),
    ] {
        assert!(matches!(
            s.submit(1, op, &Credentials::default(), mode, Instant::now() + WAIT),
            Err(Error::InvalidPolicy)
        ));
    }
    let op = Operation::Attach {
        session_id: SessionId::new(101).unwrap(),
        plugin: String::new(),
        opaque_id: None,
    };
    assert!(matches!(
        s.submit(
            1,
            op,
            &Credentials::default(),
            Completion::Automatic,
            Instant::now() + WAIT
        ),
        Err(Error::Transport(TransportError::Unsent(Failure::Protocol(
            _
        ))))
    ));
    assert_eq!(s.snapshot().peak_pending, 0);
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn cancel_at_write_start_and_revoke_queued_siblings() {
    let listener = tokio::net::TcpSocket::new_v4().unwrap();
    listener.set_recv_buffer_size(1024).unwrap();
    listener.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = listener.listen(1).unwrap();
    let cfg = ws::Config::new(&format!("ws://{}/janus", listener.local_addr().unwrap())).unwrap();
    let mut c = Client::start(cfg, Limits::default()).unwrap();
    let (mut p, _) = accept(&listener, &mut c).await;
    let s = c.sender();
    let mut attempts = Vec::new();
    for _ in 0..4 {
        let mut op = handle();
        if let Operation::Message { body, .. } = &mut op {
            body.insert("pad".into(), Value::String("x".repeat(900_000)));
        }
        attempts.push(submit(&s, op, rule()));
    }
    until(|| attempts.iter().any(|a| a.stage() == Some(Stage::Writing))).await;
    let grants = s.snapshot().grants;
    let mut revoked = 0;
    let mut writing = 0;
    let mut claimed = Vec::new();
    for a in attempts {
        let stage = a.stage().unwrap();
        if stage == Stage::Queued {
            failed(a.cancel(), TransportError::Unsent(Failure::Cancelled));
            revoked += 1;
        } else {
            if stage == Stage::Writing {
                writing += 1;
            }
            claimed.push(a.transaction().clone());
            failed(
                a.cancel(),
                TransportError::UnknownOutcome(Failure::Cancelled),
            );
        }
    }
    assert_eq!(writing, 1);
    assert_eq!(grants as usize, claimed.len());
    assert_eq!(s.snapshot().pending, 0);
    assert_eq!(s.unresolved().len(), claimed.len());
    // Resume reading. Granted frames may still arrive, revoked ones cannot.
    for id in &claimed {
        let msg = timeout(WAIT, p.next()).await.unwrap().unwrap().unwrap();
        let request = Request::decode(&msg.into_data()).unwrap();
        assert_eq!(&request.transaction, id);
    }
    assert!(timeout(Duration::from_millis(80), p.next()).await.is_err());
    assert_eq!(s.snapshot().grants, grants);
    println!(
        "at write start writing={writing} wire_sends={} revoked={revoked} {:?}",
        claimed.len(),
        s.snapshot()
    );
    clean(&mut c, &s).await;
}

#[tokio::test]
async fn shutdown_and_owner_drop_clear_unpolled_requests() {
    for abort in [false, true] {
        let (mut c, mut p, s) = pair().await;
        let monitor = c.monitor();
        let active = submit(&s, handle(), rule());
        sent(&mut p, &active).await;
        let queued = submit(&s, Operation::Ping, Completion::Automatic);
        if abort {
            drop(c);
        } else {
            clean(&mut c, &s).await;
        }
        failed(
            active.wait().await,
            TransportError::UnknownOutcome(Failure::Cancelled),
        );
        failed(
            queued.wait().await,
            TransportError::Unsent(Failure::Cancelled),
        );
        assert_eq!(
            (
                s.snapshot().pending,
                s.snapshot().bytes,
                s.snapshot().repairs
            ),
            (0, 0, 1)
        );
        until(|| monitor.snapshot().tasks == 0).await;
        assert_eq!(monitor.snapshot().workers, 0);
    }
}

#[tokio::test]
async fn cancel_before_grant_after_ack_and_before_event() {
    let (mut c, mut p, s) = pair().await;
    let queued = submit(&s, handle(), rule());
    assert_eq!(queued.stage(), Some(Stage::Queued));
    failed(queued.cancel(), TransportError::Unsent(Failure::Cancelled));
    let dropped = submit(&s, handle(), rule());
    drop(dropped);
    assert_eq!(s.snapshot().pending, 0);
    let active = submit(&s, handle(), rule());
    let t = sent(&mut p, &active).await;
    send(&mut p, ack(&t)).await;
    until(|| active.stage() == Some(Stage::Acknowledged)).await;
    failed(
        active.cancel(),
        TransportError::UnknownOutcome(Failure::Cancelled),
    );
    let repair = s.unresolved().pop().unwrap();
    assert_eq!(repair.transaction.as_str(), t);
    assert_eq!(repair.generation, 1);
    assert!(matches!(
        s.submit(
            1,
            handle(),
            &Credentials::default(),
            rule(),
            Instant::now() + WAIT
        ),
        Err(Error::Fenced)
    ));
    // Synthetic owner has verified the remote state out of band.
    assert!(s.reconciled(&repair.transaction));
    assert!(!s.reconciled(&repair.transaction));
    let next = submit(&s, handle(), rule());
    let u = sent(&mut p, &next).await;
    assert_ne!(u, t);
    for _ in 0..2 {
        send(&mut p, event(&t)).await;
    }
    send(&mut p, ack(&u)).await;
    until(|| next.stage() == Some(Stage::Acknowledged)).await;
    drop(next);
    assert_eq!(s.snapshot().pending, 0);
    assert_eq!(s.unresolved().len(), 1);
    println!(
        "queued cancel/drop -> no send; ack -> cancel -> fenced -> owner confirmation -> new send -> 2 late events -> ack -> drop; wire_sends=2 {:?}",
        s.snapshot()
    );
    clean(&mut c, &s).await;
}
