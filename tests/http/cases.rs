use super::*;
use jrtc_rs::{
    protocol::{Error as Protocol, HandleId, Object},
    transaction::{Error, Pending, Stage},
    transport::{Failure, TransportError, http::Error as HttpError},
};
const PKG: &str = "example.invalid.fixture";
fn handle() -> Operation {
    Operation::Message {
        session_id: sid(),
        handle_id: HandleId::new(202).unwrap(),
        body: Object::new(),
        jsep: None,
    }
}
fn rule() -> Completion {
    Completion::Event {
        plugin: PKG.into(),
        field: Some(("state".into(), "ready".into())),
    }
}

#[tokio::test]
async fn duplicate_created_id_cannot_publish_a_second_owner() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let mut poll = create(&server, &c).await;
    let repeated = submit(&c, Operation::Create);
    let (mut post, _, body) = accept(&server).await;
    reply(
        &mut post,
        json!({"janus":"success","transaction":body["transaction"],"data":{"id":101}}),
    )
    .await;
    failed(
        repeated.wait().await,
        TransportError::UnknownOutcome(Failure::Protocol(Protocol::InvalidId)),
    );
    eof(&mut poll).await;
    assert_eq!(c.stopped(), Some(HttpError::DuplicateSession));
    assert_eq!(c.snapshot().repairs, 1);
    assert!(
        timeout(Duration::from_millis(60), server.accept())
            .await
            .is_err()
    );
    joined(&mut c).await;
}

#[tokio::test]
async fn session_budget_rejects_the_next_create_before_handoff() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let mut polls = Vec::new();
    for id in 1..=32 {
        let request = submit(&c, Operation::Create);
        let (mut post, _, body) = accept(&server).await;
        reply(
            &mut post,
            json!({"janus":"success","transaction":body["transaction"],"data":{"id":id}}),
        )
        .await;
        request.wait().await.unwrap();
        let (poll, path, _) = accept(&server).await;
        assert_eq!(path, format!("GET /janus/{id}?rid={id}&maxev=16 HTTP/1.1"));
        polls.push(poll);
    }
    failed(
        submit(&c, Operation::Create).wait().await,
        TransportError::Unsent(Failure::Overloaded),
    );
    assert_eq!(c.snapshot().grants, 32);
    assert!(
        timeout(Duration::from_millis(60), server.accept())
            .await
            .is_err()
    );
    joined(&mut c).await;
    for poll in &mut polls {
        eof(poll).await;
    }
    println!(
        "32 active GETs, 33rd create unsent, all poll sockets closed {:?}",
        c.snapshot()
    );
}

#[tokio::test]
async fn gap_timeout_disconnect_and_redirect_close_unresolved_requests() {
    for reason in [
        HttpError::PollTimeout,
        HttpError::Disconnected,
        HttpError::Redirect,
        HttpError::Status(403),
    ] {
        let (server, mut cfg) = local().await;
        cfg.poll_timeout = Duration::from_secs(2);
        let mut c = Client::start(cfg).unwrap();
        let mut poll = create(&server, &c).await;
        let pending = msg(&c);
        let (mut post, _, body) = accept(&server).await;
        reply(&mut post, ack(&body["transaction"])).await;
        until(|| pending.stage() == Some(Stage::Acknowledged)).await;
        match reason {
            HttpError::PollTimeout => {
                tokio::time::pause();
                tokio::time::advance(Duration::from_secs(3)).await;
                until(|| c.stopped().is_some()).await;
                tokio::time::resume();
            }
            HttpError::Disconnected => drop(poll),
            HttpError::Redirect => poll
                .write_all(b"HTTP/1.1 302 Found\r\nLocation: /other\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap(),
            _ => poll
                .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap(),
        }
        failed(
            timeout(WAIT, pending.wait()).await.unwrap(),
            TransportError::UnknownOutcome(Failure::Disconnected),
        );
        assert_eq!(c.stopped(), Some(reason));
        assert_eq!(c.unresolved().len(), 1);
        assert!(
            timeout(Duration::from_millis(50), server.accept())
                .await
                .is_err()
        );
        println!(
            "poll gap {reason:?} -> no new GET or replay {:?}",
            c.snapshot()
        );
        joined(&mut c).await;
    }
}

#[tokio::test]
async fn absolute_deadline_for_post_and_for_ack_waiting_on_poll() {
    for received in [false, true] {
        let (server, cfg) = local().await;
        let mut c = Client::start(cfg).unwrap();
        let _poll = create(&server, &c).await;
        let p = msg(&c);
        let (mut post, _, b) = accept(&server).await;
        if received {
            reply(&mut post, ack(&b["transaction"])).await;
            until(|| p.stage() == Some(Stage::Acknowledged)).await;
        }
        tokio::time::pause();
        tokio::time::advance(WAIT + Duration::from_secs(1)).await;
        until(|| c.snapshot().pending == 0).await;
        tokio::time::resume();
        failed(
            p.wait().await,
            TransportError::UnknownOutcome(Failure::Timeout),
        );
        assert_eq!(c.snapshot().repairs, 1);
        assert_eq!(c.stopped(), None);
        eof(&mut post).await;
        joined(&mut c).await;
    }
}

#[tokio::test]
async fn queued_and_started_cancellation_shutdown_and_owner_drop() {
    for abort in [false, true] {
        let (server, mut cfg) = local().await;
        cfg.commands = 1;
        let mut c = Client::start(cfg).unwrap();
        let mut poll = create(&server, &c).await;
        let q = msg(&c);
        failed(q.cancel(), TransportError::Unsent(Failure::Cancelled));
        assert!(
            timeout(Duration::from_millis(60), server.accept())
                .await
                .is_err()
        );
        let p = msg(&c);
        let (mut post, _, _) = accept(&server).await;
        assert!(matches!(
            c.submit(
                Operation::Ping,
                Completion::Automatic,
                Instant::now() + WAIT
            ),
            Err(Error::Transport(TransportError::Unsent(
                Failure::Overloaded
            )))
        ));
        failed(
            p.cancel(),
            TransportError::UnknownOutcome(Failure::Cancelled),
        );
        eof(&mut post).await;
        assert!(matches!(
            c.submit(handle(), rule(), Instant::now() + WAIT),
            Err(Error::Fenced)
        ));
        let repair = c.unresolved().pop().unwrap();
        assert!(c.reconciled(&repair.transaction));
        let p = msg(&c);
        let (mut post, _, _) = accept(&server).await;
        if abort {
            drop(c);
        } else {
            // Poll shutdown once then drop it while the supervisor is still live.
            let mut shutdown = Box::pin(c.shutdown());
            assert!(
                std::future::poll_fn(|cx| std::task::Poll::Ready(
                    shutdown.as_mut().poll(cx).is_pending()
                ))
                .await
            );
            drop(shutdown);
            joined(&mut c).await;
            assert_eq!(c.snapshot().repairs, 1);
        }
        failed(
            p.wait().await,
            TransportError::UnknownOutcome(Failure::Cancelled),
        );
        eof(&mut poll).await;
        eof(&mut post).await;
    }
}

#[tokio::test]
async fn claim_requires_opt_in_and_owns_exactly_one_poll_until_destroy() {
    let (server, mut cfg) = local().await;
    cfg.allow_claim = true;
    let mut c = Client::start(cfg).unwrap();
    let claim = || Operation::Claim { session_id: sid() };
    let first = submit(&c, claim());
    let (mut post, path, b) = accept(&server).await;
    assert_eq!(path, "POST /janus/101 HTTP/1.1");
    let duplicate = submit(&c, claim());
    failed(
        duplicate.wait().await,
        TransportError::Unsent(Failure::Protocol(Protocol::InvalidId)),
    );
    reply(
        &mut post,
        json!({"janus":"success","session_id":101,"transaction":b["transaction"]}),
    )
    .await;
    first.wait().await.unwrap();
    let (mut poll, path, _) = accept(&server).await;
    assert_eq!(path, "GET /janus/101?rid=1&maxev=16 HTTP/1.1");
    failed(
        submit(&c, claim()).wait().await,
        TransportError::Unsent(Failure::Protocol(Protocol::InvalidId)),
    );
    assert!(
        timeout(Duration::from_millis(60), server.accept())
            .await
            .is_err()
    );
    let destroy = submit(&c, Operation::Destroy { session_id: sid() });
    let (mut post, _, b) = accept(&server).await;
    reply(
        &mut post,
        json!({"janus":"success","session_id":101,"transaction":b["transaction"]}),
    )
    .await;
    destroy.wait().await.unwrap();
    eof(&mut poll).await;
    failed(
        submit(&c, claim()).wait().await,
        TransportError::Unsent(Failure::Protocol(Protocol::InvalidId)),
    );
    assert_eq!(c.snapshot().grants, 2);
    println!(
        "claim, duplicate while opening + active + retired, one GET, destroy {:?}",
        c.snapshot()
    );
    joined(&mut c).await;
}

async fn second_session(server: &TcpListener, c: &Client) -> TcpStream {
    let other = submit(c, Operation::Create);
    let (mut post, _, body) = accept(server).await;
    reply(
        &mut post,
        json!({"janus":"success","transaction":body["transaction"],"data":{"id":102}}),
    )
    .await;
    other.wait().await.unwrap();
    let (poll2, url, _) = accept(server).await;
    assert_eq!(url, "GET /janus/102?rid=2&maxev=16 HTTP/1.1");
    poll2
}

#[tokio::test]
async fn poll_and_post_cannot_complete_another_sessions_transaction() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let mut poll1 = create(&server, &c).await;
    let mut poll2 = second_session(&server, &c).await;
    let a = msg(&c);
    let (mut pa, _, ba) = accept(&server).await;
    let t = &ba["transaction"];
    reply(&mut pa, ack(t)).await;
    until(|| a.stage() == Some(Stage::Acknowledged)).await;
    let b = submit(
        &c,
        Operation::Keepalive {
            session_id: SessionId::new(102).unwrap(),
        },
    );
    let (mut pb, _, _) = accept(&server).await;
    reply(&mut pb, event(t)).await;
    failed(
        b.wait().await,
        TransportError::UnknownOutcome(Failure::Protocol(Protocol::InvalidMessage)),
    );
    reply(
        &mut poll2,
        json!({"janus":"error","transaction":t,"error":{"code":490,"reason":"fixture"}}),
    )
    .await;
    let (_new, _, _) = accept(&server).await;
    assert_eq!(a.stage(), Some(Stage::Acknowledged));
    reply(&mut poll1, event(t)).await;
    assert!(matches!(a.wait().await, Ok(Outcome::Completed(_))));
    joined(&mut c).await;
}

async fn acknowledged_message(server: &TcpListener, c: &Client) -> Pending {
    let pending = msg(c);
    let (mut post, _, body) = accept(server).await;
    reply(&mut post, ack(&body["transaction"])).await;
    until(|| pending.stage() == Some(Stage::Acknowledged)).await;
    pending
}

fn missing_session() -> Value {
    json!({"janus":"error","error":{"code":458,"reason":"fixture"}})
}

async fn assert_ignored_458(
    server: &TcpListener,
    c: &mut Client,
    mut poll: TcpStream,
    pending: Pending,
    error: Value,
) -> TcpStream {
    let expected = event(&json!(pending.transaction().as_str()));
    reply(&mut poll, json!([error, expected])).await;
    let result = timeout(WAIT, pending.wait()).await.unwrap().unwrap();
    assert!(matches!(result, Outcome::Completed(r) if r.fields() == &expected));
    let note = timeout(WAIT, c.recv()).await.unwrap().unwrap();
    assert_eq!(note.fields(), &expected);
    let (next, path, _) = accept(server).await;
    assert!(path.starts_with("GET /janus/101?rid="));
    assert_eq!((c.snapshot().ignored, c.snapshot().repairs), (1, 0));
    assert_eq!(c.stopped(), None);
    next
}

#[tokio::test]
async fn poll_458_after_completion_preserves_the_next_request() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let mut poll = create(&server, &c).await;
    let first = acknowledged_message(&server, &c).await;
    let old = json!(first.transaction().as_str());
    reply(&mut poll, event(&old)).await;
    first.wait().await.unwrap();
    timeout(WAIT, c.recv()).await.unwrap().unwrap();
    let (poll, _, _) = accept(&server).await;
    let next = acknowledged_message(&server, &c).await;
    let mut late = missing_session();
    late["session_id"] = json!(101);
    late["transaction"] = old;
    let _renewed = assert_ignored_458(&server, &mut c, poll, next, late).await;
    joined(&mut c).await;
}

#[tokio::test]
async fn poll_458_from_wrong_sender_preserves_the_matching_event() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let poll = create(&server, &c).await;
    let pending = acknowledged_message(&server, &c).await;
    let mut wrong = missing_session();
    wrong["session_id"] = json!(101);
    wrong["sender"] = json!(203);
    wrong["transaction"] = json!(pending.transaction().as_str());
    let _renewed = assert_ignored_458(&server, &mut c, poll, pending, wrong).await;
    joined(&mut c).await;
}

#[tokio::test]
async fn poll_458_for_another_sessions_transaction_preserves_both_sessions() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let poll = create(&server, &c).await;
    let _other_poll = second_session(&server, &c).await;
    let pending = acknowledged_message(&server, &c).await;
    let other = submit(
        &c,
        Operation::Keepalive {
            session_id: SessionId::new(102).unwrap(),
        },
    );
    let (mut post, _, body) = accept(&server).await;
    let mut misplaced = missing_session();
    misplaced["transaction"] = body["transaction"].clone();
    let _renewed = assert_ignored_458(&server, &mut c, poll, pending, misplaced).await;
    reply(
        &mut post,
        json!({"janus":"ack","session_id":102,"transaction":body["transaction"]}),
    )
    .await;
    assert!(matches!(other.wait().await, Ok(Outcome::Acknowledged(_))));
    joined(&mut c).await;
}

#[tokio::test]
async fn poll_458_matching_request_or_poll_itself_retires_session() {
    for correlated in [true, false] {
        let (server, cfg) = local().await;
        let mut c = Client::start(cfg).unwrap();
        let mut poll = create(&server, &c).await;
        let mut error = missing_session();
        if correlated {
            let pending = acknowledged_message(&server, &c).await;
            error["transaction"] = json!(pending.transaction().as_str());
            reply(&mut poll, error.clone()).await;
            assert!(matches!(pending.wait().await, Err(Error::Janus(r)) if r.fields() == &error));
        } else {
            error["session_id"] = json!(101);
            reply(&mut poll, error.clone()).await;
        }
        let note = timeout(WAIT, c.recv()).await.unwrap().unwrap();
        assert_eq!(note.fields(), &error);
        failed(
            submit(&c, Operation::Keepalive { session_id: sid() })
                .wait()
                .await,
            TransportError::Unsent(Failure::Disconnected),
        );
        assert_eq!((c.snapshot().ignored, c.snapshot().repairs), (0, 0));
        assert_eq!(c.stopped(), None);
        joined(&mut c).await;
    }
}

#[tokio::test]
async fn queue_overflow_correlates_before_closing() {
    let (server, mut cfg) = local().await;
    cfg.event_items = 1;
    let mut c = Client::start(cfg).unwrap();
    let mut poll = create(&server, &c).await;
    let pending = msg(&c);
    let (mut post, _, b) = accept(&server).await;
    reply(&mut post, ack(&b["transaction"])).await;
    until(|| pending.stage() == Some(Stage::Acknowledged)).await;
    reply(
        &mut poll,
        json!([{"janus":"webrtcup","session_id":101,"sender":202},event(&b["transaction"])]),
    )
    .await;
    assert!(matches!(pending.wait().await, Ok(Outcome::Completed(_))));
    until(|| c.stopped().is_some()).await;
    assert!(matches!(c.recv().await.unwrap().reply(), Reply::WebrtcUp));
    assert!(matches!(c.recv().await, Err(HttpError::Overloaded)));
    assert_eq!(c.snapshot().repairs, 0);
    joined(&mut c).await;
}
fn msg(c: &Client) -> Pending {
    c.submit(handle(), rule(), Instant::now() + WAIT).unwrap()
}
fn ack(t: &Value) -> Value {
    json!({"janus":"ack","session_id":101,"transaction":t})
}
fn event(t: &Value) -> Value {
    json!({"janus":"event","session_id":101,"sender":202,"transaction":t,"plugindata":{"plugin":PKG,"data":{"state":"ready"}}})
}
async fn until(cond: impl Fn() -> bool) {
    timeout(WAIT, async {
        while !cond() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("missing transition");
}
fn failed(result: Result<Outcome, Error>, reason: TransportError) {
    assert!(matches!(result,Err(Error::Transport(e)) if e==reason));
}
async fn joined(c: &mut Client) {
    timeout(WAIT, c.shutdown()).await.unwrap().unwrap();
    assert_eq!((c.snapshot().pending, c.snapshot().bytes), (0, 0));
}
async fn eof(socket: &mut TcpStream) {
    let mut b = [0; 1];
    assert!(matches!(
        timeout(WAIT, socket.read(&mut b)).await.unwrap(),
        Ok(0) | Err(_)
    ));
}

#[tokio::test]
async fn poll_before_post_once_then_duplicate_during_next_ack() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let mut poll = create(&server, &c).await;
    let first = msg(&c);
    let (mut post, path, body) = accept(&server).await;
    assert_eq!(path, "POST /janus/101/202 HTTP/1.1");
    assert!(body.get("session_id").is_none() && body.get("handle_id").is_none());
    let t = &body["transaction"];
    assert_eq!(t, first.transaction().as_str());
    let mut early =
        serde_json::from_str::<Value>(include_str!("../../docs/baseline/fixtures/v1/message.json"))
            .unwrap()["REST"]["deliveries"][0]["payload"]
            .clone();
    early["transaction"] = t.clone();
    early["plugindata"]["data"]["state"] = json!("ready");
    reply(&mut poll, early).await;
    assert!(
        matches!(timeout(WAIT,first.wait()).await.unwrap(),Ok(Outcome::Completed(r)) if matches!(r.reply(),Reply::Event{..}))
    );
    assert_eq!(c.snapshot().pending, 0);
    let (mut poll, path, _) = accept(&server).await;
    assert_eq!(path, "GET /janus/101?rid=2&maxev=16 HTTP/1.1");
    reply(&mut post, ack(t)).await;
    until(|| c.snapshot().ignored == 1).await;
    let second = msg(&c);
    let (mut post, _, b) = accept(&server).await;
    let u = &b["transaction"];
    assert_ne!(t, u);
    reply(&mut post, ack(u)).await;
    until(|| second.stage() == Some(Stage::Acknowledged)).await;
    let mut other = event(u);
    other["sender"] = json!(203);
    reply(&mut poll, json!([event(t), other])).await;
    let (mut poll, path, _) = accept(&server).await;
    assert_eq!(path, "GET /janus/101?rid=3&maxev=16 HTTP/1.1");
    assert_eq!(second.stage(), Some(Stage::Acknowledged));
    reply(&mut poll, json!([event(u)])).await;
    assert!(
        matches!(second.wait().await,Ok(Outcome::Completed(r)) if r.transaction().unwrap().as_str()==u.as_str().unwrap())
    );
    for expected in [t, t, u, u] {
        let note = timeout(WAIT, c.recv()).await.unwrap().unwrap();
        assert_eq!(
            note.transaction().unwrap().as_str(),
            expected.as_str().unwrap()
        );
    }
    assert_eq!((c.snapshot().ignored, c.snapshot().grants), (3, 3));
    println!(
        "R04 session A, GET 1 only -> POST A -> poll event A completed -> GET 2 -> late ACK A ignored -> POST B ACK -> duplicate A + wrong sender -> GET 3 -> event B completed {:?}",
        c.snapshot()
    );
    joined(&mut c).await;
}

#[tokio::test]
async fn idle_and_array_delivery_then_session_expiry() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let mut poll = create(&server, &c).await;
    let pending = msg(&c);
    let (mut post, _, body) = accept(&server).await;
    reply(&mut post, ack(&body["transaction"])).await;
    until(|| pending.stage() == Some(Stage::Acknowledged)).await;
    reply(&mut poll, json!({"janus":"keepalive"})).await;
    let (mut poll, path, _) = accept(&server).await;
    assert_eq!(path, "GET /janus/101?rid=2&maxev=16 HTTP/1.1");
    assert_eq!(pending.stage(), Some(Stage::Acknowledged));
    let source: Value =
        serde_json::from_str(include_str!("../../docs/baseline/fixtures/v1/events.json")).unwrap();
    let batch = &source["REST"]["deliveries"][0]["payload"];
    reply(&mut poll, batch.clone()).await;
    for value in batch.as_array().unwrap() {
        let response = timeout(WAIT, c.recv()).await.unwrap().unwrap();
        assert_eq!(response.fields(), value);
    }
    failed(
        pending.wait().await,
        TransportError::UnknownOutcome(Failure::Disconnected),
    );
    assert_eq!(c.snapshot().repairs, 1);
    failed(
        submit(&c, Operation::Keepalive { session_id: sid() })
            .wait()
            .await,
        TransportError::Unsent(Failure::Disconnected),
    );
    assert!(
        timeout(Duration::from_millis(60), server.accept())
            .await
            .is_err()
    );
    joined(&mut c).await;
}

#[tokio::test]
async fn sync_message_error_and_missing_session_retire_poll() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let mut poll = create(&server, &c).await;
    for (source, success) in [
        (
            include_str!("../../docs/baseline/fixtures/v1/message-sync.json"),
            true,
        ),
        (
            include_str!("../../docs/baseline/fixtures/v1/message-error.json"),
            false,
        ),
    ] {
        let p = c
            .submit(
                handle(),
                Completion::Synchronous(PKG.into()),
                Instant::now() + WAIT,
            )
            .unwrap();
        let (mut post, _, body) = accept(&server).await;
        let mut direct =
            serde_json::from_str::<Value>(source).unwrap()["REST"]["deliveries"][0]["payload"]
                .clone();
        direct["transaction"] = body["transaction"].clone();
        reply(&mut post, direct).await;
        let r = timeout(WAIT, p.wait()).await.unwrap();
        if success {
            assert!(matches!(r, Ok(Outcome::Completed(_))));
        } else {
            assert!(matches!(r, Err(Error::Janus(_))));
        }
    }
    eof(&mut poll).await;
    assert_eq!(c.snapshot().repairs, 0);
    joined(&mut c).await;
}
