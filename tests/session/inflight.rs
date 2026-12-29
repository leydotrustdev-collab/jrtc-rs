//! Drive the real session worker one poll at a time while its transport runs
//! independently. This places a timeout inside a scan without a wall-clock race.
use super::*;
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response},
    },
};

type Peer = WebSocketStream<TcpStream>;

async fn flush_events(peer: &mut Peer, foreign: usize, expired: bool) {
    for _ in 0..foreign {
        peer.feed(Message::text(r#"{"janus":"timeout","session_id":102}"#))
            .await
            .unwrap();
    }
    if expired {
        peer.feed(Message::text(r#"{"janus":"timeout","session_id":101}"#))
            .await
            .unwrap();
    }
    peer.send(Message::Ping(vec![1, 2, 3].into()))
        .await
        .unwrap();
    assert!(matches!(peer.next().await,Some(Ok(Message::Pong(n))) if n.as_ref()==[1,2,3]));
}

enum Scenario {
    Activation,
    Cleanup,
    LossDuringScan,
    LossWhileActive,
}

async fn during_scan(scenario: Scenario) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let transport =
        ws::Config::new(&format!("ws://{}/janus", server.local_addr().unwrap())).unwrap();
    let mut link = Link::websocket(transport, &Credentials::default()).unwrap();
    let (connected, mut peer) = tokio::join!(link.open(), async {
        let stream = server.accept().await.unwrap().0;
        accept_hdr_async(stream, |_: &Request, mut r: Response| {
            r.headers_mut()
                .insert("sec-websocket-protocol", "janus-protocol".parse().unwrap());
            Ok(r)
        })
        .await
        .unwrap()
    });
    connected.unwrap();
    let Link::Ws { client, .. } = &link else {
        unreachable!()
    };
    let monitor = client.monitor();
    let queued = || monitor.snapshot().inbound.items;
    let (intent, rx) = watch::channel(Intent::Idle);
    let (state, observed) = watch::channel(Snapshot {
        phase: Phase::New,
        binding: None,
        repair: None,
        keepalives: 0,
        next_keepalive: None,
        valid_until: None,
    });
    let config = Config::default();
    let owner = Session {
        plugins: link.plugin_port(),
        config,
        intent,
        view: Observer {
            expiry: link.session_expiry(),
            intent: rx.clone(),
            state: observed,
        },
        task: Mutex::new(None),
    };
    let view = owner.observer();
    let mut worker = Box::pin(actor::run(link, config, 1, rx, state));
    assert!(owner.create().now_or_never().is_none());
    assert!(worker.as_mut().now_or_never().is_none());
    let create: Value =
        serde_json::from_slice(&peer.next().await.unwrap().unwrap().into_data()).unwrap();
    assert_eq!(create["janus"], "create");
    flush_events(&mut peer, 200, false).await;
    peer.send(Message::text(
        json!({"janus":"success","transaction":create["transaction"],"data":{"id":101}})
            .to_string(),
    ))
    .await
    .unwrap();
    flush_events(&mut peer, 0, false).await;
    tokio::task::yield_now().await;
    assert!(worker.as_mut().now_or_never().is_none());
    assert_eq!(view.snapshot().phase, Phase::Creating);
    assert_eq!(view.snapshot().binding.unwrap().session_id.get(), 101);
    assert!(
        (1..200).contains(&queued()),
        "first scan must be in progress"
    );
    if matches!(
        scenario,
        Scenario::LossDuringScan | Scenario::LossWhileActive
    ) {
        let saved = view.snapshot().binding.unwrap();
        if matches!(scenario, Scenario::LossWhileActive) {
            tokio::task::yield_now().await;
            assert!(worker.as_mut().now_or_never().is_none());
            assert_eq!(owner.create().await, Ok(saved));
            assert!(view.is_current(saved));
        }
        flush_events(&mut peer, 24, false).await;
        // Confirm transport termination independently of the paused owner.
        drop(peer);
        while monitor.snapshot().tasks != 0 {
            tokio::task::yield_now().await;
        }
        assert!(queued() > 0);
        let mut late = Box::pin(owner.create());
        let mut result = late.as_mut().now_or_never();
        assert!(
            !matches!(result, Some(Ok(_))),
            "late create accepted a dead generation"
        );
        assert!(!view.is_current(saved));
        assert_ne!(view.snapshot().phase, Phase::Active);
        tokio::task::yield_now().await;
        if worker.as_mut().now_or_never().is_none() {
            assert!(view.current().is_none(), "published after transport loss");
            worker.await;
        }
        if result.is_none() {
            result = Some(late.await);
        }
        assert!(matches!(result, Some(Err(Error::WebSocket(_)))));
        assert!(matches!(owner.close().await, Err(Error::WebSocket(_))));
        let terminal = view.finished().await;
        assert!(matches!(terminal.phase, Phase::Lost(Error::WebSocket(_))));
        assert_eq!(terminal.binding, Some(saved));
        assert!(terminal.repair.is_none());
        assert!(view.current().is_none());
        return;
    }
    let close = matches!(scenario, Scenario::Cleanup);
    if close {
        // Refill after the first count so the final pre-destroy scan also yields.
        assert!(owner.close().now_or_never().is_none());
        flush_events(&mut peer, 128, false).await;
        tokio::task::yield_now().await;
        assert!(worker.as_mut().now_or_never().is_none());
        assert_eq!(view.snapshot().phase, Phase::Closing);
        assert!(
            (1..128).contains(&queued()),
            "final scan must be in progress"
        );
    }
    let remaining = queued();
    flush_events(&mut peer, 24, true).await;
    assert_eq!(queued(), remaining + 25);
    // The reader confirmed expiry after the queue count and before resumption.
    let mut late = Box::pin(owner.create());
    assert!(late.as_mut().now_or_never().is_none());
    tokio::task::yield_now().await;
    let stopped = worker.as_mut().now_or_never().is_some();
    assert!(view.current().is_none(), "expired binding became current");
    let peer_end = async {
        let next = peer.next().await;
        assert!(
            matches!(next, None | Some(Err(_)) | Some(Ok(Message::Close(_)))),
            "stale command after expiry"
        );
    };
    let ((), (), created) = tokio::join!(
        async {
            if !stopped {
                worker.await
            }
        },
        peer_end,
        late
    );
    assert_eq!(created, Err(Error::Expired));
    assert_eq!(owner.close().await, Err(Error::Expired));
    let terminal = view.finished().await;
    assert_eq!(terminal.phase, Phase::Lost(Error::Expired));
    assert!(terminal.repair.is_none());
    println!(
        "close={close}, {remaining} original events left at refill, matching expiry confirmed, no binding or destroy"
    );
}

#[tokio::test]
async fn timeout_during_activation_scan_fences_late_creator() {
    timeout(Duration::from_secs(6), during_scan(Scenario::Activation))
        .await
        .unwrap();
}

#[tokio::test]
async fn timeout_during_cleanup_scan_blocks_destroy() {
    timeout(Duration::from_secs(6), during_scan(Scenario::Cleanup))
        .await
        .unwrap();
}

#[tokio::test]
async fn websocket_loss_fences_active_binding_before_owner_runs() {
    timeout(
        Duration::from_secs(6),
        during_scan(Scenario::LossWhileActive),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn websocket_loss_during_scan_prevents_activation() {
    timeout(
        Duration::from_secs(6),
        during_scan(Scenario::LossDuringScan),
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn expiry_orders_destroy_registration_grant_and_repair() {
    use crate::{
        protocol::{Operation, Response as ReplyFrame},
        transaction::{self, Completion, Limits, Table},
        transport::Failure,
    };
    let frame = |v: Value| ReplyFrame::decode(v.to_string().as_bytes()).unwrap();
    let session_id = SessionId::new(101).unwrap();
    for transport in [Transport::WebSocket, Transport::Rest] {
        for granted in [false, true] {
            let table = Table::new(Limits::default()).unwrap();
            let expiry = table.session_expiry();
            table.activate(1);
            let prepare = |op| {
                table.prepare(
                    1,
                    op,
                    &Credentials::default(),
                    Completion::Automatic,
                    Instant::now() + Duration::from_secs(5),
                    transport,
                )
            };
            let (create, _, ticket, _) = prepare(Operation::Create).unwrap();
            assert!(ticket.claim());
            let success = frame(
                json!({"janus":"success","transaction":create.transaction().as_str(),"data":{"id":101}}),
            );
            match transport {
                Transport::WebSocket => {
                    table.route(1, success);
                }
                Transport::Rest => {
                    ticket.direct(1, success);
                }
            }
            create.wait().await.unwrap();
            let destroy = || prepare(Operation::Destroy { session_id });
            let (pending, _, ticket, _) = destroy().unwrap();
            let transaction = pending.transaction().clone();
            let expired = || frame(json!({"janus":"timeout","session_id":101}));
            table.route(2, expired());
            table.route(1, frame(json!({"janus":"timeout","session_id":102})));
            if transport == Transport::Rest {
                table.poll(1,session_id,frame(json!({"janus":"error","transaction":"old","error":{"code":458,"reason":"test"}})));
            }
            assert!(!expiry.expired());
            if granted {
                assert!(ticket.claim());
            }
            match transport {
                Transport::WebSocket => {
                    table.route(1, expired());
                }
                Transport::Rest => {
                    table.poll(1, session_id, expired());
                }
            }
            assert!(expiry.expired());
            assert!(matches!(destroy(), Err(transaction::Error::Fenced)));
            if granted {
                // Expiry cannot turn a previously granted destroy into an unsent one.
                assert!(ticket.fail(Failure::Disconnected));
                assert!(matches!(
                    pending.wait().await,
                    Err(transaction::Error::Transport(
                        TransportError::UnknownOutcome(Failure::Disconnected)
                    ))
                ));
                let repairs = table.repairs();
                assert_eq!(repairs.len(), 1);
                assert_eq!(repairs[0].transaction, transaction);
                assert_eq!(repairs[0].kind, Kind::Destroy);
                assert_eq!(repairs[0].session, Some(session_id));
            } else {
                assert!(!ticket.claim());
                assert!(matches!(
                    pending.wait().await,
                    Err(transaction::Error::Fenced)
                ));
                assert!(table.repairs().is_empty());
            }
            assert_eq!(table.snapshot().pending, 0);
            assert_eq!(table.snapshot().bytes, 0);
            println!(
                "{transport:?} granted before timeout={granted}, later admission refused, repairs={}",
                table.repairs().len()
            );
        }
    }
}
