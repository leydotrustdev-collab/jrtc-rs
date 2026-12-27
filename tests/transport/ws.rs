use futures_util::{SinkExt, StreamExt};
use jrtc_rs::{
    auth::Credentials,
    protocol::{Error as ProtocolError, Operation, Request, Transaction},
    transport::{
        Failure, Prepared, SUBPROTOCOL, Transport, TransportError,
        ws::{Config, Connection, Error, Limits, Phase},
    },
};
use std::time::Duration;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::{Instant, timeout},
};
use tokio_rustls::rustls;
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request as Upgrade, Response as Reply},
        http::header::SEC_WEBSOCKET_PROTOCOL,
    },
};

const WAIT: Duration = Duration::from_secs(8);

async fn local() -> (TcpListener, Config) {
    let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("ws://{}/janus", server.local_addr().unwrap());
    let config = Config::new(&endpoint).unwrap();
    (server, config)
}

async fn upgrade<S: AsyncRead + AsyncWrite + Unpin>(io: S) -> WebSocketStream<S> {
    accept_hdr_async(io, |req: &Upgrade, mut response: Reply| {
        assert_eq!(req.uri().path(), "/janus");
        assert_eq!(req.headers()[SEC_WEBSOCKET_PROTOCOL], SUBPROTOCOL);
        response
            .headers_mut()
            .insert(SEC_WEBSOCKET_PROTOCOL, SUBPROTOCOL.parse().unwrap());
        Ok(response)
    })
    .await
    .unwrap()
}

async fn pair(server: &TcpListener, c: &mut Connection) -> (WebSocketStream<TcpStream>, u64) {
    timeout(WAIT, async {
        let peer = upgrade(server.accept().await.unwrap().0).await;
        let generation = c.wait_open().await.unwrap();
        (peer, generation)
    })
    .await
    .expect("open deadline")
}

async fn end(c: &mut Connection) -> Error {
    timeout(WAIT, async {
        loop {
            if let Phase::Stopped(error) = c.state().phase {
                return error.expect("unexpected clean exit");
            }
            c.changed().await;
        }
    })
    .await
    .expect("expected bounded termination")
}

fn ping() -> Prepared<'static> {
    Request {
        transaction: Transaction::new("probe").unwrap(),
        operation: Operation::Ping,
    }
    .encode(Transport::WebSocket, &Credentials::default())
    .unwrap()
}

async fn joined(c: &mut Connection) {
    timeout(WAIT, c.shutdown()).await.unwrap().unwrap();
    let stats = c.monitor().snapshot();
    assert_eq!((stats.tasks, stats.workers), (0, 0));
    assert_eq!((stats.inbound.bytes, stats.outbound.bytes), (0, 0));
    assert_eq!((stats.inbound.items, stats.outbound.items), (0, 0));
}

#[tokio::test]
async fn ordinary_handshake_round_trip_and_disconnect() {
    let (server, cfg) = local().await;
    let mut c = Connection::start(cfg).unwrap();
    let (mut peer, g) = pair(&server, &mut c).await;
    let receipt = c
        .writer()
        .try_send(g, ping(), Instant::now() + WAIT)
        .unwrap();
    let sent = timeout(WAIT, peer.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(
        sent.into_text().unwrap().as_str(),
        std::str::from_utf8(ping().body().unwrap()).unwrap()
    );
    receipt.wait().await.unwrap();
    let pong = r#"{"janus":"pong","transaction":"probe"}"#;
    peer.send(Message::text(pong)).await.unwrap();
    let frame = timeout(WAIT, c.recv()).await.unwrap().unwrap();
    assert_eq!(frame.generation, g);
    assert_eq!(frame.as_bytes(), pong.as_bytes());
    drop(peer);
    assert_eq!(end(&mut c).await, Error::Disconnected);
    assert_eq!(
        c.writer().try_send(g, ping(), Instant::now() + WAIT).err(),
        Some(TransportError::Unsent(Failure::Disconnected))
    );
    joined(&mut c).await;
}

#[tokio::test]
async fn peer_close_is_acknowledged_before_disconnect() {
    use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

    for code in [Some(CloseCode::Normal), None] {
        let (server, cfg) = local().await;
        let mut c = Connection::start(cfg).unwrap();
        let (mut peer, g) = pair(&server, &mut c).await;
        let close = Message::Close(code.map(|code| CloseFrame {
            code,
            reason: "".into(),
        }));
        peer.send(close.clone()).await.unwrap();
        let reply = timeout(WAIT, peer.next()).await.unwrap().unwrap().unwrap();
        assert_eq!(reply, close);
        assert_eq!(end(&mut c).await, Error::Disconnected);
        assert_eq!(
            c.writer().try_send(g, ping(), Instant::now() + WAIT).err(),
            Some(TransportError::Unsent(Failure::Disconnected))
        );
        joined(&mut c).await;
    }
}

#[tokio::test]
async fn exact_subprotocol_is_mandatory() {
    for selection in [
        None,
        Some("wrong"),
        Some("janus-protocol, other"),
        Some(SUBPROTOCOL),
    ] {
        let (server, cfg) = local().await;
        let mut c = Connection::start(cfg).unwrap();
        let (socket, _) = timeout(WAIT, server.accept()).await.unwrap().unwrap();
        let _peer = accept_hdr_async(socket, move |_: &Upgrade, mut r: Reply| {
            if let Some(value) = selection {
                r.headers_mut()
                    .insert(SEC_WEBSOCKET_PROTOCOL, value.parse().unwrap());
                if value == SUBPROTOCOL {
                    r.headers_mut()
                        .append(SEC_WEBSOCKET_PROTOCOL, value.parse().unwrap());
                }
            }
            Ok(r)
        })
        .await
        .unwrap();
        assert_eq!(end(&mut c).await, Error::Handshake);
        assert_eq!(c.state().generation, 0);
        joined(&mut c).await;
    }
}

#[tokio::test]
async fn malformed_text_and_binary_fail_closed() {
    for (msg, err) in [
        (
            Message::text("{"),
            Error::Protocol(ProtocolError::InvalidMessage),
        ),
        (Message::binary(vec![0, 1, 2]), Error::InvalidFrame),
    ] {
        let (server, cfg) = local().await;
        let mut c = Connection::start(cfg).unwrap();
        let (mut peer, _) = pair(&server, &mut c).await;
        peer.send(msg).await.unwrap();
        assert_eq!(end(&mut c).await, err);
        assert!(c.recv().await.is_none());
        joined(&mut c).await;
    }
}

#[tokio::test]
async fn writer_rejects_expiry_and_saturation_before_io() {
    for (items, bytes) in [(2, 4096), (4, ping().body().unwrap().len() * 2)] {
        let (server, mut cfg) = local().await;
        cfg.outbound = Limits { items, bytes };
        let mut c = Connection::start(cfg).unwrap();
        let (_peer, g) = pair(&server, &mut c).await;
        let writer = c.writer();
        assert_eq!(
            writer.try_send(g, ping(), Instant::now()).err(),
            Some(TransportError::Unsent(Failure::Timeout))
        );
        // Single-thread runtime, no yield during admission.
        let a = writer.try_send(g, ping(), Instant::now() + WAIT).unwrap();
        let b = writer.try_send(g, ping(), Instant::now() + WAIT).unwrap();
        assert_eq!(
            writer.try_send(g, ping(), Instant::now() + WAIT).err(),
            Some(TransportError::Unsent(Failure::Overloaded))
        );
        let peak = c.monitor().snapshot().outbound;
        assert_eq!(peak.peak_items, 2);
        assert_eq!(peak.peak_bytes, 2 * ping().body().unwrap().len());
        joined(&mut c).await;
        for receipt in [a, b] {
            assert!(matches!(
                receipt.wait().await,
                Err(TransportError::Unsent(_))
            ));
        }
    }
}

async fn tls_pair(
    identity: &str,
    trust: bool,
    versions: &[&'static rustls::SupportedProtocolVersion],
) -> (
    Connection,
    std::io::Result<tokio_rustls::server::TlsStream<TcpStream>>,
) {
    use tokio_rustls::{
        TlsAcceptor,
        rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer},
    };
    let (server, _) = local().await;
    let generated = rcgen::generate_simple_self_signed(vec![identity.to_string()]).unwrap();
    let der = generated.cert.der().clone();
    let key = PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der());
    #[expect(
        deprecated,
        reason = "mirror the client's pinned conventional TLS provider"
    )]
    let provider = tokio_rustls::rustls::crypto::ring::default_provider();
    let tls = ServerConfig::builder_with_provider(provider.into())
        .with_protocol_versions(versions)
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![der.clone()], key.into())
        .unwrap();
    let acceptor = TlsAcceptor::from(std::sync::Arc::new(tls));
    let mut cfg = Config::new(&format!("wss://{}/janus", server.local_addr().unwrap())).unwrap();
    if trust {
        cfg = cfg.with_root(der.to_vec()).unwrap();
    }
    let c = Connection::start(cfg).unwrap();
    let (socket, _) = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    let server_side = timeout(WAIT, acceptor.accept(socket)).await.unwrap();
    (c, server_side)
}

async fn assert_tls_close_notify(version: &'static rustls::SupportedProtocolVersion) {
    use tokio_tungstenite::tungstenite::protocol::{CloseFrame, frame::coding::CloseCode};

    let (mut c, server_side) = tls_pair("127.0.0.1", true, &[version]).await;
    let tls = server_side.unwrap();
    assert_eq!(tls.get_ref().1.protocol_version(), Some(version.version));
    let mut peer = timeout(WAIT, upgrade(tls)).await.unwrap();
    assert_eq!(timeout(WAIT, c.wait_open()).await.unwrap().unwrap(), 1);

    let close = Message::Close(Some(CloseFrame {
        code: CloseCode::Normal,
        reason: "".into(),
    }));
    peer.send(close.clone()).await.unwrap();
    let reply = timeout(WAIT, peer.next()).await.unwrap().unwrap().unwrap();
    assert_eq!(reply, close);

    // Read the TLS stream directly. WebSocket EOF alone cannot establish
    // that the client sent close_notify before dropping the socket.
    let mut byte = [0u8; 1];
    let eof = timeout(WAIT, peer.get_mut().read(&mut byte))
        .await
        .expect("TLS shutdown timed out")
        .expect("missing TLS close_notify after WebSocket Close");
    assert_eq!(eof, 0);
    assert_eq!(end(&mut c).await, Error::Disconnected);
    joined(&mut c).await;
}

#[tokio::test]
async fn tls12_peer_close_sends_close_notify() {
    assert_tls_close_notify(&rustls::version::TLS12).await;
}

#[tokio::test]
async fn tls13_peer_close_sends_close_notify() {
    assert_tls_close_notify(&rustls::version::TLS13).await;
}

#[tokio::test]
async fn tls_accepts_only_a_trusted_matching_certificate() {
    for (identity, trust, ok) in [
        ("127.0.0.1", true, true),
        ("127.0.0.1", false, false),
        ("unrelated.invalid", true, false),
    ] {
        let (mut c, server_side) = tls_pair(identity, trust, rustls::DEFAULT_VERSIONS).await;
        if ok {
            let mut peer = upgrade(server_side.unwrap()).await;
            assert_eq!(timeout(WAIT, c.wait_open()).await.unwrap().unwrap(), 1);
            peer.send(Message::text(r#"{"janus":"ack"}"#))
                .await
                .unwrap();
            assert_eq!(
                timeout(WAIT, c.recv()).await.unwrap().unwrap().generation,
                1
            );
        } else {
            assert_eq!(end(&mut c).await, Error::Tls);
            assert_eq!(c.state().generation, 0);
        }
        joined(&mut c).await;
    }
}

#[tokio::test]
async fn fragmented_limit_is_aggregate_and_inclusive() {
    use tokio_tungstenite::tungstenite::protocol::frame::{
        Frame,
        coding::{Data, OpCode},
    };
    for extra in [0, 1] {
        let (server, mut cfg) = local().await;
        let cap = 256 * 1024;
        cfg.max_message_bytes = cap;
        let mut c = Connection::start(cfg).unwrap();
        let (mut peer, _) = pair(&server, &mut c).await;
        let mut first = br#"{"janus":"ack"}"#.to_vec();
        first.resize(cap / 2, b' ');
        let start = Frame::message(first, OpCode::Data(Data::Text), false);
        let last = Frame::message(
            vec![b' '; cap / 2 + extra],
            OpCode::Data(Data::Continue),
            true,
        );
        peer.send(Message::Frame(start)).await.unwrap();
        peer.send(Message::Frame(last)).await.unwrap();
        if extra == 0 {
            assert_eq!(
                timeout(WAIT, c.recv())
                    .await
                    .unwrap()
                    .unwrap()
                    .as_bytes()
                    .len(),
                cap
            );
            assert_eq!(c.monitor().snapshot().inbound.peak_bytes, cap);
        } else {
            assert_eq!(end(&mut c).await, Error::Protocol(ProtocolError::Limit));
            assert_eq!(c.monitor().snapshot().inbound.peak_items, 0);
        }
        joined(&mut c).await;
        println!(
            "fragment bytes={} admitted_peak={} live_workers={}",
            cap + extra,
            c.monitor().snapshot().inbound.peak_bytes,
            c.monitor().snapshot().workers
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn repeated_bursts_drain_in_order_without_growing_the_worker_set() {
    let (server, cfg) = local().await;
    let mut c = Connection::start(cfg).unwrap();
    let (mut peer, g) = pair(&server, &mut c).await;
    let frame = |id: usize| format!(r#"{{"janus":"ack","transaction":"{id:04}"}}"#);
    timeout(WAIT, async {
        for base in (0..4096).step_by(64) {
            for i in base..base + 64 {
                peer.feed(Message::text(frame(i))).await.unwrap();
            }
            peer.flush().await.unwrap();
            for i in base..base + 64 {
                let received = c.recv().await.unwrap();
                assert_eq!(received.generation, g);
                assert_eq!(received.as_bytes(), frame(i).as_bytes());
            }
            let current = c.monitor().snapshot();
            assert_eq!((current.inbound.items, current.inbound.bytes), (0, 0));
            assert_eq!((current.tasks, current.workers), (1, 2));
        }
    })
    .await
    .expect("draining bursts");
    joined(&mut c).await;
    let stats = c.monitor().snapshot();
    assert_eq!(
        (stats.peak_tasks, stats.peak_workers, stats.overloads),
        (1, 2, 0)
    );
    assert!(stats.inbound.peak_items <= 64);
    assert!(stats.inbound.peak_bytes <= 64 * frame(0).len());
    println!("drained=4096 windows=64 after_join={stats:?}");
}

#[tokio::test]
async fn stalled_consumer_burst_is_bounded_and_observable() {
    let data = r#"{"janus":"ack"}"#;
    for (items, bytes) in [(4, 1024), (128, 4 * data.len())] {
        let (server, mut cfg) = local().await;
        cfg.inbound = Limits { items, bytes };
        let mut c = Connection::start(cfg).unwrap();
        let (mut peer, _) = pair(&server, &mut c).await;
        // Feed the entire burst into the mock peer's write buffer without
        // awaiting a consumer or allocating a task per message.
        for _ in 0..4096 {
            peer.feed(Message::text(data)).await.unwrap();
        }
        timeout(WAIT, peer.flush()).await.unwrap().unwrap();
        assert_eq!(end(&mut c).await, Error::Overloaded);
        let peak = c.monitor().snapshot();
        assert_eq!(
            (peak.inbound.peak_items, peak.inbound.peak_bytes),
            (4, 4 * data.len())
        );
        assert_eq!(
            (peak.peak_tasks, peak.peak_workers, peak.overloads),
            (1, 2, 1)
        );
        joined(&mut c).await;
        println!(
            "burst=4096 limits={items}/{bytes} after_join={:?}",
            c.monitor().snapshot()
        );
    }
}

#[tokio::test]
async fn open_and_control_pong_deadlines_are_independent() {
    let (server, mut cfg) = local().await;
    cfg.open_timeout = Duration::from_millis(300);
    let mut c = Connection::start(cfg).unwrap();
    let _silent = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    assert_eq!(end(&mut c).await, Error::OpenTimeout);
    joined(&mut c).await;

    let (server, mut cfg) = local().await;
    cfg.ping_interval = Duration::from_millis(60);
    cfg.ping_timeout = Duration::from_millis(300);
    let mut c = Connection::start(cfg).unwrap();
    let (mut peer, _) = pair(&server, &mut c).await;
    for _ in 0..2 {
        assert!(matches!(
            timeout(WAIT, peer.next()).await.unwrap(),
            Some(Ok(Message::Ping(_)))
        ));
        peer.flush().await.unwrap();
    }
    // Stop reading. Janus data traffic does not answer a WebSocket ping.
    peer.send(Message::text(r#"{"janus":"pong"}"#))
        .await
        .unwrap();
    assert_eq!(end(&mut c).await, Error::PingTimeout);
    joined(&mut c).await;
}

#[tokio::test]
async fn reconnect_fences_old_writer_and_never_replays() {
    let (server, mut cfg) = local().await;
    cfg.reconnects = 1;
    cfg.backoff = Duration::from_millis(20);
    let mut c = Connection::start(cfg).unwrap();
    let (peer, g) = pair(&server, &mut c).await;
    let writer = c.writer();
    drop(peer);
    let (mut peer, h) = pair(&server, &mut c).await;
    assert_eq!(h, g + 1);
    assert_eq!(
        writer.try_send(g, ping(), Instant::now() + WAIT).err(),
        Some(TransportError::Unsent(Failure::Disconnected))
    );
    assert!(
        timeout(Duration::from_millis(80), peer.next())
            .await
            .is_err()
    );
    let ok = writer.try_send(h, ping(), Instant::now() + WAIT).unwrap();
    assert!(matches!(
        timeout(WAIT, peer.next()).await.unwrap(),
        Some(Ok(Message::Text(_)))
    ));
    ok.wait().await.unwrap();
    drop(peer);
    assert_eq!(end(&mut c).await, Error::Disconnected);
    joined(&mut c).await;
    assert_eq!(c.monitor().snapshot().retries, 1);
    assert_eq!(c.monitor().snapshot().peak_workers, 2);
}

#[tokio::test]
async fn shutdown_interrupts_stalled_reader_open_and_recovery() {
    let (server, mut cfg) = local().await;
    cfg.open_timeout = Duration::from_secs(60);
    let mut c = Connection::start(cfg).unwrap();
    let _pending = timeout(WAIT, server.accept()).await.unwrap().unwrap();
    joined(&mut c).await;
    joined(&mut c).await;

    let (server, mut cfg) = local().await;
    cfg.reconnects = 2;
    cfg.backoff = Duration::from_secs(5);
    let mut c = Connection::start(cfg).unwrap();
    let (peer, _) = pair(&server, &mut c).await;
    drop(peer);
    timeout(WAIT, async {
        while c.monitor().snapshot().retries == 0 {
            c.changed().await;
        }
    })
    .await
    .unwrap();
    joined(&mut c).await;

    let (server, cfg) = local().await;
    let mut c = Connection::start(cfg).unwrap();
    let (mut peer, _) = pair(&server, &mut c).await;
    // A non-final fragment and no subsequent frame leave the reader waiting.
    use tokio_tungstenite::tungstenite::protocol::frame::{
        Frame,
        coding::{Data, OpCode},
    };
    peer.send(Message::Frame(Frame::message(
        vec![b' '; 65536],
        OpCode::Data(Data::Text),
        false,
    )))
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(c.monitor().snapshot().workers, 2);
    joined(&mut c).await;
    println!("partial read shutdown: {:?}", c.monitor().snapshot());
}

#[tokio::test]
async fn stalled_remote_reader_cannot_keep_writes_alive_after_shutdown() {
    blocked_writer(Stop::Shutdown).await;
}

#[tokio::test]
async fn stalled_write_is_ambiguous_at_deadline() {
    blocked_writer(Stop::WriteTimeout).await;
}

#[tokio::test]
async fn stalled_peer_close_is_bounded_and_interruptible() {
    blocked_writer(Stop::CloseTimeout).await;
    blocked_writer(Stop::CancelClose).await;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    Shutdown,
    WriteTimeout,
    CloseTimeout,
    CancelClose,
}

async fn blocked_writer(stop: Stop) {
    use jrtc_rs::protocol::{HandleId, Object, SessionId};
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.set_recv_buffer_size(1024).unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let server = socket.listen(1).unwrap();
    let mut cfg = Config::new(&format!("ws://{}/janus", server.local_addr().unwrap())).unwrap();
    if matches!(stop, Stop::WriteTimeout | Stop::CloseTimeout) {
        cfg.write_timeout = Duration::from_millis(750);
    }
    let mut c = Connection::start(cfg).unwrap();
    let (mut stalled, g) = pair(&server, &mut c).await;
    let mut body = Object::new();
    body.insert("pad".into(), "x".repeat(900_000).into());
    let mut req = Request {
        transaction: Transaction::new("send").unwrap(),
        operation: Operation::Message {
            session_id: SessionId::new(1).unwrap(),
            handle_id: HandleId::new(2).unwrap(),
            body,
            jsep: None,
        },
    };
    let mut receipts = Vec::new();
    for i in 0..4 {
        req.transaction = Transaction::new(format!("send{i}")).unwrap();
        let frame = req
            .encode(Transport::WebSocket, &Credentials::default())
            .unwrap();
        receipts.push(
            c.writer()
                .try_send(g, frame, Instant::now() + WAIT)
                .unwrap(),
        );
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let live = c.monitor().snapshot();
    assert!(live.outbound.items > 0);
    assert!(live.outbound.peak_bytes <= 4 * 1024 * 1024);
    if matches!(stop, Stop::CloseTimeout | Stop::CancelClose) {
        // Send Close without draining the peer's receive window. The actor
        // must cut off writes even while its reply is blocked in the codec.
        stalled.send(Message::Close(None)).await.unwrap();
        timeout(WAIT, async {
            while c.monitor().snapshot().outbound.items != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(c.monitor().snapshot().tasks, 1);
        assert_eq!(c.monitor().snapshot().workers, 0);
        assert_eq!(
            c.writer().try_send(g, ping(), Instant::now() + WAIT).err(),
            Some(TransportError::Unsent(Failure::Disconnected))
        );
    }
    if stop == Stop::CloseTimeout {
        // The old generation cannot be handed out during its final flush.
        assert_eq!(
            timeout(WAIT, c.wait_open()).await.unwrap(),
            Err(Error::WriteTimeout)
        );
    } else if stop == Stop::WriteTimeout {
        assert_eq!(end(&mut c).await, Error::WriteTimeout);
    }
    joined(&mut c).await;
    if stop == Stop::CancelClose {
        assert_eq!(c.state().phase, Phase::Stopped(None));
    }
    let mut ambiguous = 0;
    for r in receipts {
        match timeout(WAIT, r.wait()).await.unwrap() {
            Ok(()) | Err(TransportError::Unsent(_)) => {}
            Err(TransportError::UnknownOutcome(reason)) => {
                let expected = if stop == Stop::WriteTimeout {
                    Failure::Timeout
                } else {
                    Failure::Disconnected
                };
                assert_eq!(reason, expected);
                ambiguous += 1;
            }
        }
    }
    assert_eq!(ambiguous, 1);
    println!(
        "blocked writer stop={stop:?} before={live:?}, after={:?}",
        c.monitor().snapshot()
    );
}

#[tokio::test]
async fn owner_drop_cancels_even_with_a_live_sender() {
    let (server, cfg) = local().await;
    let mut c = Connection::start(cfg).unwrap();
    let (_peer, g) = pair(&server, &mut c).await;
    let writer = c.writer();
    let monitor = c.monitor();
    drop(c);
    assert_eq!(
        writer.try_send(g, ping(), Instant::now() + WAIT).err(),
        Some(TransportError::Unsent(Failure::Disconnected))
    );
    timeout(WAIT, async {
        while monitor.snapshot().tasks != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(monitor.snapshot().workers, 0);
    assert_eq!(
        writer.try_send(g, ping(), Instant::now() + WAIT).err(),
        Some(TransportError::Unsent(Failure::Disconnected))
    );
}

#[tokio::test]
async fn unsafe_endpoints_and_invalid_budgets_are_rejected() {
    for endpoint in [
        "ws://192.0.2.1/",
        "http://127.0.0.1/",
        "wss://user@example.invalid/",
        "wss://example.invalid/?private",
        "wss://example.invalid/#fragment",
        "ws://127.0.0.1:0/",
        "wss://example.invalid:99999/",
        "wss://example.invalid:abc/",
    ] {
        assert!(matches!(Config::new(endpoint), Err(Error::Configuration)));
    }
    let mut cfg = Config::new("wss://example.invalid/private-path").unwrap();
    assert!(!format!("{cfg:?}").contains("private-path"));
    cfg.inbound.items += 1;
    assert!(matches!(Connection::start(cfg), Err(Error::Configuration)));
    let (_, mut cfg) = local().await;
    cfg.ping_timeout = Duration::ZERO;
    assert!(matches!(Connection::start(cfg), Err(Error::Configuration)));
}

#[tokio::test]
async fn oversized_upgrade_and_redirect_are_rejected_without_retry() {
    for reply in [
        vec![b'x'; 16 * 1024],
        b"HTTP/1.1 302 Found\r\nLocation: /elsewhere\r\n\r\n".to_vec(),
    ] {
        let (server, mut cfg) = local().await;
        cfg.reconnects = 1;
        let mut c = Connection::start(cfg).unwrap();
        let (mut peer, _) = timeout(WAIT, server.accept()).await.unwrap().unwrap();
        let mut request = [0; 512];
        assert!(
            timeout(WAIT, peer.read(&mut request))
                .await
                .unwrap()
                .unwrap()
                > 0
        );
        peer.write_all(&reply).await.unwrap();
        assert_eq!(end(&mut c).await, Error::Handshake);
        assert_eq!(c.monitor().snapshot().retries, 0);
        joined(&mut c).await;
    }
}

#[tokio::test]
async fn control_ping_is_answered_and_invalid_utf8_is_a_wire_error() {
    let (server, cfg) = local().await;
    let mut c = Connection::start(cfg).unwrap();
    let (mut peer, _) = pair(&server, &mut c).await;
    peer.send(Message::Ping(vec![1, 2].into())).await.unwrap();
    assert_eq!(
        timeout(WAIT, peer.next()).await.unwrap().unwrap().unwrap(),
        Message::Pong(vec![1, 2].into())
    );
    peer.get_mut().write_all(&[0x81, 1, 0xff]).await.unwrap();
    assert_eq!(end(&mut c).await, Error::InvalidFrame);
    joined(&mut c).await;
}

#[tokio::test]
async fn expiration_after_admission_skips_send_and_cancelled_shutdown_can_resume() {
    let (server, cfg) = local().await;
    let mut c = Connection::start(cfg).unwrap();
    let (mut peer, g) = pair(&server, &mut c).await;
    let writer = c.writer();
    tokio::time::pause();
    let receipt = writer
        .try_send(g, ping(), Instant::now() + Duration::from_secs(1))
        .unwrap();
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(
        receipt.wait().await,
        Err(TransportError::Unsent(Failure::Timeout))
    );
    tokio::time::resume();
    assert!(
        timeout(Duration::from_millis(50), peer.next())
            .await
            .is_err()
    );
    tokio::select! {
        biased;
        _ = c.shutdown() => panic!("owner must wait for the supervisor"),
        _ = std::future::ready(()) => {}
    }
    assert_eq!(
        writer.try_send(g, ping(), Instant::now() + WAIT).err(),
        Some(TransportError::Unsent(Failure::Disconnected))
    );
    joined(&mut c).await;
    assert_eq!(c.state().phase, Phase::Stopped(None));
}
