use super::*;
use jrtc_rs::{
    auth::Credentials,
    protocol::{Error as Protocol, MAX_BYTES},
    transaction::Error,
    transport::{Failure, TransportError, http::Error as HttpError},
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{ServerConfig, pki_types::PrivatePkcs8KeyDer},
};

#[tokio::test]
async fn reject_unsafe_endpoints_and_invalid_budgets() {
    for endpoint in [
        "http://example.invalid/janus",
        "http://localhost/janus",
        "http://127.0.0.1:0/janus",
        "http://127.0.0.1:65536/janus",
        "https://key@example.invalid/janus",
        "https://example.invalid/janus?token=fixture",
        "https://example.invalid/janus#x",
        "https://example.invalid/../admin",
        "https://example.invalid/a%2fb",
        "ws://127.0.0.1/",
        "https://example.invalid//janus",
    ] {
        assert!(matches!(
            Config::new(endpoint),
            Err(HttpError::Configuration)
        ));
    }
    for n in 0..6 {
        let (_, mut cfg) = local().await;
        match n {
            0 => cfg.commands = 9,
            1 => cfg.max_events = 0,
            2 => cfg.max_events = 17,
            3 => cfg.poll_timeout = Duration::ZERO,
            4 => cfg.event_bytes = 0,
            _ => cfg.event_items = 257,
        }
        assert!(matches!(Client::start(cfg), Err(HttpError::Configuration)));
    }
    let (_, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    assert!(matches!(
        c.submit(
            Operation::Claim { session_id: sid() },
            Completion::Automatic,
            Instant::now() + WAIT
        ),
        Err(Error::InvalidPolicy)
    ));
    assert_eq!(
        c.set_credentials(&Credentials::new(Some(&"x".repeat(1025)), None).unwrap()),
        Err(HttpError::Limit)
    );
    assert_eq!(c.snapshot().pending, 0);
    c.shutdown().await.unwrap();
}

#[tokio::test]
async fn credentials_scoped_and_rotated_only_at_dispatch() {
    let (server, cfg) = local().await;
    let mut c = Client::start(cfg).unwrap();
    let auth = Credentials::new(Some("a?&=/ +%"), Some("z#é")).unwrap();
    c.set_credentials(&auth).unwrap();
    let probe = submit(&c, Operation::Ping);
    let (mut post, path, b) = accept(&server).await;
    assert_eq!(path, "POST /janus HTTP/1.1");
    assert!(b.get("token").is_none() && b.get("apisecret").is_none());
    reply(
        &mut post,
        json!({"janus":"pong","transaction":b["transaction"]}),
    )
    .await;
    probe.wait().await.unwrap();
    let create = submit(&c, Operation::Create);
    let (mut post, path, b) = accept(&server).await;
    assert_eq!(path, "POST /janus HTTP/1.1");
    assert!(b["token"] == "a?&=/ +%" && b["apisecret"] == "z#é");
    reply(
        &mut post,
        json!({"janus":"success","transaction":b["transaction"],"data":{"id":101}}),
    )
    .await;
    create.wait().await.unwrap();
    let (mut poll, path, _) = accept(&server).await;
    assert!(
        path == "GET /janus/101?rid=1&maxev=16&token=a%3F%26%3D%2F%20%2B%25&apisecret=z%23%C3%A9 HTTP/1.1"
    );
    c.set_credentials(&Credentials::new(Some("rotated"), None).unwrap())
        .unwrap();
    reply(&mut poll, json!({"janus":"keepalive"})).await;
    let (_poll, path, _) = accept(&server).await;
    assert!(path == "GET /janus/101?rid=2&maxev=16&token=rotated HTTP/1.1");
    let info = submit(&c, Operation::Info);
    let (mut get, url, body) = accept(&server).await;
    assert_eq!(url, "GET /janus/info HTTP/1.1");
    assert_eq!(body, Value::Null);
    let info_reply: Value =
        serde_json::from_str(include_str!("../../docs/baseline/fixtures/v1/info.json")).unwrap();
    reply(
        &mut get,
        info_reply["REST"]["deliveries"][0]["payload"].clone(),
    )
    .await;
    info.wait().await.unwrap();
    assert!(!format!("{auth:?} {c:?}").contains("rotated"));
    c.shutdown().await.unwrap();
}

#[tokio::test]
async fn refuses_post_redirect_without_resending_credentials() {
    let (server, cfg) = local().await;
    let (trap, _) = local().await;
    let mut c = Client::start(cfg).unwrap();
    c.set_credentials(&Credentials::new(Some("synthetic-marker"), None).unwrap())
        .unwrap();
    let request = submit(&c, Operation::Create);
    let (mut post, _, _) = accept(&server).await;
    let msg = format!(
        "HTTP/1.1 307 Temporary Redirect\r\nLocation: http://{}/capture\r\nContent-Length: 0\r\n\r\n",
        trap.local_addr().unwrap()
    );
    post.write_all(msg.as_bytes()).await.unwrap();
    let err = timeout(WAIT, request.wait()).await.unwrap().unwrap_err();
    assert!(matches!(
        err,
        Error::Transport(TransportError::UnknownOutcome(Failure::Disconnected))
    ));
    let diagnostic = format!("{err} {err:?} {c:?}");
    for marker in ["127.0.0.1", "synthetic-marker", "capture"] {
        assert!(!diagnostic.contains(marker));
    }
    assert!(
        timeout(Duration::from_millis(100), trap.accept())
            .await
            .is_err()
    );
    assert_eq!((c.snapshot().grants, c.snapshot().repairs), (1, 1));
    c.shutdown().await.unwrap();
}

#[tokio::test]
async fn secure_http_requires_both_name_and_trust() {
    for (identity, trust, ok) in [
        ("127.0.0.1", true, true),
        ("elsewhere.invalid", true, false),
        ("127.0.0.1", false, false),
    ] {
        let (server, _) = local().await;
        let generated = rcgen::generate_simple_self_signed(vec![identity.to_owned()]).unwrap();
        let der = generated.cert.der().clone();
        let key = PrivatePkcs8KeyDer::from(generated.signing_key.serialize_der());
        #[expect(deprecated, reason = "use the pinned provider from the transport")]
        let provider = tokio_rustls::rustls::crypto::ring::default_provider();
        let tls = ServerConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![der.clone()], key.into())
            .unwrap();
        let acceptor = TlsAcceptor::from(std::sync::Arc::new(tls));
        let mut cfg =
            Config::new(&format!("https://{}/janus", server.local_addr().unwrap())).unwrap();
        if trust {
            cfg = cfg.with_root(der.to_vec()).unwrap();
        }
        let mut c = Client::start(cfg).unwrap();
        let p = submit(&c, Operation::Ping);
        let stream = timeout(WAIT, server.accept()).await.unwrap().unwrap().0;
        let server_side = timeout(WAIT, acceptor.accept(stream)).await.unwrap();
        if ok {
            let mut tls = server_side.unwrap();
            let (_, b) = read(&mut tls).await;
            reply(
                &mut tls,
                json!({"janus":"pong","transaction":b["transaction"]}),
            )
            .await;
            assert!(matches!(p.wait().await, Ok(Outcome::Completed(_))));
        } else {
            assert!(server_side.is_err());
            assert!(matches!(
                p.wait().await,
                Err(Error::Transport(TransportError::Unsent(
                    Failure::Disconnected
                )))
            ));
            assert_eq!(c.snapshot().grants, 0);
        }
        c.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn malformed_oversize_and_wrong_scope_poll_fail_closed() {
    for (case, reason) in [
        (0, HttpError::Limit),
        (1, HttpError::Limit),
        (2, HttpError::Protocol(Protocol::InvalidId)),
        (3, HttpError::Protocol(Protocol::InvalidMessage)),
        (4, HttpError::Limit),
        (5, HttpError::Overloaded),
    ] {
        let (server, mut cfg) = local().await;
        if case == 5 {
            cfg.event_bytes = 1;
        }
        let mut c = Client::start(cfg).unwrap();
        let mut poll = create(&server, &c).await;
        match case {
            0 => poll
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 1048577\r\n\r\n")
                .await
                .unwrap(),
            1 => reply(&mut poll, json!(vec![json!({"janus":"keepalive"}); 17])).await,
            2 => {
                reply(
                    &mut poll,
                    json!({"janus":"webrtcup","session_id":102,"sender":202}),
                )
                .await
            }
            3 => reply(&mut poll, json!({"janus":"event","session_id":101})).await,
            4 => {
                poll.write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n100001\r\n")
                    .await
                    .unwrap();
                poll.write_all(&vec![b' '; MAX_BYTES + 1]).await.unwrap();
                let _ = poll.write_all(b"\r\n0\r\n\r\n").await;
            }
            _ => {
                reply(
                    &mut poll,
                    json!({"janus":"webrtcup","session_id":101,"sender":202}),
                )
                .await
            }
        }
        assert_eq!(timeout(WAIT, c.recv()).await.unwrap().unwrap_err(), reason);
        assert_eq!(c.snapshot().pending, 0);
        c.shutdown().await.unwrap();
    }
}
