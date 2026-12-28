use super::*;
use jrtc_rs::{protocol::Request, transaction::Error};

// The frozen WS input supplies the typed operation with its resource IDs.
// Compare the actual HTTP request to the independent REST trace.
#[tokio::test]
async fn frozen_direct_and_async_rest_exchanges() {
    let fixtures =
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/baseline/fixtures/v1");
    let mut counts = [0; 3];
    for file in std::fs::read_dir(fixtures).unwrap() {
        let file = file.unwrap();
        let v: Value = serde_json::from_slice(&std::fs::read(file.path()).unwrap()).unwrap();
        let Some(input) = v["WebSocket"].get("request") else {
            continue;
        };
        let trace = &v["REST"];
        let op = Request::decode(input.to_string().as_bytes())
            .unwrap()
            .operation;
        let name = file.file_name();
        let mode = match name.to_str().unwrap() {
            "message.json" | "message-error.json" => Completion::Event {
                plugin: "example.invalid.fixture".into(),
                field: None,
            },
            "message-sync.json" => Completion::Synchronous("example.invalid.fixture".into()),
            _ => Completion::Automatic,
        };
        let (listener, mut cfg) = local().await;
        cfg.allow_claim = true;
        let mut c = Client::start(cfg).unwrap();
        let mut get = if input.get("session_id").is_some() && !matches!(op, Operation::Claim { .. })
        {
            Some(create(&listener, &c).await)
        } else {
            None
        };
        let p = c.submit(op, mode, Instant::now() + WAIT).unwrap();
        let (mut direct, line, body) = accept(&listener).await;
        let req = &trace["request"];
        assert_eq!(
            line,
            format!(
                "{} {} HTTP/1.1",
                req["method"].as_str().unwrap(),
                req["path"].as_str().unwrap()
            )
        );
        let mut expected = req["body"].clone();
        if !expected.is_null() {
            expected["transaction"] = json!(p.transaction().as_str());
        }
        assert_eq!(body, expected, "request {name:?}");
        let mut terminal = Value::Null;
        for frame in trace["deliveries"].as_array().unwrap() {
            let mut payload = frame["payload"].clone();
            if !body.is_null() {
                payload["transaction"] = body["transaction"].clone();
            }
            if terminal.is_null() {
                terminal = payload.clone();
            }
            match frame["via"].as_str().unwrap() {
                "poll" => {
                    reply(get.as_mut().unwrap(), payload).await;
                    timeout(WAIT, c.recv()).await.unwrap().unwrap();
                    assert!(p.stage().is_none());
                }
                "response" => reply(&mut direct, payload).await,
                _ => panic!("unexpected delivery"),
            }
        }
        let result = timeout(WAIT, p.wait()).await.unwrap();
        let response = match (terminal["janus"].as_str().unwrap(), result) {
            ("success" | "event" | "server_info" | "pong", Ok(Outcome::Completed(r))) => {
                counts[0] += 1;
                r
            }
            ("ack", Ok(Outcome::Acknowledged(r))) => {
                counts[1] += 1;
                r
            }
            ("error", Err(Error::Janus(r))) => {
                counts[2] += 1;
                r
            }
            _ => panic!("unexpected terminal shape {name:?}"),
        };
        assert_eq!(response.fields(), &terminal);
        c.shutdown().await.unwrap();
        assert_eq!((c.snapshot().pending, c.snapshot().bytes), (0, 0));
    }
    assert_eq!(counts, [10, 4, 1]);
    println!(
        "15 frozen HTTP exchanges: 10 completed, 4 acknowledged, 1 Janus error. All methods, paths, JSON bodies and terminal fields matched."
    );
}

#[tokio::test]
async fn poll_respects_negotiated_maxev_and_counts_each_renewal() {
    let (listener, mut cfg) = local().await;
    cfg.max_events = 1;
    let mut c = Client::start(cfg).unwrap();
    let request = submit(&c, Operation::Create);
    let (mut post, _, body) = accept(&listener).await;
    reply(
        &mut post,
        json!({"janus":"success","transaction":body["transaction"],"data":{"id":101}}),
    )
    .await;
    request.wait().await.unwrap();
    let idle: Value =
        serde_json::from_str(include_str!("../../docs/baseline/fixtures/v1/poll.json")).unwrap();
    let (mut p, path, _) = accept(&listener).await;
    assert_eq!(
        path,
        format!(
            "GET {} HTTP/1.1",
            idle["REST"]["request"]["path"].as_str().unwrap()
        )
    );
    reply(&mut p, idle["REST"]["deliveries"][0]["payload"].clone()).await;
    let (mut p, path, _) = accept(&listener).await;
    assert_eq!(path, "GET /janus/101?rid=2&maxev=1 HTTP/1.1");
    reply(&mut p, json!([{"janus":"keepalive"},{"janus":"keepalive"}])).await;
    assert!(matches!(
        timeout(WAIT, c.recv()).await.unwrap(),
        Err(jrtc_rs::transport::http::Error::Limit)
    ));
    c.shutdown().await.unwrap();
}
