use jrtc_rs::{
    auth::Credentials,
    protocol::{HandleId, Operation, Poll, PollReply, Request, Response, SessionId, Transaction},
    transport::{Route, Transport},
};
use serde_json::{Value, json};
use std::{fs, path::Path};

fn bytes(value: &Value) -> Vec<u8> {
    serde_json::to_vec(value).unwrap()
}

fn json_body(body: &[u8]) -> Value {
    serde_json::from_slice(body).unwrap()
}

#[test]
fn browser_decimal_strings_round_trip_through_numeric_janus_ids() {
    // Only this external fixture adapter speaks browser strings.
    fn decimal(value: &Value) -> Option<u64> {
        let text = value.as_str()?;
        let id = text.parse::<u64>().ok()?;
        (id.to_string() == text).then_some(id)
    }
    let session = |value: &Value| SessionId::new(decimal(value)?).ok();
    for bad in [
        json!("0"),
        json!(1),
        json!(null),
        json!("18446744073709551616"),
    ] {
        assert!(session(&bad).is_none());
    }
    let browser: Value = serde_json::from_str(include_str!("fixtures/browser-ids.json")).unwrap();
    let session_id = session(&browser["session_id"]).unwrap();
    let handle_id = HandleId::new(decimal(&browser["handle_id"]).unwrap()).unwrap();
    let request = Request {
        transaction: Transaction::new("large").unwrap(),
        operation: Operation::Detach {
            session_id,
            handle_id,
        },
    };
    let wire = request
        .encode(Transport::WebSocket, &Credentials::default())
        .unwrap();
    let numeric = json_body(wire.body().unwrap());
    assert_eq!(
        numeric,
        json!({"janus":"detach","transaction":"large",
        "session_id":9007199254740993_u64,"handle_id":u64::MAX})
    );
    let Operation::Detach {
        session_id,
        handle_id,
    } = Request::decode(wire.body().unwrap()).unwrap().operation
    else {
        panic!()
    };
    assert_eq!(
        json!({"session_id":session_id.get().to_string(),
        "handle_id":handle_id.get().to_string()}),
        browser
    );
}

fn rest_path(route: Route) -> String {
    match route {
        Route::Root => "/janus".into(),
        Route::Info => "/janus/info".into(),
        Route::Session(s) => format!("/janus/{}", s.get()),
        Route::Handle(s, h) => format!("/janus/{}/{}", s.get(), h.get()),
        Route::Poll {
            session_id,
            rid,
            maxev,
        } => format!("/janus/{}?rid={rid}&maxev={maxev}", session_id.get()),
        Route::WebSocket => panic!(),
    }
}

#[test]
fn frozen_requests_routes_and_deliveries() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/baseline/fixtures/v1");
    let credentials = Credentials::default();
    let mut counts = (0, 0, 0);
    for file in fs::read_dir(root).unwrap() {
        let file = file.unwrap();
        let trace = json_body(&fs::read(file.path()).unwrap());
        let rest = &trace["REST"]["request"];
        let http = if let Some(ws) = trace["WebSocket"].get("request") {
            let mut request = Request::decode(&bytes(ws)).unwrap();
            let frame = request.encode(Transport::WebSocket, &credentials).unwrap();
            assert_eq!(frame.route(), Route::WebSocket);
            assert_eq!(json_body(frame.body().unwrap()), *ws);
            if let Some(body) = rest.get("body") {
                request.transaction =
                    Transaction::new(body["transaction"].as_str().unwrap()).unwrap();
            }
            counts.0 += 1;
            request.encode(Transport::Rest, &credentials).unwrap()
        } else {
            let (rid, maxev) = if file.file_name() == "poll.json" {
                (1, 1)
            } else {
                (2, 16)
            };
            Poll::new(SessionId::new(101).unwrap(), rid, maxev)
                .unwrap()
                .prepare(&credentials)
        };
        let mut actual = json!({"path":rest_path(http.route()),"method":"GET"});
        if let Some(body) = http.body() {
            actual["body"] = json_body(body);
            actual["method"] = json!("POST");
        }
        assert_eq!(actual, *rest);
        counts.1 += 1;
        for transport in trace.as_object().unwrap().values() {
            for delivery in transport["deliveries"].as_array().unwrap() {
                let payload = &delivery["payload"];
                let input = bytes(payload);
                let output = if delivery["via"] == "poll" {
                    PollReply::decode(&input).unwrap().encode().unwrap()
                } else {
                    Response::decode(&input).unwrap().encode().unwrap()
                };
                assert_eq!(json_body(output.as_bytes()), *payload);
                counts.2 += 1;
            }
        }
    }
    assert_eq!(counts, (15, 17, 43));
}
