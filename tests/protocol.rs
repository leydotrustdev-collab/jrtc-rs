use jrtc_rs::{
    auth::Credentials,
    protocol::{
        Candidate, Error, HandleId, MAX_BYTES, MAX_CANDIDATES, MAX_DEPTH, MAX_EVENTS, Operation,
        Poll, PollReply, Reply, Request, Response, SdpType, SessionId, Transaction, Trickle,
    },
    transport::{Failure, SUBPROTOCOL, Transport, TransportError},
};
use serde_json::{Value, json};

fn request(value: &Value) -> Result<Request, Error> {
    Request::decode(&serde_json::to_vec(value).unwrap())
}

fn response(value: &Value) -> Result<Response, Error> {
    Response::decode(&serde_json::to_vec(value).unwrap())
}

fn base(tag: &str) -> Value {
    json!({"janus":tag,"transaction":"t","session_id":1,"handle_id":2})
}

fn round_trip(value: &Value) {
    let encoded = request(value)
        .unwrap()
        .encode(Transport::WebSocket, &Credentials::default())
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Value>(encoded.body().unwrap()).unwrap(),
        *value
    );
}

#[test]
fn numeric_ids_are_nonzero_and_never_coerced() {
    assert_eq!(SessionId::new(0), Err(Error::InvalidId));
    assert_eq!(HandleId::new(0), Err(Error::InvalidId));
    for bad in [
        "0",
        "-1",
        "1.0",
        "1e0",
        "true",
        "null",
        r#""12""#,
        "[]",
        "{}",
        "18446744073709551616",
    ] {
        for name in ["session_id", "handle_id"] {
            let mut value = base("detach");
            value.as_object_mut().unwrap().remove(name);
            let raw = format!(r#"{{"{name}":{bad},{}"#, &value.to_string()[1..]);
            assert!(Request::decode(raw.as_bytes()).is_err(), "{name}={bad}");
        }
        for raw in [
            format!(r#"{{"janus":"success","data":{{"id":{bad}}}}}"#),
            format!(r#"{{"janus":"future","session_id":{bad}}}"#),
            format!(r#"{{"janus":"webrtcup","sender":{bad}}}"#),
        ] {
            assert!(Response::decode(raw.as_bytes()).is_err(), "{raw}");
        }
    }
    let value = json!({"janus":"success","session_id":u64::MAX,"sender":9007199254740993_u64,
        "data":{"id":u64::MAX}});
    let msg = response(&value).unwrap();
    assert_eq!(msg.session_id().unwrap().get(), u64::MAX);
    assert_eq!(msg.sender().unwrap().get(), 9007199254740993);
    assert!(matches!(msg.reply(),Reply::Success{id:Some(id),..} if id.get()==u64::MAX));
    assert_eq!(
        serde_json::from_slice::<Value>(msg.encode().unwrap().as_bytes()).unwrap(),
        value
    );
}

#[test]
fn reject_invalid_json_duplicate_keys_and_malformed_known_fields() {
    for raw in [
        &b"\xff"[..],
        b"{",
        b"null",
        b"[]",
        br#"{"janus":"ack"}{}"#,
        br#"{"janus":"ack","jan\u0075s":"pong"}"#,
        br#"{"janus":"ack","extra":{"key":1,"key":2}}"#,
    ] {
        assert!(Response::decode(raw).is_err());
        assert!(Request::decode(raw).is_err());
    }
    assert!(Request::decode(br#"{"janus":"create","transaction":"t","transaction":"u"}"#).is_err());
    for value in [
        json!({}),
        json!({"janus":""}),
        json!({"janus":false}),
        json!({"janus":"ack","transaction":3}),
        json!({"janus":"error","error":{"code":"458","reason":"no"}}),
        json!({"janus":"error","error":{"code":458,"reason":""}}),
        json!({"janus":"success","data":[]}),
        json!({"janus":"event","plugindata":{"plugin":"p","data":{}}}),
        json!({"janus":"event","sender":1,"plugindata":{"plugin":"","data":{}}}),
        json!({"janus":"event","sender":1,"plugindata":{"plugin":"p","data":[]}}),
        json!({"janus":"event","sender":1,"plugindata":{"plugin":"p","data":{}},"jsep":{"type":"answer"}}),
        json!({"janus":"trickle","sender":1,"candidate":{"completed":1}}),
        json!({"janus":"trickle","sender":1,"candidate":{"completed":true,"sdpMid":"0"}}),
        json!({"janus":"media","sender":1,"type":"audio","receiving":1}),
        json!({"janus":"media","sender":1,"type":{"audio":null},"receiving":true}),
        json!({"janus":"event","sender":1,"plugindata":{"plugin":"p","data":{}},"jsep":{"type":{"offer":null},"sdp":"x"}}),
        json!({"janus":"slowlink","sender":1,"uplink":false,"lost":-1}),
        json!({"janus":"server_info","plugins":{}}),
    ] {
        assert!(response(&value).is_err(), "{value}");
    }
}

#[test]
fn outbound_envelopes_and_jsep_are_strict() {
    for value in [
        json!({"janus":"create"}),
        json!({"janus":"future","transaction":"t"}),
        json!({"janus":"create","transaction":"t","id":1}),
        json!({"janus":"ping","transaction":"t","token":"x"}),
        json!({"janus":"create","transaction":"t","admin_secret":"x"}),
        json!({"janus":"create","transaction":false}),
        json!({"janus":"attach","transaction":"t","session_id":1,"plugin":""}),
        json!({"janus":"detach","transaction":"t","session_id":1}),
        base("message"),
        base("keepalive"),
    ] {
        assert!(request(&value).is_err(), "{value}");
    }
    for invalid in ["".into(), "t".repeat(257), "t\0".into()] {
        assert!(Transaction::new(invalid.clone()).is_err());
        assert!(request(&json!({"janus":"create","transaction":invalid})).is_err());
        assert!(response(&json!({"janus":"ack","transaction":invalid})).is_err());
    }
    let mut message = base("message");
    message["transaction"] = json!("é".repeat(256));
    message["body"] = json!({"id":"0005","other":null});
    for invalid in [
        Value::Null,
        json!({"type":"rollback","sdp":"x"}),
        json!({"type":"offer","sdp":""}),
        json!({"type":"answer","sdp":"x","trickle":0}),
        json!({"type":"answer","sdp":"x","restart":null}),
        json!({"type":"offer","sdp":"x","extra":true}),
        json!({"type":{"offer":null},"sdp":"x"}),
    ] {
        message["jsep"] = invalid;
        assert!(request(&message).is_err(), "{message}");
    }
    message["jsep"] = json!({"type":"answer","sdp":"x","trickle":false,"restart":false});
    round_trip(&message);
    message["body"] = json!([]);
    assert!(request(&message).is_err());
}

#[test]
fn trickle_container_completion_indexes_and_limits() {
    let valid = json!({"candidate":"line","sdpMLineIndex":0});
    let mut value = base("trickle");
    assert!(request(&value).is_err());
    for invalid in [
        json!(null),
        json!({}),
        json!({"candidate":"x"}),
        json!({"candidate":"","sdpMid":"0"}),
        json!({"candidate":"x","sdpMLineIndex":-1}),
        json!({"candidate":"x","sdpMLineIndex":"0"}),
        json!({"candidate":"x","sdpMid":""}),
        json!({"completed":1}),
        json!({"completed":false}),
        json!({"completed":true,"sdpMid":"0"}),
        json!({"candidate":"x","completed":true}),
        json!({"completed":true,"extra":true}),
    ] {
        value["candidate"] = invalid;
        assert!(request(&value).is_err(), "{value}");
    }
    value["candidate"] = valid.clone();
    round_trip(&value);
    value["candidates"] = json!([valid]);
    assert!(request(&value).is_err());
    value.as_object_mut().unwrap().remove("candidate");
    for invalid in [
        json!([]),
        json!([{"completed":true}]),
        json!(vec![valid.clone(); MAX_CANDIDATES + 1]),
    ] {
        value["candidates"] = invalid;
        assert!(request(&value).is_err());
    }
    value["candidates"] = json!(vec![valid; MAX_CANDIDATES]);
    round_trip(&value);
    let mut direct = request(&value).unwrap();
    let Operation::Trickle { ice, .. } = &mut direct.operation else {
        panic!()
    };
    *ice = Trickle::Single(Candidate {
        candidate: "x".into(),
        sdp_mid: None,
        sdp_mline_index: None,
    });
    assert!(
        direct
            .encode(Transport::Rest, &Credentials::default())
            .is_err()
    );
}

#[test]
fn unknown_fields_tags_and_plugin_types_survive() {
    let unknown = json!({"janus":"future","session_id":1,"extension":[null,{"v":true}]});
    let msg = response(&unknown).unwrap();
    assert!(matches!(msg.reply(),Reply::Unknown(tag) if tag=="future"));
    assert_eq!(msg.fields(), &unknown);
    let event = json!({"janus":"event","sender":2,"transaction":"tx","new":false,
        "plugindata":{"plugin":"p","data":{"id":"0001","n":u64::MAX},"extra":null},
        "jsep":{"type":"pranswer","sdp":"x","trickle":false,"extension":123}});
    let msg = response(&event).unwrap();
    assert_eq!(msg.transaction().unwrap().as_str(), "tx");
    let Reply::Event {
        plugin,
        jsep: Some(jsep),
    } = msg.reply()
    else {
        panic!()
    };
    assert_eq!(plugin.data["id"], "0001");
    assert_eq!(plugin.data["n"], u64::MAX);
    assert_eq!(jsep.kind, SdpType::Pranswer);
    assert_eq!(jsep.trickle, Some(false));
    assert_eq!(
        serde_json::from_slice::<Value>(msg.encode().unwrap().as_bytes()).unwrap(),
        event
    );
    let info = json!({"janus":"server_info","name":"node","version":1102,"version_string":"1.1.2",
        "author":"test","data_channels":true,"ice-tcp":false,"ipv6":true,
        "transports":{"t":{"name":"t"}},"plugins":{"p":{"name":"p","version":1}},"extra":true});
    let msg = response(&info).unwrap();
    let Reply::ServerInfo(server) = msg.reply() else {
        panic!()
    };
    assert_eq!(server.plugins["p"].version, Some(1));
    assert_eq!(server.transports["t"].name, "t");
    assert_eq!(server.ipv6, Some(true));
    assert!(!server.ice_tcp);
    assert_eq!(msg.fields(), &info);
}

#[test]
fn bounded_ordered_poll_preserves_singleton_arrays() {
    let id = SessionId::new(1).unwrap();
    for n in [0, MAX_EVENTS + 1] {
        assert!(Poll::new(id, 1, n).is_err());
    }
    let ack = json!({"janus":"ack"});
    for invalid in [
        json!([]),
        json!([ack, null]),
        json!(vec![ack.clone(); usize::from(MAX_EVENTS) + 1]),
    ] {
        assert!(PollReply::decode(&serde_json::to_vec(&invalid).unwrap()).is_err());
    }
    for n in [1, MAX_EVENTS] {
        let events: Vec<_> = (0..n)
            .map(|i| json!({"janus":"ack","transaction":i.to_string()}))
            .collect();
        let data = serde_json::to_vec(&events).unwrap();
        let poll = PollReply::decode(&data).unwrap();
        assert_eq!(poll.items().len(), usize::from(n));
        for (i, msg) in poll.items().iter().enumerate() {
            assert_eq!(msg.transaction().unwrap().as_str(), i.to_string());
        }
        assert_eq!(poll.encode().unwrap().as_bytes(), data);
        assert!(Response::decode(&data).is_err());
    }
}

#[test]
fn enforce_aggregate_wire_and_depth_limits_in_both_directions() {
    let mut data = br#"{"janus":"ack"}"#.to_vec();
    data.resize(MAX_BYTES, b' ');
    Response::decode(&data).unwrap();
    data.push(b' ');
    assert_eq!(Response::decode(&data).unwrap_err(), Error::Limit);
    assert_eq!(Request::decode(&data).unwrap_err(), Error::Limit);
    assert_eq!(PollReply::decode(&data).unwrap_err(), Error::Limit);
    let nested = |depth| {
        format!(
            r#"{{"janus":"ack","v":{}0{}}}"#,
            "[".repeat(depth),
            "]".repeat(depth)
        )
    };
    Response::decode(nested(MAX_DEPTH - 1).as_bytes()).unwrap();
    assert!(Response::decode(nested(MAX_DEPTH).as_bytes()).is_err());

    let mut value = base("message");
    value["body"] = json!({"v":""});
    let mut direct = request(&value).unwrap();
    let auth = Credentials::default();
    let encode = |r: &Request| r.encode(Transport::WebSocket, &auth);
    let spare = MAX_BYTES - encode(&direct).unwrap().body().unwrap().len();
    for (size, valid) in [(spare, true), (spare + 1, false)] {
        let Operation::Message { body, .. } = &mut direct.operation else {
            panic!()
        };
        body.insert("v".into(), json!("x".repeat(size)));
        assert_eq!(encode(&direct).is_ok(), valid);
    }
    let Operation::Message { body, .. } = &mut direct.operation else {
        panic!()
    };
    body.insert(
        "v".into(),
        (0..MAX_DEPTH - 1).fold(Value::Null, |v, _| Value::Array(vec![v])),
    );
    assert_eq!(encode(&direct).unwrap_err(), Error::Limit);
}

#[test]
fn auth_is_scoped_rotatable_and_separate_from_plugin_data() {
    assert_eq!(SUBPROTOCOL, "janus-protocol");
    assert!(Credentials::new(Some(""), None).is_err());
    assert!(Credentials::new(None, Some(" ")).is_err());
    let defaults = Credentials::new(Some("old"), Some("s&+")).unwrap();
    let auth = Credentials::new(Some("new"), None)
        .unwrap()
        .with_defaults(defaults);
    let mut message = base("message");
    message["body"] = json!({"token":"inner"});
    let input = request(&message).unwrap();
    for transport in [Transport::Rest, Transport::WebSocket] {
        for (credentials, token) in [(defaults, "old"), (auth, "new")] {
            let encoded = input.encode(transport, &credentials).unwrap();
            let value: Value = serde_json::from_slice(encoded.body().unwrap()).unwrap();
            assert_eq!(value["token"], token);
            assert_eq!(value["apisecret"], "s&+");
            assert_eq!(value["body"]["token"], "inner");
            assert!(value.get("admin_secret").is_none());
            assert_eq!(
                value.get("session_id").is_some(),
                transport == Transport::WebSocket
            );
            encoded.visit_query_credentials(|_, _| panic!());
        }
        for tag in ["ping", "info"] {
            let public = request(&json!({"janus":tag,"transaction":"t"})).unwrap();
            let encoded = public.encode(transport, &auth).unwrap();
            if let Some(body) = encoded.body() {
                let value: Value = serde_json::from_slice(body).unwrap();
                assert_eq!(value, json!({"janus":tag,"transaction":"t"}));
            }
            encoded.visit_query_credentials(|_, _| panic!());
        }
    }
    round_trip(&message);
    let get = Poll::new(SessionId::new(1).unwrap(), 7, 2)
        .unwrap()
        .prepare(&auth);
    assert!(get.body().is_none());
    let mut params = Vec::new();
    get.visit_query_credentials(|k, v| params.push((k.to_owned(), v.to_owned())));
    assert_eq!(
        params,
        [
            ("token".into(), "new".into()),
            ("apisecret".into(), "s&+".into())
        ]
    );
}

#[test]
fn diagnostics_do_not_expose_secrets_or_untrusted_text() {
    let marker = "PRIVATE_TEST_SENTINEL";
    let auth = Credentials::new(Some(marker), Some(marker)).unwrap();
    let poll = Poll::new(SessionId::new(1).unwrap(), 1, 1)
        .unwrap()
        .prepare(&auth);
    let input = request(
        &json!({"janus":"message","transaction":marker,"session_id":1,"handle_id":2,
        "body":{"d":marker},"jsep":{"type":"offer","sdp":marker}}),
    )
    .unwrap();
    let encoded = input.encode(Transport::WebSocket, &auth).unwrap();
    assert!(
        std::str::from_utf8(encoded.body().unwrap())
            .unwrap()
            .contains(marker)
    );
    let invalid =
        Request::decode(format!(r#"{{"janus":"{marker}","transaction":"t"}}"#).as_bytes())
            .unwrap_err();
    let error = response(&json!({"janus":"error","error":{"code":458,"reason":marker}})).unwrap();
    let Reply::Error(reason) = error.reply() else {
        panic!()
    };
    assert_eq!(reason.code, 458);
    assert_eq!(reason.reason, marker);
    let unknown = response(&json!({"janus":marker})).unwrap();
    let wire = error.encode().unwrap();
    let safe = TransportError::Unsent(Failure::Timeout);
    let ambiguous = TransportError::UnknownOutcome(Failure::Timeout);
    assert_ne!(safe, ambiguous);
    let log = format!(
        "{auth:?} {poll:?} {input:?} {:?} {:?} {encoded:?} {invalid:?} {invalid} \
        {error:?} {reason:?} {reason} {unknown:?} {:?} {wire:?} {ambiguous} {ambiguous:?}",
        input.transaction,
        input.operation,
        unknown.reply()
    );
    assert!(!log.contains(marker));
}

#[test]
fn outbound_nul_is_rejected_in_identifiers_keys_and_nested_values() {
    let mut attach = json!({"janus":"attach","session_id":1,"transaction":"t","plugin":"p"});
    let mut message = base("message");
    message["body"] = json!({});
    for bad in ["\0", "a\0b", "end\0"] {
        let mut typed = request(&attach).unwrap();
        let Operation::Attach { opaque_id, .. } = &mut typed.operation else {
            panic!()
        };
        *opaque_id = Some(bad.to_owned());
        let mut parsed = attach.clone();
        parsed["opaque_id"] = json!(bad);
        reject_outbound(&parsed, &typed);

        for body in [
            json!({(bad):1}),
            json!({"a":bad}),
            json!({"a":[{(bad):true}]}),
            json!({"a":[{"b":[bad]}]}),
        ] {
            let mut typed = request(&message).unwrap();
            let Operation::Message { body: fields, .. } = &mut typed.operation else {
                panic!()
            };
            *fields = body.as_object().unwrap().clone();
            let mut parsed = message.clone();
            parsed["body"] = body;
            reject_outbound(&parsed, &typed);
        }
    }
    // A literal backslash and five following characters must survive.
    attach["opaque_id"] = json!(r"\u0000");
    message["body"] = json!({r"\u0000":[null, r"\u0000"]});
    round_trip(&attach);
    round_trip(&message);
}

fn reject_outbound(parsed: &Value, typed: &Request) {
    assert_eq!(request(parsed).unwrap_err(), Error::InvalidMessage);
    for transport in [Transport::WebSocket, Transport::Rest] {
        assert_eq!(
            typed
                .encode(transport, &Credentials::default())
                .unwrap_err(),
            Error::InvalidMessage
        );
    }
}

#[test]
fn extension_numbers_survive_direct_and_poll_round_trips() {
    // Compare against literals so the test oracle cannot round an input too.
    for number in [
        "18446744073709551617",
        "18446744073709551618",
        "-9223372036854775809",
        "9007199254740993.5",
        "0.10000000000000000001",
        "1e-400",
        "1e+400",
    ] {
        let raw = format!(r#"{{"janus":"future","n":{number}}}"#);
        let direct = Response::decode(raw.as_bytes()).unwrap();
        assert_eq!(direct.fields()["n"].to_string(), number);
        assert_eq!(direct.encode().unwrap().as_bytes(), raw.as_bytes());
        let poll = format!(r#"[{{"janus":"ack","n":{number}}},{raw}]"#);
        let replies = PollReply::decode(poll.as_bytes()).unwrap();
        assert_eq!(replies.encode().unwrap().as_bytes(), poll.as_bytes());
    }
}

#[test]
fn opaque_numbers_and_ordinary_object_keys_remain_distinct() {
    // A wire object must never be interpreted as Serde's internal number marker.
    let data = r#"{"n":18446744073709551617,"obj":{"$serde_json::private::Number":"7"}}"#;
    let event =
        format!(r#"{{"janus":"event","sender":2,"plugindata":{{"plugin":"p","data":{data}}}}}"#);
    let reply = Response::decode(event.as_bytes()).unwrap();
    let Reply::Event { plugin, .. } = reply.reply() else {
        panic!()
    };
    assert_eq!(plugin.data["obj"]["$serde_json::private::Number"], "7");
    assert_eq!(plugin.data["n"].to_string(), "18446744073709551617");
    let input = format!(
        r#"{{"janus":"message","transaction":"t","session_id":1,"handle_id":2,"body":{data}}}"#
    );
    let message = Request::decode(input.as_bytes()).unwrap();
    let encoded = message
        .encode(Transport::Rest, &Credentials::default())
        .unwrap();
    assert!(
        std::str::from_utf8(encoded.body().unwrap())
            .unwrap()
            .contains(data)
    );
    let spoof = br#"{"janus":"ack","session_id":{"$serde_json::private::Number":"7"}}"#;
    assert!(Response::decode(spoof).is_err());
    let duplicate = br#"{"janus":"ack","ext":{"$serde_json::private::Number":"7","$serde_json::private::Number":"8"}}"#;
    assert!(Response::decode(duplicate).is_err());
    let deep = format!(
        r#"{{"janus":"ack","ext":{}1e-400{}}}"#,
        "[".repeat(MAX_DEPTH - 1),
        "]".repeat(MAX_DEPTH - 1)
    );
    Response::decode(deep.as_bytes()).unwrap();
}
