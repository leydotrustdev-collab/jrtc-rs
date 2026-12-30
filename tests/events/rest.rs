//! REST uses the same handle route with one poll owner.
use super::*;
use jrtc_rs::{
    events::{Class, Limits},
    plugin::{Error as PluginError, Mode},
    protocol::Reply,
};

#[tokio::test]
async fn terminal_poll_event_survives_reencoding_loss() {
    use jrtc_rs::protocol::{MAX_BYTES, Response};
    let (server, c, _, mut poll) = start(Config::default()).await;
    let package = "test.invalid.poll";
    let h = c.plugin(package).unwrap();
    let mut q = h.subscribe().unwrap();
    let (r, ()) = tokio::join!(h.attach(None, Instant::now() + WAIT), async {
        let (mut post, t) = command(&server, "attach").await;
        reply(
            &mut post,
            json!({"janus":"success","session_id":101,"transaction":t,"data":{"id":202}}),
        )
        .await;
    });
    r.unwrap();
    let mut pending = Box::pin(q.recv_event());
    assert!(pending.as_mut().now_or_never().is_none());
    let (result, ()) = tokio::join!(
        h.message(
            Default::default(),
            None,
            Mode::Event(None),
            Instant::now() + WAIT
        ),
        async {
            let (mut post, _, v) = accept(&server).await;
            let t = &v["transaction"];
            reply(&mut post, keepalive(t)).await;
            // The original GET fits. Re-encoding a numeric exponent adds a byte.
            let mut body = format!(
                r#"{{"janus":"event","transaction":{t},"session_id":101,"sender":202,"plugindata":{{"plugin":"{package}","data":{{"n":1e1}}}},"note":""#
            );
            body.extend(std::iter::repeat_n('z', MAX_BYTES - body.len() - 2));
            body.push_str("\"}");
            assert_eq!(body.len(), MAX_BYTES);
            assert!(matches!(
                Response::decode(body.as_bytes()).unwrap().encode(),
                Err(jrtc_rs::protocol::Error::Limit)
            ));
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {MAX_BYTES}\r\n\r\n"
            );
            poll.write_all(head.as_bytes()).await.unwrap();
            poll.write_all(body.as_bytes()).await.unwrap();
        }
    );
    assert!(matches!(result.unwrap().reply(), Reply::Event { .. }));
    assert!(matches!(
        timeout(WAIT, pending).await,
        Ok(Err(PluginError::Lagged))
    ));
    let (next, path, _) = accept(&server).await;
    assert!(path.starts_with("GET /janus/101?rid=2&"));
    assert_eq!(q.snapshot().critical_overflows, 1);
    let (done, ()) = tokio::join!(c.close(), async {
        let (mut post, t) = command(&server, "destroy").await;
        reply(&mut post, destroyed(&t)).await;
    });
    done.unwrap();
    stopped(next).await;
    println!(
        "REST input={MAX_BYTES} terminal response preserved, waiting reader got Lagged, clean close"
    );
}

#[tokio::test]
async fn poll_batch_orders_notifications_and_resolves_before_overflow() {
    let (server, c, binding, mut poll) = start(Config::default()).await;
    let package = "test.invalid.poll";
    let h = c.plugin(package).unwrap();
    let mut q = h
        .subscribe_with(Limits {
            items: 2,
            bytes: 1024,
        })
        .unwrap();
    let (r, ()) = tokio::join!(h.attach(None, Instant::now() + WAIT), async {
        let (mut post, t) = command(&server, "attach").await;
        reply(
            &mut post,
            json!({"janus":"success","session_id":101,"transaction":t,"data":{"id":202}}),
        )
        .await;
    });
    r.unwrap();
    let diag = json!({"janus":"slowlink","session_id":101,"sender":202,"uplink":false,"lost":1});
    let up = json!({"janus":"webrtcup","session_id":101,"sender":202});
    reply(&mut poll, json!([up, diag, diag])).await;
    let (mut poll, path, _) = accept(&server).await;
    assert!(path.starts_with("GET /janus/101?rid=2&"));
    let s = q.snapshot();
    assert_eq!((s.queued_items, s.dropped_diagnostics), (2, 1));
    for (i, expected) in [Class::Critical, Class::Diagnostic].iter().enumerate() {
        let e = timeout(WAIT, q.recv_event()).await.unwrap().unwrap();
        assert_eq!(e.sequence(), i as u64 + 1);
        assert_eq!(e.binding(), binding);
        assert_eq!(e.class(), *expected);
    }
    let mut msg = Box::pin(h.message(
        Default::default(),
        None,
        Mode::Event(None),
        Instant::now() + WAIT,
    ));
    assert!(msg.as_mut().now_or_never().is_none());
    let (mut post, path, v) = accept(&server).await;
    assert_eq!(path, "POST /janus/101/202 HTTP/1.1");
    let event = json!({"janus":"event","transaction":v["transaction"],"session_id":101,"sender":202,
        "plugindata":{"plugin":package,"data":{}},"jsep":{"type":"offer","sdp":"synthetic"}});
    reply(&mut poll, json!([up, up, event])).await;
    let (next, path, _) = accept(&server).await;
    assert!(path.starts_with("GET /janus/101?rid=3&"));
    assert!(matches!(
        timeout(WAIT, msg).await.unwrap().unwrap().reply(),
        Reply::Event { jsep: Some(_), .. }
    ));
    assert_eq!(h.id(), Err(PluginError::Lagged));
    assert!(matches!(q.recv().await, Err(PluginError::Lagged)));
    let gap = q.snapshot();
    assert_eq!(
        (gap.queued_bytes, gap.discarded, gap.critical_overflows),
        (0, 2, 1)
    );
    // The poll already completed the message. The late POST cannot undo it.
    reply(&mut post, keepalive(&v["transaction"])).await;
    let (done, ()) = tokio::join!(c.close(), async {
        let (mut post, t) = command(&server, "destroy").await;
        reply(&mut post, destroyed(&t)).await;
    });
    done.unwrap();
    stopped(next).await;
    assert!(c.observer().finished().await.repair.is_none());
    println!("ordered REST batch, event before POST ACK, gap={gap:?}, poll stopped");
}
