use super::*;
use jrtc_rs::{
    events::{Class, Limits},
    protocol::MAX_BYTES,
};

fn signal(tag: &str) -> Value {
    json!({"session_id":101,"sender":202,"janus":tag})
}

#[tokio::test]
async fn shutdown_releases_unread_payloads_without_a_receiver_poll() {
    for cause in ["local close", "connection loss", "detach", "missing handle"] {
        let (c, mut peer) = open().await;
        let h = attach(&c, &mut peer, PACKAGE, 202).await;
        let mut q = h.subscribe().unwrap();
        emit(&mut peer, offer()).await;
        barrier(&mut peer).await;
        assert!(q.snapshot().queued_bytes > 0);
        match cause {
            "local close" => close(&c, &mut peer).await,
            "connection loss" => {
                drop(peer);
                timeout(WAIT, c.observer().finished()).await.unwrap();
            }
            _ => {
                let (r, ()) = tokio::join!(h.detach(deadline()), async {
                    let v = command(&mut peer, "detach").await;
                    let t = &v["transaction"];
                    let reply = if cause == "detach" {
                        json!({"janus":"success","session_id":101,"transaction":t})
                    } else {
                        json!({"janus":"error","session_id":101,"transaction":t,"error":{"code":459,"reason":"missing"}})
                    };
                    emit(&mut peer, reply).await;
                });
                assert_eq!(
                    r,
                    if cause == "detach" {
                        Ok(())
                    } else {
                        Err(Error::Janus(459))
                    }
                );
                assert_eq!(q.snapshot().queued_bytes, 0);
                close(&c, &mut peer).await;
            }
        }
        let stats = q.snapshot();
        assert_eq!(
            (stats.queued_items, stats.queued_bytes, stats.discarded),
            (0, 0, 1),
            "{cause}"
        );
        assert!(matches!(
            q.recv_event().now_or_never(),
            Some(Err(Error::Stale))
        ));
        println!("{cause} released the unread offer before the next consumer poll");
    }
}

fn offer() -> Value {
    json!({"janus":"event","session_id":101,"sender":202,
           "plugindata":{"plugin":PACKAGE,"data":{"private":"fixture-only"}},
           "jsep":{"type":"offer","sdp":"synthetic"}})
}

#[tokio::test]
async fn limits_fifo_scope_and_remote_end() {
    let (c, mut p) = open().await;
    let h = c.plugin(PACKAGE).unwrap();
    for (items, bytes) in [(0, 1), (1, 0), (65, 1), (1, MAX_BYTES + 1)] {
        assert!(matches!(
            h.subscribe_with(Limits { items, bytes }),
            Err(Error::Invalid)
        ));
    }
    let mut q = h
        .subscribe_with(Limits {
            items: 4,
            bytes: 2048,
        })
        .unwrap();
    let h = attach(&c, &mut p, PACKAGE, 202).await;
    assert!(matches!(h.subscribe(), Err(Error::Duplicate)));
    for (key, id) in [("session_id", 102), ("sender", 203)] {
        let mut foreign = offer();
        foreign[key] = json!(id);
        emit(&mut p, foreign).await;
    }
    let mut foreign = offer();
    foreign["plugindata"]["plugin"] = json!("test.invalid.other");
    emit(&mut p, foreign).await;
    let expected = [
        diagnostic(1),
        offer(),
        signal("webrtcup"),
        signal("detached"),
    ];
    let total: usize = expected.iter().map(|v| v.to_string().len()).sum();
    for v in &expected {
        emit(&mut p, v.clone()).await;
    }
    barrier(&mut p).await;
    assert!(!h.is_current());
    let s = q.snapshot();
    assert_eq!((s.queued_items, s.queued_bytes), (4, total));
    for (i, v) in expected.iter().enumerate() {
        let event = timeout(WAIT, q.recv_event()).await.unwrap().unwrap();
        assert_eq!(event.sequence(), i as u64 + 1);
        assert_eq!(
            event.class(),
            if i == 0 {
                Class::Diagnostic
            } else {
                Class::Critical
            }
        );
        assert_eq!(event.binding(), h.binding());
        assert_eq!(event.sender().get(), 202);
        assert_eq!(event.encoded_len(), v.to_string().len());
        assert_eq!(event.clone().response().unwrap().fields(), v);
        assert!(!format!("{event:?}").contains("fixture-only"));
    }
    assert_eq!(q.snapshot().queued_bytes, 0);
    assert_eq!(q.snapshot().delivered, 4);
    assert!(matches!(q.recv().now_or_never(), Some(Err(Error::Stale))));
    close(&c, &mut p).await;
    println!(
        "four scoped envelopes in FIFO order through detach, peak_bytes={total}, final_bytes=0"
    );
}

#[tokio::test]
async fn byte_limit_is_inclusive_and_counted_drops_leave_gaps() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p, PACKAGE, 202).await;
    let bytes = diagnostic(1).to_string().len();
    let mut q = h.subscribe_with(Limits { items: 8, bytes }).unwrap();
    for n in [1, 2, 3] {
        emit(&mut p, diagnostic(n)).await;
    }
    barrier(&mut p).await;
    let s = q.snapshot();
    assert_eq!(
        (s.peak_items, s.peak_bytes, s.dropped_diagnostics),
        (1, bytes, 2)
    );
    assert_eq!(q.recv_event().await.unwrap().sequence(), 1);
    assert_eq!(q.snapshot().queued_bytes, 0);
    emit(&mut p, diagnostic(4)).await;
    assert_eq!(
        timeout(WAIT, q.recv_event())
            .await
            .unwrap()
            .unwrap()
            .sequence(),
        4
    );
    assert!(h.is_current());
    assert_eq!(q.snapshot().critical_overflows, 0);
    close(&c, &mut p).await;
    println!("exact byte budget={bytes}, 2 diagnostic drops, next sequence=4");
}

#[tokio::test]
async fn critical_overflow_retires_only_the_affected_handle() {
    let mut mixed = diagnostic(1);
    mixed["jsep"] = offer()["jsep"].clone();
    let mut correlated = diagnostic(2);
    correlated["transaction"] = json!("opaque");
    let mut ice = signal("trickle");
    ice["candidate"] = json!({"completed":true});
    let mut media = signal("media");
    media["type"] = json!("audio");
    media["receiving"] = json!(true);
    for critical in [
        offer(),
        ice,
        media,
        signal("hangup"),
        signal("detached"),
        signal("future-extension"),
        mixed,
        correlated,
    ] {
        let (c, mut p) = open().await;
        let h = attach(&c, &mut p, PACKAGE, 202).await;
        let other = attach(&c, &mut p, "test.invalid.other", 303).await;
        let mut q = h.subscribe().unwrap();
        let mut next = other.subscribe().unwrap();
        emit(&mut p, signal("webrtcup")).await;
        emit(&mut p, critical.clone()).await;
        emit(
            &mut p,
            json!({"janus":"webrtcup","session_id":101,"sender":303}),
        )
        .await;
        barrier(&mut p).await;
        assert_eq!(h.id(), Err(Error::Lagged));
        assert!(matches!(q.recv().now_or_never(), Some(Err(Error::Lagged))));
        assert!(matches!(
            q.recv_event().now_or_never(),
            Some(Err(Error::Lagged))
        ));
        let s = q.snapshot();
        assert_eq!(
            (s.critical_overflows, s.dropped_diagnostics, s.discarded),
            (1, 0, 1)
        );
        assert_eq!((s.queued_items, s.queued_bytes), (0, 0));
        assert!(other.is_current());
        assert_eq!(
            timeout(WAIT, next.recv_event())
                .await
                .unwrap()
                .unwrap()
                .sender()
                .get(),
            303
        );
        let (r, ()) = tokio::join!(other.hangup(deadline()), async {
            let v = command(&mut p, "hangup").await;
            assert_eq!(v["handle_id"], 303);
            emit(
                &mut p,
                json!({"janus":"success","session_id":101,"transaction":v["transaction"]}),
            )
            .await;
        });
        r.unwrap();
        close(&c, &mut p).await;
        println!(
            "{} with full FIFO -> Lagged, {s:?}, other handle progressed, session closed",
            critical["janus"]
        );
    }
}

#[tokio::test]
async fn correlated_offer_resolves_even_when_admission_fails() {
    for full in [false, true] {
        let (c, mut p) = open().await;
        let h = attach(&c, &mut p, PACKAGE, 202).await;
        let mut q = h
            .subscribe_with(if full {
                Limits::default()
            } else {
                Limits { items: 4, bytes: 8 }
            })
            .unwrap();
        if full {
            emit(&mut p, signal("webrtcup")).await;
            barrier(&mut p).await;
        }
        let (resolved, ()) = tokio::join!(
            h.message(Default::default(), None, Mode::Event(None), deadline()),
            async {
                let t = command(&mut p, "message").await;
                emit(
                    &mut p,
                    json!({"janus":"ack","session_id":101,"transaction":t["transaction"]}),
                )
                .await;
                let mut event = offer();
                event["transaction"] = t["transaction"].clone();
                emit(&mut p, event).await;
            }
        );
        assert!(matches!(
            resolved.unwrap().reply(),
            Reply::Event { jsep: Some(_), .. }
        ));
        assert_eq!(h.hangup(deadline()).await, Err(Error::Lagged));
        assert!(matches!(q.recv().now_or_never(), Some(Err(Error::Lagged))));
        let s = q.snapshot();
        assert_eq!((s.critical_overflows, s.queued_bytes), (1, 0));
        assert_eq!(s.peak_items, usize::from(full));
        close(&c, &mut p).await;
        println!("transaction completed despite admission failure, full={full}, {s:?}");
    }
}

#[tokio::test]
async fn unsubscribe_releases_backlog_and_close_wakes_a_blocked_receiver() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p, PACKAGE, 202).await;
    let q = h.subscribe().unwrap();
    emit(&mut p, signal("webrtcup")).await;
    barrier(&mut p).await;
    assert!(q.snapshot().queued_bytes > 0);
    drop(q);
    emit(&mut p, signal("hangup")).await;
    barrier(&mut p).await;
    let stats = h.event_stats().unwrap();
    assert_eq!(
        (stats.queued_bytes, stats.discarded, stats.admitted),
        (0, 1, 1)
    );
    assert!(matches!(h.subscribe(), Err(Error::Duplicate)));
    let other = attach(&c, &mut p, "test.invalid.other", 303).await;
    let mut q = other.subscribe().unwrap();
    let mut wait = Box::pin(q.recv_event());
    assert!(wait.as_mut().now_or_never().is_none());
    let (end, ()) = tokio::join!(timeout(WAIT, wait), close(&c, &mut p));
    assert!(matches!(end, Ok(Err(Error::Stale))));
}
