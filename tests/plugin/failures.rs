use super::*;
use jrtc_rs::{
    plugin::Plugin,
    transport::{Failure, TransportError},
};

#[tokio::test]
async fn remote_detach_during_attach_cannot_publish_a_stale_id() {
    let (c, mut p) = open().await;
    let h = c.plugin(PACKAGE).unwrap();
    let (result, ()) = tokio::join!(h.attach(None, deadline()), async {
        let a = recv(&mut p, "attach").await;
        emit(
            &mut p,
            json!({"janus":"detached","session_id":101,"sender":202}),
        )
        .await;
        barrier(&mut p).await;
        success(&mut p, &a).await;
    });
    assert_eq!(result, Err(Error::Stale));
    assert!(!h.is_current());
    close(&c, &mut p).await;
}

#[tokio::test]
async fn foreign_detach_during_attach_and_wrong_package_event_are_ignored() {
    let (c, mut p) = open().await;
    let h = c.plugin(PACKAGE).unwrap();
    let mut events = h.subscribe().unwrap();
    let (result, ()) = tokio::join!(h.attach(None, deadline()), async {
        let a = recv(&mut p, "attach").await;
        emit(
            &mut p,
            json!({"janus":"detached","session_id":101,"sender":203}),
        )
        .await;
        emit(
            &mut p,
            json!({"janus":"detached","session_id":102,"sender":202}),
        )
        .await;
        success(&mut p, &a).await;
    });
    assert_eq!(result.unwrap().get(), 202);
    let foreign = json!({
        "janus":"event","session_id":101,"sender":202,
        "plugindata":{"plugin":"other","data":{}}
    });
    emit(&mut p, foreign).await;
    emit(
        &mut p,
        json!({"janus":"webrtcup","session_id":101,"sender":202}),
    )
    .await;
    barrier(&mut p).await;
    assert!(matches!(
        timeout(Duration::from_secs(4), events.recv())
            .await
            .unwrap()
            .unwrap()
            .reply(),
        Reply::WebrtcUp
    ));
    close(&c, &mut p).await;
}

struct Reject;
impl Plugin for Reject {
    const PACKAGE: &'static str = PACKAGE;
    type Body = Value;
    type Output = ();
    fn decode(_: &jrtc_rs::protocol::Response) -> Option<()> {
        None
    }
}

pub(super) async fn barrier(p: &mut Peer) {
    p.send(Message::Ping(vec![7].into())).await.unwrap();
    assert!(matches!(
        timeout(Duration::from_secs(4), p.next()).await.unwrap(),
        Some(Ok(Message::Pong(_)))
    ));
}

#[tokio::test]
async fn completed_attach_survives_cancel_and_keeps_early_event() {
    let (c, mut p) = open().await;
    let h = c.plugin(PACKAGE).unwrap();
    let mut sub = h.subscribe().unwrap();
    assert!(matches!(h.subscribe(), Err(Error::Duplicate)));
    let mut f = Box::pin(h.attach(None, deadline()));
    assert!(f.as_mut().now_or_never().is_none());
    let a = recv(&mut p, "attach").await;
    success(&mut p, &a).await;
    emit(
        &mut p,
        json!({"janus":"webrtcup","session_id":101,"sender":202}),
    )
    .await;
    barrier(&mut p).await;
    drop(f);
    let recovered = c.plugin(PACKAGE).unwrap();
    assert_eq!(recovered.id().unwrap().get(), 202);
    assert!(matches!(sub.recv().await.unwrap().reply(), Reply::WebrtcUp));
    let (r, ()) = tokio::join!(recovered.detach(deadline()), async {
        let v = recv(&mut p, "detach").await;
        success(&mut p, &v).await;
    });
    r.unwrap();
    assert!(matches!(sub.recv().await, Err(Error::Stale)));
    close(&c, &mut p).await;
    assert!(c.observer().finished().await.repair.is_none());
}

#[tokio::test]
async fn separates_transport_janus_and_plugin_rejection() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p).await;
    assert!(matches!(
        h.hangup(Instant::now()).await,
        Err(Error::Transport(TransportError::Unsent(Failure::Timeout)))
    ));
    let (r, ()) = tokio::join!(h.hangup(deadline()), async {
        let v = recv(&mut p, "hangup").await;
        emit(&mut p,json!({"janus":"error","session_id":101,"transaction":v["transaction"],"error":{"code":490,"reason":"sensitive"}})).await;
    });
    assert_eq!(r, Err(Error::Janus(490)));
    assert!(!format!("{r:?}").contains("sensitive"));
    let body = json!({"test":true});
    let (r, ()) = tokio::join!(
        h.send::<Reject>(&body, None, Mode::Synchronous, deadline()),
        async {
            let v = recv(&mut p, "message").await;
            assert_eq!(v["body"], body);
            emit(&mut p,json!({"janus":"success","session_id":101,"sender":202,"transaction":v["transaction"],"plugindata":{"plugin":PACKAGE,"data":{"error":"private"}}})).await;
        }
    );
    assert_eq!(r, Err(Error::Plugin));
    assert!(h.is_current());
    close(&c, &mut p).await;
}

#[tokio::test]
async fn cancelled_detach_fences_the_session_and_retains_exact_ticket() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p).await;
    let mut d = Box::pin(h.detach(deadline()));
    assert!(d.as_mut().now_or_never().is_none());
    let v = recv(&mut p, "detach").await;
    drop(d);
    assert!(!h.is_current());
    assert!(matches!(
        c.plugin("other").unwrap().attach(None, deadline()).await,
        Err(Error::Uncertain)
    ));
    assert!(c.close().await.is_err());
    let r = c.observer().finished().await.repair.unwrap();
    assert_eq!(r.kind, Kind::Detach);
    assert_eq!(r.handle.unwrap().get(), 202);
    assert_eq!(r.transaction.as_str(), v["transaction"].as_str().unwrap());
}

#[tokio::test]
async fn close_during_attach_preserves_uncertainty() {
    let (c, mut p) = open().await;
    let h = c.plugin(PACKAGE).unwrap();
    let mut a = Box::pin(h.attach(None, deadline()));
    assert!(a.as_mut().now_or_never().is_none());
    let v = recv(&mut p, "attach").await;
    assert!(c.close().await.is_err());
    assert!(matches!(
        a.await,
        Err(Error::Transport(TransportError::UnknownOutcome(
            Failure::Cancelled
        )))
    ));
    let repair = c.observer().finished().await.repair.unwrap();
    assert_eq!(
        repair.transaction.as_str(),
        v["transaction"].as_str().unwrap()
    );
    assert_eq!(repair.kind, Kind::Attach);
    assert!(!h.is_current());
}

#[tokio::test]
async fn duplicate_wire_id_cannot_alias_an_old_slot() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p).await;
    let other = c.plugin("different").unwrap();
    let (r, ()) = tokio::join!(other.attach(None, deadline()), async {
        let a = recv(&mut p, "attach").await;
        success(&mut p, &a).await;
    });
    assert!(matches!(r, Err(Error::Stale)));
    assert!(!h.is_current());
    close(&c, &mut p).await;
}

#[tokio::test]
async fn subscriber_gap_fails_closed_without_stalling_heartbeat() {
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p).await;
    let mut events = h.subscribe().unwrap();
    for kind in ["webrtcup", "detached"] {
        emit(&mut p, json!({"janus":kind,"session_id":101,"sender":202})).await;
    }
    barrier(&mut p).await;
    assert!(matches!(events.recv().await, Err(Error::Lagged)));
    assert!(!h.is_current());
    let (ack, ()) = tokio::join!(c.keepalive(), async {
        let v = recv(&mut p, "keepalive").await;
        emit(
            &mut p,
            json!({"janus":"ack","session_id":101,"transaction":v["transaction"]}),
        )
        .await;
    });
    ack.unwrap();
    close(&c, &mut p).await;
}

#[tokio::test]
async fn loss_and_timeout_revoke_subscription_and_handle() {
    for timeout_event in [false, true] {
        let (c, mut p) = open().await;
        let h = attach(&c, &mut p).await;
        let mut events = h.subscribe().unwrap();
        if timeout_event {
            emit(&mut p, json!({"janus":"timeout","session_id":101})).await;
        } else {
            drop(p);
        }
        assert!(matches!(
            timeout(Duration::from_secs(5), events.recv())
                .await
                .unwrap(),
            Err(Error::Stale)
        ));
        assert!(!h.is_current());
        assert!(matches!(h.detach(deadline()).await, Err(Error::Stale)));
        assert!(c.close().await.is_err());
    }
}

#[tokio::test]
async fn slot_and_package_limits_are_local() {
    let (c, mut p) = open().await;
    for bad in ["", "\0", &"p".repeat(257)] {
        assert!(matches!(c.plugin(bad), Err(Error::Invalid)))
    }
    for i in 0..16 {
        c.plugin(&format!("pkg{i}")).unwrap();
    }
    assert!(matches!(c.plugin("overflow"), Err(Error::Limit)));
    assert!(c.plugin("pkg0").is_ok());
    close(&c, &mut p).await;
}
