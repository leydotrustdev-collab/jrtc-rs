//! A session can expire while its successful allocation reply is delayed.
use super::*;

async fn pending(server: &TcpListener, owner: &Session) -> (Peer, Value) {
    let mut create = Box::pin(owner.create());
    assert!(create.as_mut().now_or_never().is_none());
    let mut p = peer(server).await;
    let t = request(&mut p, "create").await;
    (p, t)
}

async fn expired_before_reply(p: &mut Peer, owner: &Session, foreign: usize, matching: bool) {
    for i in 0..foreign {
        send(p, json!({"janus":"timeout","session_id":102+i})).await;
    }
    if matching {
        send(p, json!({"janus":"timeout","session_id":101})).await;
    }
    // A Pong proves the same ordered reader passed all the preceding frames.
    p.send(Message::Ping(vec![1, 2, 3].into())).await.unwrap();
    let pong = timeout(WAIT, p.next()).await.unwrap().unwrap().unwrap();
    assert!(matches!(pong,Message::Pong(n) if n.as_ref()==[1,2,3]));
    assert_eq!(owner.observer().snapshot().phase, Phase::Creating);
}

async fn close_before_reply(owner: &Session) {
    let mut close = Box::pin(owner.close());
    assert!(close.as_mut().now_or_never().is_none());
    let view = owner.observer();
    timeout(WAIT, async {
        while view.snapshot().phase != Phase::Closing {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

async fn assert_fenced(owner: &Session, mut p: Peer, t: &Value) {
    send(&mut p, created(t)).await;
    // Any destroy here is already a failure, even if its reply is lost.
    end(&mut p).await;
    let view = owner.observer();
    assert_eq!(
        timeout(WAIT, owner.close()).await.unwrap(),
        Err(Error::Expired)
    );
    assert_eq!(owner.create().await, Err(Error::Expired));
    let snapshot = view.finished().await;
    assert_eq!(snapshot.phase, Phase::Lost(Error::Expired));
    assert_eq!(snapshot.binding.unwrap().session_id.get(), 101);
    assert!(view.current().is_none());
    assert!(snapshot.repair.is_none());
}

#[tokio::test]
async fn queued_expiry_beats_close_during_create() {
    let server = listener().await;
    let owner = new_session(&server, Config::default());
    let (mut p, t) = pending(&server, &owner).await;
    expired_before_reply(&mut p, &owner, 0, true).await;
    close_before_reply(&owner).await;
    assert_fenced(&owner, p, &t).await;
    println!("matching timeout, Pong, close, delayed success: Lost(Expired), no destroy");
}

#[tokio::test]
async fn queued_expiry_behind_unrelated_events_never_publishes_active() {
    // Include more than a cooperative scheduling budget and the full queue.
    for foreign in [1, 16, 255] {
        let server = listener().await;
        let owner = new_session(&server, Config::default());
        let (mut p, t) = pending(&server, &owner).await;
        expired_before_reply(&mut p, &owner, foreign, true).await;
        let mut waiter = Box::pin(owner.create());
        assert!(waiter.as_mut().now_or_never().is_none());
        send(&mut p, created(&t)).await;
        let outcome = timeout(WAIT, waiter).await.unwrap();
        let view = owner.observer();
        let current = view.current().is_some();
        assert_eq!(
            outcome,
            Err(Error::Expired),
            "foreign={foreign}, current={current}"
        );
        assert!(!current);
        assert_eq!(view.finished().await.phase, Phase::Lost(Error::Expired));
        assert_eq!(owner.close().await, Err(Error::Expired));
        end(&mut p).await;
        println!("foreign={foreign}, matching timeout then delayed success: no active binding");
    }
}

#[tokio::test]
async fn queued_expiry_prevents_old_destroy_after_id_reuse() {
    let server = listener().await;
    let old = new_session(&server, Config::default());
    let (mut p, t) = pending(&server, &old).await;
    expired_before_reply(&mut p, &old, 1, true).await;
    close_before_reply(&old).await;
    let fresh = new_session(&server, Config::default());
    let (mut q, binding) = open(&server, &fresh).await;
    assert_fenced(&old, p, &t).await;
    let previous = old.observer().snapshot().binding.unwrap();
    assert_eq!(previous.session_id, binding.session_id);
    assert_ne!(previous.generation, binding.generation);
    assert!(!fresh.observer().is_current(previous));
    let (beat, ()) = tokio::join!(fresh.keepalive(), async {
        let heartbeat = request(&mut q, "keepalive").await;
        send(&mut q, keepalive(&heartbeat)).await;
    });
    beat.unwrap();
    assert!(fresh.observer().is_current(binding));
    let (closed, ()) = tokio::join!(fresh.close(), async {
        let d = request(&mut q, "destroy").await;
        send(&mut q, destroyed(&d)).await;
    });
    closed.unwrap();
    end(&mut q).await;
    println!(
        "session=101 old owner={} sent no destroy, replacement={} acknowledged heartbeat and closed itself",
        previous.generation, binding.generation
    );
}

#[tokio::test]
async fn foreign_expiry_allows_close_of_the_actual_allocation() {
    let server = listener().await;
    let owner = new_session(&server, Config::default());
    let (mut p, t) = pending(&server, &owner).await;
    expired_before_reply(&mut p, &owner, 1, false).await;
    close_before_reply(&owner).await;
    send(&mut p, created(&t)).await;
    let d = request(&mut p, "destroy").await;
    send(&mut p, destroyed(&d)).await;
    owner.close().await.unwrap();
    end(&mut p).await;
}
