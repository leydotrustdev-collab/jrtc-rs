use super::*;
use jrtc_rs::{
    plugin::Plugin,
    protocol::{MAX_BYTES, Object, Operation, Request as Envelope, Response as JanusResponse},
};
use serde::Serialize;
use std::{
    collections::BTreeMap,
    marker::PhantomData,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
};

#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

// Re-encoding 1e1 as 1e+1 adds one byte. Check both sides of the wire
// budget with the same receiver pending before the peer sends anything.
async fn boundary(tag: &str, input_len: usize) {
    let (c, mut peer) = open().await;
    let h = attach(&c, &mut peer).await;
    let mut events = h.subscribe().unwrap();
    let mut frame =
        format!(r#"{{"janus":"{tag}","session_id":101,"sender":202,"level":1e1,"note":""#);
    frame.extend(std::iter::repeat_n('x', input_len - frame.len() - 2));
    frame.push_str("\"}");
    let encoded = JanusResponse::decode(frame.as_bytes()).unwrap().encode();
    if input_len == MAX_BYTES {
        assert!(matches!(encoded, Err(jrtc_rs::protocol::Error::Limit)));
    } else {
        assert_eq!(encoded.unwrap().as_bytes().len(), MAX_BYTES);
    }

    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    let mut pending = Box::pin(events.recv());
    assert!(
        pending
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    count.0.store(0, Ordering::SeqCst);
    peer.send(Message::text(frame)).await.unwrap();
    failures::barrier(&mut peer).await;
    let wakes = count.0.load(Ordering::SeqCst);
    let result = pending.as_mut().poll(&mut Context::from_waker(&waker));
    println!("{tag} input={input_len} wakes={wakes} pending result={result:?}");
    assert!(wakes > 0, "pending receiver was never woken");
    drop(pending);
    if input_len == MAX_BYTES {
        assert!(matches!(result, Poll::Ready(Err(Error::Lagged))));
        assert_eq!(h.id(), Err(Error::Lagged));
        assert!(matches!(events.recv().await, Err(Error::Lagged)));
    } else {
        let Poll::Ready(Ok(response)) = result else {
            panic!("missing boundary event")
        };
        assert_eq!(response.fields()["janus"], tag);
        assert_eq!(h.is_current(), tag != "detached");
    }
    close(&c, &mut peer).await;
}

#[tokio::test]
async fn pending_event_receiver_wakes_at_wire_limit() {
    boundary("webrtcup", MAX_BYTES - 1).await;
    boundary("webrtcup", MAX_BYTES).await;
}

#[tokio::test]
async fn pending_detach_receiver_wakes_at_wire_limit() {
    boundary("detached", MAX_BYTES - 1).await;
    boundary("detached", MAX_BYTES).await;
}

struct Adapter<T>(PhantomData<T>);

impl<T: Serialize> Plugin for Adapter<T> {
    const PACKAGE: &'static str = PACKAGE;
    type Body = T;
    type Output = ();
    fn decode(_: &JanusResponse) -> Option<()> {
        Some(())
    }
}

// Inspect the actual wire with the checked decoder, so the fixture cannot
// itself confuse an ordinary nested object with a number.
async fn message_body(peer: &mut Peer) -> Object {
    let frame = timeout(Duration::from_secs(5), peer.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let request = Envelope::decode(&frame.into_data()).unwrap();
    let Operation::Message { body, .. } = request.operation else {
        panic!("expected message")
    };
    emit(
        peer,
        json!({
            "janus":"success", "session_id":101, "sender":202,
            "transaction":request.transaction.as_str(), "plugindata":{"plugin":PACKAGE,"data":{}}
        }),
    )
    .await;
    body
}

#[derive(Serialize)]
struct Payload {
    obj: BTreeMap<String, String>,
    n: u128,
}

#[tokio::test]
async fn typed_and_raw_preserve_nested_objects_and_large_numbers() {
    let (c, mut peer) = open().await;
    let h = attach(&c, &mut peer).await;
    for key in ["ordinary", "$serde_json::private::Number"] {
        let body = Payload {
            obj: BTreeMap::from([(key.to_owned(), "7".to_owned())]),
            n: u128::from(u64::MAX) + 2,
        };
        let mut obj = Object::new();
        obj.insert(key.to_owned(), Value::String("7".into()));
        let mut expected = Object::new();
        expected.insert("obj".into(), Value::Object(obj));
        expected.insert(
            "n".into(),
            serde_json::from_str("18446744073709551617").unwrap(),
        );
        let (raw, received) = tokio::join!(
            h.message(expected.clone(), None, Mode::Synchronous, deadline()),
            message_body(&mut peer)
        );
        raw.unwrap();
        assert_eq!(received, expected);
        let (typed, received) = tokio::join!(
            h.send::<Adapter<Payload>>(&body, None, Mode::Synchronous, deadline()),
            message_body(&mut peer)
        );
        typed.unwrap();
        assert_eq!(received, expected);
    }
    close(&c, &mut peer).await;
}

#[derive(Serialize)]
struct Collision {
    mode: u8,
    #[serde(flatten)]
    extra: BTreeMap<String, u8>,
}

async fn reject_before_send<T: Serialize>(body: T) {
    let (c, mut peer) = open().await;
    let h = attach(&c, &mut peer).await;
    tokio::select! {
        result = h.send::<Adapter<T>>(&body, None, Mode::Synchronous, deadline()) => {
            assert_eq!(result, Err(Error::Invalid));
        }
        _ = peer.next() => panic!("invalid body reached the peer"),
    }
    assert!(h.is_current());
    close(&c, &mut peer).await;
    assert!(c.observer().finished().await.repair.is_none());
}

#[tokio::test]
async fn typed_duplicate_fields_are_rejected_before_dispatch() {
    let collision = || Collision {
        mode: 1,
        extra: BTreeMap::from([("mode".into(), 2)]),
    };
    reject_before_send(collision()).await;
    reject_before_send(BTreeMap::from([("nested", collision())])).await;
}
