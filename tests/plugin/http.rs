//! Exercise the public handle over a managed single-slot REST connection.
use super::*;
use jrtc_rs::plugin::{Error as PluginError, Mode};

fn until() -> Instant {
    Instant::now() + WAIT
}

#[tokio::test]
async fn rest_handle_uses_scoped_posts_and_receives_poll_events() {
    let (server, c, _, mut poll) = start(Config::default()).await;
    let package = "example.invalid.fixture";
    let h = c.plugin(package).unwrap();
    let mut events = h.subscribe().unwrap();
    let (id, ()) = tokio::join!(h.attach(None, until()), async {
        let (mut post, t) = command(&server, "attach").await;
        reply(
            &mut post,
            json!({"janus":"success","session_id":101,"transaction":t,"data":{"id":202}}),
        )
        .await;
    });
    assert_eq!(id.unwrap().get(), 202);
    let (message, mut renewed) = tokio::join!(
        h.message(Default::default(), None, Mode::Event(None), until()),
        async {
            let (mut post, path, v) = accept(&server).await;
            assert_eq!(path, "POST /janus/101/202 HTTP/1.1");
            assert_eq!(v["janus"], "message");
            assert!(v.get("session_id").is_none() && v.get("handle_id").is_none());
            let t = &v["transaction"];
            reply(&mut post, keepalive(t)).await;
            reply(
                &mut poll,
                json!({"janus":"event","session_id":101,"sender":202,"transaction":t,
 "plugindata":{"plugin":package,"data":{"result":"ok"}}}),
            )
            .await;
            let (next, path, _) = accept(&server).await;
            assert!(path.starts_with("GET /janus/101?rid=2&"));
            next
        }
    );
    assert_eq!(
        message.unwrap().transaction(),
        timeout(WAIT, events.recv())
            .await
            .unwrap()
            .unwrap()
            .transaction()
    );
    reply(
        &mut renewed,
        json!({"janus":"detached","session_id":101,"sender":202}),
    )
    .await;
    let (next, path, _) = accept(&server).await;
    assert!(path.starts_with("GET /janus/101?rid=3&"));
    assert!(matches!(
        timeout(WAIT, events.recv()).await.unwrap().unwrap().reply(),
        jrtc_rs::protocol::Reply::Detached
    ));
    assert!(matches!(h.detach(until()).await, Err(PluginError::Stale)));
    let (done, ()) = tokio::join!(c.close(), async {
        let (mut post, t) = command(&server, "destroy").await;
        reply(&mut post, destroyed(&t)).await;
    });
    done.unwrap();
    stopped(next).await;
}
