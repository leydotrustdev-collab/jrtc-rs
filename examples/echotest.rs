//! Offline client and synthetic WebSocket peer. No Janus service is required.
//! Run with cargo run --locked --example echotest.
use futures_util::{SinkExt, StreamExt};
use jrtc_rs::{
    auth::Credentials,
    plugin::{Error, Mode, Plugin},
    protocol::{Reply, Response, Trickle},
    session::{Config, Session},
    transport::{SUBPROTOCOL, ws},
};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    time::{Duration, Instant, timeout},
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{Request, Response as Upgrade},
    },
};

struct Echo;
#[derive(Serialize)]
struct Settings {
    audio: bool,
}

impl Plugin for Echo {
    const PACKAGE: &'static str = "janus.plugin.echotest";
    type Body = Settings;
    type Output = ();
    fn decode(response: &Response) -> Option<()> {
        let Reply::Event { plugin, .. } = response.reply() else {
            return None;
        };
        (plugin.data.get("result")?.as_str()? == "ok").then_some(())
    }
}

async fn example(session: &Session) -> Result<(), Error> {
    let deadline = Instant::now() + Duration::from_secs(5);
    let handle = session.plugin(Echo::PACKAGE)?;
    let mut events = handle.subscribe()?;
    handle.attach(None, deadline).await?;
    handle
        .send::<Echo>(&Settings { audio: true }, None, Mode::Event(None), deadline)
        .await?;
    assert!(matches!(events.recv().await?.reply(), Reply::Event { .. }));
    handle.trickle(Trickle::Complete, deadline).await?;
    handle.hangup(deadline).await?;
    assert!(handle.is_current());
    handle.detach(deadline).await?;
    assert!(!handle.is_current());
    Ok(())
}

async fn fixture(server: TcpListener) {
    let mut peer = accept_hdr_async(
        server.accept().await.unwrap().0,
        |_: &Request, mut r: Upgrade| {
            r.headers_mut()
                .insert("sec-websocket-protocol", SUBPROTOCOL.parse().unwrap());
            Ok(r)
        },
    )
    .await
    .unwrap();
    for op in [
        "create", "attach", "message", "trickle", "hangup", "detach", "destroy",
    ] {
        let frame = peer.next().await.unwrap().unwrap();
        let req: Value = serde_json::from_slice(&frame.into_data()).unwrap();
        assert_eq!(req["janus"], op);
        let t = &req["transaction"];
        let mut reply = json!({"janus":"success","transaction":t});
        if op != "create" {
            assert_eq!(req["session_id"], 101);
            reply["session_id"] = json!(101)
        }
        if matches!(op, "message" | "trickle" | "hangup" | "detach") {
            assert_eq!(req["handle_id"], 202)
        }
        match op {
            "create" => reply["data"] = json!({"id":101}),
            "attach" => {
                assert_eq!(req["plugin"], Echo::PACKAGE);
                reply["data"] = json!({"id":202});
            }
            "message" => {
                assert_eq!(req["body"], json!({"audio":true}));
                let ack = json!({"janus":"ack","session_id":101,"transaction":t});
                peer.send(Message::text(ack.to_string())).await.unwrap();
                reply = json!({"janus":"event","session_id":101,"sender":202,"transaction":t,
 "plugindata":{"plugin":Echo::PACKAGE,"data":{"echotest":"event","result":"ok"}}});
            }
            "trickle" => {
                assert_eq!(req["candidate"]["completed"], true);
                reply["janus"] = json!("ack");
            }
            _ => {}
        }
        peer.send(Message::text(reply.to_string())).await.unwrap();
    }
    let _ = peer.next().await;
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    timeout(Duration::from_secs(8),async{
 let server=TcpListener::bind("127.0.0.1:0").await.unwrap();
 let config=ws::Config::new(&format!("ws://{}/janus",server.local_addr().unwrap())).unwrap();
 let session=Session::websocket(config,&Credentials::default(),Config::default()).unwrap();
 let client=async{
 session.create().await.unwrap();
 let result=example(&session).await;
 let cleanup=session.close().await;
 result.unwrap();cleanup.unwrap();
 };
 tokio::join!(fixture(server),client);
 println!("EchoTest fixture passed: attach, typed message, ACK then event, subscription, trickle, hangup, detach and explicit close");
 }).await.unwrap();
}
