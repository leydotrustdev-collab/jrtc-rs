//! Run in a fresh process with measure-storm.ps1 for the extended RSS trial.
use super::*;
use jrtc_rs::events::Limits;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stalled_reader_during_diagnostic_storm() {
    const FRAMES: usize = 128;
    const SIZE: usize = 4096;
    const ITEMS: usize = 8;
    let rounds = if std::env::var_os("JRTC_MEASURE_STORM").is_some() {
        128
    } else {
        8
    };
    let (c, mut p) = open().await;
    let h = attach(&c, &mut p, PACKAGE, 202).await;
    let mut q = h
        .subscribe_with(Limits {
            items: ITEMS,
            bytes: ITEMS * SIZE,
        })
        .unwrap();
    let mut sample = diagnostic(9);
    sample["mid"] = json!("");
    sample["mid"] = json!("m".repeat(SIZE - sample.to_string().len()));
    let text = sample.to_string();
    assert_eq!(text.len(), SIZE);
    let frame = Message::text(text);
    let mut elapsed = Vec::with_capacity(rounds);
    let mut start = Instant::now();
    // Leave the subscriber entirely unpolled throughout warm-up and measurement.
    // Every ACK is behind a full burst on the same ordered socket.
    for round in 0..rounds + 4 {
        if round == 4 {
            start = Instant::now();
        }
        let sent = Instant::now();
        let (r, ()) = tokio::join!(c.keepalive(), async {
            let v = command(&mut p, "keepalive").await;
            for _ in 0..FRAMES {
                p.feed(frame.clone()).await.unwrap();
            }
            emit(
                &mut p,
                json!({"janus":"ack","session_id":101,"transaction":v["transaction"]}),
            )
            .await;
        });
        r.unwrap();
        if round >= 4 {
            elapsed.push(sent.elapsed().as_micros());
        }
        let s = q.snapshot();
        assert_eq!((s.queued_items, s.queued_bytes), (ITEMS, ITEMS * SIZE));
        assert_eq!((s.peak_items, s.peak_bytes), (ITEMS, ITEMS * SIZE));
        assert_eq!(s.admitted, ITEMS as u64);
        assert_eq!(s.dropped_diagnostics, ((round + 1) * FRAMES - ITEMS) as u64);
        assert_eq!((s.delivered, s.critical_overflows), (0, 0));
        assert!(h.is_current());
    }
    let wall = start.elapsed();
    elapsed.sort_unstable();
    let pct = |n: usize| elapsed[(n * rounds).div_ceil(100) - 1];
    let count = (rounds + 4) * FRAMES;
    println!(
        "warmup=4 rounds={rounds} burst={FRAMES} bytes_per_frame={SIZE} offered={count} total_payload_bytes={} ack_ok={} measured_ms={} burst_ack_us_p50={} p95={} p99={} {:?}",
        count * SIZE,
        elapsed.len() + 4,
        wall.as_millis(),
        pct(50),
        pct(95),
        pct(99),
        q.snapshot()
    );
    for seq in 1..=ITEMS {
        let event = q.recv_event().await.unwrap();
        assert_eq!(event.sequence(), seq as u64);
        assert_eq!(event.encoded_len(), SIZE);
    }
    emit(
        &mut p,
        json!({"janus":"webrtcup","session_id":101,"sender":202}),
    )
    .await;
    let resumed = timeout(WAIT, q.recv_event()).await.unwrap().unwrap();
    assert_eq!(resumed.sequence(), count as u64 + 1);
    assert!(matches!(
        resumed.response().unwrap().reply(),
        Reply::WebrtcUp
    ));
    assert_eq!(q.snapshot().queued_bytes, 0);
    close(&c, &mut p).await;
    println!(
        "stream resumed at sequence={} and drained, clean close",
        resumed.sequence()
    );
}
