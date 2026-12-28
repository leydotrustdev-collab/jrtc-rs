//! A waker can run synchronously on the thread completing a transaction.

use super::*;
use std::{
    sync::{Arc, Mutex, mpsc},
    task::{Context, Wake, Waker},
};

// A Tokio timeout cannot interrupt a thread stuck acquiring the table mutex.
fn bounded(test: impl Future<Output = ()> + Send + 'static) {
    let (done, watchdog) = mpsc::channel();
    let worker = std::thread::spawn(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(test);
        done.send(()).unwrap();
    });
    if let Err(mpsc::RecvTimeoutError::Timeout) = watchdog.recv_timeout(WAIT * 2) {
        panic!("transaction wake-up exceeded the watchdog deadline");
    }
    worker.join().unwrap();
}

struct OnWake<F>(Mutex<Option<F>>);
impl<F: FnOnce() + Send> Wake for OnWake<F> {
    fn wake(self: Arc<Self>) {
        let callback = self.0.lock().unwrap().take();
        if let Some(callback) = callback {
            callback();
        }
    }
}

fn arm(
    pending: Pending,
    callback: impl FnOnce() + Send + 'static,
) -> impl Future<Output = Result<Outcome, Error>> {
    let mut wait = Box::pin(pending.wait());
    let waker = Waker::from(Arc::new(OnWake(Mutex::new(Some(callback)))));
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    wait
}

#[test]
fn reply_wake_can_cancel_another_request() {
    bounded(async {
        let (mut c, mut peer, s) = pair().await;
        let a = submit(&s, Operation::Ping, Completion::Automatic);
        let id = sent(&mut peer, &a).await;
        let b = submit(&s, handle(), rule());
        sent(&mut peer, &b).await;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let wait = arm(a, move || tx.send(b.cancel()).unwrap());
        send(&mut peer, json!({"janus":"pong","transaction":id})).await;
        failed(
            rx.await.unwrap(),
            TransportError::UnknownOutcome(Failure::Cancelled),
        );
        assert!(matches!(wait.await, Ok(Outcome::Completed(_))));
        assert_eq!(s.snapshot().repairs, 1);
        clean(&mut c, &s).await;
    });
}

#[test]
fn cancelled_wait_can_observe_cleanup_in_wake() {
    bounded(async {
        let (mut c, _peer, s) = pair().await;
        let a = submit(&s, handle(), rule());
        let observer = s.clone();
        let (tx, rx) = mpsc::channel();
        let wait = arm(a, move || tx.send(observer.snapshot()).unwrap());
        drop(wait);
        let state = rx.try_recv().unwrap();
        assert_eq!(
            (state.pending, state.bytes, state.grants, state.repairs),
            (0, 0, 0, 0)
        );
        clean(&mut c, &s).await;
    });
}

#[test]
fn fenced_ticket_wakes_after_releasing_its_charge() {
    bounded(async {
        let (mut c, mut peer, s) = pair().await;
        let first = submit(&s, handle(), rule());
        sent(&mut peer, &first).await;
        let queued = submit(&s, handle(), rule());
        let observer = s.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let wait = arm(queued, move || tx.send(observer.snapshot()).unwrap());
        failed(
            first.cancel(),
            TransportError::UnknownOutcome(Failure::Cancelled),
        );
        let state = rx.await.unwrap();
        assert_eq!(
            (state.pending, state.bytes, state.grants, state.repairs),
            (0, 0, 1, 1)
        );
        assert!(matches!(wait.await, Err(Error::Fenced)));
        clean(&mut c, &s).await;
    });
}

#[test]
fn timeout_wake_preserves_batch_result_against_cancel() {
    bounded(async {
        let (mut c, mut peer, s) = pair().await;
        let a = submit(&s, Operation::Ping, Completion::Automatic);
        let b = submit(&s, Operation::Ping, Completion::Automatic);
        sent(&mut peer, &a).await;
        sent(&mut peer, &b).await;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let wait = arm(a, move || tx.send(b.cancel()).unwrap());
        tokio::time::pause();
        tokio::time::advance(WAIT + Duration::from_secs(1)).await;
        let expected = TransportError::UnknownOutcome(Failure::Timeout);
        failed(rx.await.unwrap(), expected);
        failed(wait.await, expected);
        tokio::time::resume();
        clean(&mut c, &s).await;
    });
}
