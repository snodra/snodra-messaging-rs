//! A reset prepare waits at most 8 s, counted from its arrival, for the processor's consumer to
//! stop (the record in hand finished, a handler still running after 5 s cancelled): it answers ok
//! only when nothing runs any more, else `CONTROL_REFUSAL_FAILED`, keeping the lock. A cancelled
//! handler's record is never acknowledged nor marked processed: it comes again.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use snodra_messaging::MessageSchema;
use snodra_messaging::processors::EventOptions;
use snodra_messaging::proto::{self, ControlRefusal, control_reply, control_request::Action};
use snodra_messaging::store::MessageStore;
use snodra_messaging::testing::{InMemoryStores, InProcessHub};
use snodra_messaging::{Event, SnodraMessaging, message_type};

#[derive(Clone, Debug, Serialize, Deserialize, MessageSchema)]
struct Slow {
    n: u32,
}
message_type!(Slow, "bound.Slow");
impl Event for Slow {}

const PROCESSOR: &str = "audit";

fn request(action: Action) -> proto::ControlRequest {
    proto::ControlRequest {
        control_id: String::new(),
        processor: PROCESSOR.into(),
        action: Some(action),
    }
}

fn prepare(op: &str) -> Action {
    Action::ResetPrepare(proto::ResetPrepare {
        operation_id: op.into(),
        lease_ms: 60_000,
    })
}

fn finish(op: &str) -> Action {
    Action::ResetFinish(proto::ResetFinish {
        operation_id: op.into(),
        aborted: true,
    })
}

/// An instance on the in-process hub and the in-memory stores, whose `audit` processor runs
/// `handler` (`started` set as it begins), the replay capability included.
async fn app(
    hub: &InProcessHub,
    stores: &InMemoryStores,
    started: Arc<AtomicBool>,
    handler: impl Fn() -> futures::future::BoxFuture<'static, ()> + Send + Sync + 'static,
) -> SnodraMessaging {
    let mut config = stores.config("bound");
    config.hub_enabled = true;
    config.hub_address = hub.address();
    config.consumer_max_attempts = 1;
    config.reconnect_backoff_min = Duration::from_millis(50);
    config.reconnect_backoff_max = Duration::from_millis(500);
    let handler = Arc::new(handler);
    let app = stores
        .install(SnodraMessaging::builder(config).await.unwrap())
        .event_handler_with::<Slow, _, _>(
            EventOptions::new().processing_group(PROCESSOR),
            move |_, _| {
                started.store(true, Ordering::SeqCst);
                let run = handler();
                async move {
                    run.await;
                    Ok(())
                }
            },
        )
        .start()
        .await
        .unwrap();
    assert!(
        app.await_registered(Duration::from_secs(10)).await.unwrap(),
        "registered"
    );
    app
}

struct Release(Arc<AtomicBool>);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

async fn until(what: &str, mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !check() {
        assert!(Instant::now() < deadline, "never: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn lock_holder(stores: &InMemoryStores) -> Option<String> {
    stores
        .store()
        .processor_control()
        .get(PROCESSOR)
        .await
        .unwrap()
        .operation
        .map(|o| o.id)
}

/// Review Focus 5: a handler that ignores its cancellation (blocking work with no await, which
/// an abort cannot stop) is still running at 8 s: the prepare refuses with
/// `CONTROL_REFUSAL_FAILED`, never ok, and the lock stays taken until the finish.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepare_refuses_while_a_handler_ignoring_its_cancellation_still_runs() {
    let hub = InProcessHub::start().unwrap();
    let stores = InMemoryStores::new();
    let started = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    // Released however the test ends: the runtime cannot shut down while the handler blocks.
    let _release = Release(Arc::clone(&release));
    let blocking = Arc::clone(&release);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let handled_id: Arc<std::sync::Mutex<Option<String>>> = Arc::default();
    let app = app(&hub, &stores, Arc::clone(&started), move || {
        let release = Arc::clone(&blocking);
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            // Blocking work in the handler's own body: no await, so an abort of its task
            // cannot stop it.
            while !release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    })
    .await;
    let id = stores.publish(&Slow { n: 1 }, Some("k")).await.unwrap();
    *handled_id.lock().unwrap() = Some(id);
    until("the handler runs", || started.load(Ordering::SeqCst)).await;

    let arrived = Instant::now();
    let reply = hub
        .control(app.instance_id(), request(prepare("op-1")))
        .await
        .unwrap();
    let took = arrived.elapsed();
    match reply.result {
        Some(control_reply::Result::Refused(r)) => {
            assert_eq!(r.code, ControlRefusal::Failed as i32, "{r:?}");
            assert!(
                r.message.contains("did not stop within 8s"),
                "{}",
                r.message
            );
        }
        other => panic!("never ok while a handler runs: {other:?}"),
    }
    assert!(
        took >= Duration::from_secs(8) && took < Duration::from_millis(9_500),
        "the 8s bound from the arrival: {took:?}"
    );
    assert_eq!(
        lock_holder(&stores).await.as_deref(),
        Some("op-1"),
        "the lock stays taken"
    );
    let second = hub
        .control(app.instance_id(), request(prepare("op-2")))
        .await
        .unwrap();
    assert!(
        matches!(&second.result, Some(control_reply::Result::Refused(r)) if r.code == ControlRefusal::Locked as i32),
        "{second:?}"
    );

    // The finish is answered while the handler still blocks: the restart never waits for it.
    let finished = tokio::time::timeout(
        Duration::from_secs(5),
        hub.control(app.instance_id(), request(finish("op-1"))),
    )
    .await
    .expect("the finish is answered while the handler still runs")
    .unwrap();
    assert!(
        matches!(finished.result, Some(control_reply::Result::Ok(_))),
        "{finished:?}"
    );
    assert_eq!(lock_holder(&stores).await, None);
    // Another control request is answered too.
    let paused = tokio::time::timeout(
        Duration::from_secs(5),
        hub.control(
            app.instance_id(),
            request(Action::Pause(proto::ProcessorPause {})),
        ),
    )
    .await
    .expect("a later control request is answered")
    .unwrap();
    assert!(
        matches!(paused.result, Some(control_reply::Result::Ok(_))),
        "{paused:?}"
    );
    hub.control(
        app.instance_id(),
        request(Action::Resume(proto::ProcessorResume {})),
    )
    .await
    .unwrap();

    // Once the handler returns the processor starts again (on a later poll): the record, never
    // acknowledged, comes again.
    let id = handled_id.lock().unwrap().clone().expect("the record's id");
    release.store(true, Ordering::SeqCst);
    let deadline = Instant::now() + Duration::from_secs(20);
    while calls.load(Ordering::SeqCst) < 2 {
        assert!(
            Instant::now() < deadline,
            "the processor never started again"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    until("the record is handled", || stores.processed(&id)).await;
    app.shutdown().await;
    hub.shutdown();
}

/// A handler that returns once it is cancelled (an ordinary await) lets the prepare answer ok
/// within the bound; its record is neither acknowledged nor marked processed, and once the reset
/// finishes it comes again and is handled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_handler_that_returns_lets_the_prepare_answer_ok_and_its_record_comes_again() {
    let hub = InProcessHub::start().unwrap();
    let stores = InMemoryStores::new();
    let started = Arc::new(AtomicBool::new(false));
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let app = app(&hub, &stores, Arc::clone(&started), move || {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            // The first attempt sleeps for ever (until cancelled); the next one returns.
            if call == 0 {
                std::future::pending::<()>().await;
            }
        })
    })
    .await;
    let id = stores.publish(&Slow { n: 1 }, Some("k")).await.unwrap();
    until("the handler runs", || started.load(Ordering::SeqCst)).await;

    let arrived = Instant::now();
    let reply = hub
        .control(app.instance_id(), request(prepare("op-1")))
        .await
        .unwrap();
    let took = arrived.elapsed();
    assert!(
        matches!(reply.result, Some(control_reply::Result::Ok(_))),
        "{reply:?}"
    );
    assert!(
        took >= Duration::from_secs(5) && took < Duration::from_secs(8),
        "cancelled at 5s, answered before 8s: {took:?}"
    );
    assert!(!stores.processed(&id), "no marker for the cancelled record");
    let finished = hub
        .control(app.instance_id(), request(finish("op-1")))
        .await
        .unwrap();
    assert!(
        matches!(finished.result, Some(control_reply::Result::Ok(_))),
        "{finished:?}"
    );
    until("the record comes again and is handled", || {
        stores.processed(&id)
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), 2, "handled again once");
    assert!(
        stores.dead_letters().await.unwrap().is_empty(),
        "a cancelled attempt is never a dead letter"
    );
    app.shutdown().await;
    hub.shutdown();
}

/// Another instance's reset seen by the poll (`converge`, holding the processor's serial lock)
/// while this instance's handler ignores its cancellation: the poll waits for the consumer only
/// within its bound, so a control request to the processor is still answered; once the handler
/// returns, and the other reset ends, the processor consumes again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_instances_reset_never_holds_the_control_behind_a_handler_ignoring_its_cancellation()
 {
    let hub = InProcessHub::start().unwrap();
    let stores = InMemoryStores::new();
    let started = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let _release = Release(Arc::clone(&release));
    let blocking = Arc::clone(&release);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let app = app(&hub, &stores, Arc::clone(&started), move || {
        let release = Arc::clone(&blocking);
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            while !release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(10));
            }
        })
    })
    .await;
    let id = stores.publish(&Slow { n: 1 }, Some("k")).await.unwrap();
    until("the handler runs", || started.load(Ordering::SeqCst)).await;

    // Another instance takes the lock: this one's next poll (every 5 s) leaves the subscription.
    let now = snodra_messaging::time::now_ms();
    let taken = stores
        .store()
        .processor_control()
        .lock(PROCESSOR, "op-elsewhere", now + 60_000, now)
        .await
        .unwrap();
    assert!(
        matches!(taken, snodra_messaging::store::Locked::Taken),
        "{taken:?}"
    );
    // Past the next poll and the bound of its stop.
    tokio::time::sleep(Duration::from_secs(7)).await;

    let asked = Instant::now();
    let paused = tokio::time::timeout(
        Duration::from_secs(10),
        hub.control(
            app.instance_id(),
            request(Action::Pause(proto::ProcessorPause {})),
        ),
    )
    .await
    .expect("a control request is answered while the handler still runs")
    .unwrap();
    assert!(
        matches!(paused.result, Some(control_reply::Result::Ok(_))),
        "{paused:?}"
    );
    assert!(
        asked.elapsed() < Duration::from_secs(10),
        "answered within the bound: {:?}",
        asked.elapsed()
    );
    hub.control(
        app.instance_id(),
        request(Action::Resume(proto::ProcessorResume {})),
    )
    .await
    .unwrap();

    // The handler returns and the other reset ends: the processor consumes again, the record
    // (never acknowledged) comes again and is handled.
    release.store(true, Ordering::SeqCst);
    assert!(
        stores
            .store()
            .processor_control()
            .release(PROCESSOR, "op-elsewhere", snodra_messaging::time::now_ms())
            .await
            .unwrap()
    );
    let deadline = Instant::now() + Duration::from_secs(25);
    while calls.load(Ordering::SeqCst) < 2 {
        assert!(
            Instant::now() < deadline,
            "the processor never consumed again"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    until("the record is handled", || stores.processed(&id)).await;
    app.shutdown().await;
    hub.shutdown();
}
