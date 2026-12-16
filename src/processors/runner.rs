//! One event processor under control: its consumer, started and stopped by what its
//! `processor_control` document says, and the leased reset.
//!
//! The runner reads the document before the consumer first reads and then every
//! [`CONTROL_POLL`]: a pause pauses the subscription (it keeps its segments), the replay ranges
//! reach the consumer and the status, a range is removed once this instance is past its end, a
//! held lease that passed without renewal is cleared (and the consumer starts again), and an
//! unexpired lock this instance was not prepared for keeps the consumer out of its subscription.
//! A [`ControlRequest`](crate::proto::ControlRequest) is the fast path to the same state.
//!
//! Leaving the subscription is stopping the consumer task, which closes its subscription (the
//! acknowledgements are flushed, its segments go to the other instances); starting again
//! subscribes again, from the subscription's committed positions. A reset needs the event store's
//! capability `replay`: without it, `reset_prepare` and `reset_execute` are refused `UNSUPPORTED`
//! before anything changes.

use std::cmp::Ordering as Order;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;

use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::ProcessorMonitor;
use super::monitor::cut_bytes;
use super::reset::{ResetContext, ResetHandler, merged, replaying};
use crate::error::MessagingError;
use crate::event_store::{
    Capability, EventStoreError, ReplayRange, ResetTarget, SubscriptionAdmin,
};
use crate::events::{ConsumerControl, EventConsumer, LocalEventDispatcher, ProcessorSettings};
use crate::proto::{self, ControlRefusal};
use crate::store::{Locked, ProcessedEventStore, ProcessorControlStore};
use crate::time::duration_text;
use crate::time::{after, now_ms as now, rfc3339};

/// How often the runner reads its processor's control document.
pub const CONTROL_POLL: Duration = Duration::from_secs(5);
/// How often the executing instance extends its own lease while `reset_execute` runs.
pub const LEASE_KEEP: Duration = Duration::from_secs(10);
/// For how long at most it does (the hub's default `SNODRA_SERVER_RESET_TIMEOUT`): an execute that
/// hangs longer lets the lease pass, so the other instances consume again.
pub const LEASE_KEEP_MAX: Duration = Duration::from_secs(120);
/// For how long at least an operation that ended here (finished, aborted, its lease passed or its
/// lock lost) is remembered, twice its lease when that is longer: a prepare of it is then a late
/// renewal and never takes the lock again. Never longer than a day.
pub const FINISHED_KEPT: Duration = Duration::from_secs(60);
/// How long a reset prepare waits, from its arrival, for the consumer to stop: the hub's control
/// timeout (10 s by default) leaves 2 s for the answer.
pub const PREPARE_BOUND: Duration = Duration::from_secs(8);
/// When, from the prepare's arrival, a handler still running is cancelled.
pub const PREPARE_CANCEL_AFTER: Duration = Duration::from_secs(5);
/// How long any other stop of the consumer under the serial lock (a reset of another instance
/// seen by the poll) waits for it while holding the processor's serial lock: the prepare's bound, so a
/// control request queued behind it still gets its answer within the hub's control timeout.
pub const STOP_BOUND: Duration = PREPARE_BOUND;
/// How long the shutdown waits for the record in hand (Kotlin's consumer stop timeout).
pub const SHUTDOWN_BOUND: Duration = Duration::from_secs(30);

/// Why a control action was refused. Nothing changed unless the message says what did (an
/// execute refused after its reset handlers ran).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refusal {
    pub code: ControlRefusal,
    pub message: String,
}

impl Refusal {
    pub fn new(code: ControlRefusal, message: impl Into<String>) -> Refusal {
        Refusal {
            code,
            message: message.into(),
        }
    }

    pub(crate) fn failed(e: &impl std::fmt::Display) -> Refusal {
        Refusal::new(ControlRefusal::Failed, e.to_string())
    }
}

impl From<EventStoreError> for Refusal {
    fn from(e: EventStoreError) -> Refusal {
        match e {
            EventStoreError::Invalid(m) => Refusal::new(ControlRefusal::Invalid, m),
            EventStoreError::SubscribersActive(m) => {
                Refusal::new(ControlRefusal::SubscribersActive, m)
            }
            EventStoreError::Unsupported(capability) => unsupported(capability),
            e @ (EventStoreError::Rejected(_) | EventStoreError::Failed(_)) => {
                Refusal::new(ControlRefusal::Failed, e.to_string())
            }
        }
    }
}

/// The refusal of an action the event store's capabilities do not cover.
fn unsupported(capability: Capability) -> Refusal {
    Refusal::new(
        ControlRefusal::Unsupported,
        format!("the event store lacks the capability {capability}"),
    )
}

/// The consumer running now.
struct Run {
    stop: CancellationToken,
    /// Cancels the handler of the record in hand.
    abandon: CancellationToken,
    task: JoinHandle<()>,
}

/// The reset this instance was prepared for.
#[derive(Clone, Debug)]
struct Held {
    id: String,
    lease: Duration,
}

/// Clears [`ProcessorRunner::executing`] however the execute ends (a panic or a dropped request
/// included).
struct Executing<'a>(&'a Mutex<Option<String>>);

impl Drop for Executing<'_> {
    fn drop(&mut self) {
        if let Ok(mut executing) = self.0.lock() {
            *executing = None;
        }
    }
}

/// See the module docs.
pub struct ProcessorRunner {
    settings: ProcessorSettings,
    dispatcher: Arc<LocalEventDispatcher>,
    monitor: Arc<ProcessorMonitor>,
    control: Arc<ConsumerControl>,
    store: Arc<dyn ProcessorControlStore>,
    markers: Arc<dyn ProcessedEventStore>,
    reset_handlers: Vec<ResetHandler>,
    run: tokio::sync::Mutex<Option<Run>>,
    held: Mutex<Option<Held>>,
    /// The operation whose `reset_execute` runs here now (the dead letters do not wait for it).
    executing: Mutex<Option<String>>,
    /// One control action of this processor at a time, the poll included (a renewal of the held
    /// operation excepted).
    serial: Arc<tokio::sync::Mutex<()>>,
    /// The operations that ended here, until when they are remembered ([`FINISHED_KEPT`]).
    finished: Mutex<HashMap<String, Instant>>,
    /// Test seam: awaited by the next poll that finds the held lease passed, between reading the
    /// document and clearing the lock.
    pause_before_expiry: Mutex<Option<BoxFuture<'static, ()>>>,
    cancel: CancellationToken,
}

impl ProcessorRunner {
    /// The runner of the processor `settings` describe; nothing starts before
    /// [`start`](Self::start). `cancel` stops it (the service's shutdown).
    pub fn new(
        settings: ProcessorSettings,
        dispatcher: Arc<LocalEventDispatcher>,
        store: Arc<dyn ProcessorControlStore>,
        markers: Arc<dyn ProcessedEventStore>,
        reset_handlers: Vec<ResetHandler>,
        cancel: CancellationToken,
    ) -> Arc<ProcessorRunner> {
        let monitor = Arc::new(ProcessorMonitor::new(
            &settings.name,
            &settings.subscription,
            &settings.events,
            settings.dead_letter_mode,
            dispatcher.event_types(),
        ));
        let control = Arc::new(ConsumerControl::new(Arc::clone(&settings.events)));
        Arc::new(ProcessorRunner {
            settings,
            dispatcher,
            monitor,
            control,
            store,
            markers,
            reset_handlers,
            run: tokio::sync::Mutex::new(None),
            held: Mutex::new(None),
            executing: Mutex::new(None),
            serial: Arc::new(tokio::sync::Mutex::new(())),
            finished: Mutex::new(HashMap::new()),
            pause_before_expiry: Mutex::new(None),
            cancel,
        })
    }

    /// Test seam: the next poll that finds the held lease passed awaits `pause` after reading the
    /// control document and before clearing the lock (a renewal lands in between).
    #[doc(hidden)]
    pub fn pause_before_next_expiry(&self, pause: BoxFuture<'static, ()>) {
        *self.pause_before_expiry.lock().unwrap() = Some(pause);
    }

    /// Remembers that `operation` ended here (see [`FINISHED_KEPT`]).
    fn ended(&self, operation: &str, lease: Duration) {
        let now = Instant::now();
        let mut finished = self.finished.lock().unwrap();
        finished.retain(|_, until| *until > now);
        let kept = FINISHED_KEPT
            .max(lease.saturating_mul(2))
            .min(Duration::from_secs(86_400));
        finished.insert(operation.to_string(), now + kept);
    }

    /// Whether `operation` ended here recently.
    fn has_ended(&self, operation: &str) -> bool {
        self.finished
            .lock()
            .unwrap()
            .get(operation)
            .is_some_and(|until| *until > Instant::now())
    }

    pub fn name(&self) -> &str {
        &self.settings.name
    }

    pub fn monitor(&self) -> Arc<ProcessorMonitor> {
        Arc::clone(&self.monitor)
    }

    pub(crate) fn serial(&self) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.serial)
    }

    /// Reads the control document, starts the consumer unless it says otherwise, and keeps
    /// following it every [`CONTROL_POLL`] until the cancel; then stops the consumer.
    pub fn start(self: &Arc<Self>) -> JoinHandle<()> {
        let me = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                {
                    let _serial = tokio::select! {
                        serial = me.serial.lock() => serial,
                        _ = me.cancel.cancelled() => break,
                    };
                    me.converge().await;
                }
                tokio::select! {
                    _ = me.cancel.cancelled() => break,
                    _ = tokio::time::sleep(CONTROL_POLL) => {}
                }
            }
            // The shutdown: the record in hand may finish (Kotlin's stop timeout, never cancelled
            // before it); a handler still running then is left behind.
            let until = Instant::now() + SHUTDOWN_BOUND;
            me.stop_consumer_by(until, until).await;
        })
    }

    /// Applies the control document (see the module docs). The caller holds `serial`. When the
    /// document cannot be read nothing changes (and a consumer that never started does not start).
    pub(crate) async fn converge(&self) {
        let name = self.name();
        let doc = match self.store.get(name).await {
            Ok(doc) => doc,
            Err(e) => {
                tracing::warn!(processor = %name, "cannot read the processor's control document: {e}");
                self.monitor
                    .error(&format!("processor control document: {e}"));
                return;
            }
        };
        let now = now();
        self.apply_replay(&doc.replay);
        let mut held = self.held.lock().unwrap().clone();
        if let Some(h) = &held {
            let lost = match &doc.operation {
                Some(op) if op.id == h.id && !op.holds_at(now) => {
                    let pause = self.pause_before_expiry.lock().unwrap().take();
                    if let Some(pause) = pause {
                        pause.await;
                    }
                    match self.store.expire(name, &h.id, now).await {
                        Ok(true) => {}
                        // Renewed meanwhile: still held; the next poll reads the new lease.
                        Ok(false) => return,
                        Err(e) => {
                            tracing::warn!(processor = %name, operation = %h.id, "cannot clear the expired lock: {e}");
                            return;
                        }
                    }
                    tracing::warn!(processor = %name, operation = %h.id, "the reset's lease passed without a renewal: the lock is released and the processor consumes again");
                    true
                }
                Some(op) if op.id == h.id => false,
                _ => {
                    tracing::info!(processor = %name, operation = %h.id, "the reset no longer holds the lock: the processor consumes again");
                    true
                }
            };
            if lost {
                self.ended(&h.id, h.lease);
                held = None;
                *self.held.lock().unwrap() = None;
            }
        }
        let lock = held.map(|h| h.id).or_else(|| {
            doc.operation
                .as_ref()
                .filter(|op| op.holds_at(now))
                .map(|op| op.id.clone())
        });
        self.monitor.set_operation(lock.as_deref());
        self.set_paused(doc.paused).await;
        match lock {
            Some(operation) => {
                if self.leave().await {
                    tracing::info!(processor = %name, operation = %operation, "a reset holds the processor's lock: its consumer left its subscription until the reset ends");
                }
            }
            None => {
                self.start_consumer().await;
                self.remove_passed_ranges(&doc.replay).await;
            }
        }
    }

    /// Pauses or resumes the running consumer (and every later one) and the status.
    async fn set_paused(&self, paused: bool) {
        let changed = self.control.paused() != paused;
        self.control.set_paused(paused);
        self.monitor.set_paused(paused);
        if changed {
            tracing::info!(processor = %self.name(), paused, "processor {}", if paused { "paused" } else { "resumed" });
        }
    }

    fn apply_replay(&self, ranges: &[ReplayRange]) {
        let mine: Vec<ReplayRange> = ranges
            .iter()
            .filter(|r| r.source == self.settings.subscription.source)
            .cloned()
            .collect();
        let events = &self.settings.events;
        let mut until: HashMap<String, String> = HashMap::new();
        for r in &mine {
            match until.get(&r.segment) {
                Some(at) if events.compare(at, &r.until).is_ok_and(|o| o != Order::Less) => {}
                _ => {
                    until.insert(r.segment.clone(), r.until.clone());
                }
            }
        }
        self.control.set_replay(mine);
        self.monitor.set_replay(until);
    }

    /// Removes each open range of an assigned segment this instance is past the end of.
    async fn remove_passed_ranges(&self, ranges: &[ReplayRange]) {
        for r in ranges
            .iter()
            .filter(|r| r.source == self.settings.subscription.source)
        {
            if !self.monitor.passed_on(&r.segment, &r.until) {
                continue;
            }
            match self.store.remove_range(self.name(), r, now()).await {
                Ok(true) => {
                    tracing::info!(processor = %self.name(), segment = %r.segment, from = %r.from, until = %r.until, "replay range done")
                }
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(processor = %self.name(), segment = %r.segment, "cannot remove the replay range: {e}")
                }
            }
        }
    }

    /// Starts a consumer unless one runs (one that ended by itself is started again). One told to
    /// stop whose handler still runs (it ignored its cancellation) is never waited for: nothing
    /// starts, and a later poll ([`CONTROL_POLL`]) starts the consumer once it ended.
    async fn start_consumer(&self) {
        let mut run = self.run.lock().await;
        if run.as_ref().is_some_and(|r| !r.task.is_finished()) {
            if run.as_ref().is_some_and(|r| r.stop.is_cancelled()) {
                tracing::info!(processor = %self.name(), "the previous consumer's handler still runs: the processor starts once it returned");
            }
            return;
        }
        if let Some(ended) = run.take() {
            let _ = ended.task.await;
        }
        if self.cancel.is_cancelled() {
            return;
        }
        self.monitor.starting();
        let consumer = match EventConsumer::controlled(
            self.settings.clone(),
            Arc::clone(&self.dispatcher),
            Arc::clone(&self.monitor),
            Arc::clone(&self.control),
        ) {
            Ok(c) => c,
            Err(e) => {
                tracing::error!(processor = %self.name(), "cannot create the processor's consumer: {e}");
                self.monitor
                    .error(&format!("cannot create the consumer: {e}"));
                self.monitor.stopped();
                return;
            }
        };
        let stop = self.cancel.child_token();
        let abandon = consumer.abandon();
        let task = consumer.start(stop.clone());
        *run = Some(Run {
            stop,
            abandon,
            task,
        });
    }

    /// Stops the consumer, waiting for it at most [`STOP_BOUND`] (a handler still running at
    /// [`PREPARE_CANCEL_AFTER`] is cancelled); true when one ran. One still running at the bound (a
    /// handler that ignored its cancellation) is kept, already told to stop: nothing here, nor the
    /// next start, waits for it any longer, and a later poll starts the consumer once it ended.
    async fn stop_consumer(&self) -> bool {
        let ran = self.run.lock().await.is_some();
        let now = Instant::now();
        self.stop_consumer_by(now + STOP_BOUND, now + PREPARE_CANCEL_AFTER)
            .await;
        ran
    }

    /// Stops the consumer for a reset holding the lock; true when one ran. One already told to stop
    /// whose handler still runs (it ignored its cancellation) is left to end, never waited for
    /// again: the poll must not hold `serial` for it.
    async fn leave(&self) -> bool {
        {
            let run = self.run.lock().await;
            if run
                .as_ref()
                .is_some_and(|r| r.stop.is_cancelled() && !r.task.is_finished())
            {
                return false;
            }
        }
        self.stop_consumer().await
    }

    /// Stops the consumer by `until`: the record in hand finishes, and a handler still running at
    /// `cancel_at` is cancelled. False when it still runs at `until` (a handler that ignored its
    /// cancellation): it is kept, already told to stop, and the next start waits for it.
    async fn stop_consumer_by(&self, until: Instant, cancel_at: Instant) -> bool {
        let started = Instant::now();
        let mut slot = self.run.lock().await;
        let Some(mut run) = slot.take() else {
            self.monitor.stopped();
            return true;
        };
        run.stop.cancel();
        let ended = tokio::select! {
            _ = &mut run.task => true,
            _ = tokio::time::sleep_until(cancel_at.min(until).into()) => false,
        };
        let ended = ended
            || {
                if !run.task.is_finished() {
                    tracing::warn!(processor = %self.name(), "the handler of the record in hand still runs: cancelling it");
                    run.abandon.cancel();
                }
                tokio::select! {
                    _ = &mut run.task => true,
                    _ = tokio::time::sleep_until(until.into()) => false,
                }
            };
        if !ended {
            tracing::warn!(processor = %self.name(), "the processor did not stop within {}: a handler is still running", duration_text(until.saturating_duration_since(started)));
            *slot = Some(run);
            return false;
        }
        self.monitor.stopped();
        true
    }

    /// A pause (`by` the control id, or `local`) or a resume: written to the document, then
    /// applied. The caller holds `serial`.
    pub(crate) async fn pause(&self, paused: bool, by: &str) -> Result<(), MessagingError> {
        self.store
            .set_paused(self.name(), paused, by, now())
            .await?;
        self.set_paused(paused).await;
        Ok(())
    }

    /// The renewal of the operation this instance holds, answered without waiting for `serial`
    /// (never queued behind an execute); `None` when it is not a renewal.
    pub(crate) async fn renew(
        &self,
        operation: &str,
        lease: Duration,
    ) -> Option<Result<String, Refusal>> {
        let held = self.held.lock().unwrap().clone()?;
        if held.id != operation {
            return None;
        }
        let now = now();
        match self
            .store
            .extend(self.name(), operation, after(now, lease), now)
            .await
        {
            Ok(true) => {
                if let Some(h) = self.held.lock().unwrap().as_mut() {
                    h.lease = lease;
                }
                Some(Ok("lease renewed".into()))
            }
            // The lock is gone (its lease passed and it was cleared, or the operation finished
            // meanwhile): never taken again by a late renewal.
            Ok(false) => {
                {
                    let mut held = self.held.lock().unwrap();
                    if held.as_ref().is_some_and(|h| h.id == operation) {
                        *held = None;
                    }
                }
                self.ended(operation, lease);
                Some(Err(Refusal::new(
                    ControlRefusal::NotPrepared,
                    format!(
                        "lock lost: operation {operation} no longer holds the lock of processor '{}'",
                        self.name()
                    ),
                )))
            }
            Err(e) => Some(Err(Refusal::failed(&e))),
        }
    }

    /// `reset_prepare`: takes the lock (or renews it) and leaves the subscription; an operation
    /// that already ended here is a late renewal, refused without taking the lock; `UNSUPPORTED`
    /// without the capability `replay`. The caller holds `serial`.
    pub(crate) async fn prepare(
        &self,
        operation: &str,
        lease: Duration,
        arrived: Instant,
    ) -> Result<String, Refusal> {
        // The lease is checked by the control, before a renewal too.
        if operation.is_empty() {
            return Err(Refusal::new(
                ControlRefusal::Invalid,
                super::control::BAD_PREPARE,
            ));
        }
        if !self.settings.events.supports(Capability::Replay) {
            return Err(unsupported(Capability::Replay));
        }
        if self.has_ended(operation) {
            return Err(Refusal::new(
                ControlRefusal::NotPrepared,
                format!("operation {operation} already finished on this instance"),
            ));
        }
        let now = now();
        match self
            .store
            .lock(self.name(), operation, after(now, lease), now)
            .await
        {
            Err(e) => Err(Refusal::failed(&e)),
            Ok(Locked::Held(other)) => Err(Refusal::new(
                ControlRefusal::Locked,
                format!(
                    "operation {} holds the lock of processor '{}' until {}",
                    other.id,
                    self.name(),
                    rfc3339(other.lease_until_ms)
                ),
            )),
            Ok(Locked::Taken) => {
                *self.held.lock().unwrap() = Some(Held {
                    id: operation.to_string(),
                    lease,
                });
                self.monitor.set_operation(Some(operation));
                // The record in hand finishes (cancelled after PREPARE_CANCEL_AFTER) and the
                // subscription is left within the bound, or never "prepared".
                if !self
                    .stop_consumer_by(arrived + PREPARE_BOUND, arrived + PREPARE_CANCEL_AFTER)
                    .await
                {
                    // The lock stays taken: the reset's finish or its lease running out releases
                    // it, and the consumer resumes then.
                    return Err(Refusal::new(
                        ControlRefusal::Failed,
                        format!(
                            "the subscription did not stop within {}: the handler of the record in hand of processor '{}' is still running (it ignored its cancellation); operation {operation} keeps the lock",
                            duration_text(PREPARE_BOUND),
                            self.name()
                        ),
                    ));
                }
                Ok(format!(
                    "stopped, left the subscription {}",
                    self.settings.subscription.name
                ))
            }
        }
    }

    /// The operation whose `reset_execute` runs on this instance now, if any.
    pub(crate) fn executing(&self) -> Option<String> {
        self.executing.lock().unwrap().clone()
    }

    /// The local operation that holds the lock, if any.
    fn held(&self) -> Option<Held> {
        self.held.lock().unwrap().clone()
    }

    fn not_prepared(&self, operation: &str, held: Option<&Held>) -> Refusal {
        Refusal::new(
            ControlRefusal::NotPrepared,
            match held {
                Some(h) => format!(
                    "processor '{}' is prepared for operation {}, not {operation}",
                    self.name(),
                    h.id
                ),
                None => format!(
                    "processor '{}' is not prepared for operation {operation}",
                    self.name()
                ),
            },
        )
    }

    /// `reset_execute` on the instance chosen to run it (it holds the operation): resolves the
    /// target, checks nobody reads the subscription, runs the reset handlers, deletes the markers
    /// of the ranges, writes the ranges and moves the committed positions, keeping its own lease
    /// all along. Right after the reset handlers and again before the positions move the lease
    /// must still be extended (and the execute within [`LEASE_KEEP_MAX`]): otherwise another
    /// instance may consume or reset already, and it stops (`FAILED`, "lease lost"). A refusal
    /// after the reset handlers ran says what changed; `UNSUPPORTED` without the capability
    /// `replay`. The caller holds `serial`.
    pub(crate) async fn execute(
        &self,
        operation: &str,
        target: ResetTarget,
    ) -> Result<proto::ResetOutcome, Refusal> {
        if !self.settings.events.supports(Capability::Replay) {
            return Err(unsupported(Capability::Replay));
        }
        let Some(held) = self.held().filter(|h| h.id == operation) else {
            return Err(self.not_prepared(operation, self.held().as_ref()));
        };
        let keeper = {
            let (store, name, op, lease) = (
                self.store.clone(),
                self.name().to_string(),
                held.id.clone(),
                held.lease,
            );
            tokio::spawn(async move {
                let until = tokio::time::Instant::now() + LEASE_KEEP_MAX;
                loop {
                    tokio::time::sleep(LEASE_KEEP.min(lease / 2)).await;
                    if tokio::time::Instant::now() >= until {
                        tracing::warn!(processor = %name, operation = %op, "the reset runs longer than {}: its lease is no longer extended", duration_text(LEASE_KEEP_MAX));
                        return;
                    }
                    let now = now();
                    if let Err(e) = store.extend(&name, &op, after(now, lease), now).await {
                        tracing::warn!(processor = %name, operation = %op, "cannot extend the lease while the reset runs: {e}");
                    }
                }
            })
        };
        *self.executing.lock().unwrap() = Some(held.id.clone());
        let _executing = Executing(&self.executing);
        let result = self.execute_held(&held, target, Instant::now()).await;
        keeper.abort();
        result
    }

    /// The lease of `held` extended, `started` within [`LEASE_KEEP_MAX`]; else the refusal
    /// "lease lost".
    async fn keep_lease(&self, held: &Held, started: Instant) -> Result<(), Refusal> {
        let lost = |why: String| Refusal::new(ControlRefusal::Failed, format!("lease lost: {why}"));
        if started.elapsed() >= LEASE_KEEP_MAX {
            return Err(lost(format!(
                "the reset ran longer than {}",
                duration_text(LEASE_KEEP_MAX)
            )));
        }
        let now = now();
        match self
            .store
            .extend(self.name(), &held.id, after(now, held.lease), now)
            .await
        {
            Ok(true) => Ok(()),
            Ok(false) => Err(lost(format!(
                "operation {} no longer holds the lock of processor '{}'",
                held.id,
                self.name()
            ))),
            Err(e) => Err(lost(format!("cannot extend it: {e}"))),
        }
    }

    async fn execute_held(
        &self,
        held: &Held,
        target: ResetTarget,
        started: Instant,
    ) -> Result<proto::ResetOutcome, Refusal> {
        let operation = held.id.as_str();
        let name = self.name().to_string();
        let subscription = &self.settings.subscription;
        let admin = OffThread(Some(self.settings.events.admin(subscription)?));
        let (admin, plan, members) = {
            let target = target.clone();
            blocking(move || {
                let plan = admin.get().plan(&target)?;
                let members = admin.get().members()?;
                Ok((admin, plan, members))
            })
            .await?
        };
        if !members.is_empty() {
            return Err(Refusal::new(
                ControlRefusal::SubscribersActive,
                format!(
                    "subscription {} still has subscribers: {}",
                    subscription.name,
                    members.join(", ")
                ),
            ));
        }
        let open = self
            .store
            .get(&name)
            .await
            .map_err(|e| Refusal::failed(&e))?
            .replay;
        let events = Arc::clone(&self.settings.events);
        // A position the event store cannot read has no order: equal, so it neither opens nor
        // extends a range.
        let compare = |a: &str, b: &str| events.compare(a, b).unwrap_or(Order::Equal);
        let ranges = replaying(&plan, &target, &open, &compare);
        let mut done = Changed::default();
        if !ranges.is_empty() {
            let ctx = ResetContext {
                processor: name.clone(),
                operation_id: operation.to_string(),
                target: target.clone(),
                ranges: ranges.clone(),
            };
            for handler in &self.reset_handlers {
                let run = tokio::spawn(handler(ctx.clone()));
                done.reset_handlers += 1;
                let failure = match run.await {
                    Ok(Ok(())) => None,
                    Ok(Err(e)) => Some(e.to_string()),
                    Err(join) if join.is_panic() => Some("the reset handler panicked".into()),
                    Err(join) => Some(format!("the reset handler did not finish: {join}")),
                };
                if let Some(failure) = failure {
                    let failure = Refusal::new(
                        ControlRefusal::ResetHandlerFailed,
                        format!(
                            "reset handler {} of {}: {}",
                            done.reset_handlers,
                            self.reset_handlers.len(),
                            cut_bytes(&failure, MAX_CAUSE_BYTES)
                        ),
                    );
                    return Err(done.told(failure));
                }
            }
        }
        let markers = &self.markers;
        let finished = async {
            self.keep_lease(held, started).await?;
            if !ranges.is_empty() {
                done.markers_deleted += markers
                    .delete_markers(&name, &ranges)
                    .await
                    .map_err(|e| Refusal::failed(&e))?;
            }
            self.store
                .set_replay(&name, &merged(&open, &ranges, &compare), now())
                .await
                .map_err(|e| Refusal::failed(&e))?;
            done.ranges_written = !ranges.is_empty();
            self.keep_lease(held, started).await?;
            blocking(move || admin.get().apply(&plan)).await
        }
        .await;
        if let Err(refusal) = finished {
            return Err(done.told(refusal));
        }
        let Changed {
            reset_handlers,
            markers_deleted,
            ..
        } = done;
        tracing::info!(processor = %name, operation = %operation, target = %target.describe(), ranges = ?ranges, markers_deleted, reset_handlers, "processor reset");
        Ok(proto::ResetOutcome {
            ranges: ranges
                .iter()
                .map(|r| proto::ReplayRange {
                    segment: r.segment.clone(),
                    from: r.from.clone(),
                    until: r.until.clone(),
                })
                .collect(),
            markers_deleted,
            reset_handlers,
        })
    }

    /// `reset_finish`: releases the lock of `operation` (never another's) and consumes again,
    /// honouring the pause; idempotent when nothing is held here. The caller holds `serial`.
    pub(crate) async fn finish(&self, operation: &str, aborted: bool) -> Result<String, Refusal> {
        let held = self.held();
        if let Some(h) = held.as_ref().filter(|h| h.id != operation) {
            return Err(self.not_prepared(operation, Some(h)));
        }
        self.store
            .release(self.name(), operation, now())
            .await
            .map_err(|e| Refusal::failed(&e))?;
        *self.held.lock().unwrap() = None;
        self.ended(operation, held.as_ref().map_or(Duration::ZERO, |h| h.lease));
        self.converge().await;
        Ok(match (held.is_some(), aborted) {
            (false, _) => format!("operation {operation} is not held here"),
            (true, true) => "aborted; the processor consumes again".into(),
            (true, false) => "the processor consumes again".into(),
        })
    }
}

/// The most bytes of a reset handler's or the event store's error in a refusal that also says
/// what changed.
const MAX_CAUSE_BYTES: usize = 300;

/// What an execute changed before it stopped.
#[derive(Default)]
struct Changed {
    reset_handlers: u32,
    markers_deleted: u64,
    ranges_written: bool,
}

impl Changed {
    /// `refusal` with what changed, when anything did: "nothing changed" would be false then.
    fn told(&self, refusal: Refusal) -> Refusal {
        if self.reset_handlers == 0 && self.markers_deleted == 0 && !self.ranges_written {
            return refusal;
        }
        let markers = match self.markers_deleted {
            0 => "no markers deleted".to_string(),
            n => format!("{n} markers deleted"),
        };
        let ranges = if self.ranges_written {
            ", replay ranges written"
        } else {
            ""
        };
        Refusal {
            message: format!(
                "{}; reset handlers ran ({}), {markers}{ranges}, positions not moved: retry the reset",
                cut_bytes(&refusal.message, MAX_CAUSE_BYTES),
                self.reset_handlers
            ),
            ..refusal
        }
    }
}

/// An admin dropped on a blocking thread, whatever path the execute takes (an event store's
/// client may block while it shuts down, librdkafka's does).
struct OffThread(Option<Box<dyn SubscriptionAdmin>>);

impl OffThread {
    fn get(&self) -> &dyn SubscriptionAdmin {
        self.0.as_deref().expect("dropped only once")
    }
}

impl Drop for OffThread {
    fn drop(&mut self) {
        let Some(admin) = self.0.take() else {
            return;
        };
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                runtime.spawn_blocking(move || drop(admin));
            }
            Err(_) => drop(admin),
        }
    }
}

/// `work` on a blocking thread (the admin's calls block).
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, EventStoreError> + Send + 'static,
) -> Result<T, Refusal> {
    match tokio::task::spawn_blocking(work).await {
        Ok(result) => result.map_err(Refusal::from),
        Err(e) => Err(Refusal::new(
            ControlRefusal::Failed,
            format!("event store call failed: {e}"),
        )),
    }
}
