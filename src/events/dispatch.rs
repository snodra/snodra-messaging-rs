//! The local event dispatcher: runs one event inside this service, first through its ordinary
//! `event` handlers (stage 1), then through the saga stage (stage 2). Shared by the processors'
//! [`EventConsumer`](super::EventConsumer), the external sources, the webhook ingress and the
//! relay's `SagaCommandFailed` notices.
//!
//! Stage 1 is the consumer's own behaviour: the idempotency marker (the message store's processed
//! events, id `processor:<processor>:<dedupe_id>`) is recorded and the handlers run inside one
//! transaction of the store; a duplicate marker skips the stage, a handler failure rolls the
//! marker back. Stage 2 runs after stage 1 committed,
//! with markers and transactions of its own, so a redelivered record whose stage 1 is done goes
//! straight to it. **Stage 2 runs even when stage 1 failed**: the failure is held,
//! stage 2 runs, and then the failure is returned, so the caller redelivers or skips the record by
//! its own rules; a record that is skipped has still been seen by the sagas, and a redelivery
//! applies nothing twice because stage 2's markers decide. Both stages finish before the caller
//! acknowledges the record.

use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use tokio::sync::Mutex;

use super::skipped::SkippedVersions;
use crate::context::{CURRENT, MessageContext};
use crate::error::MessagingError;
use crate::hub::{EventContext, HandlerRegistry};
use crate::store::{MessageStore, ProcessedMarker, Tx};
use crate::time::now_ms;
use crate::versions::{PAYLOAD_VERSION_HEADER, header_version};
use tokio_util::sync::CancellationToken;

/// What running an event handler without a store fails with.
pub(crate) const HANDLER_NEEDS_STORE: &str =
    "an event handler needs a message store: add .store(...)";

/// What [`LocalEventDispatcher::dispatch`] did with an event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Outcome {
    /// An ordinary handler ran now, or the saga stage ran.
    Handled,
    /// The ordinary handlers had already run for this id and no saga is interested: nothing was done.
    Duplicate,
    /// No ordinary handler and no saga wants the type: nothing was done and no marker written.
    NoInterest,
    /// No ordinary handler, and the saga stage is interested in the type but the event reached no
    /// saga instance (the relay logs and counts a `SagaCommandFailed` nobody got).
    Unclaimed,
    /// The event names another version of the type than the one every interested handler and saga
    /// consumes: nothing was done and no marker written.
    Skipped,
}

/// The second stage of local event dispatch: the saga runtime. `interested` says whether any saga
/// type reacts to events of `type_name` (so a record no ordinary handler wants is still processed);
/// `process` hands the event to every interested saga type, each in its own transaction. By
/// contract `process` fails only when parking a failed event itself fails (the store is down, so
/// the record is redelivered instead of lost), never for a failing saga handler: such an event is
/// parked in `saga_failures`. It returns whether the event reached at least one saga
/// instance: applied, already applied before, or parked because its handler failed.
pub trait SagaStage: Send + Sync {
    fn interested(&self, type_name: &str) -> bool;

    /// The event types some saga type reacts to, for the processor status; none by
    /// default.
    fn event_types(&self) -> Vec<String> {
        Vec::new()
    }

    /// The handlers of those event types with the document of the event type each decodes to, for
    /// the event contracts a `Register` declares; none by default. A stage that lists an event type
    /// in [`event_types`](Self::event_types) and describes no handler of it fails the start (no
    /// contract can be declared for it), except the library's own saga failure notice, which is
    /// dispatched inside the instance and never published. An implementation that lists event types
    /// must describe them here, or its start fails.
    fn event_consumers(&self) -> Vec<crate::hub::EventConsumer> {
        Vec::new()
    }

    /// The version of the event type `type_name` the sagas consume (every consumer of a type
    /// declares the same one); `None` when no saga consumes it, or the stage does not say: any
    /// version is then taken. The default builds it from [`event_consumers`](Self::event_consumers)
    /// on every call: a stage consulted per record ([`SagaRuntime`](crate::saga::SagaRuntime)) keeps
    /// it in a map built once, and overrides this.
    fn event_version(&self, type_name: &str) -> Option<u32> {
        self.event_consumers()
            .iter()
            .find(|c| c.event_type == type_name)
            .and_then(|c| c.document.as_ref().ok())
            .map(|d| d.version)
    }

    fn process<'a>(
        &'a self,
        type_name: &'a str,
        payload: &'a [u8],
        ctx: &'a MessageContext,
    ) -> BoxFuture<'a, Result<bool, MessagingError>>;
}

/// No sagas: not interested in anything.
pub struct NoSagas;

impl SagaStage for NoSagas {
    fn interested(&self, _type_name: &str) -> bool {
        false
    }

    fn process<'a>(
        &'a self,
        _type_name: &'a str,
        _payload: &'a [u8],
        _ctx: &'a MessageContext,
    ) -> BoxFuture<'a, Result<bool, MessagingError>> {
        Box::pin(async { Ok(false) })
    }
}

/// See the module docs.
pub struct LocalEventDispatcher {
    /// `None` only in a service without event handlers and sagas (nothing reaches stage 1).
    store: Option<Arc<dyn MessageStore>>,
    registry: Arc<HandlerRegistry>,
    stage: Arc<dyn SagaStage>,
    /// Put before every stage-1 marker id: `processor:<name>:`.
    marker_prefix: String,
    /// The named processors whose stage 1 a [`dispatch`](Self::dispatch) also runs:
    /// the local entry points reach every processor's handlers.
    fan_out: Vec<Arc<LocalEventDispatcher>>,
    /// The skipped (scope, type, version) already reported at info: one per instance, shared by
    /// the dispatchers of the application (see [`with_skipped`](Self::with_skipped)).
    skipped: Arc<SkippedVersions>,
}

/// How stage 1 ended when it did not fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StageOneDone {
    /// The handlers ran and the marker was committed with their effects.
    Handled,
    /// The marker already existed: nothing ran.
    Duplicate,
}

/// What each stage of one [`dispatch_stages`](LocalEventDispatcher::dispatch_stages) did.
#[derive(Debug)]
pub struct Stages {
    /// `None`: stage 1 did not run (no ordinary handler for the type, or it was not asked for).
    pub stage_one: Option<Result<StageOneDone, MessagingError>>,
    /// `None`: no saga is interested in the type. `Ok(applied)` as [`SagaStage::process`].
    pub stage_two: Option<Result<bool, MessagingError>>,
    /// How long stage 1 took (its marker transaction with the handlers), when it ran.
    pub stage_one_took: Option<Duration>,
}

/// Where the record of a stage-1 marker sits: the processors' markers (and a dead
/// letter's retry, which is that record's stage 1) carry it, so a replay deletes exactly the
/// markers of its range. Markers of local dispatch, sagas, ingress and failure notices have none.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MarkerPosition {
    pub processor: String,
    pub source: String,
    pub segment: String,
    pub position: String,
}

/// How a processor dispatches one record ([`LocalEventDispatcher::dispatch_record`]).
#[derive(Clone, Copy, Debug)]
pub struct RecordDispatch<'a> {
    /// Written into stage 1's marker.
    pub position: Option<&'a MarkerPosition>,
    /// Run stage 1 (false for a SEQUENCED record, which only the sagas see).
    pub stage_one: bool,
    /// The record is in a replay range: stage 1 runs without the handlers registered
    /// with `disallow_replay`, and stage 2 (the sagas) does not run.
    pub replay: bool,
    /// Cancels the handler in hand when cancelled (a reset prepare that waited long enough): its
    /// task is aborted, awaited until it ended, and stage 1 fails with
    /// [`MessagingError::Cancelled`] (rolled back, no marker); stage 2 does not run.
    pub abandon: Option<&'a CancellationToken>,
}

/// How a retried stage 1 ([`LocalEventDispatcher::stage_one_then`]) ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum StageOneThen {
    /// The handlers ran and the marker and `finish`'s writes were committed together.
    Committed,
    /// The marker already existed: nothing ran, `finish` was not called.
    Duplicate,
    /// `finish` declined: the transaction was aborted (no marker, no handler effect).
    Declined,
}

/// The work a retried stage 1 does in its transaction after the handlers succeeded; `Ok(false)`
/// aborts it.
pub(crate) type FinishInTransaction<'a> =
    Box<dyn for<'s> FnOnce(&'s mut Tx) -> BoxFuture<'s, Result<bool, MessagingError>> + Send + 'a>;

impl LocalEventDispatcher {
    /// The dispatcher of `registry`'s handlers and `stage`, recording its markers in `store`
    /// (`None`: a service without event handlers, where nothing reaches stage 1).
    pub fn new(
        store: Option<Arc<dyn MessageStore>>,
        registry: Arc<HandlerRegistry>,
        stage: Arc<dyn SagaStage>,
    ) -> LocalEventDispatcher {
        LocalEventDispatcher {
            store,
            registry,
            stage,
            marker_prefix: crate::processors::marker_prefix(crate::processors::DEFAULT_PROCESSOR),
            fan_out: Vec::new(),
            skipped: Arc::new(SkippedVersions::new()),
        }
    }

    /// Reports skipped versions through `skipped`, the table of the whole instance: every
    /// dispatcher of the application shares one, so its bound (1,024 keys) is the instance's.
    pub fn with_skipped(mut self, skipped: Arc<SkippedVersions>) -> LocalEventDispatcher {
        self.skipped = skipped;
        self
    }

    /// The skipped versions this dispatcher reports through.
    pub fn skipped_versions(&self) -> &Arc<SkippedVersions> {
        &self.skipped
    }

    /// The named processors' dispatchers: [`dispatch`](Self::dispatch), the path of
    /// the external sources, the webhook ingress and the relay's notices, runs each one's stage 1
    /// too (its own transaction and marker family), the sagas still once. The processor's consumer's
    /// [`dispatch_stages`](Self::dispatch_stages) stays with this dispatcher's own handlers.
    pub fn with_fan_out(mut self, named: Vec<Arc<LocalEventDispatcher>>) -> LocalEventDispatcher {
        self.fan_out = named;
        self
    }

    /// Prefixes every stage-1 marker id with `prefix` (`processor:<name>:` of a named processor);
    /// `processor:default:` unless set.
    pub fn with_marker_prefix(mut self, prefix: String) -> LocalEventDispatcher {
        self.marker_prefix = prefix;
        self
    }

    /// Whether any ordinary handler or saga type wants events of `type_name` (the named
    /// processors of [`with_fan_out`](Self::with_fan_out) included).
    pub fn interested(&self, type_name: &str) -> bool {
        self.interested_here(type_name) || self.fan_out.iter().any(|d| d.interested(type_name))
    }

    /// [`interested`](Self::interested) for this dispatcher's own handlers and sagas only: what
    /// its processor's consumer handles.
    pub fn interested_here(&self, type_name: &str) -> bool {
        self.registry.has_event_handler(type_name) || self.stage.interested(type_name)
    }

    /// Whether an ordinary handler (stage 1) wants events of `type_name`.
    pub fn has_stage_one(&self, type_name: &str) -> bool {
        self.registry.has_event_handler(type_name)
    }

    /// Reports a record of `scope` (a processor, or the source of a webhook) that names another
    /// version of `type_name` than the `consumes` this instance's handlers do: debug for every
    /// record, info once for the first skip of each (scope, type, version), bounded per instance.
    pub fn skip_version(
        &self,
        scope: &str,
        type_name: &str,
        id: &str,
        version: u32,
        consumes: u32,
    ) {
        tracing::debug!(scope = %scope, r#type = %type_name, id = %id, version, consumes, "an event record is another version of its type than the processor consumes; skipping it");
        super::skipped::report(
            self.skipped.log_once(scope, type_name, version),
            || tracing::info!(scope = %scope, r#type = %type_name, version, consumes, "events of another version of a type are skipped: a publisher is on a different version"),
        );
    }

    /// The version of the event type `type_name` this dispatcher's processor consumes: the one its
    /// ordinary handlers declare, else (the saga stage runs in the default processor only) the
    /// sagas'. `None` when it consumes the type with no version to compare (nothing here consumes
    /// it, or a stage that does not say). A record that names another version is skipped.
    pub fn registered_version(&self, type_name: &str) -> Option<u32> {
        self.registry
            .event_version(type_name)
            .or_else(|| self.stage.event_version(type_name))
    }

    /// Every type this dispatcher handles (the ordinary handlers' and the sagas'), sorted.
    pub fn event_types(&self) -> Vec<String> {
        let mut all = self.registry.event_types();
        all.extend(self.stage.event_types());
        all.sort();
        all.dedup();
        all
    }

    fn marker_id(&self, dedupe_id: &str) -> String {
        format!("{}{dedupe_id}", self.marker_prefix)
    }

    /// Dispatches the event of `type_name` with its JSON `payload`; `dedupe_id` keys stage 1's
    /// marker and `ctx` is what the handlers see. Fails with what stage 1 fails with (the caller
    /// retries), else with stage 2's failure; see the module docs.
    pub async fn dispatch(
        &self,
        dedupe_id: &str,
        type_name: &str,
        payload: &[u8],
        ctx: &MessageContext,
    ) -> Result<Outcome, MessagingError> {
        if !self.interested(type_name) {
            return Ok(Outcome::NoInterest);
        }
        // A handler or saga consumes the version of its event type: the event's own (`snodra-schema-
        // version`, absent reads as 1) decides who gets it. A header that is not a version is an
        // invalid event.
        let version = header_version(ctx.headers.get(PAYLOAD_VERSION_HEADER).map(String::as_str))
            .ok_or_else(|| {
                MessagingError::InvalidMessage(format!(
                    "the {PAYLOAD_VERSION_HEADER} header {:?} of the event {dedupe_id} is not a version (a positive integer up to {})",
                    ctx.headers[PAYLOAD_VERSION_HEADER],
                    u32::MAX
                ))
            })?;
        let consumes =
            |d: &LocalEventDispatcher| d.registry.event_version(type_name) == Some(version);
        let wanting = std::iter::once(self)
            .chain(self.fan_out.iter().map(Arc::as_ref))
            .filter(|d| d.registry.has_event_handler(type_name))
            .count();
        let saga_interested = self.stage.interested(type_name);
        let saga = saga_interested
            && self
                .stage
                .event_version(type_name)
                .is_none_or(|v| v == version);
        let ones: Vec<&LocalEventDispatcher> = std::iter::once(self)
            .chain(self.fan_out.iter().map(Arc::as_ref))
            .filter(|d| d.registry.has_event_handler(type_name) && consumes(d))
            .collect();
        if ones.is_empty() && !saga && (wanting > 0 || saga_interested) {
            return Ok(Outcome::Skipped);
        }
        // Every processor's stage 1, each in its own transaction, then the sagas once.
        let mut stage_ones: Vec<Result<StageOneDone, MessagingError>> = Vec::new();
        for d in ones {
            {
                stage_ones.push(
                    d.stage_one_done(dedupe_id, type_name, payload, ctx, LOCAL)
                        .await,
                );
            }
        }
        let stage_two = if saga {
            Some(self.stage.process(type_name, payload, ctx).await)
        } else {
            None
        };
        let saga = stage_two.is_some();
        let ordinary = !stage_ones.is_empty();
        let mut applied = false;
        let stage_two_failure = match stage_two {
            Some(Ok(done)) => {
                applied = done;
                None
            }
            Some(Err(e)) => Some(e),
            None => None,
        };
        let mut duplicate = ordinary;
        let mut stage_one_failure = None;
        for result in stage_ones {
            match result {
                Ok(StageOneDone::Duplicate) => {}
                Ok(StageOneDone::Handled) => duplicate = false,
                Err(e) => {
                    duplicate = false;
                    match &stage_one_failure {
                        None => stage_one_failure = Some(e),
                        Some(_) => {
                            tracing::error!(r#type = %type_name, id = %dedupe_id, "another processor's handlers failed as well: {e}")
                        }
                    }
                }
            }
        }
        if let Some(e) = stage_one_failure {
            if let Some(also) = stage_two_failure {
                // Both failed: the caller redelivers for stage 1's, stage 2's is kept in the log.
                tracing::error!(r#type = %type_name, id = %dedupe_id, "saga stage failed as well: {also}");
            }
            return Err(e);
        }
        if let Some(e) = stage_two_failure {
            return Err(e);
        }
        Ok(if duplicate && !saga {
            Outcome::Duplicate
        } else if !ordinary && !applied {
            Outcome::Unclaimed
        } else {
            Outcome::Handled
        })
    }

    async fn stage_one_done(
        &self,
        dedupe_id: &str,
        type_name: &str,
        payload: &[u8],
        ctx: &MessageContext,
        record: RecordDispatch<'_>,
    ) -> Result<StageOneDone, MessagingError> {
        self.stage_one(dedupe_id, type_name, payload, ctx, record, None)
            .await
            .map(|done| match done {
                StageOneThen::Duplicate => {
                    tracing::debug!(r#type = %type_name, id = %dedupe_id, "duplicate event skipped");
                    StageOneDone::Duplicate
                }
                StageOneThen::Committed | StageOneThen::Declined => StageOneDone::Handled,
            })
    }

    /// [`dispatch`](Self::dispatch) with each stage's result apart: stage 1 (the ordinary
    /// handlers, when `run_stage_one` and one wants the type), then stage 2 (the sagas, when one is
    /// interested), which runs whatever stage 1 did. The processor's consumer parks a record
    /// only for stage 1's failure, and runs a SEQUENCED record through stage 2 alone.
    pub async fn dispatch_stages(
        &self,
        dedupe_id: &str,
        type_name: &str,
        payload: &[u8],
        ctx: &MessageContext,
        run_stage_one: bool,
    ) -> Stages {
        self.dispatch_record(
            dedupe_id,
            type_name,
            payload,
            ctx,
            RecordDispatch {
                stage_one: run_stage_one,
                ..LOCAL
            },
        )
        .await
    }

    /// [`dispatch_stages`](Self::dispatch_stages) for a processor's record: stage 1's marker
    /// carries the record's position, and a record of a replay range runs stage 1 without the
    /// handlers that disallow replay and skips stage 2.
    pub async fn dispatch_record(
        &self,
        dedupe_id: &str,
        type_name: &str,
        payload: &[u8],
        ctx: &MessageContext,
        record: RecordDispatch<'_>,
    ) -> Stages {
        let (stage_one, stage_one_took) =
            if record.stage_one && self.registry.has_event_handler(type_name) {
                let started = Instant::now();
                let done = self
                    .stage_one_done(dedupe_id, type_name, payload, ctx, record)
                    .await;
                (Some(done), Some(started.elapsed()))
            } else {
                (None, None)
            };
        // Stage 1's failure is held until stage 2 ran: the sagas must not miss an event because an
        // ordinary handler failed. A replay never reaches the sagas: they saw the record already.
        let abandoned = record.abandon.is_some_and(CancellationToken::is_cancelled);
        let stage_two = if !record.replay && !abandoned && self.stage.interested(type_name) {
            Some(self.stage.process(type_name, payload, ctx).await)
        } else {
            None
        };
        Stages {
            stage_one,
            stage_two,
            stage_one_took,
        }
    }

    /// Stage 1 alone, with `finish` run in its transaction after the handlers succeeded (a dead
    /// letter's retry deletes the letter there): the marker, the handlers' effects and
    /// `finish`'s writes commit together or not at all. Stage 2 does not run. `record`: the
    /// letter's position, and `replay` when the record was parked while its processor replayed
    /// it, so the handlers that disallow replay are left out.
    pub(crate) async fn stage_one_then(
        &self,
        dedupe_id: &str,
        type_name: &str,
        payload: &[u8],
        ctx: &MessageContext,
        record: RecordDispatch<'_>,
        finish: FinishInTransaction<'_>,
    ) -> Result<StageOneThen, MessagingError> {
        self.stage_one(dedupe_id, type_name, payload, ctx, record, Some(finish))
            .await
    }

    /// The ordinary handlers: the marker first (a duplicate id never reaches a handler), then the
    /// handlers, all in one transaction; a handler failure rolls the marker back.
    async fn stage_one(
        &self,
        dedupe_id: &str,
        type_name: &str,
        payload: &[u8],
        ctx: &MessageContext,
        record: RecordDispatch<'_>,
        finish: Option<FinishInTransaction<'_>>,
    ) -> Result<StageOneThen, MessagingError> {
        let store = self
            .store
            .as_ref()
            .ok_or_else(|| MessagingError::InvalidMessage(HANDLER_NEEDS_STORE.into()))?;
        let txs = store.tx();
        let mut tx = txs.begin().await?;
        let marker = ProcessedMarker {
            id: self.marker_id(dedupe_id),
            type_name: type_name.to_string(),
            processed_at_ms: now_ms(),
            processor: record.position.map(|p| p.processor.clone()),
            source: record.position.map(|p| p.source.clone()),
            segment: record.position.map(|p| p.segment.clone()),
            position: record.position.map(|p| p.position.clone()),
        };
        match store.processed_events().record(&mut tx, &marker).await {
            Ok(true) => {}
            Ok(false) => {
                txs.abort(&mut tx).await;
                return Ok(StageOneThen::Duplicate);
            }
            Err(e) => {
                txs.abort(&mut tx).await;
                return Err(e.into());
            }
        }
        let tx = Arc::new(Mutex::new(tx));
        let result = self
            .run_handlers(
                type_name,
                payload,
                ctx,
                record.replay,
                record.abandon,
                Arc::clone(&tx),
            )
            .await;
        let mut guard = tx.lock().await;
        let result = match (result, finish) {
            (Ok(()), Some(finish)) => match finish(&mut guard).await {
                Ok(true) => Ok(()),
                Ok(false) => {
                    txs.abort(&mut guard).await;
                    return Ok(StageOneThen::Declined);
                }
                Err(e) => Err(e),
            },
            (result, _) => result,
        };
        match result {
            Ok(()) => {
                txs.commit(&mut guard).await?;
                Ok(StageOneThen::Committed)
            }
            Err(e) => {
                txs.abort(&mut guard).await;
                Err(e)
            }
        }
    }

    async fn run_handlers(
        &self,
        type_name: &str,
        payload: &[u8],
        ctx: &MessageContext,
        replay: bool,
        abandon: Option<&CancellationToken>,
        tx: Arc<Mutex<Tx>>,
    ) -> Result<(), MessagingError> {
        // In a replay the handlers that disallow it are left out; the marker is still written, so
        // the record counts as handled for them too.
        let handlers = self.registry.event_handlers_for(type_name, replay);
        for handler in handlers {
            let ectx = EventContext {
                message: ctx.clone(),
                tx: Arc::clone(&tx),
            };
            let bytes = payload.to_vec();
            let mut task =
                tokio::spawn(CURRENT.scope(ctx.clone(), async move { handler(bytes, ectx).await }));
            let joined = match abandon {
                None => task.await,
                Some(abandon) => tokio::select! {
                    joined = &mut task => joined,
                    _ = abandon.cancelled() => {
                        // Cancelled at its next await; one that never yields (it ignores its
                        // cancellation) keeps this waiting, and the prepare refuses at its bound.
                        task.abort();
                        let _ = task.await;
                        return Err(MessagingError::Cancelled(format!(
                            "the handler of {type_name} was cancelled: the processor is leaving its subscription"
                        )));
                    }
                },
            };
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(e)) => return Err(e),
                Err(join) if join.is_panic() => {
                    return Err(MessagingError::RemoteHandler {
                        type_name: type_name.to_string(),
                        message: "event handler panicked".into(),
                        details: vec![],
                    });
                }
                Err(join) => {
                    return Err(MessagingError::Transport(format!(
                        "event handler task failed: {join}"
                    )));
                }
            }
        }
        Ok(())
    }
}

/// A local dispatch: no position, stage 1 asked for, not a replay.
const LOCAL: RecordDispatch<'static> = RecordDispatch {
    position: None,
    stage_one: true,
    replay: false,
    abandon: None,
};
