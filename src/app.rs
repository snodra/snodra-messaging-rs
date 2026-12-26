//! `SnodraMessaging`: everything a service needs, wired from a [`Config`].
//!
//! ```ignore
//! let builder = SnodraMessaging::builder(Config::from_env()?).await?
//!     .store(Arc::new(store))                         // a message store add-on (events, sagas)
//!     .event_store(Arc::new(events));                 // an event-store add-on (events, sagas)
//! let events = builder.events();                      // clone into handlers that publish
//! let app = builder
//!     .command_handler::<Shout, _, _>(move |cmd, ctx| { let events = events.clone(); async move { ... } })
//!     .query_handler::<Reverse, _, _>(|q, ctx| async move { ... })
//!     .shared_query_handler::<Search, _, _>(|q, ctx| async move { ... }) // many services may own it
//!     .streaming_query_handler::<Export, _, _, _>(|q, ctx| async move { Ok(rows(q)) }) // a stream of items
//!     .subscription_query_handler::<Prices, _, _>(|q, ctx| async move { Ok(latest(q)) }) // initial result; updates via `emitter`
//!     .event_handler::<GreetingDelivered, _, _>(|e, ctx| async move { ... })
//!     .start()
//!     .await?;
//! app.await_hub(Duration::from_secs(30)).await;
//! ```

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::config::Config;
use crate::config::DeadLetterMode;
use crate::context::MessageContext;
use crate::error::MessagingError;
use crate::event_store::{EventStore, SubscriptionSpec};
use crate::events::{
    EventBus, LocalEventDispatcher, NoSagas, OutboxPublisher, OutboxPublisherSettings,
    ProcessorSettings, SagaStage, check_dead_letter_mode,
};
use crate::external::sources::{SourceRegistration, validate_source};
use crate::external::{
    ExternalCalls, ExternalCallsHandle, ExternalEventIngress, ExternalRecord,
    ExternalSourceProvider, ExternalSources, IdempotencyKey, TranslatedEvent,
};
pub use crate::hub::{CommandBus, QueryBus};
use crate::hub::{
    Dispatcher, EventContext, HandlerRegistry, HubPool, HubSettings, Inbound, QueryUpdateEmitter,
    Sender, SenderSettings, TokenProvider,
};
use crate::identity::{Guard, IdentityResolver, JwksVerifier};
use crate::metrics::Metrics;
use crate::processors::reset::ResetHandler;
use crate::processors::{
    DEFAULT_PROCESSOR, DeadLetters, EventOptions, ProcessorControl, ProcessorMonitor,
    ProcessorRunner, ResetContext, marker_prefix, subscription_name, validate_processor_name,
};
use crate::proto::ProcessorStatus;
use crate::saga::{
    Clock, DeadlineScheduler, LocalFirstSender, OtelSagaMetrics, RawCommandSender, SagaDefinition,
    SagaDispatchRelay, SagaFailures, SagaMetrics, SagaPorts, SagaRetry, SagaRuntime, SagaStats,
    SagaType, stats::SAMPLE_INTERVAL, validate_registrations,
};
use crate::store::MessageStore;
use crate::time::duration_text;
use crate::types::{Command, Event, MessageType, Query, StreamingQuery, SubscriptionQuery};

/// How long a shutdown waits for the subscriptions' `ReplyEnd`s to be written.
const SUBSCRIPTION_END_TIMEOUT: Duration = Duration::from_secs(2);
/// How long a graceful shutdown waits for the hubs to ack its empty registration.
pub const DEREGISTER_TIMEOUT: Duration = Duration::from_secs(1);
/// How long a shutdown waits for the handlers in flight, after the subscriptions ended.
pub const HANDLER_DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
/// How long a shutdown waits for the saga relay, the deadline scheduler and the sampler.
const SAGA_STOP_TIMEOUT: Duration = Duration::from_secs(20);

pub struct SnodraMessagingBuilder {
    config: Config,
    registry: HandlerRegistry,
    /// The message store; none for a service with commands and queries only.
    store: Option<Arc<dyn MessageStore>>,
    /// The event store; none for a service that neither publishes nor handles events.
    event_store: Option<Arc<dyn EventStore>>,
    events: EventBus,
    hubs: Arc<HubPool>,
    inbound: mpsc::Receiver<Inbound>,
    sender: Arc<Sender>,
    emitter: QueryUpdateEmitter,
    /// Who calls: the forwarded tokens verified against the JWKS, when one is configured.
    resolver: Arc<IdentityResolver>,
    /// The saga registrations, checked by `start()`.
    sagas: Vec<Result<SagaType, MessagingError>>,
    /// What the idempotent handlers record their calls in, bound by `start()`.
    external_calls: ExternalCallsHandle,
    /// The partner sources, read from `start()`.
    sources: Vec<SourceRegistration>,
    /// What the runtime, relay, scheduler and idempotent handlers report to.
    stats: SagaStats,
    /// "Now" for the saga runtime, relay, scheduler, idempotent handlers and ingress.
    clock: Clock,
    /// What the library records its metrics on.
    metrics: Metrics,
    /// The named event processors' handlers, by processor name.
    processors: std::collections::BTreeMap<String, HandlerRegistry>,
    /// Invalid processor names given as a processing group, returned by `start()`.
    processor_errors: Vec<MessagingError>,
    /// The reset handlers, by processor name, in registration order.
    reset_handlers: Vec<(String, ResetHandler)>,
}

pub struct SnodraMessaging {
    hubs: Arc<HubPool>,
    sender: Arc<Sender>,
    commands: CommandBus,
    queries: QueryBus,
    dispatcher: Arc<Dispatcher>,
    emitter: QueryUpdateEmitter,
    events: EventBus,
    store: Option<Arc<dyn MessageStore>>,
    cancel: CancellationToken,
    tasks: Vec<JoinHandle<()>>,
    handlers: TaskTracker,
    ingress: ExternalEventIngress,
    stats: SagaStats,
    /// What the saga runtime, relay, scheduler and idempotent handlers report to: `stats` and
    /// the meter ([`OtelSagaMetrics`]).
    saga_metrics: Arc<dyn SagaMetrics>,
    /// The saga runtime, when a saga is registered (and enabled).
    runtime: Option<Arc<SagaRuntime>>,
    /// Stops the relay, the deadline scheduler and the gauge sampler.
    saga_cancel: CancellationToken,
    saga_tasks: Vec<JoinHandle<()>>,
    clock: Clock,
    /// One per started event processor, `default` first.
    monitors: Vec<Arc<ProcessorMonitor>>,
    dead_letters: DeadLetters,
    processor_control: ProcessorControl,
}

impl SnodraMessaging {
    /// Prepares the connections (nothing starts yet) so handlers can capture `events()` and the
    /// senders. The metrics are recorded on
    /// `opentelemetry::global::meter("snodra")` as the global meter provider is now:
    /// install the application's provider before this call; with none, nothing is recorded.
    pub async fn builder(config: Config) -> Result<SnodraMessagingBuilder, MessagingError> {
        Self::builder_with_meter(
            config,
            opentelemetry::global::meter(crate::metrics::METER_NAME),
        )
        .await
    }

    /// [`builder`](Self::builder) recording the metrics on `meter` instead of the global one.
    pub async fn builder_with_meter(
        config: Config,
        meter: opentelemetry::metrics::Meter,
    ) -> Result<SnodraMessagingBuilder, MessagingError> {
        config.validate()?;
        let metrics = Metrics::new(meter);
        let events = EventBus::new();
        let (tx, inbound) = mpsc::channel::<Inbound>(1024);
        let settings = hub_settings(&config)?;
        let hubs = HubPool::new(
            settings,
            config.service_name.clone(),
            config.instance_id.clone(),
            tx,
        )?;
        if !config.hub_enabled {
            // Before any send: the builder's sender answers what this service handles in-process
            // and fails anything else at once.
            hubs.turn_off();
        }
        let sender = Sender::with_pool(
            Arc::clone(&hubs),
            SenderSettings {
                default_timeout: config.request_timeout,
                forward_jwt: config.forward_jwt,
                priorities: config.hub_priorities.clone(),
                retry: config.retry.clone(),
                metrics: metrics.clone(),
            },
        );
        HubPool::observe(&hubs, &metrics);
        let verifier = match (&config.jwks_url, &config.issuer) {
            (Some(url), Some(issuer)) => Some(JwksVerifier::new(url.clone(), issuer.clone())),
            _ => None,
        };
        let resolver = Arc::new(
            IdentityResolver::new(verifier).with_roles_claim(&config.security_roles_claim),
        );
        let builder = SnodraMessagingBuilder {
            resolver,
            registry: HandlerRegistry::new(),
            store: None,
            event_store: None,
            events,
            hubs,
            inbound,
            sender,
            emitter: QueryUpdateEmitter::new(config.hub_max_subscriptions),
            sagas: Vec::new(),
            external_calls: ExternalCallsHandle::new(),
            sources: Vec::new(),
            stats: SagaStats::new(),
            clock: Clock::system(),
            metrics,
            processors: std::collections::BTreeMap::new(),
            processor_errors: Vec::new(),
            reset_handlers: Vec::new(),
            config,
        };
        // From the start: with the hub turned off, a type nobody here handles is no handler.
        Ok(builder.answering_locally())
    }

    /// The dead-letter admin API: list, get, count, retry, retry_all and discard the
    /// letters in `dead_letters` of the processors this instance runs. In modes `event-store` and
    /// `log` every call is an error naming the mode. See [`DeadLetters`].
    pub fn dead_letters(&self) -> DeadLetters {
        self.dead_letters.clone()
    }

    /// Processor control: pause and resume a processor on every instance (through its
    /// `processor_control` document), and the handling of the hub's control requests. See
    /// [`ProcessorControl`].
    pub fn processor_control(&self) -> ProcessorControl {
        self.processor_control.clone()
    }

    /// The status of every event processor this instance started (`default` first, then the
    /// named ones by name), as the hubs get it every status interval. Empty when the consumer is
    /// disabled or no processor has handlers.
    pub fn processors(&self) -> Vec<ProcessorStatus> {
        self.monitors.iter().map(|m| m.status()).collect()
    }

    /// The command bus: [`CommandBus::send`]. Clone it to keep it beyond a borrow of the app.
    pub fn commands(&self) -> &CommandBus {
        &self.commands
    }

    /// The query bus: [`QueryBus::send`], `scatter_gather`, `scatter_gather_stream`, `stream`
    /// and `subscribe`. Clone it to keep it beyond a borrow of the app.
    pub fn queries(&self) -> &QueryBus {
        &self.queries
    }

    /// The sender behind [`commands`](Self::commands) and [`queries`](Self::queries): its
    /// connection state ([`Sender::in_flight`]) and raw sends. The builder's `sender()` is the
    /// same `Arc`.
    pub fn sender(&self) -> Arc<Sender> {
        Arc::clone(&self.sender)
    }

    /// Publishes events through the outbox.
    pub fn events(&self) -> &EventBus {
        &self.events
    }

    /// The emitter that pushes updates to the subscription queries this instance serves: the same
    /// one the builder's `emitter()` gave to handlers. See [`QueryUpdateEmitter`].
    pub fn emitter(&self) -> QueryUpdateEmitter {
        self.emitter.clone()
    }

    /// The webhook ingress: a service's webhook endpoint verifies the
    /// request ([`webhook::verify`](crate::external::webhook::verify)), turns the body into an
    /// event and hands it to [`ExternalEventIngress::accept`], which dispatches it locally (the
    /// event handlers, then the sagas) before returning.
    ///
    /// ```ignore
    /// async fn webhook(app: &SnodraMessaging, headers: &HashMap<String, String>, body: &[u8]) -> u16 {
    ///     if !webhook::verify(&secret, None, headers, body) { return 401; }
    ///     let reply: PrinterReply = match serde_json::from_slice(body) { Ok(r) => r, Err(_) => return 400 };
    ///     match app.ingress().accept("printer-banner", &reply.event_id, &BannerPrinted::from(reply), headers).await {
    ///         Ok(_) => 202,  // Accepted or Duplicate
    ///         Err(_) => 500, // the partner retries
    ///     }
    /// }
    /// ```
    pub fn ingress(&self) -> ExternalEventIngress {
        self.ingress.clone()
    }

    /// The admin API over the parked saga events (the store's saga failures): list, retry and
    /// discard. In a service without sagas (or with them disabled) it lists what the store holds
    /// and a retry is refused (`InvalidMessage`), leaving the event as it was; without a store
    /// every call fails.
    pub fn saga_failures(&self) -> SagaFailures {
        if let Some(runtime) = &self.runtime {
            return SagaFailures::new(Arc::clone(runtime));
        }
        match &self.store {
            Some(store) => SagaFailures::new(Arc::new(SagaRuntime::new(
                Vec::new(),
                SagaPorts::of(&**store),
                self.clock.clone(),
                SagaRetry::default(),
                Arc::clone(&self.saga_metrics),
            ))),
            None => SagaFailures::without_store(),
        }
    }

    /// The saga, deadline, dispatch and external-call statistics: the values the saga
    /// metrics export, as counters and gauges in memory, see [`SagaStats`] and
    /// [`crate::saga::stats`]. All zero in a service without sagas or idempotent handlers.
    pub fn saga_stats(&self) -> SagaStats {
        self.stats.clone()
    }

    /// `Config.instance_id`: the id the hubs know this instance by.
    pub fn instance_id(&self) -> &str {
        self.hubs.instance_id()
    }

    /// The ids of the hubs this instance is registered on now.
    pub fn hub_ids(&self) -> Vec<String> {
        self.hubs.hub_ids()
    }

    /// Why hubs refuse this instance now: the latest refusal of its registration by each hub that
    /// refuses it (a `Register` rejected, e.g. a type another service owns or an identity the hub
    /// does not accept, or no access token for it), by hub id (the target dialled, `host:port`,
    /// for a hub that never registered this instance: a refusal carries no hub id). Empty while
    /// every hub accepts it; a hub leaves the map once it accepts a registration again. The
    /// library also logs each distinct refusal once at error and retries at the backoff ceiling.
    pub fn hub_rejections(&self) -> std::collections::BTreeMap<String, String> {
        self.hubs.rejections()
    }

    /// The newest refusal of this instance's registration by any hub (which hub, the status
    /// code, the hub's message, when): replaced only by a newer refusal, never cleared by a later
    /// acceptance, so it still says why after the hub accepted again. `None` while no hub ever
    /// refused. [`hub_rejections`](Self::hub_rejections) is what refuses it now.
    pub fn latest_rejection(&self) -> Option<crate::hub::HubRejection> {
        self.hubs.latest_rejection()
    }

    /// How this instance authenticates to the hubs: `none`, a static `token`, a `jwt`
    /// (OAuth2 client credentials) or a client `certificate` (mutual TLS),
    /// the current access token's expiry, the last token fetch error and the token fetch counts by
    /// result (`snodra_hub_client_token_fetches_total{result}`); for a certificate, the one
    /// presented (fingerprint, `notAfter`, rotations).
    pub fn hub_auth(&self) -> crate::hub::AuthStatus {
        self.hubs.auth()
    }

    /// The credential refreshes sent to the hubs so far
    /// (`snodra_hub_client_credentials_refreshes_sent_total`).
    pub fn hub_credentials_refreshes_sent(&self) -> u64 {
        self.hubs.credentials_refreshes_sent()
    }

    /// True once a hub (with several: at least one, so requests can be sent) confirmed this
    /// instance's registration. To wait for every hub, use
    /// [`await_registered`](Self::await_registered). False at once when the
    /// hub is turned off ([`Config::hub_enabled`](crate::Config::hub_enabled)).
    pub async fn await_hub(&self, timeout: Duration) -> bool {
        self.hubs.await_registered(timeout).await
    }

    /// `Ok(true)` once **every** hub of `hub_address` confirmed this instance's registration
    /// (with `dns:///`: every address of the latest resolution; a second target of a hub already
    /// reached does not count). Use it when every hub must be able to route to this instance
    /// before going on, e.g. before taking traffic in a rollout. `Ok(false)` when `timeout` passes
    /// first: while a hub is down that happens although the instance is already reachable through
    /// the others ([`await_hub`](Self::await_hub), [`hub_ids`](Self::hub_ids) tell that).
    /// `Ok(false)` at once when the hub is turned off.
    ///
    /// # Errors
    /// [`MessagingError::HubRegistrationRejected`] as soon as a hub it waits for refuses the
    /// registration (a type another service owns, an identity the hub does not accept) or no
    /// access token can be had for it, whatever the other hubs do: `hub <target> rejected the
    /// registration of <service> (<instance>): <CODE> (<hub's message>)`, or `no access token for
    /// <service> (<instance>), not connecting to <target>: <reason>`.
    pub async fn await_registered(&self, timeout: Duration) -> Result<bool, MessagingError> {
        self.hubs.await_all_registered(timeout).await
    }

    /// Requests that arrived on any hub and are being handled now (or wait for a handler permit);
    /// what `snodra.hub.client.handlers.in.flight` reports. Requests this instance answers
    /// in-process for itself are not counted.
    pub fn handlers_in_flight(&self) -> usize {
        self.hubs.handlers_in_flight()
    }

    /// True once no request that arrived on any hub is being handled
    /// ([`handlers_in_flight`](Self::handlers_in_flight) is 0), false if `timeout` passes first.
    pub async fn await_handlers_idle(&self, timeout: Duration) -> bool {
        self.hubs.await_handlers_idle(timeout).await
    }

    /// First registers no types with every hub and waits for their acks (at most
    /// [`DEREGISTER_TIMEOUT`]): each hub stops routing to this instance and hands the requests
    /// it queued for it to the other instances at once. Then completes the subscriptions served
    /// here with a `ReplyEnd` at once (their subscribers are told without waiting for a slow
    /// handler), stops the saga relay (its sends in flight finish, bounded), the deadline
    /// scheduler and the gauge sampler, drains in-flight handlers (at most
    /// [`HANDLER_DRAIN_TIMEOUT`]; their replies still go through), waits for the subscription ends
    /// to be written (bounded), closes every hub stream (each hub drops this instance, after at
    /// most 2 s for it to finish its side), stops the outbox publisher and the consumer. Pending
    /// outgoing requests fail with `HubConnectionLost`.
    pub async fn shutdown(self) {
        if !self.hubs.deregister(DEREGISTER_TIMEOUT).await {
            tracing::debug!("not every hub confirmed the empty registration before shutdown");
        }
        // Every subscription served here ends now; its end is written before the half-close.
        let ends = futures::future::join_all(self.dispatcher.end_subscriptions());
        // The saga relay and the deadline scheduler first, while the hub and the consumer still
        // run: the relay's sends in flight finish (or are abandoned after 15 s, their leases
        // expire and another instance takes the sagas over).
        self.saga_cancel.cancel();
        stop_saga_tasks(self.saga_tasks, SAGA_STOP_TIMEOUT).await;
        self.handlers.close();
        if tokio::time::timeout(HANDLER_DRAIN_TIMEOUT, self.handlers.wait())
            .await
            .is_err()
        {
            tracing::warn!(
                "handlers still running after {}, closing the hub stream anyway",
                duration_text(HANDLER_DRAIN_TIMEOUT)
            );
        }
        if tokio::time::timeout(SUBSCRIPTION_END_TIMEOUT, ends)
            .await
            .is_err()
        {
            tracing::warn!("subscription ends not written in time, closing the hub stream anyway");
        }
        // Close the stream before stopping the inbound loop, then fail whatever is still pending:
        // those requests were written, so the outcome is unknown (the Disconnected of the closed
        // stream may still sit in the inbound queue when the loop stops).
        self.hubs.shutdown().await;
        self.sender.fail_all_lost("hub stream closed by shutdown");
        self.cancel.cancel();
        for t in self.tasks {
            if tokio::time::timeout(Duration::from_secs(5), t)
                .await
                .is_err()
            {
                tracing::warn!("background task did not stop in 5s");
            }
        }
    }
}

/// Waits for the (cancelled) saga tasks to stop, all of them within one `bound` (not one each).
async fn stop_saga_tasks(tasks: Vec<JoinHandle<()>>, bound: Duration) {
    if tokio::time::timeout(bound, futures::future::join_all(tasks))
        .await
        .is_err()
    {
        tracing::warn!(
            "the saga tasks did not all stop in {}",
            duration_text(bound)
        );
    }
}

impl SnodraMessagingBuilder {
    /// The builder's sender answers the command and query types registered so far in-process
    /// (see [`Sender`]), before the start as after it, unless every request goes through the hub.
    fn answering_locally(self) -> Self {
        let through_hub = self.config.hub_always_route_through_hub;
        let local = (!through_hub).then(|| {
            Arc::new(local_dispatcher(
                &self.config,
                Arc::new(self.registry.requests()),
                &self.resolver,
                &self.emitter,
            ))
        });
        self.sender.answer_locally(local);
        self
    }

    /// Calls `callback` with every hub notice: a hub with the snodra-catalog add-on telling this
    /// instance that a contract it sends, serves or consumes is deprecated or breaks its type's
    /// compatibility policy ([`Notice`](crate::Notice)). Every notice is logged at `warn` (once per
    /// contract and kind per stream session) and counted in `snodra.hub.client.notices{kind,type}`
    /// with or without a callback. May be called more than once: every callback hears every
    /// notice, in registration order. The callbacks run one notice at a time, in arrival order
    /// over every hub, on a blocking thread of their own lane, never on a stream's read loop: a
    /// slow callback holds up only the notices behind it, and one that panics is logged and the
    /// next notice is delivered as usual.
    pub fn on_notice<F>(self, callback: F) -> Self
    where
        F: Fn(&crate::Notice) + Send + Sync + 'static,
    {
        self.hubs.on_notice(Arc::new(callback));
        self
    }

    pub fn command_handler<C, F, Fut>(mut self, handler: F) -> Self
    where
        C: Command,
        F: Fn(C, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<C::Reply, MessagingError>> + Send + 'static,
    {
        self.registry.command_handler::<C, F, Fut>(handler);
        self.answering_locally()
    }

    pub fn query_handler<Q, F, Fut>(mut self, handler: F) -> Self
    where
        Q: Query,
        F: Fn(Q, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Q::Reply, MessagingError>> + Send + 'static,
    {
        self.registry.query_handler::<Q, F, Fut>(handler);
        self.answering_locally()
    }

    /// A shared query handler: several services may own `Q`; a point query goes to one
    /// instance of any owner, a scatter-gather ([`QueryBus::scatter_gather`]) to all of them. Every
    /// service registering `Q` must register it shared, or the hub rejects the later registration
    /// with `ALREADY_EXISTS`. See [`HandlerRegistry::shared_query_handler`].
    ///
    /// # Panics
    /// When `Q` already has a handler here (shared or exclusive).
    pub fn shared_query_handler<Q, F, Fut>(mut self, handler: F) -> Self
    where
        Q: Query,
        F: Fn(Q, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Q::Reply, MessagingError>> + Send + 'static,
    {
        self.registry.shared_query_handler::<Q, F, Fut>(handler);
        self.answering_locally()
    }

    /// A streaming query handler: `Q` is served to [`QueryBus::stream`] callers
    /// as a stream of `Q::Item`s under their credits; this service is its only owner. See
    /// [`HandlerRegistry::streaming_query_handler`].
    ///
    /// # Panics
    /// When `Q` already has a handler here.
    pub fn streaming_query_handler<Q, F, Fut, S>(mut self, handler: F) -> Self
    where
        Q: StreamingQuery,
        F: Fn(Q, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S, MessagingError>> + Send + 'static,
        S: futures::Stream<Item = Result<Q::Item, MessagingError>> + Send + 'static,
    {
        self.registry
            .streaming_query_handler::<Q, F, Fut, S>(handler);
        self.answering_locally()
    }

    /// A shared streaming query handler: several services may own `Q`; a stream goes to one
    /// capable instance of any owner. See [`HandlerRegistry::shared_streaming_query_handler`].
    ///
    /// # Panics
    /// When `Q` already has a handler here (shared or exclusive).
    pub fn shared_streaming_query_handler<Q, F, Fut, S>(mut self, handler: F) -> Self
    where
        Q: StreamingQuery,
        F: Fn(Q, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<S, MessagingError>> + Send + 'static,
        S: futures::Stream<Item = Result<Q::Item, MessagingError>> + Send + 'static,
    {
        self.registry
            .shared_streaming_query_handler::<Q, F, Fut, S>(handler);
        self.answering_locally()
    }

    /// An event handler in the unnamed processor `default` (with the sagas): the subscription
    /// `<service>.default` and the markers `processor:default:<eventId>`. Its processing group,
    /// and whether it runs for a replayed record, come with
    /// [`event_handler_with`](Self::event_handler_with).
    pub fn event_handler<E, F, Fut>(self, handler: F) -> Self
    where
        E: Event,
        F: Fn(E, EventContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), MessagingError>> + Send + 'static,
    {
        self.event_handler_with::<E, F, Fut>(EventOptions::new(), handler)
    }

    /// An event handler registered with `options`: its processing group
    /// ([`EventOptions::processing_group`], `default` without one) and whether it runs again for
    /// a record its processor replays after a reset ([`EventOptions::disallow_replay`]).
    ///
    /// A processing group is a named event processor: its own subscription
    /// `<service>.<group>` of the event store, its own markers (`processor:<group>:<eventId>`),
    /// position, dead letters and failure domain, so a slow or failing handler there never holds
    /// the other processors. Stage 1 only: sagas run in `default`. The name matches
    /// `^[a-z0-9][a-z0-9-]{0,47}$` and is not `default`; otherwise [`start`](Self::start) fails
    /// naming the handler. One event type may be handled in several processors; each gets every
    /// record.
    ///
    /// ```ignore
    /// builder.event_handler_with::<OrderPlaced, _, _>(
    ///     EventOptions::new().processing_group("projections").disallow_replay(),
    ///     |e, ctx| async move { ... },
    /// )
    /// ```
    pub fn event_handler_with<E, F, Fut>(mut self, options: EventOptions, handler: F) -> Self
    where
        E: Event,
        F: Fn(E, EventContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), MessagingError>> + Send + 'static,
    {
        let registry = match options.processing_group_name() {
            None => &mut self.registry,
            Some(processor) => {
                match validate_processor_name(processor, &format!("event handler for {}", E::TYPE))
                {
                    Ok(()) => self.processors.entry(processor.to_string()).or_default(),
                    Err(e) => {
                        self.processor_errors.push(e);
                        return self;
                    }
                }
            }
        };
        let registered = if options.disallows_replay() {
            registry.try_event_handler_disallowing_replay::<E, F, Fut>(handler)
        } else {
            registry.try_event_handler::<E, F, Fut>(handler)
        };
        if let Err(e) = registered {
            // Two handlers of one event type in one processor that disagree on its version or
            // schema: reported by `start()`, before any hub is dialled.
            self.processor_errors.push(e);
        }
        self
    }

    /// A reset handler of processor `processor` (`default`, or a processing group):
    /// runs once per reset that replays a range, on the instance
    /// executing it, before the markers and the positions change, with the target and the ranges.
    /// The handlers of a processor run in registration order; an error (or a panic) refuses the
    /// reset (`RESET_HANDLER_FAILED`) with nothing changed. A processor without event handlers
    /// here fails [`start`](Self::start).
    ///
    /// ```ignore
    /// builder.reset_handler("projections", |ctx: ResetContext| async move { clear_projection(&ctx).await })
    /// ```
    pub fn reset_handler<F, Fut>(mut self, processor: &str, handler: F) -> Self
    where
        F: Fn(ResetContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), MessagingError>> + Send + 'static,
    {
        let handler: ResetHandler = Arc::new(move |ctx| Box::pin(handler(ctx)));
        self.reset_handlers.push((processor.to_string(), handler));
        self
    }

    /// A subscription query handler: `handler` answers the initial result of
    /// `Q` for [`QueryBus::subscribe`] callers; this service is its only owner. The updates come
    /// from the [`QueryUpdateEmitter`] (`emitter()`), called by whatever changes the data. See
    /// [`HandlerRegistry::subscription_query_handler`].
    ///
    /// # Panics
    /// When `Q` already has a handler here.
    pub fn subscription_query_handler<Q, F, Fut>(mut self, handler: F) -> Self
    where
        Q: SubscriptionQuery,
        F: Fn(Q, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Q::Initial, MessagingError>> + Send + 'static,
    {
        self.registry
            .subscription_query_handler::<Q, F, Fut>(handler);
        self.answering_locally()
    }

    /// A shared subscription query handler: several services may own `Q`; a subscription
    /// reaches every capable instance of every owner. See
    /// [`HandlerRegistry::shared_subscription_query_handler`].
    ///
    /// # Panics
    /// When `Q` already has a handler here (shared or exclusive).
    pub fn shared_subscription_query_handler<Q, F, Fut>(mut self, handler: F) -> Self
    where
        Q: SubscriptionQuery,
        F: Fn(Q, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Q::Initial, MessagingError>> + Send + 'static,
    {
        self.registry
            .shared_subscription_query_handler::<Q, F, Fut>(handler);
        self.answering_locally()
    }

    /// Registers a saga: `name` is its wire type name in `sagas.type`, `S` its state
    /// (stored as JSON text, so it must be `Serialize + Deserialize` and round-trip from its
    /// `Default`), `define` its handlers. A definition error (no start handler, two sagas of one
    /// name, a state that does not round-trip, `ending()` before any handler) is returned by
    /// [`start`](Self::start), naming the saga and the handler.
    ///
    /// ```ignore
    /// builder.saga::<PaymentState>("payment", |d| {
    ///     d.start_on::<OrderPlaced>("orderId", |e| Some(e.order_id.clone()), |s, e, ctx| {
    ///         s.order_id = Some(e.order_id.clone());
    ///         ctx.associate_with("paymentRef", &format!("pay-{}", e.order_id));
    ///         ctx.send(&RequestCharge { amount: e.amount }, None)?; // dispatched after commit
    ///         Ok(())
    ///     })
    ///     .on::<ChargeSucceeded>("paymentRef", |e| Some(e.payment_ref.clone()), |s, e, ctx| Ok(()))
    ///     .ending()
    ///     // A deadline without a payload, or one whose payload the handler ignores, reads it as
    ///     // `IgnoredAny` (`()` cannot read a payload that is present).
    ///     .on_deadline::<serde::de::IgnoredAny>("charge-timeout", |s, _, ctx| { ctx.end(); Ok(()) })
    /// })
    /// ```
    pub fn saga<S>(
        mut self,
        name: &'static str,
        define: impl FnOnce(SagaDefinition<S>) -> SagaDefinition<S>,
    ) -> Self
    where
        S: Serialize + DeserializeOwned + Default + Send + 'static,
    {
        self.sagas
            .push(define(SagaDefinition::<S>::new(name)).build());
        self
    }

    /// An idempotent command handler, an adapter to an external system: each call is recorded in `external_calls`
    /// under `key` (`IdempotencyKey::default()` is the `idempotency-key` header the saga relay
    /// sets), so a repeat of the key never runs `handler` twice. Return
    /// [`MessagingError::RetryableExternal`] for a failure a later attempt may cure and
    /// [`MessagingError::UnknownOutcome`] when the partner may have acted; never retry inside the
    /// handler (the relay owns the backoff). `external_idempotent`: the partner de-duplicates by
    /// the key the adapter passes it, so a call that crashed mid-way is called again after the
    /// lease instead of reporting an unknown outcome. See [`crate::external::calls`].
    ///
    /// ```ignore
    /// builder.idempotent_command_handler::<PrintBanner, _, _>(IdempotencyKey::default(), false, |c, ctx| async move {
    ///     printer.print(&c.text, &ctx.headers["idempotency-key"]).await
    /// })
    /// ```
    ///
    /// # Panics
    /// When `C` already has a handler here.
    pub fn idempotent_command_handler<C, F, Fut>(
        mut self,
        key: IdempotencyKey<C>,
        external_idempotent: bool,
        handler: F,
    ) -> Self
    where
        C: Command,
        F: Fn(C, MessageContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<C::Reply, MessagingError>> + Send + 'static,
    {
        self.registry.idempotent_command_handler::<C, F, Fut>(
            &self.external_calls,
            key,
            external_idempotent,
            handler,
        );
        self.answering_locally()
    }

    /// An idempotent event handler (an `@IdempotentHandler @EventHandler`): see
    /// [`idempotent_command_handler`](Self::idempotent_command_handler). Its body runs inside the ordinary
    /// handlers' transaction, so a slow external call holds it open: prefer a command
    /// handler for slow calls.
    pub fn idempotent_event_handler<E, F, Fut>(
        mut self,
        key: IdempotencyKey<E>,
        external_idempotent: bool,
        handler: F,
    ) -> Self
    where
        E: Event,
        F: Fn(E, EventContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), MessagingError>> + Send + 'static,
    {
        if let Err(e) = self.registry.idempotent_event_handler::<E, F, Fut>(
            &self.external_calls,
            key,
            external_idempotent,
            handler,
        ) {
            self.processor_errors.push(e);
        }
        self
    }

    /// A partner source whose records become local snodra events, read through an event-store
    /// add-on's `provider` (the Kafka add-on's
    /// `KafkaExternalSource` for a partner's topic), whatever the service's own event store is:
    /// `translator` turns each record into an event (`Ok(None)` ignores it, an error retries it up
    /// to `SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS` times and then skips it, an `InvalidMessage` skips it at
    /// once: map a record that cannot be read to it), which is dispatched locally to this
    /// service's event handlers and sagas, never published to its events. The dedupe id is
    /// `<name>:<segment>:<position>`, or `<name>:<dedupeKey>` when the translation carries one.
    /// An empty or reserved name, or two sources of one name, fail [`start`](Self::start). See
    /// [`crate::external::sources`].
    ///
    /// ```ignore
    /// let partner = KafkaExternalSource::new("printer-banner", ExternalSource::new("partner.printer.banner"), "svc", "broker:19092")?;
    /// builder.external_source("printer-banner", partner, |record: &ExternalRecord| {
    ///     // A record that is not a reply never will be: InvalidMessage skips it at once (a bare
    ///     // `?` would make it Serialization, retried up to the attempt limit first).
    ///     let reply: PrinterReply = serde_json::from_slice(&record.payload)
    ///         .map_err(|e| MessagingError::InvalidMessage(format!("not a printer reply: {e}")))?;
    ///     Ok(Some(TranslatedEvent::new(&BannerPrinted { job_id: reply.job_id }, Some(reply.event_id))?))
    /// })
    /// ```
    pub fn external_source<P, T>(mut self, name: &str, provider: P, translator: T) -> Self
    where
        P: ExternalSourceProvider + 'static,
        T: Fn(&ExternalRecord) -> Result<Option<TranslatedEvent>, MessagingError>
            + Send
            + Sync
            + 'static,
    {
        self.sources.push(SourceRegistration {
            name: name.to_string(),
            provider: Arc::new(provider),
            translator: Arc::new(translator),
        });
        self
    }

    /// The clock of the saga runtime, the relay, the deadline scheduler, the idempotent handlers
    /// and the webhook ingress (default [`Clock::system`]): what "now" is for deadlines, leases
    /// and backoffs. Tests move a [`ManualClock`](crate::saga::ManualClock).
    pub fn clock(mut self, clock: Clock) -> Self {
        self.clock = clock;
        self
    }

    /// Sends every command and query through the hub, also one of a type this instance handles
    /// itself ([`Config::hub_always_route_through_hub`], `SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB`;
    /// off by default: such a request is answered in-process). With the hub turned off
    /// ([`Config::hub_enabled`] false) [`start`](Self::start) refuses it, naming both settings.
    pub fn always_route_through_hub(mut self, on: bool) -> Self {
        self.config.hub_always_route_through_hub = on;
        self.answering_locally()
    }

    /// Opt-in authorization for a command or query registered before this call. A guard needs a
    /// JWKS (`Config::jwks_url`, `SNODRA_JWKS_URL`): without one [`start`](Self::start) fails,
    /// naming the guarded types (a forwarded token is an identity only once verified). A guard
    /// that reads the message ([`Guard::message`]) must read `M`, or this panics.
    pub fn requires<M: MessageType + 'static>(mut self, guard: Guard) -> Self {
        self.registry.requires::<M>(guard);
        self.answering_locally()
    }

    /// The event bus, to capture in handlers that publish.
    pub fn events(&self) -> EventBus {
        self.events.clone()
    }

    /// The command bus, to capture in handlers that send commands: the same one as the app's
    /// `commands()`.
    pub fn commands(&self) -> CommandBus {
        self.sender.commands()
    }

    /// The query bus, to capture in handlers that send queries: the same one as the app's
    /// `queries()`.
    pub fn queries(&self) -> QueryBus {
        self.sender.queries()
    }

    /// The sender behind [`commands`](Self::commands) and [`queries`](Self::queries).
    pub fn sender(&self) -> Arc<Sender> {
        Arc::clone(&self.sender)
    }

    /// The emitter that pushes updates to the subscription queries this instance serves, to capture
    /// in the code that changes the data: `app.emitter()` is the same one. See
    /// [`QueryUpdateEmitter`].
    pub fn emitter(&self) -> QueryUpdateEmitter {
        self.emitter.clone()
    }

    /// The message store: the service's own database, through a store add-on (e.g.
    /// `snodra-messaging-mongo`'s `MongoStore`), where the outbox, the processed events, the dead
    /// letters, the processor control, the external calls and the sagas live; the event bus
    /// (also one taken before this call) appends to its outbox. Publishing an event, an event
    /// handler, a saga, an idempotent handler and a partner source need one
    /// ([`start`](Self::start) fails naming what needs it); commands and queries do not. The
    /// store's schema (its add-on's own: indexes, tables) is prepared by `start` unless
    /// `Config::store_init_schema` is false (`SNODRA_STORE_INIT_SCHEMA`), and the store stamps its
    /// own times with the builder's [`clock`](Self::clock).
    pub fn store(mut self, store: Arc<dyn MessageStore>) -> Self {
        self.events.bind(store.outbox());
        self.store = Some(store);
        self
    }

    /// The event store: where the service's events go (the outbox relay publishes
    /// them there) and where its event processors read them, through an event-store add-on (e.g.
    /// `snodra-messaging-kafka`'s `KafkaEventStore`). An event handler and a saga need one
    /// ([`start`](Self::start) fails naming what needs it), and so does publishing an event;
    /// commands and queries do not.
    pub fn event_store(mut self, events: Arc<dyn EventStore>) -> Self {
        self.event_store = Some(events);
        self
    }

    /// Prepares the message store's schema (unless `Config::store_init_schema` is false), registers
    /// with the hub (in the background), starts the outbox publisher and the event processors.
    /// Does not wait for the hub: see [`SnodraMessaging::await_hub`].
    ///
    /// Every `Register` that has types declares the contract of each command and query type this
    /// instance handles and of each event type its processors and sagas consume (versions and JSON
    /// Schemas, see [`crate::schema`]); the contracts are built here, before any hub is dialled, so
    /// a type no schema can describe, a version below 1, a schema over the hub's limits, a
    /// `response_schema` on a type that is not a request, or two handlers of one event type that
    /// disagree on its version or schema return an
    /// [`InvalidContract`](MessagingError::InvalidContract) naming the type and the handlers. A
    /// hub answering `FAILED_PRECONDITION` (a contract live with another schema) refuses the
    /// registration like `INVALID_ARGUMENT`: see [`hub_rejections`](SnodraMessaging::hub_rejections).
    pub async fn start(self) -> Result<SnodraMessaging, MessagingError> {
        let SnodraMessagingBuilder {
            config,
            registry,
            store,
            event_store,
            events,
            hubs,
            mut inbound,
            sender,
            emitter,
            resolver,
            sagas,
            external_calls,
            sources,
            stats,
            clock,
            metrics,
            processors: named_registries,
            processor_errors,
            reset_handlers,
        } = self;
        // Definition errors first: nothing is connected or created for a saga that cannot run.
        if let Some(e) = processor_errors.into_iter().next() {
            return Err(e);
        }
        let saga_types = validate_registrations(sagas)?;
        // The builder's `always_route_through_hub` came after the configuration was validated.
        config.check_routing()?;
        // A guard judges the caller's identity, and only a verified token is one.
        let guarded = registry.guarded_types();
        if !guarded.is_empty() && config.jwks_url.is_none() {
            return Err(MessagingError::InvalidMessage(format!(
                "{} {} a guard (requires) but no JWKS is configured to verify forwarded tokens: set SNODRA_JWKS_URL and SNODRA_ISSUER (Config::jwks_url, Config::issuer); without one, forwarded tokens are not verified and every caller is anonymous",
                guarded.join(", "),
                if guarded.len() == 1 { "has" } else { "have" }
            )));
        }
        for source in &sources {
            validate_source(&source.name)?;
        }
        if store.is_none() {
            needs_store(&registry, &named_registries, &saga_types, &sources)?;
        }
        match &event_store {
            None => {
                needs_event_store(&registry, &named_registries, &saga_types)?;
                // Nothing would relay the outbox: publishing fails, naming the missing add-on.
                events.without_event_store();
            }
            Some(events) => check_dead_letter_mode(config.dead_letter_mode, &**events)?,
        }
        if !config.sagas_enabled && !saga_types.is_empty() {
            tracing::warn!(sagas = ?saga_types.iter().map(SagaType::name).collect::<Vec<_>>(), "sagas are registered but SNODRA_SAGAS_ENABLED=false: they do not run");
        }
        let saga_types = if config.sagas_enabled {
            saga_types
        } else {
            Vec::new()
        };
        // The contracts this instance declares to every hub: built, and checked against the
        // hub's limits, before anything connects, so a type no schema can describe or two handlers
        // of one event type that disagree fail the start naming the type and the handlers.
        let declared = crate::hub::contracts::declare(
            &registry,
            &named_registries,
            saga_types
                .iter()
                .flat_map(SagaType::event_consumers)
                .collect(),
        )?;
        // The in-memory stores lose everything when the process ends: say so, named
        // by their reserved name, whatever the profile.
        if store
            .as_ref()
            .is_some_and(|s| s.name() == crate::store::memory::NAME)
        {
            tracing::warn!("in-memory message store: not durable");
        }
        if event_store
            .as_ref()
            .is_some_and(|e| e.name() == crate::event_store::memory::NAME)
        {
            tracing::warn!("in-memory event store: not durable");
        }
        // The store stamps its own times with the application's clock, and gets its schema.
        if let Some(store) = &store {
            store.use_clock(clock.clone());
            if config.store_init_schema {
                store.init_schema(&config).await?;
            } else {
                store.check_schema(&config).await?;
            }
        }
        let saga_metrics: Arc<dyn SagaMetrics> =
            Arc::new(OtelSagaMetrics::new(&metrics, stats.clone()));
        if let Some(store) = store
            .as_ref()
            .filter(|_| !registry.idempotent_handlers().is_empty())
        {
            external_calls.bind(ExternalCalls::new(
                store.external_calls(),
                clock.clone(),
                config.external_call_settings(),
                Arc::clone(&saga_metrics),
            )?);
        }
        let registry = Arc::new(registry);
        // The saga runtime only when a saga is registered (and enabled); it is the second stage of
        // every local dispatch.
        let runtime = match &store {
            Some(store) if !saga_types.is_empty() => {
                stats.register_saga_types(saga_types.iter().map(SagaType::name));
                Some(Arc::new(SagaRuntime::new(
                    saga_types,
                    SagaPorts::of(&**store),
                    clock.clone(),
                    config.saga_retry(),
                    Arc::clone(&saga_metrics),
                )))
            }
            _ => None,
        };
        let stage: Arc<dyn SagaStage> = match &runtime {
            Some(runtime) => runtime.clone(),
            None => Arc::new(NoSagas),
        };
        // The named event processors' dispatchers: their own handlers and marker
        // family, no sagas. One table of the skipped event versions per instance, shared by every
        // dispatcher: its bound is the instance's.
        let skipped = Arc::new(crate::events::SkippedVersions::new());
        let named: Vec<(String, Arc<LocalEventDispatcher>)> = named_registries
            .into_iter()
            .map(|(name, handlers)| {
                let dispatcher =
                    LocalEventDispatcher::new(store.clone(), Arc::new(handlers), Arc::new(NoSagas))
                        .with_marker_prefix(marker_prefix(&name))
                        .with_skipped(Arc::clone(&skipped));
                (name, Arc::new(dispatcher))
            })
            .collect();
        // One local dispatch for every entry point: the processor `default`, the partner
        // sources, the webhook ingress and the relay's failure notices (the ordinary handlers, then
        // the sagas). Outside the consumer it also runs every named processor's handlers.
        let local = Arc::new(
            LocalEventDispatcher::new(store.clone(), Arc::clone(&registry), stage)
                .with_skipped(Arc::clone(&skipped))
                .with_fan_out(named.iter().map(|(_, d)| Arc::clone(d)).collect()),
        );
        let ingress = ExternalEventIngress::new(Arc::clone(&local), store.clone(), clock.clone());
        let dispatcher = Arc::new(local_dispatcher(
            &config,
            Arc::clone(&registry),
            &resolver,
            &emitter,
        ));
        let cancel = CancellationToken::new();
        let handlers = TaskTracker::new();
        let mut tasks = Vec::new();
        // What the store runs on its own (e.g. the SQL add-on's purge), until the shutdown.
        if let Some(background) = store
            .as_ref()
            .and_then(|store| store.background(&config, cancel.clone()))
        {
            tasks.push(tokio::spawn(background));
        }

        // The event processors: `default` (the ordinary handlers and the sagas; the
        // consumer also runs for a service whose events only sagas handle), then the named ones.
        let mut planned: Vec<(String, Arc<LocalEventDispatcher>)> = Vec::new();
        if !registry.event_types().is_empty() || runtime.is_some() {
            planned.push((DEFAULT_PROCESSOR.to_string(), Arc::clone(&local)));
        }
        planned.extend(named);
        if let Some((processor, _)) = reset_handlers
            .iter()
            .find(|(p, _)| !planned.iter().any(|(name, _)| name == p))
        {
            return Err(MessagingError::InvalidMessage(format!(
                "reset handler of processor '{processor}': the processor has no event handler in this service"
            )));
        }
        // The admin API serves every processor with handlers here, whether or not this instance
        // consumes (`SNODRA_EVENTS_CONSUMER_ENABLED=false`).
        let dead_letters = DeadLetters::new(
            store.as_ref().map(|s| s.dead_letters()),
            config.dead_letter_mode,
            planned.clone(),
        );
        // Each processor's consumer runs under its control document.
        let mut runners = Vec::new();
        // A processor exists only with event handlers or sagas, which have both stores.
        if let (Some(store), Some(events)) = (
            store.as_ref().filter(|_| config.consumer_enabled),
            event_store.as_ref(),
        ) {
            for (name, dispatcher) in planned {
                let handlers = reset_handlers
                    .iter()
                    .filter(|(p, _)| *p == name)
                    .map(|(_, h)| Arc::clone(h))
                    .collect();
                let runner = ProcessorRunner::new(
                    ProcessorSettings {
                        subscription: SubscriptionSpec {
                            name: subscription_name(config.subscription_prefix(), &name),
                            source: config.events_source.clone(),
                        },
                        name,
                        events: Arc::clone(events),
                        max_attempts: config.consumer_max_attempts,
                        backoff: Duration::from_secs(1),
                        dead_letter_mode: config.dead_letter_mode,
                        dead_letter_retention: config.dead_letter_retention,
                        dead_letters: (config.dead_letter_mode == DeadLetterMode::Collection)
                            .then(|| store.dead_letters()),
                        metrics: metrics.clone(),
                    },
                    dispatcher,
                    store.processor_control(),
                    store.processed_events(),
                    handlers,
                    cancel.clone(),
                );
                runners.push(runner);
            }
        }
        let monitors: Vec<Arc<ProcessorMonitor>> = runners.iter().map(|r| r.monitor()).collect();
        ProcessorMonitor::observe(&monitors, &metrics);
        let processor_control = ProcessorControl::new(runners.clone(), dead_letters.clone());
        let reported = monitors.clone();
        hubs.set_processor_status(Arc::new(move || {
            reported.iter().map(|m| m.status()).collect()
        }));

        hubs.set_registered_types(crate::hub::RegisteredTypes {
            contracts: declared.contracts,
            event_contracts: declared.event_contracts,
            ..registry.type_lists()
        });
        // The requests this instance sends to its own types are answered in-process by the
        // application's dispatcher from now on.
        let through_hub = config.hub_always_route_through_hub;
        sender.answer_locally((!through_hub).then(|| Arc::clone(&dispatcher)));
        if !config.hub_enabled {
            tracing::info!("the hub is turned off (SNODRA_SERVER_ENABLED=false): not connecting");
        }
        hubs.start();
        let loop_sender = Arc::clone(&sender);
        let loop_cancel = cancel.clone();
        let loop_handlers = handlers.clone();
        let loop_dispatcher = Arc::clone(&dispatcher);
        let loop_control = processor_control.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                let msg = tokio::select! {
                    _ = loop_cancel.cancelled() => break,
                    msg = inbound.recv() => match msg { Some(m) => m, None => break },
                };
                match msg {
                    // Served on the stream it arrived on. `serve` registers the request (a
                    // running request, or a subscription pending its admission) synchronously,
                    // before the spawn, so that a Flow or Cancel right behind it finds it.
                    Inbound::Request { request, reply_to } => {
                        loop_handlers.spawn(loop_dispatcher.serve(request, reply_to));
                    }
                    // Off the read loop and this one: a reset may take minutes. The
                    // answer goes back on the stream the request arrived on.
                    Inbound::Control { request, reply_to } => {
                        let control = loop_control.clone();
                        tokio::spawn(async move {
                            let reply = control.handle(request).await;
                            let control_id = reply.control_id.clone();
                            if let Err(e) = reply_to
                                .send(crate::proto::ClientMessage {
                                    message: Some(crate::proto::client_message::Message::ControlReply(reply)),
                                })
                                .await
                            {
                                tracing::warn!(control_id = %control_id, stream = reply_to.stream(), "control reply dropped: {e}");
                            }
                        });
                    }
                    Inbound::Flow(f) => loop_dispatcher.flow(&f.request_id, f.credits),
                    Inbound::Cancel(c) => loop_dispatcher.cancel(&c.request_id, &c.reason),
                    // A lost stream fails what was sent on it and cancels the streaming
                    // queries that arrived on it.
                    Inbound::Disconnected { stream, .. } => {
                        loop_dispatcher.stream_lost(stream);
                        loop_sender.on_inbound(msg);
                    }
                    other => loop_sender.on_inbound(other),
                }
            }
        }));

        if let (Some(store), Some(events)) = (
            store.as_ref().filter(|_| config.outbox_enabled),
            event_store.as_ref(),
        ) {
            let publisher = OutboxPublisher::new(
                store.outbox(),
                Arc::clone(events),
                OutboxPublisherSettings::from(&config),
                clock.clone(),
                &metrics,
            )?;
            tasks.push(publisher.start(cancel.clone()));
        }
        for runner in &runners {
            tasks.push(runner.start());
        }
        // The relay, the deadline scheduler and the gauge sampler stop on their own token, before
        // the consumer and the hub streams (`shutdown`).
        let saga_cancel = CancellationToken::new();
        let mut saga_tasks = Vec::new();
        if let (Some(runtime), Some(store)) = (&runtime, &store) {
            let sagas = store.sagas();
            let commands: Arc<dyn RawCommandSender> = Arc::new(
                LocalFirstSender::new(Arc::clone(&registry), Arc::clone(&sender))
                    .always_through_hub(through_hub),
            );
            let relay = SagaDispatchRelay::new(
                store.tx(),
                Arc::clone(&sagas.dispatch),
                commands,
                events.clone(),
                Arc::clone(&local),
                clock.clone(),
                config.relay_settings(),
                Arc::clone(&saga_metrics),
            )?;
            saga_tasks.push(relay.start(saga_cancel.clone()));
            let scheduler = DeadlineScheduler::new(
                Arc::clone(&sagas.deadlines),
                Arc::clone(runtime),
                clock.clone(),
                config.deadline_settings(),
                Arc::clone(&saga_metrics),
            )?;
            saga_tasks.push(scheduler.start(saga_cancel.clone()));
            saga_tasks.push(stats.start_sampler(
                sagas.sagas,
                sagas.dispatch,
                SAMPLE_INTERVAL,
                saga_cancel.clone(),
            ));
        }
        if !sources.is_empty() {
            let sources = ExternalSources::new(
                sources,
                Arc::clone(&local),
                config.consumer_max_attempts,
                Duration::from_secs(1),
            )?;
            tasks.push(sources.start(cancel.clone()));
        }
        let hub_targets = if config.hub_enabled {
            format!("{:?}", hubs.targets())
        } else {
            "off".to_string()
        };
        tracing::info!(service = %config.service_name, instance = %hubs.instance_id(), hubs = %hub_targets, commands = ?registry.command_types(), queries = ?registry.exclusive_query_types(), shared_queries = ?registry.shared_query_types(), streaming_queries = ?registry.streaming_query_types(), subscription_queries = ?registry.subscription_query_types(), events = ?registry.event_types(), sagas = ?runtime.as_ref().map(|r| r.saga_types()).unwrap_or_default(), idempotent = ?registry.idempotent_handlers(), processors = ?monitors.iter().map(|m| m.name().to_string()).collect::<Vec<_>>(), dead_letter_mode = config.dead_letter_mode.as_str(), store = store.as_ref().map_or("none", |s| s.name()), event_store = event_store.as_ref().map_or("none", |e| e.name()), "snodra messaging started");
        Ok(SnodraMessaging {
            hubs,
            commands: sender.commands(),
            queries: sender.queries(),
            sender,
            dispatcher,
            emitter,
            events,
            store,
            cancel,
            tasks,
            handlers,
            ingress,
            stats,
            saga_metrics,
            runtime,
            saga_cancel,
            saga_tasks,
            clock,
            monitors,
            dead_letters,
            processor_control,
        })
    }
}

/// What the missing-store messages add: the in-memory store and what it is for.
const MEMORY_STORE_HINT: &str =
    "store::memory::MemoryStore runs the in-memory one, not durable: tests and local runs";
/// What the missing-event-store messages add.
const MEMORY_EVENT_STORE_HINT: &str = "event_store::memory::MemoryEventStore runs the in-memory one, not durable: tests and local runs";

/// Without a store: the first registration that needs one, as the error naming it (commands,
/// queries and subscription queries need none).
fn needs_store(
    registry: &HandlerRegistry,
    named: &std::collections::BTreeMap<String, HandlerRegistry>,
    sagas: &[SagaType],
    sources: &[SourceRegistration],
) -> Result<(), MessagingError> {
    let needs = |what: String| {
        Err(MessagingError::InvalidMessage(format!(
            "{what} needs a message store: add .store(...) ({MEMORY_STORE_HINT})"
        )))
    };
    if let Some(t) = registry.event_types().first() {
        return needs(format!("the event handler for {t}"));
    }
    if let Some((processor, t)) = named
        .iter()
        .find_map(|(p, r)| r.event_types().first().map(|t| (p.clone(), t.clone())))
    {
        return needs(format!(
            "the event handler for {t} in processor '{processor}'"
        ));
    }
    if let Some(saga) = sagas.first() {
        return needs(format!("saga '{}'", saga.name()));
    }
    if let Some(label) = registry.idempotent_handlers().first() {
        return needs(format!("the idempotent handler {label}"));
    }
    if let Some(source) = sources.first() {
        return needs(format!("external source '{}'", source.name));
    }
    Ok(())
}

/// Without an event store: the first registration that needs one, as the error naming it (commands,
/// queries and subscription queries need none).
fn needs_event_store(
    registry: &HandlerRegistry,
    named: &std::collections::BTreeMap<String, HandlerRegistry>,
    sagas: &[SagaType],
) -> Result<(), MessagingError> {
    let needs = |what: String| {
        Err(MessagingError::InvalidMessage(format!(
            "{what} needs an event store: add .event_store(...) ({MEMORY_EVENT_STORE_HINT})"
        )))
    };
    if let Some(t) = registry.event_types().first() {
        return needs(format!("the event handler for {t}"));
    }
    if let Some((processor, t)) = named
        .iter()
        .find_map(|(p, r)| r.event_types().first().map(|t| (p.clone(), t.clone())))
    {
        return needs(format!(
            "the event handler for {t} in processor '{processor}'"
        ));
    }
    if let Some(saga) = sagas.first() {
        return needs(format!("saga '{}'", saga.name()));
    }
    Ok(())
}

/// The dispatcher of the requests to this instance's own handlers in `registry`, from the hubs and
/// in-process.
fn local_dispatcher(
    config: &Config,
    registry: Arc<HandlerRegistry>,
    resolver: &Arc<IdentityResolver>,
    emitter: &QueryUpdateEmitter,
) -> Dispatcher {
    Dispatcher::new(
        registry,
        Arc::clone(resolver),
        config.max_concurrent_handlers,
    )
    .stream_credit_timeout(config.hub_stream_credit_timeout)
    .with_emitter(emitter.clone())
}

/// The hub connection settings a [`Config`] describes, access control included.
///
/// With `hub_oauth2` this is where the one token provider of the process is made; it is shared by
/// every hub connection through the settings.
fn hub_settings(config: &Config) -> Result<HubSettings, MessagingError> {
    let token_provider = config
        .hub_oauth2
        .clone()
        .map(TokenProvider::new)
        .transpose()?;
    Ok(HubSettings {
        address: config.hub_address.clone(),
        backoff_min: config.reconnect_backoff_min,
        backoff_max: config.reconnect_backoff_max,
        handshake_timeout: Duration::from_secs(10),
        max_concurrent_handlers: config.max_concurrent_handlers,
        load_factor: config.hub_load_factor,
        tags: config.hub_tags.clone(),
        status_interval: config.hub_status_interval,
        dns_refresh: crate::hub::DNS_REFRESH,
        token: config.hub_token.clone(),
        token_file: config.hub_token_file.clone(),
        tls: config.hub_tls.clone(),
        token_provider,
        ..HubSettings::default()
    })
}

#[cfg(test)]
mod hub_settings_tests {
    use super::*;
    use crate::security::{HubTls, SecretString};

    #[test]
    fn the_config_reaches_the_hub_settings() {
        let mut config = Config::new("svc", "static://hub:7000");
        assert!(hub_settings(&config).unwrap().token.is_none());
        assert!(hub_settings(&config).unwrap().tls.is_none());
        assert!(hub_settings(&config).unwrap().token_provider.is_none());
        config.hub_token = Some(SecretString::new("tok"));
        config.hub_token_file = Some("/run/secrets/hub-token".into());
        config.hub_tls = Some(HubTls {
            server_name: Some("snodra-server".into()),
            ..HubTls::default()
        });
        let settings = hub_settings(&config).unwrap();
        assert_eq!(
            settings.token.as_ref().map(SecretString::expose),
            Some("tok")
        );
        assert_eq!(
            settings.token_file.as_deref(),
            Some(std::path::Path::new("/run/secrets/hub-token"))
        );
        assert_eq!(settings.tls, config.hub_tls);
    }

    #[test]
    fn oauth2_in_the_config_becomes_one_token_provider_for_the_settings() {
        let mut config = Config::new("svc", "a:7000,b:7000");
        config.hub_oauth2 = Some(crate::security::HubOAuth2 {
            token_uri: "http://auth.example:8080/token".into(),
            client_id: "svc".into(),
            client_secret: Some(SecretString::new("s3cr3t")),
            ..Default::default()
        });
        let settings = hub_settings(&config).unwrap();
        let provider = settings.token_provider.as_ref().expect("a provider");
        // The pool clones the settings for each hub: they all share the provider.
        assert!(Arc::ptr_eq(
            provider,
            settings.clone().token_provider.as_ref().unwrap()
        ));
        assert!(!format!("{settings:?}").contains("s3cr3t"));
        config.hub_oauth2.as_mut().unwrap().token_uri = "ftp://nope".into();
        assert!(hub_settings(&config).is_err());
    }
}

#[cfg(test)]
mod shutdown_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn stuck_saga_tasks_hold_a_shutdown_for_one_bound_in_all_not_one_each() {
        // The relay, the scheduler and the sampler, none of which stops.
        let tasks = (0..3)
            .map(|_| tokio::spawn(std::future::pending::<()>()))
            .collect();
        let started = tokio::time::Instant::now();

        stop_saga_tasks(tasks, SAGA_STOP_TIMEOUT).await;

        assert_eq!(started.elapsed(), SAGA_STOP_TIMEOUT, "one shared deadline");
    }

    #[tokio::test(start_paused = true)]
    async fn saga_tasks_that_stop_end_the_wait_at_once() {
        let tasks = (0..3).map(|_| tokio::spawn(async {})).collect();
        let started = tokio::time::Instant::now();

        stop_saga_tasks(tasks, SAGA_STOP_TIMEOUT).await;

        assert_eq!(started.elapsed(), Duration::ZERO);
    }
}
