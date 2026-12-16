//! Runtime configuration, from code or from `SNODRA_*` environment variables (the names the
//! compose files use).

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

use crate::env;
use crate::error::MessagingError;
use crate::hub::HubTargets;
use crate::retry::RetryPolicy;
use crate::security::{HubOAuth2, HubTls, SecretString};
use crate::time::duration_text;

/// `Config.hub_stream_credit_timeout` when nothing sets it: the hub's default maximum stream
/// duration (`SNODRA_SERVER_MAX_STREAM_DURATION`, 10 minutes), after which the hub ends any stream
/// itself.
pub const DEFAULT_STREAM_CREDIT_TIMEOUT: Duration = Duration::from_secs(10 * 60);

/// What happens to a record an event processor cannot handle
/// (`SNODRA_EVENTS_DEAD_LETTER_MODE`, case-insensitive).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum DeadLetterMode {
    /// Parked in the `dead_letters` collection, sequenced per key, with the admin API
    /// ([`SnodraMessaging::dead_letters`](crate::SnodraMessaging::dead_letters)). The default.
    #[default]
    Collection,
    /// Published to the event store's dead-letter source (`<source>.dlt`) with `snodra-dlt-*`
    /// headers; it belongs to the operator's tooling. Needs an event store with the capability
    /// `native-dead-letter`.
    EventStore,
    /// Logged and skipped: nothing is kept.
    Log,
}

impl DeadLetterMode {
    /// The mode's configuration name, also `ProcessorStatus.dead_letter_mode`.
    pub fn as_str(self) -> &'static str {
        match self {
            DeadLetterMode::Collection => "collection",
            DeadLetterMode::EventStore => "event-store",
            DeadLetterMode::Log => "log",
        }
    }

    fn parse(name: &str, v: &str) -> Result<DeadLetterMode, MessagingError> {
        match v.trim().to_ascii_lowercase().as_str() {
            "collection" => Ok(DeadLetterMode::Collection),
            "event-store" => Ok(DeadLetterMode::EventStore),
            "log" => Ok(DeadLetterMode::Log),
            "topic" => Err(MessagingError::InvalidMessage(format!(
                "{name}: the mode `topic` is now `event-store`, got '{v}'"
            ))),
            _ => Err(MessagingError::InvalidMessage(format!(
                "{name} must be collection, event-store or log, got '{v}'"
            ))),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Hub `Register.service_name`, event `source`, and the base of the event processors'
    /// subscription names (`<service_name>.<processor>`, `default` included) unless
    /// [`events_subscription_prefix`](Self::events_subscription_prefix) is set.
    pub service_name: String,
    /// This instance's id: its hub `Register.instance_id` and the `service.instance.id` the
    /// application gives its meter provider's resource. A fresh UUID per `Config`
    /// unless set (`SNODRA_INSTANCE_ID`, e.g. a pod name); unique among the service's instances.
    pub instance_id: String,
    /// The hubs to connect to: `host:port` (`static://` prefix optional), a
    /// comma-separated list of them, or one `dns:///name:port` whose addresses are re-resolved
    /// every 30 s. One address is the single-hub setup. Any other form (`http://`, `https://`,
    /// a path, no port) fails [`validate`](Self::validate).
    pub hub_address: String,
    /// Whether the service connects to the hubs (`SNODRA_SERVER_ENABLED`, default true). Off, it
    /// never connects (`hub_address` must still parse, nothing dials it): events, processors,
    /// dead letters, sagas and idempotent handlers work, a command or unary query of a type the
    /// service handles itself (a shared query type too: no hub spreads it) is answered
    /// in-process, a command or unary query of a type it does not handle fails at once with
    /// `NoHandler` (`No handler registered for '<type>'`, code `NO_HANDLER`), and a
    /// scatter-gather, a stream or a subscription fails at once with `HubUnavailable` naming the
    /// setting (they need a hub, even for an own type). The saga relay delivers a command type this instance handles to its own
    /// handler; any other saga command is a permanent `NO_HANDLER`. Refused together with
    /// [`hub_always_route_through_hub`](Self::hub_always_route_through_hub). For tests and local
    /// runs (`testing::InMemoryStores` turns it off).
    pub hub_enabled: bool,
    /// Send every command and query through the hub, also one of a type this instance handles
    /// itself (`SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB`, default false). Off: such a request (a
    /// command, or a unary query of a type not registered as shared) is answered in-process by
    /// this instance's handler, without the hub, and its routing key is ignored. On: the hub
    /// routes it like any other request, so a routing key keeps its instance affinity across the
    /// instances of this service, and the request gets the hub's flow control, priorities,
    /// deadline and metrics. Covers the saga relay's commands too. Refused at startup together
    /// with the hub turned off ([`hub_enabled`](Self::hub_enabled) false): there would be no hub
    /// to route through.
    pub hub_always_route_through_hub: bool,
    /// How often an `InstanceStatus` goes to every hub (default 5 s, at least 1 ms).
    pub hub_status_interval: Duration,
    /// Request timeout sent as `timeout_ms` when a call sets none (`SendOptions.timeout` wins).
    /// `None` (default): the hub decides (its per-type override or its default, 5 s). It is also
    /// how long a call waits for a hub while none can take it (5 s when `None`).
    pub request_timeout: Option<Duration>,
    /// Reconnect backoff floor; also where the backoff restarts once a connect reached the handshake.
    pub reconnect_backoff_min: Duration,
    /// Reconnect backoff ceiling (each wait is jittered by ±20 % and never exceeds it).
    pub reconnect_backoff_max: Duration,
    /// Handlers run concurrently, at least 1; also the permits granted to the hubs
    /// (`Register.initial_permits`), which then queue further requests for this instance.
    pub max_concurrent_handlers: usize,
    /// `Register.load_factor`: this instance's relative capacity (100 = normal; 0 is sent as is and
    /// read as 100 by the hub). Weights its share of keyed commands and its load score for unkeyed
    /// requests.
    pub hub_load_factor: u32,
    /// `Register.tags`: unkeyed requests from a sender prefer instances whose tags match more of
    /// the sender's tags (for example `zone=eu-1`).
    pub hub_tags: HashMap<String, String>,
    /// Default `Request.priority` per outgoing type (higher is served first when the target's hub
    /// queue is not empty); `SendOptions.priority` wins. Unlisted types send 0.
    pub hub_priorities: HashMap<String, i32>,
    /// Caller-side retry for transient failures: `None` (the default) is no retry, a policy is in
    /// force as written; `SendOptions.retry` wins per call. Its `max_attempts` must be at least 1
    /// and its multiplier a finite number >= 1 ([`Config::validate`]).
    pub retry: Option<RetryPolicy>,
    /// How long a streaming query handler waits for credit before ending its stream with
    /// `TIMEOUT` `no credit within <d>` and releasing its permits (a hub that forgot the stream
    /// would otherwise leave the handler task waiting for ever). Default 10 minutes, the hub's
    /// default `SNODRA_SERVER_MAX_STREAM_DURATION`; at least 1 ms ([`Config::validate`]).
    pub hub_stream_credit_timeout: Duration,
    /// The most subscription queries this instance serves at once: a
    /// subscription request beyond it is refused with `ReplyEnd{error = RESOURCE_EXHAUSTED
    /// "subscription limit (N) reached"}`. Subscriptions hold no handler permit, so this is
    /// their only bound here (the hub has its own per-instance limit,
    /// `SNODRA_SERVER_MAX_SUBSCRIPTIONS_PER_INSTANCE`, 1024). Default 1024; at least 1
    /// ([`Config::validate`]).
    pub hub_max_subscriptions: usize,
    /// The static token sent in `Register.credentials.token` on every hub stream
    /// (`SNODRA_SERVER_TOKEN`). Needed when the hub runs with `SNODRA_SERVER_AUTH_MODE=enforce`;
    /// ignored by a hub in `off` mode. Never logged (`Debug` prints `"***"`). An empty token is the
    /// same as none. Overridden by `hub_token_file` when that is set.
    pub hub_token: Option<SecretString>,
    /// A file holding the token (`SNODRA_SERVER_TOKEN_FILE`), for container secrets. Read at
    /// startup ([`Config::validate`]) and again on every reconnect, so a rotated secret is picked
    /// up without a restart. **It wins over `hub_token` when both are set.** Surrounding
    /// whitespace is trimmed; a file empty at startup is an error ([`Config::validate`]), one
    /// found empty at a reconnect keeps the last token read.
    pub hub_token_file: Option<PathBuf>,
    /// TLS to the hubs (`SNODRA_SERVER_TLS_ENABLED=true`, with `SNODRA_SERVER_TLS_CA_FILE` and
    /// `SNODRA_SERVER_TLS_SERVER_NAME`; a client certificate turns it on too). `None` (the
    /// default): plain text; an address never turns TLS on. Needed when the hub serves TLS.
    pub hub_tls: Option<HubTls>,
    /// Authenticate to the hubs with an OAuth2 client-credentials access token (JWT) instead of a
    /// static token (`SNODRA_SERVER_OAUTH2_TOKEN_URI` set makes it `Some`). One token
    /// provider serves every hub connection and refreshes the token before it expires. Mutually
    /// exclusive with `hub_token` / `hub_token_file` ([`Config::validate`]).
    pub hub_oauth2: Option<HubOAuth2>,
    /// The event store's source the service publishes its events to and its processors read
    /// (`SNODRA_EVENTS_SOURCE`, default `snodra.events`).
    pub events_source: String,
    /// The prefix of every event processor's subscription name
    /// (`SNODRA_EVENTS_SUBSCRIPTION_PREFIX`): every processor, `default` included, subscribes as
    /// `<prefix>.<processor>` (on Kafka its consumer group). `None` (the default): the service
    /// name. Must not be blank ([`Config::validate`]). Changing it on a running deployment makes
    /// new subscriptions, which start from the earliest position.
    pub events_subscription_prefix: Option<String>,
    pub consumer_enabled: bool,
    pub consumer_max_attempts: u32,
    /// Where a record goes that an event processor cannot handle (`SNODRA_EVENTS_DEAD_LETTER_MODE`,
    /// default `collection`).
    pub dead_letter_mode: DeadLetterMode,
    /// How long a dead letter is kept (`SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS`, default 30 d, at
    /// least 1 s): the TTL index on `expireAt` removes it then, which unblocks its key.
    pub dead_letter_retention: Duration,
    pub outbox_enabled: bool,
    pub outbox_poll_interval: Duration,
    pub outbox_batch_size: usize,
    pub outbox_max_attempts: u32,
    /// How long a batch the relay claims stays its own (`SNODRA_OUTBOX_LEASE_MS`, default 2 min):
    /// longer than one send can take ([`OUTBOX_SEND_TIMEOUT`](crate::events::OUTBOX_SEND_TIMEOUT),
    /// 45 s; a startup error otherwise). The relay stops a batch before its lease could run out
    /// under a send, and its next claim renews what it still holds.
    pub outbox_lease: Duration,
    /// Whether `start()` prepares the message store's schema (`SNODRA_STORE_INIT_SCHEMA`, default
    /// true): the MongoDB store's indexes, an SQL
    /// store's tables. `false` when the schema is managed elsewhere (migrations).
    pub store_init_schema: bool,
    /// The retentions (`outbox_retention`, `idempotency_retention`, `sagas_*_retention`,
    /// `deadlines_retention`, `external_calls_retention`) are the message store's to apply as it
    /// can (the MongoDB add-on's TTL indexes and the SQL add-on's purge, both built from this
    /// config); the core only reads `dead_letter_retention` (a letter's expiry). Each is at least
    /// 1 s ([`Config::validate`]).
    ///
    /// How long a sent outbox entry is kept (`SNODRA_OUTBOX_RETENTION_MS`, default 7 d).
    pub outbox_retention: Duration,
    /// How long a processed-event marker is kept (`SNODRA_IDEMPOTENCY_RETENTION_MS`, default
    /// 30 d).
    pub idempotency_retention: Duration,
    /// When set (with `issuer`), forwarded tokens are verified and their callers are identities.
    /// Without it a forwarded token is never read: every caller is anonymous (the token is still
    /// forwarded on), and a handler with a guard is a startup error.
    pub jwks_url: Option<String>,
    pub issuer: Option<String>,
    /// Forward the current handler's bearer token on outgoing requests.
    pub forward_jwt: bool,
    /// Where a forwarded token's roles come from (`SNODRA_SECURITY_ROLES_CLAIM`): a dotted claim
    /// path, or `scope`. `roles` by default; `realm_access.roles` for providers that nest them, `groups` for
    /// providers that put them there.
    pub security_roles_claim: String,
    /// Sagas (`SNODRA_SAGAS_ENABLED`, default true): with `false` a service that
    /// registers sagas starts without their runtime, relay and scheduler (logged at warn).
    pub sagas_enabled: bool,
    /// Attempts of one (event, saga type) before the event is parked in `saga_failures`
    /// (`SNODRA_SAGAS_MAX_ATTEMPTS`, default 5; 200 ms doubling to 5 s between them).
    pub sagas_max_attempts: u32,
    /// How long an ended saga instance is kept (`SNODRA_SAGAS_ENDED_RETENTION_MS`, default 30 d).
    pub sagas_ended_retention: Duration,
    /// How long a dispatched `saga_dispatch` entry is kept (`SNODRA_SAGAS_DISPATCH_RETENTION_MS`,
    /// default 7 d; an entry that failed for good is kept by `sagas_failed_retention`).
    pub sagas_dispatch_retention: Duration,
    /// How long what failed for good is kept (`SNODRA_SAGAS_FAILED_RETENTION_MS`, default 30 d):
    /// `saga_dispatch` entries given up on (by `failedAt`) and parked events in `saga_failures`
    /// (by `lastFailedAt`, which a retry that fails again moves on).
    pub sagas_failed_retention: Duration,
    /// `SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS`, default 500 ms.
    pub sagas_relay_poll_interval: Duration,
    /// How long a saga's dispatch lease holds (`SNODRA_SAGAS_RELAY_LEASE_MS`, default 30 s).
    pub sagas_relay_lease: Duration,
    /// Attempts of a saga command in all before `EXHAUSTED` (`SNODRA_SAGAS_RELAY_MAX_ATTEMPTS`,
    /// default 10).
    pub sagas_relay_max_attempts: u32,
    /// `SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS`, default 1 s (doubling).
    pub sagas_relay_initial_backoff: Duration,
    /// `SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS`, default 5 min.
    pub sagas_relay_max_backoff: Duration,
    /// How long a saga command send may take (`SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS`, default
    /// 1 min): one with no answer by then is cancelled and retried as a transient failure.
    /// Through the hub never less than the hub's deadline for the command plus 10 s.
    pub sagas_relay_send_timeout: Duration,
    /// `SNODRA_DEADLINES_POLL_INTERVAL_MS`, default 1 s.
    pub deadlines_poll_interval: Duration,
    /// How long a claimed deadline stays reserved (`SNODRA_DEADLINES_LEASE_MS`, default 30 s).
    pub deadlines_lease: Duration,
    /// How long a fired or cancelled deadline is kept (`SNODRA_DEADLINES_RETENTION_MS`, default
    /// 7 d).
    pub deadlines_retention: Duration,
    /// How long an idempotent call may take before its outcome counts as unknown
    /// (`SNODRA_EXTERNAL_CALLS_LEASE_MS`, default 5 min).
    pub external_calls_lease: Duration,
    /// How long an `external_calls` record is kept (`SNODRA_EXTERNAL_CALLS_RETENTION_MS`,
    /// default 30 d).
    pub external_calls_retention: Duration,
}

impl Config {
    pub fn new(service_name: &str, hub_address: &str) -> Config {
        Config {
            service_name: service_name.to_string(),
            instance_id: uuid::Uuid::new_v4().to_string(),
            hub_address: hub_address.to_string(),
            hub_enabled: true,
            hub_always_route_through_hub: false,
            hub_status_interval: Duration::from_secs(5),
            request_timeout: None,
            reconnect_backoff_min: Duration::from_millis(500),
            reconnect_backoff_max: Duration::from_secs(5),
            max_concurrent_handlers: 256,
            hub_load_factor: 100,
            hub_tags: HashMap::new(),
            hub_priorities: HashMap::new(),
            retry: None,
            hub_stream_credit_timeout: DEFAULT_STREAM_CREDIT_TIMEOUT,
            hub_max_subscriptions: crate::hub::DEFAULT_MAX_SUBSCRIPTIONS,
            hub_token: None,
            hub_token_file: None,
            hub_tls: None,
            hub_oauth2: None,
            events_source: crate::events::EVENTS_SOURCE.to_string(),
            events_subscription_prefix: None,
            consumer_enabled: true,
            consumer_max_attempts: 5,
            dead_letter_mode: DeadLetterMode::Collection,
            dead_letter_retention: Duration::from_secs(30 * 86_400),
            outbox_enabled: true,
            outbox_poll_interval: Duration::from_millis(200),
            outbox_batch_size: 100,
            outbox_max_attempts: 10,
            outbox_lease: Duration::from_secs(120),
            store_init_schema: true,
            outbox_retention: Duration::from_secs(7 * 86_400),
            idempotency_retention: Duration::from_secs(30 * 86_400),
            jwks_url: None,
            issuer: None,
            forward_jwt: true,
            security_roles_claim: "roles".to_string(),
            sagas_enabled: true,
            sagas_max_attempts: 5,
            sagas_ended_retention: Duration::from_secs(30 * 86_400),
            sagas_dispatch_retention: Duration::from_secs(7 * 86_400),
            sagas_failed_retention: Duration::from_secs(30 * 86_400),
            sagas_relay_poll_interval: Duration::from_millis(500),
            sagas_relay_lease: Duration::from_secs(30),
            sagas_relay_max_attempts: 10,
            sagas_relay_initial_backoff: Duration::from_secs(1),
            sagas_relay_max_backoff: Duration::from_secs(300),
            sagas_relay_send_timeout: Duration::from_secs(60),
            deadlines_poll_interval: Duration::from_secs(1),
            deadlines_lease: Duration::from_secs(30),
            deadlines_retention: Duration::from_secs(7 * 86_400),
            external_calls_lease: Duration::from_secs(300),
            external_calls_retention: Duration::from_secs(30 * 86_400),
        }
    }

    /// The prefix of every event processor's subscription name:
    /// [`events_subscription_prefix`](Self::events_subscription_prefix), else the service name.
    pub fn subscription_prefix(&self) -> &str {
        self.events_subscription_prefix
            .as_deref()
            .unwrap_or(&self.service_name)
    }

    /// The dispatch relay's settings: the `sagas_relay_*` fields, with fixed
    /// values: multiplier 2, parallelism 4 and batch size 100.
    pub fn relay_settings(&self) -> crate::saga::RelaySettings {
        crate::saga::RelaySettings {
            poll_interval: self.sagas_relay_poll_interval,
            lease: self.sagas_relay_lease,
            max_attempts: self.sagas_relay_max_attempts,
            initial_backoff: self.sagas_relay_initial_backoff,
            max_backoff: self.sagas_relay_max_backoff,
            send_timeout: self.sagas_relay_send_timeout,
            ..crate::saga::RelaySettings::default()
        }
    }

    /// The deadline scheduler's settings: the `deadlines_*` fields (batch size 100).
    pub fn deadline_settings(&self) -> crate::saga::DeadlineSettings {
        crate::saga::DeadlineSettings {
            poll_interval: self.deadlines_poll_interval,
            lease: self.deadlines_lease,
            ..crate::saga::DeadlineSettings::default()
        }
    }

    /// The saga runtime's retry: `sagas_max_attempts`, 200 ms doubling to 5 s.
    pub fn saga_retry(&self) -> crate::saga::SagaRetry {
        crate::saga::SagaRetry::new(RetryPolicy {
            max_attempts: self.sagas_max_attempts,
            ..crate::saga::SagaRetry::default_policy()
        })
    }

    /// The idempotent handlers' settings.
    pub fn external_call_settings(&self) -> crate::external::ExternalCallSettings {
        crate::external::ExternalCallSettings {
            lease: self.external_calls_lease,
        }
    }

    /// Reads every core variable of the shared table
    /// (<https://snodra.damoreira.com/docs/library-authors/configuration/>), the same names,
    /// values and defaults as every Snodra library: `SNODRA_SERVICE_NAME` is required,
    /// `SNODRA_SERVER_ADDRESS` defaults to `static://snodra-server:7000`, and every other one is
    /// optional. A blank variable is unset; a boolean is `true`/`false`, `on`/`off`, `yes`/`no`
    /// or `1`/`0` in any case; a duration is `<NAME>_MS` (whole milliseconds) or its unit form
    /// `<NAME>` (`200ms`, `5s`, `2m`, `1h`, `7d`), never both. `SNODRA_SERVER_RETRY_ENABLED=true`
    /// sets [`retry`](Self::retry) to the policy the other `SNODRA_SERVER_RETRY_*` variables
    /// describe (defaults: 3 attempts, 100 ms doubling to 2 s); those are validated whether or
    /// not retry is enabled.
    ///
    /// Refused, one message naming every problem: an old name ([`OLD_NAMES`]) set, alone or
    /// with its new name; a duration set in both forms, even to one value; the dead-letter mode
    /// `topic` (now `event-store`); a value that does not parse; and what
    /// [`validate`](Self::validate) refuses.
    pub fn from_env() -> Result<Config, MessagingError> {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    /// [`Config::from_env`] over an arbitrary variable lookup (hermetic in tests).
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Config, MessagingError> {
        let lookup: &dyn Fn(&str) -> Option<String> = &lookup;
        let invalid = MessagingError::InvalidMessage;
        env::refuse_old_names(lookup, &OLD_NAMES).map_err(invalid)?;
        let optional = |name: &str| env::value(lookup, name);
        let flag = |name: &str| env::read_flag(lookup, name).map_err(invalid);
        let number = |name: &str| env::read_number(lookup, name).map_err(invalid);
        let duration = |name: &str| env::read_duration(lookup, name).map_err(invalid);
        let mut c = Config::new(
            &optional("SNODRA_SERVICE_NAME").ok_or_else(|| {
                MessagingError::InvalidMessage("SNODRA_SERVICE_NAME is required".into())
            })?,
            &optional("SNODRA_SERVER_ADDRESS")
                .unwrap_or_else(|| "static://snodra-server:7000".into()),
        );
        if let Some(id) = optional("SNODRA_INSTANCE_ID") {
            c.instance_id = id;
        }
        if let Some(v) = flag("SNODRA_SERVER_ENABLED")? {
            c.hub_enabled = v;
        }
        if let Some(v) = flag("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB")? {
            c.hub_always_route_through_hub = v;
        }
        if let Some(t) = optional("SNODRA_EVENTS_SOURCE") {
            c.events_source = t;
        }
        c.events_subscription_prefix = optional("SNODRA_EVENTS_SUBSCRIPTION_PREFIX");
        if let Some(v) = optional("SNODRA_SECURITY_ROLES_CLAIM") {
            c.security_roles_claim = v;
        }
        c.jwks_url = optional("SNODRA_JWKS_URL");
        c.issuer = optional("SNODRA_ISSUER");
        // 0 means "not chosen", like leaving it unset (the hub decides).
        c.request_timeout = duration("SNODRA_SERVER_REQUEST_TIMEOUT_MS")?.filter(|d| !d.is_zero());
        if let Some(v) = duration("SNODRA_SERVER_STATUS_INTERVAL_MS")? {
            c.hub_status_interval = v;
        }
        if let Some(v) = duration("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS")? {
            c.reconnect_backoff_min = v;
        }
        if let Some(v) = duration("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS")? {
            c.reconnect_backoff_max = v;
        }
        if let Some(v) = number("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS")? {
            c.max_concurrent_handlers = usize::try_from(v).unwrap_or(usize::MAX);
        }
        if let Some(v) = number("SNODRA_SERVER_LOAD_FACTOR")? {
            c.hub_load_factor = v.min(u32::MAX as u64) as u32;
        }
        if let Some(v) = optional("SNODRA_SERVER_TAGS") {
            c.hub_tags = pairs("SNODRA_SERVER_TAGS", &v, |s| Some(s.to_string()))?;
        }
        if let Some(v) = optional("SNODRA_SERVER_PRIORITIES") {
            c.hub_priorities = pairs("SNODRA_SERVER_PRIORITIES", &v, |s| s.parse::<i32>().ok())?;
        }
        let retry_enabled = flag("SNODRA_SERVER_RETRY_ENABLED")?.unwrap_or(false);
        let mut retry = RetryPolicy::default();
        if let Some(n) = number("SNODRA_SERVER_RETRY_MAX_ATTEMPTS")? {
            retry.max_attempts = Some(n).filter(|&n| n >= 1).ok_or_else(|| {
                MessagingError::InvalidMessage(format!(
                    "SNODRA_SERVER_RETRY_MAX_ATTEMPTS must be at least 1 (1 = no retry), got '{n}'"
                ))
            })?
            .min(u32::MAX as u64) as u32;
        }
        if let Some(v) = duration("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS")? {
            retry.initial_backoff = v;
        }
        if let Some(v) = optional("SNODRA_SERVER_RETRY_MULTIPLIER") {
            retry.multiplier = v
                .parse::<f64>()
                .ok()
                .filter(|m| m.is_finite() && *m >= 1.0)
                .ok_or_else(|| {
                    MessagingError::InvalidMessage(format!(
                        "SNODRA_SERVER_RETRY_MULTIPLIER must be a number >= 1, got '{v}'"
                    ))
                })?;
        }
        if let Some(v) = duration("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS")? {
            retry.max_backoff = v;
        }
        retry.validate()?;
        c.retry = retry_enabled.then_some(retry);
        if let Some(v) = duration("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS")? {
            c.hub_stream_credit_timeout = v;
        }
        if let Some(v) = number("SNODRA_SERVER_MAX_SUBSCRIPTIONS")? {
            c.hub_max_subscriptions = usize::try_from(v).unwrap_or(usize::MAX);
        }
        c.hub_token = optional("SNODRA_SERVER_TOKEN").map(|v| SecretString::new(&v));
        c.hub_token_file = optional("SNODRA_SERVER_TOKEN_FILE").map(PathBuf::from);
        let tls_flag = flag("SNODRA_SERVER_TLS_ENABLED")?;
        let tls_ca = optional("SNODRA_SERVER_TLS_CA_FILE").map(PathBuf::from);
        let tls_name = optional("SNODRA_SERVER_TLS_SERVER_NAME");
        let client_cert = optional("SNODRA_SERVER_TLS_CLIENT_CERT_FILE").map(PathBuf::from);
        let client_key = optional("SNODRA_SERVER_TLS_CLIENT_KEY_FILE").map(PathBuf::from);
        let client_certificate = client_cert.is_some() || client_key.is_some();
        if client_certificate && tls_flag == Some(false) {
            return Err(MessagingError::InvalidMessage(
                "SNODRA_SERVER_TLS_CLIENT_CERT_FILE and SNODRA_SERVER_TLS_CLIENT_KEY_FILE need TLS, but SNODRA_SERVER_TLS_ENABLED=false".into(),
            ));
        }
        // A client certificate implies TLS, as SNODRA_SERVER_TLS_ENABLED=true does.
        if tls_flag.unwrap_or(false) || client_certificate {
            c.hub_tls = Some(HubTls {
                ca_file: tls_ca,
                server_name: tls_name,
                client_cert_file: client_cert,
                client_key_file: client_key,
            });
        } else if tls_ca.is_some() || tls_name.is_some() {
            return Err(MessagingError::InvalidMessage(
                "SNODRA_SERVER_TLS_CA_FILE and SNODRA_SERVER_TLS_SERVER_NAME need SNODRA_SERVER_TLS_ENABLED=true".into(),
            ));
        }
        let oauth2_secret = optional("SNODRA_SERVER_OAUTH2_CLIENT_SECRET");
        let oauth2_secret_file = optional("SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE");
        let oauth2_client_id = optional("SNODRA_SERVER_OAUTH2_CLIENT_ID");
        let oauth2_scope = optional("SNODRA_SERVER_OAUTH2_SCOPE");
        let oauth2_ca = optional("SNODRA_SERVER_OAUTH2_CA_FILE");
        match optional("SNODRA_SERVER_OAUTH2_TOKEN_URI") {
            Some(uri) => {
                c.hub_oauth2 = Some(HubOAuth2 {
                    token_uri: uri,
                    client_id: oauth2_client_id.unwrap_or_else(|| c.service_name.clone()),
                    client_secret: oauth2_secret.map(|v| SecretString::new(&v)),
                    client_secret_file: oauth2_secret_file.map(PathBuf::from),
                    scope: oauth2_scope,
                    ca_file: oauth2_ca.map(PathBuf::from),
                });
            }
            None if oauth2_secret.is_some()
                || oauth2_secret_file.is_some()
                || oauth2_client_id.is_some()
                || oauth2_scope.is_some()
                || oauth2_ca.is_some() =>
            {
                return Err(MessagingError::InvalidMessage(
                    "the SNODRA_SERVER_OAUTH2_* variables need SNODRA_SERVER_OAUTH2_TOKEN_URI"
                        .into(),
                ));
            }
            None => {}
        }
        if let Some(v) = flag("SNODRA_EVENTS_CONSUMER_ENABLED")? {
            c.consumer_enabled = v;
        }
        if let Some(v) = number("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS")? {
            c.consumer_max_attempts = small("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", v)?;
        }
        if let Some(v) = optional("SNODRA_EVENTS_DEAD_LETTER_MODE") {
            c.dead_letter_mode = DeadLetterMode::parse("SNODRA_EVENTS_DEAD_LETTER_MODE", &v)?;
        }
        if let Some(v) = duration("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS")? {
            c.dead_letter_retention = v;
        }
        if let Some(v) = flag("SNODRA_OUTBOX_ENABLED")? {
            c.outbox_enabled = v;
        }
        if let Some(v) = duration("SNODRA_OUTBOX_POLL_INTERVAL_MS")? {
            c.outbox_poll_interval = v;
        }
        if let Some(v) = number("SNODRA_OUTBOX_BATCH_SIZE")? {
            c.outbox_batch_size = usize::try_from(v).unwrap_or(usize::MAX);
        }
        if let Some(v) = number("SNODRA_OUTBOX_MAX_ATTEMPTS")? {
            c.outbox_max_attempts = small("SNODRA_OUTBOX_MAX_ATTEMPTS", v)?;
        }
        if let Some(v) = flag("SNODRA_STORE_INIT_SCHEMA")? {
            c.store_init_schema = v;
        }
        if let Some(v) = flag("SNODRA_SECURITY_FORWARD_JWT")? {
            c.forward_jwt = v;
        }
        if let Some(v) = flag("SNODRA_SAGAS_ENABLED")? {
            c.sagas_enabled = v;
        }
        if let Some(v) = number("SNODRA_SAGAS_MAX_ATTEMPTS")? {
            c.sagas_max_attempts = small("SNODRA_SAGAS_MAX_ATTEMPTS", v)?;
        }
        if let Some(v) = number("SNODRA_SAGAS_RELAY_MAX_ATTEMPTS")? {
            c.sagas_relay_max_attempts = small("SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", v)?;
        }
        for (name, field) in [
            ("SNODRA_OUTBOX_LEASE_MS", &mut c.outbox_lease),
            ("SNODRA_OUTBOX_RETENTION_MS", &mut c.outbox_retention),
            (
                "SNODRA_IDEMPOTENCY_RETENTION_MS",
                &mut c.idempotency_retention,
            ),
            (
                "SNODRA_SAGAS_ENDED_RETENTION_MS",
                &mut c.sagas_ended_retention,
            ),
            (
                "SNODRA_SAGAS_DISPATCH_RETENTION_MS",
                &mut c.sagas_dispatch_retention,
            ),
            (
                "SNODRA_SAGAS_FAILED_RETENTION_MS",
                &mut c.sagas_failed_retention,
            ),
            (
                "SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS",
                &mut c.sagas_relay_poll_interval,
            ),
            ("SNODRA_SAGAS_RELAY_LEASE_MS", &mut c.sagas_relay_lease),
            (
                "SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS",
                &mut c.sagas_relay_initial_backoff,
            ),
            (
                "SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS",
                &mut c.sagas_relay_max_backoff,
            ),
            (
                "SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS",
                &mut c.sagas_relay_send_timeout,
            ),
            (
                "SNODRA_DEADLINES_POLL_INTERVAL_MS",
                &mut c.deadlines_poll_interval,
            ),
            ("SNODRA_DEADLINES_LEASE_MS", &mut c.deadlines_lease),
            ("SNODRA_DEADLINES_RETENTION_MS", &mut c.deadlines_retention),
            (
                "SNODRA_EXTERNAL_CALLS_LEASE_MS",
                &mut c.external_calls_lease,
            ),
            (
                "SNODRA_EXTERNAL_CALLS_RETENTION_MS",
                &mut c.external_calls_retention,
            ),
        ] {
            if let Some(v) = duration(name)? {
                *field = v;
            }
        }
        c.validate()?;
        Ok(c)
    }

    /// Rejects what cannot work: an empty service name, a blank `events_subscription_prefix`, an
    /// outbox or idempotency retention under 1 s, an outbox lease not longer than a send (45 s),
    /// a `hub_address` that names no hub (or a malformed `dns:///` target), a zero
    /// `reconnect_backoff_max`, a zero `reconnect_backoff_min` or one above the max, a zero
    /// `hub_status_interval`, `jwks_url` without `issuer`,
    /// `max_concurrent_handlers` 0, an invalid `retry` policy, a zero
    /// `hub_stream_credit_timeout`, a zero `hub_max_subscriptions`, a `hub_token_file` that cannot
    /// be read, a `hub_tls` CA file that cannot be read or holds no certificate, an empty
    /// `hub_tls` server name, `hub_oauth2` together with a static hub token, without a token URI
    /// that is `http(s)://`, without a secret or with an unreadable secret file or CA file, a
    /// `hub_tls` client certificate without its key (or the reverse), together with a static hub
    /// token or `hub_oauth2`, or one the hub would refuse (unreadable files, a key that is not the
    /// certificate's, a leaf that does not carry exactly one `snodra://service/<service_name>`
    /// URI SAN, an expired one), or `hub_enabled` false together with
    /// `hub_always_route_through_hub` (a service without a hub cannot route through one).
    /// Called by `from_env` and by `SnodraMessaging::builder`; error
    /// messages never carry the token.
    pub fn validate(&self) -> Result<(), MessagingError> {
        if self.service_name.trim().is_empty() {
            return Err(MessagingError::InvalidMessage(
                "service_name must not be empty".into(),
            ));
        }
        if self.instance_id.trim().is_empty() {
            return Err(MessagingError::InvalidMessage(
                "instance_id (SNODRA_INSTANCE_ID) must not be empty".into(),
            ));
        }
        HubTargets::parse(&self.hub_address)?;
        if self.reconnect_backoff_max.is_zero() {
            return Err(MessagingError::InvalidMessage(
                "reconnect_backoff_max (SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS) must be at least 1ms"
                    .into(),
            ));
        }
        if self.reconnect_backoff_min.is_zero() {
            return Err(MessagingError::InvalidMessage(
                "reconnect_backoff_min (SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS) must be at least 1ms (0 doubles to 0 forever)"
                    .into(),
            ));
        }
        if self.reconnect_backoff_min > self.reconnect_backoff_max {
            return Err(MessagingError::InvalidMessage(format!(
                "reconnect_backoff_min (SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS, {}) must not exceed reconnect_backoff_max (SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS, {})",
                duration_text(self.reconnect_backoff_min),
                duration_text(self.reconnect_backoff_max)
            )));
        }
        if self.outbox_lease <= crate::events::OUTBOX_SEND_TIMEOUT {
            return Err(MessagingError::InvalidMessage(format!(
                "outbox_lease (SNODRA_OUTBOX_LEASE_MS, {}) must be longer than a send ({})",
                duration_text(self.outbox_lease),
                duration_text(crate::events::OUTBOX_SEND_TIMEOUT)
            )));
        }
        if self.hub_status_interval.is_zero() {
            return Err(MessagingError::InvalidMessage(
                "hub_status_interval (SNODRA_SERVER_STATUS_INTERVAL_MS) must be at least 1ms"
                    .into(),
            ));
        }
        if self.jwks_url.is_some() && self.issuer.is_none() {
            return Err(MessagingError::InvalidMessage(
                "issuer is required when jwks_url is set".into(),
            ));
        }
        if self.max_concurrent_handlers == 0 {
            return Err(MessagingError::InvalidMessage(
                "max_concurrent_handlers (SNODRA_SERVER_MAX_CONCURRENT_HANDLERS) must be at least 1"
                    .into(),
            ));
        }
        if let Some(retry) = &self.retry {
            retry.validate()?;
        }
        if self.hub_stream_credit_timeout.is_zero() {
            return Err(MessagingError::InvalidMessage(
                "hub_stream_credit_timeout (SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS) must be at least 1ms"
                    .into(),
            ));
        }
        if self.hub_max_subscriptions == 0 {
            return Err(MessagingError::InvalidMessage(
                "hub_max_subscriptions (SNODRA_SERVER_MAX_SUBSCRIPTIONS) must be at least 1".into(),
            ));
        }
        if let Some(path) = &self.hub_token_file {
            let token = crate::security::read_token_file(path).map_err(|e| {
                MessagingError::InvalidMessage(format!(
                    "hub_token_file (SNODRA_SERVER_TOKEN_FILE) '{}' cannot be read: {e}",
                    path.display()
                ))
            })?;
            if token.is_none() {
                return Err(MessagingError::InvalidMessage(format!(
                    "hub_token_file (SNODRA_SERVER_TOKEN_FILE) '{}' is empty",
                    path.display()
                )));
            }
        }
        self.validate_sagas()?;
        if self.dead_letter_retention < Duration::from_secs(1) {
            return Err(MessagingError::InvalidMessage(
                "dead_letter_retention (SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS) must be at least 1s"
                    .into(),
            ));
        }
        for (field, env, value) in [
            (
                "outbox_retention",
                "SNODRA_OUTBOX_RETENTION_MS",
                self.outbox_retention,
            ),
            (
                "idempotency_retention",
                "SNODRA_IDEMPOTENCY_RETENTION_MS",
                self.idempotency_retention,
            ),
        ] {
            if value < Duration::from_secs(1) {
                return Err(MessagingError::InvalidMessage(format!(
                    "{field} ({env}) must be at least 1s (a TTL index counts in seconds)"
                )));
            }
        }
        if self
            .events_subscription_prefix
            .as_deref()
            .is_some_and(|p| p.trim().is_empty())
        {
            return Err(MessagingError::InvalidMessage(
                "events_subscription_prefix (SNODRA_EVENTS_SUBSCRIPTION_PREFIX) must not be blank"
                    .into(),
            ));
        }
        if let Some(oauth2) = &self.hub_oauth2 {
            self.validate_oauth2(oauth2)?;
        }
        if let Some(tls) = &self.hub_tls {
            if tls
                .server_name
                .as_deref()
                .is_some_and(|n| n.trim().is_empty())
            {
                return Err(MessagingError::InvalidMessage(
                    "hub_tls.server_name (SNODRA_SERVER_TLS_SERVER_NAME) must not be empty".into(),
                ));
            }
            if let Some(ca) = &tls.ca_file {
                crate::hub::read_ca_file(ca).map_err(|e| {
                    MessagingError::InvalidMessage(format!(
                        "hub_tls.ca_file (SNODRA_SERVER_TLS_CA_FILE) '{}': {e}",
                        ca.display()
                    ))
                })?;
            }
            if tls.has_client_certificate() {
                self.validate_client_certificate(tls)?;
            }
        }
        Ok(())
    }

    /// The saga, deadline and external-call settings: attempts at least 1,
    /// intervals, leases and backoffs at least 1 ms, the relay's initial backoff not above its
    /// maximum, retentions at least 1 s (a TTL index counts in seconds). Checked whether or not
    /// sagas are registered, so a typo is found before the first saga is.
    fn validate_sagas(&self) -> Result<(), MessagingError> {
        let invalid = |m: String| Err(MessagingError::InvalidMessage(m));
        for (field, env, value) in [
            (
                "sagas_max_attempts",
                "SNODRA_SAGAS_MAX_ATTEMPTS",
                self.sagas_max_attempts,
            ),
            (
                "sagas_relay_max_attempts",
                "SNODRA_SAGAS_RELAY_MAX_ATTEMPTS",
                self.sagas_relay_max_attempts,
            ),
        ] {
            if value == 0 {
                return invalid(format!("{field} ({env}) must be at least 1"));
            }
        }
        for (field, env, value) in [
            (
                "sagas_relay_poll_interval",
                "SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS",
                self.sagas_relay_poll_interval,
            ),
            (
                "sagas_relay_lease",
                "SNODRA_SAGAS_RELAY_LEASE_MS",
                self.sagas_relay_lease,
            ),
            (
                "sagas_relay_initial_backoff",
                "SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS",
                self.sagas_relay_initial_backoff,
            ),
            (
                "sagas_relay_max_backoff",
                "SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS",
                self.sagas_relay_max_backoff,
            ),
            (
                "sagas_relay_send_timeout",
                "SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS",
                self.sagas_relay_send_timeout,
            ),
            (
                "deadlines_poll_interval",
                "SNODRA_DEADLINES_POLL_INTERVAL_MS",
                self.deadlines_poll_interval,
            ),
            (
                "deadlines_lease",
                "SNODRA_DEADLINES_LEASE_MS",
                self.deadlines_lease,
            ),
            (
                "external_calls_lease",
                "SNODRA_EXTERNAL_CALLS_LEASE_MS",
                self.external_calls_lease,
            ),
        ] {
            if value.is_zero() {
                return invalid(format!("{field} ({env}) must be at least 1ms"));
            }
        }
        for (field, env, value) in [
            (
                "sagas_ended_retention",
                "SNODRA_SAGAS_ENDED_RETENTION_MS",
                self.sagas_ended_retention,
            ),
            (
                "sagas_dispatch_retention",
                "SNODRA_SAGAS_DISPATCH_RETENTION_MS",
                self.sagas_dispatch_retention,
            ),
            (
                "sagas_failed_retention",
                "SNODRA_SAGAS_FAILED_RETENTION_MS",
                self.sagas_failed_retention,
            ),
            (
                "deadlines_retention",
                "SNODRA_DEADLINES_RETENTION_MS",
                self.deadlines_retention,
            ),
            (
                "external_calls_retention",
                "SNODRA_EXTERNAL_CALLS_RETENTION_MS",
                self.external_calls_retention,
            ),
        ] {
            if value < Duration::from_secs(1) {
                return invalid(format!(
                    "{field} ({env}) must be at least 1s (a TTL index counts in seconds)"
                ));
            }
        }
        if self.sagas_relay_lease <= crate::saga::HEARTBEAT_FLOOR {
            return invalid(format!(
                "sagas_relay_lease (SNODRA_SAGAS_RELAY_LEASE_MS) must be longer than the heartbeat floor ({}), was {}: the heartbeat renews it every max(lease / 3, {}), so a shorter lease would lapse before its first renewal",
                duration_text(crate::saga::HEARTBEAT_FLOOR),
                duration_text(self.sagas_relay_lease),
                duration_text(crate::saga::HEARTBEAT_FLOOR)
            ));
        }
        for (retention_name, retention, lease_name, lease) in [
            (
                "SNODRA_EXTERNAL_CALLS_RETENTION_MS",
                self.external_calls_retention,
                "SNODRA_EXTERNAL_CALLS_LEASE_MS",
                self.external_calls_lease,
            ),
            (
                "SNODRA_SAGAS_DISPATCH_RETENTION_MS",
                self.sagas_dispatch_retention,
                "SNODRA_SAGAS_RELAY_LEASE_MS",
                self.sagas_relay_lease,
            ),
        ] {
            if retention <= lease {
                return invalid(format!(
                    "{retention_name} must be longer than {lease_name}: {} is not longer than {}",
                    duration_text(retention),
                    duration_text(lease)
                ));
            }
        }
        if self.sagas_relay_initial_backoff > self.sagas_relay_max_backoff {
            return invalid(format!(
                "sagas_relay_initial_backoff (SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS, {}) must not exceed sagas_relay_max_backoff (SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS, {})",
                duration_text(self.sagas_relay_initial_backoff),
                duration_text(self.sagas_relay_max_backoff)
            ));
        }
        self.check_routing()?;
        self.relay_settings().validate()?;
        self.deadline_settings().validate()?;
        self.external_call_settings().validate()
    }

    /// A service without a hub cannot send every request through a hub.
    pub(crate) fn check_routing(&self) -> Result<(), MessagingError> {
        if !self.hub_enabled && self.hub_always_route_through_hub {
            return Err(MessagingError::InvalidMessage(
                "a service without a hub (Config::hub_enabled false, SNODRA_SERVER_ENABLED=false) cannot route every request through a hub (Config::hub_always_route_through_hub, the builder's always_route_through_hub(true), SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB=true): turn one off".into(),
            ));
        }
        Ok(())
    }

    /// The client certificate (mTLS): both files, no other credential, and a pair the
    /// hub would accept (it parses, the key is the certificate's, the leaf names this service, it
    /// has not expired).
    fn validate_client_certificate(&self, tls: &HubTls) -> Result<(), MessagingError> {
        let invalid = |m: String| Err(MessagingError::InvalidMessage(m));
        let (Some(cert), Some(key)) = (&tls.client_cert_file, &tls.client_key_file) else {
            return invalid(if tls.client_cert_file.is_none() {
                "hub_tls.client_key_file (SNODRA_SERVER_TLS_CLIENT_KEY_FILE) is set without hub_tls.client_cert_file (SNODRA_SERVER_TLS_CLIENT_CERT_FILE): set both or neither".into()
            } else {
                "hub_tls.client_cert_file (SNODRA_SERVER_TLS_CLIENT_CERT_FILE) is set without hub_tls.client_key_file (SNODRA_SERVER_TLS_CLIENT_KEY_FILE): set both or neither".into()
            });
        };
        if self.hub_token.as_ref().is_some_and(|t| !t.is_blank()) || self.hub_token_file.is_some() {
            return invalid("a client certificate (hub_tls.client_cert_file, SNODRA_SERVER_TLS_CLIENT_CERT_FILE) and a static hub token (hub_token / hub_token_file, SNODRA_SERVER_TOKEN / SNODRA_SERVER_TOKEN_FILE) are both set: use one credential".into());
        }
        if self.hub_oauth2.is_some() {
            return invalid("a client certificate (hub_tls.client_cert_file, SNODRA_SERVER_TLS_CLIENT_CERT_FILE) and hub_oauth2 (SNODRA_SERVER_OAUTH2_TOKEN_URI) are both set: use one credential".into());
        }
        let invalid = |e: crate::hub::LoadError| MessagingError::InvalidMessage(e.to_string());
        let identity =
            crate::hub::load_client_certificate(cert, key, &self.service_name).map_err(invalid)?;
        crate::hub::check_valid_at(&identity, std::time::SystemTime::now()).map_err(invalid)
    }

    fn validate_oauth2(&self, oauth2: &HubOAuth2) -> Result<(), MessagingError> {
        let invalid = |m: String| Err(MessagingError::InvalidMessage(m));
        if self.hub_token.as_ref().is_some_and(|t| !t.is_blank()) || self.hub_token_file.is_some() {
            return invalid("hub_oauth2 (SNODRA_SERVER_OAUTH2_TOKEN_URI) and a static hub token (hub_token / hub_token_file, SNODRA_SERVER_TOKEN / SNODRA_SERVER_TOKEN_FILE) are both set: use one".into());
        }
        let scheme_ok = reqwest::Url::parse(oauth2.token_uri.trim())
            .is_ok_and(|u| matches!(u.scheme(), "http" | "https") && u.host_str().is_some());
        if !scheme_ok {
            return invalid(format!(
                "hub_oauth2.token_uri (SNODRA_SERVER_OAUTH2_TOKEN_URI) must be an http:// or https:// URL, got '{}'",
                oauth2.token_uri
            ));
        }
        if oauth2.client_id.trim().is_empty() {
            return invalid(
                "hub_oauth2.client_id (SNODRA_SERVER_OAUTH2_CLIENT_ID) must not be empty".into(),
            );
        }
        let inline = oauth2.client_secret.as_ref().is_some_and(|s| !s.is_blank());
        match &oauth2.client_secret_file {
            Some(path) => {
                let secret = crate::security::read_token_file(path).map_err(|e| {
                    MessagingError::InvalidMessage(format!(
                        "hub_oauth2.client_secret_file (SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE) '{}' cannot be read: {e}",
                        path.display()
                    ))
                })?;
                if secret.is_none() {
                    return invalid(format!(
                        "hub_oauth2.client_secret_file (SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE) '{}' is empty",
                        path.display()
                    ));
                }
            }
            None if !inline => {
                return invalid("hub_oauth2 needs a client secret: set hub_oauth2.client_secret (SNODRA_SERVER_OAUTH2_CLIENT_SECRET) or hub_oauth2.client_secret_file (SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE)".into());
            }
            None => {}
        }
        if let Some(ca) = &oauth2.ca_file {
            crate::hub::read_ca_file(ca).map_err(|e| {
                MessagingError::InvalidMessage(format!(
                    "hub_oauth2.ca_file (SNODRA_SERVER_OAUTH2_CA_FILE) '{}': {e}",
                    ca.display()
                ))
            })?;
        }
        Ok(())
    }
}

/// A count read as `n` that fits a `u32` (attempts).
fn small(name: &str, n: u64) -> Result<u32, MessagingError> {
    u32::try_from(n)
        .map_err(|_| MessagingError::InvalidMessage(format!("{name} is too large, got '{n}'")))
}

/// `k=v,k=v` (blanks around entries and a trailing comma ignored); `value` parses each value.
fn pairs<T>(
    name: &str,
    v: &str,
    value: impl Fn(&str) -> Option<T>,
) -> Result<HashMap<String, T>, MessagingError> {
    let bad = |entry: &str| {
        MessagingError::InvalidMessage(format!("{name}: entry '{entry}' is not key=value"))
    };
    let mut out = HashMap::new();
    for entry in v.split(',').map(str::trim).filter(|e| !e.is_empty()) {
        let (k, val) = entry.split_once('=').ok_or_else(|| bad(entry))?;
        let (k, val) = (k.trim(), val.trim());
        if k.is_empty() {
            return Err(bad(entry));
        }
        out.insert(k.to_string(), value(val).ok_or_else(|| bad(entry))?);
    }
    Ok(out)
}

/// The old and removed names every Snodra library refuses at startup, each with its
/// replacement (the shared table's *Old names*). None is read, not even as a fallback, whatever
/// the new name holds: one still set fails [`Config::from_env`] naming it and its replacement.
/// The Kafka and SQL ones belong to the add-ons; the core refuses them too, so a service on any
/// add-on finds out.
pub const OLD_NAMES: [(&str, &str); 16] = [
    (
        "SNODRA_RECONNECT_BACKOFF_MIN_MS",
        "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS",
    ),
    (
        "SNODRA_RECONNECT_BACKOFF_MAX_MS",
        "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS",
    ),
    (
        "SNODRA_MAX_CONCURRENT_HANDLERS",
        "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS",
    ),
    ("SNODRA_SERVER_TLS", "SNODRA_SERVER_TLS_ENABLED"),
    ("SNODRA_SERVER_TLS_CA", "SNODRA_SERVER_TLS_CA_FILE"),
    (
        "SNODRA_SERVER_TLS_CLIENT_CERT",
        "SNODRA_SERVER_TLS_CLIENT_CERT_FILE",
    ),
    (
        "SNODRA_SERVER_TLS_CLIENT_KEY",
        "SNODRA_SERVER_TLS_CLIENT_KEY_FILE",
    ),
    ("SNODRA_SERVER_OAUTH2_CA", "SNODRA_SERVER_OAUTH2_CA_FILE"),
    ("SNODRA_CONSUMER_ENABLED", "SNODRA_EVENTS_CONSUMER_ENABLED"),
    (
        "SNODRA_CONSUMER_MAX_ATTEMPTS",
        "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS",
    ),
    ("SNODRA_FORWARD_JWT", "SNODRA_SECURITY_FORWARD_JWT"),
    ("SNODRA_KAFKA_BOOTSTRAP", "SNODRA_KAFKA_BOOTSTRAP_SERVERS"),
    ("SNODRA_STORE_SQL_DRIVER", "SNODRA_STORE_SQL_DIALECT"),
    ("SNODRA_KAFKA_TOPIC", "SNODRA_EVENTS_SOURCE"),
    (
        "SNODRA_KAFKA_DEAD_LETTER_MODE",
        "SNODRA_EVENTS_DEAD_LETTER_MODE",
    ),
    (
        "SNODRA_KAFKA_DEAD_LETTER_RETENTION_MS",
        "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS",
    ),
];

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn from(vars: &[(&str, &str)]) -> Config {
        try_from(vars).unwrap()
    }

    fn try_from(vars: &[(&str, &str)]) -> Result<Config, MessagingError> {
        let vars: Vec<(String, String)> = [("SNODRA_SERVICE_NAME", "svc")]
            .iter()
            .chain(vars)
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Config::from_lookup(|n| {
            vars.iter()
                .rev()
                .find(|(k, _)| k == n)
                .map(|(_, v)| v.clone())
        })
    }

    fn code_config() -> Config {
        Config::new("svc", "static://hub:7000")
    }

    #[test]
    fn the_instance_id_is_a_fresh_uuid_unless_set() {
        let (a, b) = (code_config(), code_config());
        uuid::Uuid::parse_str(&a.instance_id).expect("a UUID");
        assert_ne!(a.instance_id, b.instance_id, "one per Config");
        uuid::Uuid::parse_str(&from(&[]).instance_id).expect("a UUID from the environment too");
        assert_eq!(
            from(&[("SNODRA_INSTANCE_ID", "pod-7")]).instance_id,
            "pod-7"
        );
        let mut c = code_config();
        c.instance_id = " ".into();
        assert!(c.validate().is_err(), "an empty id");
    }

    #[test]
    fn zero_request_timeout_means_unset() {
        assert_eq!(from(&[]).request_timeout, None);
        assert_eq!(
            from(&[("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "0")]).request_timeout,
            None
        );
        assert_eq!(
            from(&[("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "2500")]).request_timeout,
            Some(Duration::from_millis(2500))
        );
    }

    #[test]
    fn stream_credit_timeout_defaults_to_the_hubs_max_stream_duration() {
        assert_eq!(
            code_config().hub_stream_credit_timeout,
            Duration::from_secs(600)
        );
        assert_eq!(
            from(&[]).hub_stream_credit_timeout,
            Duration::from_secs(600)
        );
        assert_eq!(
            from(&[("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "2500")]).hub_stream_credit_timeout,
            Duration::from_millis(2500)
        );
        let e = try_from(&[("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "0")]).unwrap_err();
        assert!(
            e.to_string()
                .contains("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS"),
            "{e}"
        );
        let mut c = code_config();
        c.hub_stream_credit_timeout = Duration::ZERO;
        assert!(c.validate().is_err(), "zero rejected in code too");
    }

    #[test]
    fn max_subscriptions_defaults_to_the_hubs_limit_and_reads_the_environment() {
        assert_eq!(code_config().hub_max_subscriptions, 1024);
        assert_eq!(from(&[]).hub_max_subscriptions, 1024);
        assert_eq!(
            from(&[("SNODRA_SERVER_MAX_SUBSCRIPTIONS", "5")]).hub_max_subscriptions,
            5
        );
        for value in ["0", "-1", "many"] {
            let e = try_from(&[("SNODRA_SERVER_MAX_SUBSCRIPTIONS", value)]).unwrap_err();
            assert!(
                e.to_string().contains("SNODRA_SERVER_MAX_SUBSCRIPTIONS"),
                "{value}: {e}"
            );
        }
        let mut c = code_config();
        c.hub_max_subscriptions = 0;
        assert!(c.validate().is_err(), "zero rejected in code too");
    }

    #[test]
    fn flow_control_routing_and_retry_defaults() {
        let c = Config::new("svc", "static://hub:7000");
        assert_eq!(c.hub_load_factor, 100);
        assert!(c.hub_tags.is_empty());
        assert!(c.hub_priorities.is_empty());
        assert_eq!(c.retry, None, "no retry unless configured");
        assert_eq!(from(&[]).retry, None);
        assert_eq!(
            from(&[("SNODRA_SERVER_RETRY_ENABLED", "false")]).retry,
            None
        );
        assert_eq!(
            from(&[("SNODRA_SERVER_RETRY_ENABLED", "true")]).retry,
            Some(RetryPolicy::default()),
            "enabled alone: 3 attempts, 100 ms doubling to 2 s"
        );
    }

    #[test]
    fn flow_control_routing_and_retry_from_env() {
        let c = from(&[
            ("SNODRA_SERVER_LOAD_FACTOR", "250"),
            ("SNODRA_SERVER_TAGS", " zone=eu-1 , tier = gold,"),
            (
                "SNODRA_SERVER_PRIORITIES",
                "orders.Cancel=10,reports.Build=-5",
            ),
            ("SNODRA_SERVER_RETRY_ENABLED", "true"),
            ("SNODRA_SERVER_RETRY_MAX_ATTEMPTS", "5"),
            ("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS", "50"),
            ("SNODRA_SERVER_RETRY_MULTIPLIER", "1.5"),
            ("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS", "800"),
        ]);
        assert_eq!(c.hub_load_factor, 250);
        assert_eq!(
            c.hub_tags,
            HashMap::from([
                ("zone".to_string(), "eu-1".to_string()),
                ("tier".to_string(), "gold".to_string())
            ])
        );
        assert_eq!(
            c.hub_priorities,
            HashMap::from([
                ("orders.Cancel".to_string(), 10),
                ("reports.Build".to_string(), -5)
            ])
        );
        assert_eq!(
            c.retry,
            Some(RetryPolicy {
                max_attempts: 5,
                initial_backoff: Duration::from_millis(50),
                multiplier: 1.5,
                max_backoff: Duration::from_millis(800),
            })
        );
    }

    #[test]
    fn zero_retry_attempts_or_a_bad_multiplier_are_rejected_enabled_or_not() {
        for enabled in [None, Some("false"), Some("true")] {
            for (name, value) in [
                ("SNODRA_SERVER_RETRY_MAX_ATTEMPTS", "0"),
                ("SNODRA_SERVER_RETRY_MULTIPLIER", "0.5"),
                ("SNODRA_SERVER_RETRY_MULTIPLIER", "NaN"),
                ("SNODRA_SERVER_RETRY_MULTIPLIER", "inf"),
                ("SNODRA_SERVER_RETRY_MULTIPLIER", "-2"),
            ] {
                let mut vars = vec![(name, value)];
                vars.extend(enabled.map(|e| ("SNODRA_SERVER_RETRY_ENABLED", e)));
                let result = try_from(&vars);
                assert!(
                    matches!(result, Err(MessagingError::InvalidMessage(ref m)) if m.contains(name)),
                    "{name}={value} with SNODRA_SERVER_RETRY_ENABLED={enabled:?}: {result:?}"
                );
            }
        }
        // One attempt is valid: a configured policy that never retries.
        let one = from(&[
            ("SNODRA_SERVER_RETRY_ENABLED", "true"),
            ("SNODRA_SERVER_RETRY_MAX_ATTEMPTS", "1"),
        ]);
        assert_eq!(one.retry.map(|p| p.max_attempts), Some(1));
    }

    #[test]
    fn validate_rejects_an_invalid_retry_policy_set_in_code() {
        for policy in [
            RetryPolicy {
                max_attempts: 0,
                ..RetryPolicy::default()
            },
            RetryPolicy {
                multiplier: 0.9,
                ..RetryPolicy::default()
            },
            RetryPolicy {
                multiplier: f64::NAN,
                ..RetryPolicy::default()
            },
        ] {
            let c = Config {
                retry: Some(policy.clone()),
                ..code_config()
            };
            assert!(
                matches!(c.validate(), Err(MessagingError::InvalidMessage(_))),
                "{policy:?} accepted"
            );
        }
        let ok = Config {
            retry: Some(RetryPolicy::NONE),
            ..code_config()
        };
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn malformed_maps_are_rejected() {
        for (name, value) in [
            ("SNODRA_SERVER_TAGS", "zone"),
            ("SNODRA_SERVER_TAGS", "=x"),
            ("SNODRA_SERVER_PRIORITIES", "t.X=high"),
            ("SNODRA_SERVER_RETRY_MULTIPLIER", "fast"),
        ] {
            let vars = [
                ("SNODRA_SERVICE_NAME".to_string(), "svc".to_string()),
                (name.to_string(), value.to_string()),
            ];
            let result =
                Config::from_lookup(|n| vars.iter().find(|(k, _)| k == n).map(|(_, v)| v.clone()));
            assert!(result.is_err(), "{name}={value} accepted");
        }
    }

    #[test]
    fn the_reconnect_backoff_must_have_a_positive_max_not_below_the_min() {
        for (min, max) in [("500", "0"), ("6000", "5000"), ("0", "0")] {
            let result = try_from(&[
                ("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", min),
                ("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", max),
            ]);
            assert!(
                matches!(result, Err(MessagingError::InvalidMessage(ref m)) if m.contains("reconnect_backoff_max")),
                "min={min} max={max}: {result:?}"
            );
        }
        // B14: the durations as an integer and their largest exact unit.
        let e = Config {
            reconnect_backoff_min: Duration::from_secs(120),
            reconnect_backoff_max: Duration::from_millis(1500),
            ..code_config()
        }
        .validate()
        .unwrap_err()
        .to_string();
        assert!(e.contains("2m)") && e.contains("1500ms)"), "{e}");
        for (min, max) in [
            (Duration::from_millis(500), Duration::ZERO),
            (Duration::from_secs(6), Duration::from_secs(5)),
        ] {
            let in_code = Config {
                reconnect_backoff_min: min,
                reconnect_backoff_max: max,
                ..code_config()
            };
            assert!(
                matches!(in_code.validate(), Err(MessagingError::InvalidMessage(_))),
                "min={min:?} max={max:?} accepted"
            );
        }
        let c = from(&[
            ("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "1000"),
            ("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "1000"),
        ]);
        assert_eq!(c.reconnect_backoff_max, Duration::from_secs(1));
        assert!(code_config().validate().is_ok());
    }

    #[test]
    fn a_zero_reconnect_backoff_min_is_rejected() {
        // 0 doubles to 0 forever: the same hot loop as a zero max.
        let result = try_from(&[
            ("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "0"),
            ("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "5000"),
        ]);
        assert!(
            matches!(result, Err(MessagingError::InvalidMessage(ref m)) if m.contains("reconnect_backoff_min")),
            "{result:?}"
        );
        let in_code = Config {
            reconnect_backoff_min: Duration::ZERO,
            ..code_config()
        };
        assert!(
            matches!(in_code.validate(), Err(MessagingError::InvalidMessage(ref m)) if m.contains("reconnect_backoff_min")),
            "min 0 accepted"
        );
        let one = from(&[("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "1")]);
        assert_eq!(one.reconnect_backoff_min, Duration::from_millis(1));
    }

    #[test]
    fn zero_concurrent_handlers_are_rejected() {
        let result = try_from(&[("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "0")]);
        assert!(
            matches!(result, Err(MessagingError::InvalidMessage(ref m)) if m.contains("max_concurrent_handlers")),
            "{result:?}"
        );
        let in_code = Config {
            max_concurrent_handlers: 0,
            ..code_config()
        };
        assert!(
            matches!(in_code.validate(), Err(MessagingError::InvalidMessage(_))),
            "max_concurrent_handlers 0 accepted"
        );
        assert_eq!(
            from(&[("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "1")]).max_concurrent_handlers,
            1
        );
    }

    #[test]
    fn a_negative_load_factor_is_rejected_and_zero_is_kept_for_the_hub() {
        for value in ["-1", "-100"] {
            let result = try_from(&[("SNODRA_SERVER_LOAD_FACTOR", value)]);
            assert!(
                matches!(result, Err(MessagingError::InvalidMessage(ref m)) if m.contains("SNODRA_SERVER_LOAD_FACTOR")),
                "{value}: {result:?}"
            );
        }
        // 0 is sent as is; the hub reads it as 100.
        assert_eq!(
            from(&[("SNODRA_SERVER_LOAD_FACTOR", "0")]).hub_load_factor,
            0
        );
    }

    #[test]
    fn hub_address_takes_a_list_or_a_dns_name_and_a_status_interval() {
        let c = from(&[]);
        assert_eq!(c.hub_address, "static://snodra-server:7000");
        assert_eq!(c.hub_status_interval, Duration::from_secs(5));
        let c = from(&[
            ("SNODRA_SERVER_ADDRESS", "static://hub:7000,hub-2:7000"),
            ("SNODRA_SERVER_STATUS_INTERVAL_MS", "2500"),
        ]);
        assert_eq!(c.hub_address, "static://hub:7000,hub-2:7000");
        assert_eq!(c.hub_status_interval, Duration::from_millis(2500));
        assert_eq!(
            from(&[("SNODRA_SERVER_ADDRESS", "dns:///snodra-server:7000")]).hub_address,
            "dns:///snodra-server:7000"
        );
        for (name, value) in [
            ("SNODRA_SERVER_ADDRESS", "dns:///snodra-server"),
            (
                "SNODRA_SERVER_ADDRESS",
                "hub:7000,dns:///snodra-server:7000",
            ),
            ("SNODRA_SERVER_ADDRESS", ","),
            ("SNODRA_SERVER_STATUS_INTERVAL_MS", "0"),
            ("SNODRA_SERVER_STATUS_INTERVAL_MS", "soon"),
        ] {
            let result = try_from(&[(name, value)]);
            assert!(
                matches!(result, Err(MessagingError::InvalidMessage(_))),
                "{name}={value}: {result:?}"
            );
        }
        let in_code = Config {
            hub_address: " , ".into(),
            ..code_config()
        };
        assert!(in_code.validate().is_err(), "an empty hub list accepted");
    }

    #[test]
    fn hub_defaults() {
        let c = Config::new("svc", "static://hub:7000");
        // No chosen timeout: the hub decides (per-type override or its default).
        assert_eq!(c.request_timeout, None);
        // F2: the backoff is capped at 5 s.
        assert_eq!(c.reconnect_backoff_min, Duration::from_millis(500));
        assert_eq!(c.reconnect_backoff_max, Duration::from_secs(5));
    }

    fn secret_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("snodra-cfg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn the_token_comes_from_the_environment_and_never_prints() {
        assert!(from(&[]).hub_token.is_none());
        assert!(from(&[("SNODRA_SERVER_TOKEN", "  ")]).hub_token.is_none());
        let c = from(&[("SNODRA_SERVER_TOKEN", "s3cr3t-token-value\n")]);
        assert_eq!(c.hub_token.as_ref().unwrap().expose(), "s3cr3t-token-value");
        for printed in [format!("{c:?}"), format!("{c:#?}")] {
            assert!(!printed.contains("s3cr3t-token-value"), "{printed}");
            assert!(printed.contains("\"***\""), "{printed}");
        }
    }

    #[test]
    fn the_token_file_is_read_by_validate_and_may_be_missing_only_if_unset() {
        let dir = secret_dir();
        let path = dir.join("token");
        let missing = try_from(&[("SNODRA_SERVER_TOKEN_FILE", path.to_str().unwrap())]);
        assert!(
            matches!(missing, Err(MessagingError::InvalidMessage(ref m)) if m.contains("SNODRA_SERVER_TOKEN_FILE")),
            "{missing:?}"
        );
        std::fs::write(&path, "from-the-file\n").unwrap();
        let c = from(&[("SNODRA_SERVER_TOKEN_FILE", path.to_str().unwrap())]);
        assert_eq!(c.hub_token_file.as_deref(), Some(path.as_path()));
        assert!(
            c.hub_token.is_none(),
            "the file is read per connect, not stored here"
        );
        assert!(!format!("{c:?}").contains("from-the-file"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A token file empty at startup (after trimming) fails it, naming the setting and the path,
    /// as the other secret files; set in code, the same.
    #[test]
    fn an_empty_token_file_at_startup_is_an_error() {
        let dir = secret_dir();
        for (name, content) in [("empty", ""), ("blank", " \n\t\r\n")] {
            let path = dir.join(name);
            std::fs::write(&path, content).unwrap();
            let refused = try_from(&[("SNODRA_SERVER_TOKEN_FILE", path.to_str().unwrap())]);
            assert!(
                matches!(&refused, Err(MessagingError::InvalidMessage(m))
                    if m.contains("SNODRA_SERVER_TOKEN_FILE") && m.contains(path.to_str().unwrap()) && m.contains("empty")),
                "{name}: {refused:?}"
            );
            let mut c = code_config();
            c.hub_token_file = Some(path.clone());
            assert!(c.validate().is_err(), "{name}, set in code");
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn tls_is_off_unless_asked_and_its_options_need_it() {
        assert_eq!(from(&[]).hub_tls, None);
        assert_eq!(
            from(&[("SNODRA_SERVER_TLS_ENABLED", "false")]).hub_tls,
            None
        );
        assert_eq!(
            from(&[("SNODRA_SERVER_TLS_ENABLED", "true")]).hub_tls,
            Some(HubTls::default())
        );
        let dir = secret_dir();
        let ca = dir.join("ca.pem");
        std::fs::write(
            &ca,
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let c = from(&[
            ("SNODRA_SERVER_TLS_ENABLED", "true"),
            ("SNODRA_SERVER_TLS_CA_FILE", ca.to_str().unwrap()),
            ("SNODRA_SERVER_TLS_SERVER_NAME", "snodra-server"),
        ]);
        assert_eq!(
            c.hub_tls,
            Some(HubTls {
                ca_file: Some(ca.clone()),
                server_name: Some("snodra-server".into()),
                ..HubTls::default()
            })
        );
        for vars in [
            vec![("SNODRA_SERVER_TLS_CA_FILE", ca.to_str().unwrap())],
            vec![("SNODRA_SERVER_TLS_SERVER_NAME", "snodra-server")],
            vec![("SNODRA_SERVER_TLS_ENABLED", "maybe")],
            vec![
                ("SNODRA_SERVER_TLS_ENABLED", "true"),
                ("SNODRA_SERVER_TLS_CA_FILE", "/no/such/ca.pem"),
            ],
        ] {
            assert!(
                matches!(try_from(&vars), Err(MessagingError::InvalidMessage(_))),
                "{vars:?} accepted"
            );
        }
        // A CA file without a certificate is a startup error, not a handshake failure later.
        let junk = dir.join("junk.pem");
        std::fs::write(&junk, "not a certificate").unwrap();
        assert!(
            try_from(&[
                ("SNODRA_SERVER_TLS_ENABLED", "true"),
                ("SNODRA_SERVER_TLS_CA_FILE", junk.to_str().unwrap())
            ])
            .is_err()
        );
        let blank_name = Config {
            hub_tls: Some(HubTls {
                server_name: Some(" ".into()),
                ..HubTls::default()
            }),
            ..code_config()
        };
        assert!(blank_name.validate().is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn oauth2_is_off_unless_a_token_uri_is_set_and_defaults_the_client_id_to_the_service() {
        assert_eq!(from(&[]).hub_oauth2, None);
        let c = from(&[
            (
                "SNODRA_SERVER_OAUTH2_TOKEN_URI",
                "https://idp.example/realms/snodra/protocol/openid-connect/token",
            ),
            (
                "SNODRA_SERVER_OAUTH2_CLIENT_SECRET",
                " s3cr3t-client-secret\n",
            ),
        ]);
        let o = c.hub_oauth2.as_ref().expect("oauth2 on");
        assert_eq!(
            o.token_uri,
            "https://idp.example/realms/snodra/protocol/openid-connect/token"
        );
        assert_eq!(o.client_id, "svc", "the service name");
        assert_eq!(
            o.client_secret.as_ref().map(SecretString::expose),
            Some("s3cr3t-client-secret")
        );
        assert_eq!(
            (&o.client_secret_file, &o.scope, &o.ca_file),
            (&None, &None, &None)
        );
        for printed in [format!("{c:?}"), format!("{c:#?}"), format!("{o:?}")] {
            assert!(!printed.contains("s3cr3t-client-secret"), "{printed}");
            assert!(printed.contains("\"***\""), "{printed}");
        }
    }

    #[test]
    fn every_oauth2_variable_is_read() {
        let dir = secret_dir();
        let (secret, ca) = (dir.join("secret"), dir.join("ca.pem"));
        std::fs::write(&secret, "from-the-file\n").unwrap();
        std::fs::write(
            &ca,
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let c = from(&[
            (
                "SNODRA_SERVER_OAUTH2_TOKEN_URI",
                "http://auth.example:8080/token",
            ),
            ("SNODRA_SERVER_OAUTH2_CLIENT_ID", "orders-service"),
            ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "inline"),
            (
                "SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE",
                secret.to_str().unwrap(),
            ),
            ("SNODRA_SERVER_OAUTH2_SCOPE", "hub orders"),
            ("SNODRA_SERVER_OAUTH2_CA_FILE", ca.to_str().unwrap()),
        ]);
        let o = c.hub_oauth2.unwrap();
        assert_eq!(o.client_id, "orders-service");
        assert_eq!(o.client_secret_file.as_deref(), Some(secret.as_path()));
        assert_eq!(o.scope.as_deref(), Some("hub orders"));
        assert_eq!(o.ca_file.as_deref(), Some(ca.as_path()));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn oauth2_needs_a_secret_a_readable_secret_file_and_an_http_token_uri() {
        let uri = (
            "SNODRA_SERVER_OAUTH2_TOKEN_URI",
            "http://auth.example:8080/token",
        );
        let mentions = |vars: &[(&str, &str)], text: &str| {
            let r = try_from(vars);
            assert!(
                matches!(r, Err(MessagingError::InvalidMessage(ref m)) if m.contains(text)),
                "{vars:?}: {r:?}"
            );
        };
        mentions(&[uri], "SNODRA_SERVER_OAUTH2_CLIENT_SECRET");
        mentions(
            &[uri, ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "  ")],
            "SNODRA_SERVER_OAUTH2_CLIENT_SECRET",
        );
        mentions(
            &[
                uri,
                ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE", "/no/such/secret"),
            ],
            "SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE",
        );
        mentions(
            &[
                ("SNODRA_SERVER_OAUTH2_TOKEN_URI", "ftp://auth.example/token"),
                ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "x"),
            ],
            "SNODRA_SERVER_OAUTH2_TOKEN_URI",
        );
        mentions(
            &[
                ("SNODRA_SERVER_OAUTH2_TOKEN_URI", "not a uri"),
                ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "x"),
            ],
            "SNODRA_SERVER_OAUTH2_TOKEN_URI",
        );
        mentions(
            &[
                uri,
                ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "x"),
                ("SNODRA_SERVER_OAUTH2_CA_FILE", "/no/such/ca.pem"),
            ],
            "SNODRA_SERVER_OAUTH2_CA_FILE",
        );
        // The other variables mean nothing without the token URI: a typo must not pass silently.
        mentions(
            &[("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "x")],
            "SNODRA_SERVER_OAUTH2_TOKEN_URI",
        );
    }

    #[test]
    fn oauth2_and_a_static_hub_token_together_are_a_startup_error_naming_both() {
        let oauth2 = [
            (
                "SNODRA_SERVER_OAUTH2_TOKEN_URI",
                "http://auth.example:8080/token",
            ),
            ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "x"),
        ];
        let dir = secret_dir();
        let file = dir.join("token");
        std::fs::write(&file, "tok\n").unwrap();
        for (name, value) in [
            ("SNODRA_SERVER_TOKEN", "a-static-token"),
            ("SNODRA_SERVER_TOKEN_FILE", file.to_str().unwrap()),
        ] {
            let mut vars = oauth2.to_vec();
            vars.push((name, value));
            let r = try_from(&vars);
            assert!(
                matches!(r, Err(MessagingError::InvalidMessage(ref m))
                    if m.contains("SNODRA_SERVER_OAUTH2_TOKEN_URI") && m.contains(name)),
                "{name}: {r:?}"
            );
        }
        // A blank static token is no token (as everywhere else).
        let mut vars = oauth2.to_vec();
        vars.push(("SNODRA_SERVER_TOKEN", " "));
        assert!(try_from(&vars).is_ok());
        // Set in code, the same.
        let mut c = from(&oauth2);
        c.hub_token = Some(SecretString::new("static"));
        assert!(c.validate().is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A certificate pair for service `name` in a fresh directory.
    fn cert_pair(name: &str) -> (crate::hub::test_pki::Dir, String, String) {
        let dir = crate::hub::test_pki::Dir::new();
        let (cert, key) = dir.pair(&crate::hub::test_pki::issue(
            &crate::hub::test_pki::Spec::service(name),
        ));
        let (cert, key) = (
            cert.to_str().unwrap().to_string(),
            key.to_str().unwrap().to_string(),
        );
        (dir, cert, key)
    }

    #[test]
    fn a_client_certificate_turns_tls_on_and_needs_both_files() {
        let (_dir, cert, key) = cert_pair("svc");
        let c = from(&[
            ("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", &cert),
            ("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", &key),
        ]);
        assert_eq!(
            c.hub_tls,
            Some(HubTls {
                client_cert_file: Some(cert.clone().into()),
                client_key_file: Some(key.clone().into()),
                ..HubTls::default()
            })
        );
        // The other TLS settings stay as they were.
        let c = from(&[
            ("SNODRA_SERVER_TLS_ENABLED", "true"),
            ("SNODRA_SERVER_TLS_SERVER_NAME", "snodra-server"),
            ("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", &cert),
            ("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", &key),
        ]);
        let tls = c.hub_tls.unwrap();
        assert_eq!(tls.server_name.as_deref(), Some("snodra-server"));
        assert!(tls.client_cert_file.is_some() && tls.client_key_file.is_some());
        // One alone names the one that is missing.
        for (vars, missing) in [
            (
                vec![("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", cert.as_str())],
                "SNODRA_SERVER_TLS_CLIENT_KEY_FILE",
            ),
            (
                vec![("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", key.as_str())],
                "SNODRA_SERVER_TLS_CLIENT_CERT_FILE",
            ),
        ] {
            let r = try_from(&vars);
            assert!(
                matches!(r, Err(MessagingError::InvalidMessage(ref m)) if m.contains(missing)),
                "{vars:?}: {r:?}"
            );
        }
        // Explicitly off while a certificate is set contradicts itself.
        let r = try_from(&[
            ("SNODRA_SERVER_TLS_ENABLED", "false"),
            ("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", &cert),
            ("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", &key),
        ]);
        assert!(matches!(r, Err(MessagingError::InvalidMessage(_))), "{r:?}");
        // Set in code, one file alone is the same error.
        let in_code = Config {
            hub_tls: Some(HubTls {
                client_cert_file: Some(cert.into()),
                ..HubTls::default()
            }),
            ..code_config()
        };
        assert!(in_code.validate().is_err());
    }

    #[test]
    fn a_client_certificate_and_a_token_or_oauth2_together_are_a_startup_error_naming_both() {
        let (dir, cert, key) = cert_pair("svc");
        let token_file = dir.write("token", "tok\n");
        let token_file = token_file.to_str().unwrap().to_string();
        let certificate = [
            ("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", cert.as_str()),
            ("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", key.as_str()),
        ];
        assert!(try_from(&certificate).is_ok());
        for extra in [
            vec![("SNODRA_SERVER_TOKEN", "a-static-token")],
            vec![("SNODRA_SERVER_TOKEN_FILE", token_file.as_str())],
            vec![
                (
                    "SNODRA_SERVER_OAUTH2_TOKEN_URI",
                    "http://auth.example:8080/token",
                ),
                ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "x"),
            ],
        ] {
            let mut vars = certificate.to_vec();
            vars.extend(extra.iter().copied());
            let r = try_from(&vars);
            assert!(
                matches!(r, Err(MessagingError::InvalidMessage(ref m))
                    if m.contains("SNODRA_SERVER_TLS_CLIENT_CERT_FILE") && m.contains(extra[0].0)),
                "{extra:?}: {r:?}"
            );
        }
        // A blank static token is no token.
        let mut vars = certificate.to_vec();
        vars.push(("SNODRA_SERVER_TOKEN", " "));
        assert!(try_from(&vars).is_ok());
        // Set in code, the same.
        let mut c = from(&certificate);
        c.hub_token = Some(SecretString::new("static"));
        assert!(c.validate().is_err());
    }

    #[test]
    fn the_client_certificate_files_are_checked_at_startup() {
        let dir = crate::hub::test_pki::Dir::new();
        use crate::hub::test_pki::{Spec, issue};
        let vars = |cert: &std::path::Path, key: &std::path::Path| {
            try_from(&[
                ("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", cert.to_str().unwrap()),
                ("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", key.to_str().unwrap()),
            ])
        };
        let mentions = |r: Result<Config, MessagingError>, parts: &[&str]| {
            let Err(MessagingError::InvalidMessage(m)) = r else {
                panic!("accepted");
            };
            for p in parts {
                assert!(m.contains(p), "{p} not in {m}");
            }
        };
        let good = issue(&Spec::service("svc"));
        let (cert, key) = dir.pair(&good);
        assert!(vars(&cert, &key).is_ok());
        // Unreadable, empty.
        mentions(
            vars(&dir.0.join("absent.pem"), &key),
            &["absent.pem", "cannot be read"],
        );
        let empty = dir.write("empty.pem", "");
        mentions(vars(&cert, &empty), &["empty.pem", "no PEM private key"]);
        // A key that is not the certificate's.
        let other = dir.write("other.pem", &issue(&Spec::service("svc")).key_pem);
        mentions(vars(&cert, &other), &["does not match"]);
        // No service SAN, or another service's.
        let dns_only = issue(&Spec {
            uris: vec![],
            dns: vec!["svc".into()],
            ..Spec::service("x")
        });
        let (c, k) = (
            dir.write("c2.pem", &dns_only.cert_pem),
            dir.write("k2.pem", &dns_only.key_pem),
        );
        mentions(vars(&c, &k), &["snodra://service/"]);
        let orders = issue(&Spec::service("orders"));
        let (c, k) = (
            dir.write("c3.pem", &orders.cert_pem),
            dir.write("k3.pem", &orders.key_pem),
        );
        mentions(vars(&c, &k), &["orders", "svc"]);
        // Already expired: the hub would refuse it at the handshake.
        let now = time::OffsetDateTime::now_utc();
        let expired = issue(&Spec {
            not_before: now - std::time::Duration::from_secs(7200),
            not_after: now - std::time::Duration::from_secs(60),
            ..Spec::service("svc")
        });
        let (c, k) = (
            dir.write("c4.pem", &expired.cert_pem),
            dir.write("k4.pem", &expired.key_pem),
        );
        mentions(vars(&c, &k), &["expired"]);
    }
    #[test]
    fn saga_settings_have_their_defaults() {
        let c = code_config();
        assert!(c.sagas_enabled);
        assert_eq!(c.sagas_max_attempts, 5);
        assert_eq!(c.sagas_ended_retention, Duration::from_secs(30 * 86_400));
        assert_eq!(c.sagas_dispatch_retention, Duration::from_secs(7 * 86_400));
        assert_eq!(c.sagas_failed_retention, Duration::from_secs(30 * 86_400));
        assert_eq!(c.sagas_relay_poll_interval, Duration::from_millis(500));
        assert_eq!(c.sagas_relay_lease, Duration::from_secs(30));
        assert_eq!(c.sagas_relay_max_attempts, 10);
        assert_eq!(c.sagas_relay_initial_backoff, Duration::from_secs(1));
        assert_eq!(c.sagas_relay_max_backoff, Duration::from_secs(300));
        assert_eq!(c.deadlines_poll_interval, Duration::from_secs(1));
        assert_eq!(c.deadlines_lease, Duration::from_secs(30));
        assert_eq!(c.deadlines_retention, Duration::from_secs(7 * 86_400));
        assert_eq!(c.external_calls_lease, Duration::from_secs(300));
        assert_eq!(c.external_calls_retention, Duration::from_secs(30 * 86_400));
        let relay = c.relay_settings();
        assert_eq!(
            (relay.multiplier, relay.parallelism, relay.batch_size),
            (2.0, 4, 100)
        );
        assert_eq!(c.deadline_settings().batch_size, 100);
        assert_eq!(c.saga_retry().max_attempts(), 5);
        assert_eq!(
            from(&[]).sagas_relay_max_attempts,
            10,
            "the environment's defaults too"
        );
    }

    #[test]
    fn every_saga_variable_is_read() {
        let c = from(&[
            ("SNODRA_SAGAS_ENABLED", "false"),
            ("SNODRA_SAGAS_MAX_ATTEMPTS", "7"),
            ("SNODRA_SAGAS_ENDED_RETENTION_MS", "86400000"),
            ("SNODRA_SAGAS_DISPATCH_RETENTION_MS", "3600000"),
            ("SNODRA_SAGAS_FAILED_RETENTION_MS", "172800000"),
            ("SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", "250"),
            ("SNODRA_SAGAS_RELAY_LEASE_MS", "10000"),
            ("SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", "4"),
            ("SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "100"),
            ("SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", "2000"),
            ("SNODRA_DEADLINES_POLL_INTERVAL_MS", "300"),
            ("SNODRA_DEADLINES_LEASE_MS", "6000"),
            ("SNODRA_DEADLINES_RETENTION_MS", "7200000"),
            ("SNODRA_EXTERNAL_CALLS_LEASE_MS", "60000"),
            ("SNODRA_EXTERNAL_CALLS_RETENTION_MS", "61000"),
        ]);
        assert!(!c.sagas_enabled);
        assert_eq!(c.sagas_max_attempts, 7);
        assert_eq!(c.saga_retry().max_attempts(), 7);
        assert_eq!(c.sagas_ended_retention, Duration::from_secs(86_400));
        assert_eq!(c.sagas_dispatch_retention, Duration::from_secs(3600));
        assert_eq!(c.sagas_failed_retention, Duration::from_secs(2 * 86_400));
        let relay = c.relay_settings();
        assert_eq!(relay.poll_interval, Duration::from_millis(250));
        assert_eq!(relay.lease, Duration::from_secs(10));
        assert_eq!(relay.max_attempts, 4);
        assert_eq!(relay.initial_backoff, Duration::from_millis(100));
        assert_eq!(relay.max_backoff, Duration::from_secs(2));
        let deadlines = c.deadline_settings();
        assert_eq!(deadlines.poll_interval, Duration::from_millis(300));
        assert_eq!(deadlines.lease, Duration::from_secs(6));
        assert_eq!(c.deadlines_retention, Duration::from_secs(7200));
        assert_eq!(c.external_call_settings().lease, Duration::from_secs(60));
        assert_eq!(c.external_calls_retention, Duration::from_secs(61));
    }

    #[test]
    fn the_send_timeout_is_read_from_env() {
        assert_eq!(
            code_config().sagas_relay_send_timeout,
            Duration::from_secs(60)
        );
        assert_eq!(
            from(&[]).relay_settings().send_timeout,
            Duration::from_secs(60),
            "1 min by default"
        );
        let c = from(&[("SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", "90000")]);
        assert_eq!(c.sagas_relay_send_timeout, Duration::from_secs(90));
        assert_eq!(c.relay_settings().send_timeout, Duration::from_secs(90));
        for value in ["0", "-1", "soon"] {
            let e = try_from(&[("SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", value)])
                .unwrap_err()
                .to_string();
            assert!(
                e.contains("SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS"),
                "{value}: {e}"
            );
        }
        let mut c = code_config();
        c.sagas_relay_send_timeout = Duration::ZERO;
        let e = c.validate().unwrap_err().to_string();
        assert!(
            e.contains("sagas_relay_send_timeout (SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS)"),
            "{e}"
        );
    }

    #[test]
    fn invalid_saga_settings_are_rejected_naming_the_variable() {
        for (name, value) in [
            ("SNODRA_SAGAS_ENABLED", "maybe"),
            ("SNODRA_SAGAS_MAX_ATTEMPTS", "0"),
            ("SNODRA_SAGAS_MAX_ATTEMPTS", "five"),
            ("SNODRA_SAGAS_MAX_ATTEMPTS", "99999999999"),
            ("SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", "0"),
            ("SNODRA_SAGAS_ENDED_RETENTION_MS", "999"),
            ("SNODRA_SAGAS_DISPATCH_RETENTION_MS", "0"),
            ("SNODRA_SAGAS_FAILED_RETENTION_MS", "0"),
            ("SNODRA_SAGAS_FAILED_RETENTION_MS", "999"),
            ("SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", "0"),
            ("SNODRA_SAGAS_RELAY_LEASE_MS", "0"),
            ("SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "0"),
            ("SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "600000"),
            ("SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", "-1"),
            ("SNODRA_DEADLINES_POLL_INTERVAL_MS", "0"),
            ("SNODRA_DEADLINES_LEASE_MS", "0"),
            ("SNODRA_DEADLINES_RETENTION_MS", "10"),
            ("SNODRA_EXTERNAL_CALLS_LEASE_MS", "0"),
            ("SNODRA_EXTERNAL_CALLS_RETENTION_MS", "soon"),
        ] {
            let e = try_from(&[(name, value)]).unwrap_err().to_string();
            assert!(e.contains(name), "{name}={value}: {e}");
        }
        // Set in code, validate() checks them as well.
        let mut c = code_config();
        c.deadlines_lease = Duration::ZERO;
        assert!(
            c.validate()
                .unwrap_err()
                .to_string()
                .contains("deadlines_lease")
        );
    }

    #[test]
    fn dead_letter_mode_and_retention_default_to_a_collection_kept_30_days() {
        let c = from(&[]);
        assert_eq!(c.dead_letter_mode, DeadLetterMode::Collection);
        assert_eq!(c.dead_letter_retention, Duration::from_secs(30 * 86_400));
        assert_eq!(code_config().dead_letter_mode, DeadLetterMode::Collection);
        assert_eq!(
            code_config().dead_letter_retention,
            Duration::from_secs(30 * 86_400)
        );
    }

    #[test]
    fn dead_letter_mode_and_retention_from_env() {
        for (value, mode) in [
            ("collection", DeadLetterMode::Collection),
            ("event-store", DeadLetterMode::EventStore),
            ("log", DeadLetterMode::Log),
            (" EVENT-STORE ", DeadLetterMode::EventStore),
            ("Log", DeadLetterMode::Log),
        ] {
            let c = from(&[("SNODRA_EVENTS_DEAD_LETTER_MODE", value)]);
            assert_eq!(c.dead_letter_mode, mode, "{value}");
        }
        assert_eq!(DeadLetterMode::Collection.as_str(), "collection");
        assert_eq!(DeadLetterMode::EventStore.as_str(), "event-store");
        assert_eq!(DeadLetterMode::Log.as_str(), "log");
        let c = from(&[("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "1000")]);
        assert_eq!(c.dead_letter_retention, Duration::from_secs(1));
    }

    #[test]
    fn an_unknown_mode_or_a_retention_under_one_second_is_rejected() {
        for (name, value) in [
            ("SNODRA_EVENTS_DEAD_LETTER_MODE", "queue"),
            ("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "999"),
            ("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "0"),
            ("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "later"),
        ] {
            let e = try_from(&[(name, value)]).unwrap_err().to_string();
            assert!(e.contains(name), "{name}={value}: {e}");
        }
        let mut c = code_config();
        c.dead_letter_retention = Duration::from_millis(500);
        let e = c.validate().unwrap_err().to_string();
        assert!(e.contains("dead_letter_retention"), "{e}");
        assert!(e.contains("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS"), "{e}");
    }

    #[test]
    fn the_outbox_lease_and_the_schema_setup_default_and_come_from_env() {
        let c = code_config();
        assert_eq!(c.outbox_lease, Duration::from_secs(120));
        assert!(c.store_init_schema);
        let c = from(&[
            ("SNODRA_OUTBOX_LEASE_MS", "90000"),
            ("SNODRA_STORE_INIT_SCHEMA", "false"),
        ]);
        assert_eq!(c.outbox_lease, Duration::from_secs(90));
        assert!(!c.store_init_schema);
    }

    #[test]
    fn the_hub_can_be_turned_off() {
        assert!(from(&[]).hub_enabled, "on by default");
        assert!(!from(&[("SNODRA_SERVER_ENABLED", "false")]).hub_enabled);
        assert!(try_from(&[("SNODRA_SERVER_ENABLED", "maybe")]).is_err());
    }

    #[test]
    fn without_a_hub_routing_everything_through_a_hub_is_refused() {
        let names = [
            "hub_enabled",
            "SNODRA_SERVER_ENABLED",
            "hub_always_route_through_hub",
            "always_route_through_hub(true)",
            "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB",
        ];
        let from_env = try_from(&[
            ("SNODRA_SERVER_ENABLED", "false"),
            ("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "true"),
        ])
        .unwrap_err()
        .to_string();
        let mut c = Config::new("svc", "static://127.0.0.1:1");
        c.hub_enabled = false;
        c.hub_always_route_through_hub = true;
        let from_code = c.validate().unwrap_err().to_string();
        assert_eq!(from_env, from_code, "the same refusal");
        for name in names {
            assert!(from_code.contains(name), "{name}: {from_code}");
        }
        // Either one alone is fine.
        assert!(try_from(&[("SNODRA_SERVER_ENABLED", "false")]).is_ok());
        assert!(try_from(&[("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", "true")]).is_ok());
    }

    #[test]
    fn an_outbox_lease_at_or_below_45_seconds_is_refused() {
        assert_eq!(crate::events::OUTBOX_SEND_TIMEOUT, Duration::from_secs(45));
        for value in ["40000", "45000"] {
            let e = try_from(&[("SNODRA_OUTBOX_LEASE_MS", value)])
                .unwrap_err()
                .to_string();
            assert!(
                e.contains("SNODRA_OUTBOX_LEASE_MS") && e.contains("a send (45s)"),
                "{value}: {e}"
            );
        }
        assert_eq!(
            from(&[("SNODRA_OUTBOX_LEASE_MS", "45001")]).outbox_lease,
            Duration::from_millis(45_001)
        );
        let mut c = code_config();
        c.outbox_lease = Duration::from_secs(45);
        let e = c.validate().unwrap_err().to_string();
        assert!(e.contains("SNODRA_OUTBOX_LEASE_MS"), "{e}");
        c.outbox_lease = Duration::from_secs(46);
        assert!(c.validate().is_ok());
    }

    #[test]
    fn outbox_and_idempotency_retention_are_read_from_env() {
        // Defaults: 7 d and 30 d, in code and from the environment.
        for c in [code_config(), from(&[])] {
            assert_eq!(c.outbox_retention, Duration::from_secs(7 * 86_400));
            assert_eq!(c.idempotency_retention, Duration::from_secs(30 * 86_400));
        }
        let c = from(&[
            ("SNODRA_OUTBOX_RETENTION_MS", "3600000"),
            ("SNODRA_IDEMPOTENCY_RETENTION_MS", " 1000 "),
        ]);
        assert_eq!(c.outbox_retention, Duration::from_secs(3600));
        assert_eq!(c.idempotency_retention, Duration::from_secs(1));
        // Zero, negative, under a second or not a number: a startup error naming the variable.
        for name in [
            "SNODRA_OUTBOX_RETENTION_MS",
            "SNODRA_IDEMPOTENCY_RETENTION_MS",
        ] {
            for value in ["0", "-1", "999", "a week"] {
                let e = try_from(&[(name, value)]).unwrap_err().to_string();
                assert!(e.contains(name), "{name}={value}: {e}");
            }
        }
        // Set in code, validate() checks them as well.
        let mut c = code_config();
        c.outbox_retention = Duration::ZERO;
        let e = c.validate().unwrap_err().to_string();
        assert!(
            e.contains("outbox_retention") && e.contains("SNODRA_OUTBOX_RETENTION_MS"),
            "{e}"
        );
        let mut c = code_config();
        c.idempotency_retention = Duration::from_millis(500);
        let e = c.validate().unwrap_err().to_string();
        assert!(
            e.contains("idempotency_retention") && e.contains("SNODRA_IDEMPOTENCY_RETENTION_MS"),
            "{e}"
        );
    }

    #[test]
    fn the_subscription_prefix_is_read_from_env_and_never_blank() {
        let c = from(&[]);
        assert_eq!(c.events_subscription_prefix, None);
        assert_eq!(c.subscription_prefix(), "svc", "unset: the service name");
        let c = from(&[("SNODRA_EVENTS_SUBSCRIPTION_PREFIX", " orders-v2 ")]);
        assert_eq!(c.events_subscription_prefix.as_deref(), Some("orders-v2"));
        assert_eq!(c.subscription_prefix(), "orders-v2");
        // Blank in the environment is unset, as for every variable.
        let c = from(&[("SNODRA_EVENTS_SUBSCRIPTION_PREFIX", "  ")]);
        assert_eq!(c.subscription_prefix(), "svc");
        // Blank in code is refused, naming the setting.
        let mut c = code_config();
        c.events_subscription_prefix = Some(" ".into());
        let e = c.validate().unwrap_err().to_string();
        assert!(
            e.contains("events_subscription_prefix")
                && e.contains("SNODRA_EVENTS_SUBSCRIPTION_PREFIX"),
            "{e}"
        );
    }

    /// Every old name of the shared table is refused naming its replacement, alone or together
    /// with the new name, whatever the new one holds; one message names every offender.
    #[test]
    fn every_old_name_is_refused_naming_its_replacement() {
        let old = [
            (
                "SNODRA_RECONNECT_BACKOFF_MIN_MS",
                "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS",
                "500",
            ),
            (
                "SNODRA_RECONNECT_BACKOFF_MAX_MS",
                "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS",
                "5000",
            ),
            (
                "SNODRA_MAX_CONCURRENT_HANDLERS",
                "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS",
                "8",
            ),
            ("SNODRA_SERVER_TLS", "SNODRA_SERVER_TLS_ENABLED", "false"),
            (
                "SNODRA_SERVER_TLS_CA",
                "SNODRA_SERVER_TLS_CA_FILE",
                "/ca.pem",
            ),
            (
                "SNODRA_SERVER_TLS_CLIENT_CERT",
                "SNODRA_SERVER_TLS_CLIENT_CERT_FILE",
                "/c.pem",
            ),
            (
                "SNODRA_SERVER_TLS_CLIENT_KEY",
                "SNODRA_SERVER_TLS_CLIENT_KEY_FILE",
                "/k.pem",
            ),
            (
                "SNODRA_SERVER_OAUTH2_CA",
                "SNODRA_SERVER_OAUTH2_CA_FILE",
                "/ca.pem",
            ),
            (
                "SNODRA_CONSUMER_ENABLED",
                "SNODRA_EVENTS_CONSUMER_ENABLED",
                "true",
            ),
            (
                "SNODRA_CONSUMER_MAX_ATTEMPTS",
                "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS",
                "5",
            ),
            ("SNODRA_FORWARD_JWT", "SNODRA_SECURITY_FORWARD_JWT", "true"),
            (
                "SNODRA_KAFKA_BOOTSTRAP",
                "SNODRA_KAFKA_BOOTSTRAP_SERVERS",
                "broker:19092",
            ),
            (
                "SNODRA_STORE_SQL_DRIVER",
                "SNODRA_STORE_SQL_DIALECT",
                "postgresql",
            ),
            (
                "SNODRA_KAFKA_TOPIC",
                "SNODRA_EVENTS_SOURCE",
                "snodra.events",
            ),
            (
                "SNODRA_KAFKA_DEAD_LETTER_MODE",
                "SNODRA_EVENTS_DEAD_LETTER_MODE",
                "log",
            ),
            (
                "SNODRA_KAFKA_DEAD_LETTER_RETENTION_MS",
                "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS",
                "1000",
            ),
        ];
        assert_eq!(OLD_NAMES.len(), old.len());
        for (name, replacement, value) in old {
            let expected = format!("{name} is no longer read, use {replacement}");
            // Alone, then with the new name set to the same value.
            for vars in [
                vec![(name, value)],
                vec![(name, value), (replacement, value)],
            ] {
                let refused = try_from(&vars);
                assert!(
                    matches!(&refused, Err(MessagingError::InvalidMessage(m)) if m.contains(&expected)),
                    "{vars:?}: {refused:?}"
                );
            }
        }
        let all: Vec<(&str, &str)> = old.iter().map(|(n, _, v)| (*n, *v)).collect();
        let Err(MessagingError::InvalidMessage(message)) = try_from(&all) else {
            panic!("accepted");
        };
        for (name, replacement, _) in old {
            assert!(
                message.contains(&format!("{name} is no longer read, use {replacement}")),
                "{message}"
            );
        }
        // Blank is unset, an old name too.
        assert!(try_from(&[("SNODRA_SERVER_TLS", " ")]).is_ok());
    }

    /// The new names of the renamed rows are the ones read.
    #[test]
    fn the_shared_names_are_read() {
        let dir = secret_dir();
        let ca = dir.join("ca.pem");
        std::fs::write(
            &ca,
            "-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n",
        )
        .unwrap();
        let ca = ca.to_str().unwrap();
        let c = from(&[
            ("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "100"),
            ("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "900"),
            ("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "7"),
            ("SNODRA_SERVER_TLS_ENABLED", "on"),
            ("SNODRA_SERVER_TLS_CA_FILE", ca),
            ("SNODRA_EVENTS_CONSUMER_ENABLED", "off"),
            ("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", "3"),
            ("SNODRA_SECURITY_FORWARD_JWT", "no"),
            (
                "SNODRA_SERVER_OAUTH2_TOKEN_URI",
                "http://auth.example:8080/token",
            ),
            ("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", "x"),
            ("SNODRA_SERVER_OAUTH2_CA_FILE", ca),
        ]);
        assert_eq!(c.reconnect_backoff_min, Duration::from_millis(100));
        assert_eq!(c.reconnect_backoff_max, Duration::from_millis(900));
        assert_eq!(c.max_concurrent_handlers, 7);
        assert_eq!(
            c.hub_tls.as_ref().and_then(|t| t.ca_file.as_deref()),
            Some(std::path::Path::new(ca))
        );
        assert!(!c.consumer_enabled);
        assert_eq!(c.consumer_max_attempts, 3);
        assert!(!c.forward_jwt);
        assert_eq!(
            c.hub_oauth2.as_ref().and_then(|o| o.ca_file.as_deref()),
            Some(std::path::Path::new(ca))
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The unit form of a duration: an integer and `ms`, `s`, `m`, `h` or `d`, a bare integer
    /// in milliseconds; anything else names the variable. `_MS` takes a bare integer only.
    #[test]
    fn a_duration_reads_in_milliseconds_or_in_its_unit_form() {
        for (value, expected) in [
            ("200", Duration::from_millis(200)),
            ("200ms", Duration::from_millis(200)),
            ("3s", Duration::from_secs(3)),
            ("2m", Duration::from_secs(120)),
            ("1h", Duration::from_secs(3600)),
            ("7d", Duration::from_secs(7 * 86_400)),
            (" 5s ", Duration::from_secs(5)),
        ] {
            assert_eq!(
                from(&[("SNODRA_OUTBOX_POLL_INTERVAL", value)]).outbox_poll_interval,
                expected,
                "{value}"
            );
        }
        assert_eq!(
            from(&[("SNODRA_OUTBOX_LEASE", "2m")]).outbox_lease,
            Duration::from_secs(120)
        );
        assert_eq!(
            from(&[("SNODRA_SERVER_REQUEST_TIMEOUT", "2s")]).request_timeout,
            Some(Duration::from_secs(2))
        );
        for value in ["1.5s", "PT5S", "5 s", "5x", "-1s", "s"] {
            let e = try_from(&[("SNODRA_OUTBOX_POLL_INTERVAL", value)])
                .unwrap_err()
                .to_string();
            assert!(e.contains("SNODRA_OUTBOX_POLL_INTERVAL"), "{value}: {e}");
        }
        let e = try_from(&[("SNODRA_OUTBOX_POLL_INTERVAL_MS", "200ms")])
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("SNODRA_OUTBOX_POLL_INTERVAL_MS")
                && e.contains("SNODRA_OUTBOX_POLL_INTERVAL)"),
            "{e}"
        );
    }

    /// Review Focus 2: both forms set fail naming both, even when they agree.
    #[test]
    fn a_duration_set_in_both_forms_is_refused_even_when_they_agree() {
        let refused = try_from(&[
            ("SNODRA_OUTBOX_LEASE_MS", "120000"),
            ("SNODRA_OUTBOX_LEASE", "2m"),
        ]);
        assert!(
            matches!(&refused, Err(MessagingError::InvalidMessage(m))
                if m.contains("SNODRA_OUTBOX_LEASE_MS and SNODRA_OUTBOX_LEASE are both set")),
            "{refused:?}"
        );
        // A blank one is unset.
        assert!(
            try_from(&[
                ("SNODRA_OUTBOX_LEASE_MS", "120000"),
                ("SNODRA_OUTBOX_LEASE", " ")
            ])
            .is_ok()
        );
    }

    #[test]
    fn a_boolean_takes_every_shared_form_in_any_case() {
        for (value, on) in [
            ("true", true),
            ("TRUE", true),
            ("on", true),
            ("ON", true),
            ("yes", true),
            ("Yes", true),
            ("1", true),
            ("false", false),
            ("False", false),
            ("off", false),
            ("OFF", false),
            ("no", false),
            ("NO", false),
            ("0", false),
        ] {
            assert_eq!(
                from(&[("SNODRA_OUTBOX_ENABLED", value)]).outbox_enabled,
                on,
                "{value}"
            );
        }
        let e = try_from(&[("SNODRA_OUTBOX_ENABLED", "maybe")])
            .unwrap_err()
            .to_string();
        assert!(
            e.contains("SNODRA_OUTBOX_ENABLED") && e.contains("maybe"),
            "{e}"
        );
    }

    /// Review Focus 3: a blank variable is unset, the default applies.
    #[test]
    fn a_blank_variable_is_unset() {
        let blank = from(&[
            ("SNODRA_SERVER_TLS_ENABLED", ""),
            ("SNODRA_SERVER_TLS_CA_FILE", "  "),
            ("SNODRA_OUTBOX_LEASE_MS", " "),
            ("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", ""),
            ("SNODRA_EVENTS_CONSUMER_ENABLED", "\t"),
        ]);
        assert_eq!(blank.hub_tls, None, "TLS off, the default");
        assert_eq!(blank.outbox_lease, Duration::from_secs(120));
        assert_eq!(blank.max_concurrent_handlers, 256);
        assert!(blank.consumer_enabled);
    }

    /// B3: a lease at or below its heartbeat floor, and a retention not longer than the lease it
    /// guards, are refused naming the settings.
    #[test]
    fn a_lease_at_its_floor_or_a_retention_not_longer_than_its_lease_is_refused() {
        for lease in ["1", "10"] {
            let e = try_from(&[("SNODRA_SAGAS_RELAY_LEASE_MS", lease)])
                .unwrap_err()
                .to_string();
            assert!(
                e.contains("SNODRA_SAGAS_RELAY_LEASE_MS") && e.contains("heartbeat floor (10ms)"),
                "{lease}: {e}"
            );
        }
        assert!(try_from(&[("SNODRA_SAGAS_RELAY_LEASE_MS", "11")]).is_ok());
        let e = try_from(&[
            ("SNODRA_EXTERNAL_CALLS_LEASE", "2m"),
            ("SNODRA_EXTERNAL_CALLS_RETENTION", "1m"),
        ])
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("SNODRA_EXTERNAL_CALLS_RETENTION_MS must be longer than SNODRA_EXTERNAL_CALLS_LEASE_MS: 1m is not longer than 2m"),
            "{e}"
        );
        let e = try_from(&[
            ("SNODRA_SAGAS_RELAY_LEASE", "1h"),
            ("SNODRA_SAGAS_DISPATCH_RETENTION", "1h"),
        ])
        .unwrap_err()
        .to_string();
        assert!(
            e.contains("SNODRA_SAGAS_DISPATCH_RETENTION_MS must be longer than SNODRA_SAGAS_RELAY_LEASE_MS: 1h is not longer than 1h"),
            "{e}"
        );
        let mut c = code_config();
        c.external_calls_retention = c.external_calls_lease;
        assert!(c.validate().is_err(), "in code too");
    }

    /// The v0.4.0 value `topic` of the dead-letter mode is refused naming its replacement.
    #[test]
    fn the_old_dead_letter_mode_topic_fails_naming_event_store() {
        let refused = try_from(&[("SNODRA_EVENTS_DEAD_LETTER_MODE", "topic")]);
        assert!(
            matches!(&refused, Err(MessagingError::InvalidMessage(m))
                if m.contains("SNODRA_EVENTS_DEAD_LETTER_MODE") && m.contains("`topic`") && m.contains("event-store")),
            "{refused:?}"
        );
    }
}
