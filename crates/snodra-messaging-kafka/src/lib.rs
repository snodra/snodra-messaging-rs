//! The Kafka event store add-on: [`KafkaEventStore`] implements the core's
//! [`EventStore`] on Apache Kafka, and [`KafkaExternalSource`] reads a partner's topic.
//!
//! On Kafka a source is a topic, a segment a partition and a position an offset (both in
//! decimal); a subscription's name is its consumer group (`<service>.<processor>`). The layout
//! on the wire is the one every Snodra library writes
//! (<https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules>):
//! the event's headers are the record's headers, its key the record's key, its payload the record's value, a dead letter goes to
//! `<topic>.dlt`.
//!
//! Capabilities: all four. `replay` (reset a group's offsets, [`KafkaAdmin`]), `lag` (committed
//! offsets and high watermarks, refreshed by the subscription every
//! [`KafkaConfig::status_refresh`]),
//! `native-dead-letter` (`.dlt` topics) and `browse` ([`KafkaBrowser`]: search, one record, the
//! topics, the consumer groups' lag and the tail, read-only, never a group of its own).
//!
//! Settings ([`KafkaConfig`]): the bootstrap servers (`SNODRA_KAFKA_BOOTSTRAP_SERVERS`, default
//! `broker:19092`), the security subset every Snodra library shares
//! (`SNODRA_KAFKA_SECURITY_PROTOCOL`, `SNODRA_KAFKA_SASL_*`, `SNODRA_KAFKA_TLS_*`, mapped onto
//! librdkafka's keys), the admin timeout, the status refresh and the poll size, extra librdkafka
//! properties for every client the store creates, for its producer only or for its consumers only
//! (the browser's consumers included), and the browser's sources and bounds
//! ([`KafkaConfig::browse`]).
//!
//! **Properties from the environment** ([`KafkaConfig::from_env`]): every variable
//! `SNODRA_KAFKA_PROPERTY_<NAME>` is a property for every client, its name the `<NAME>` in lower
//! case with `_` standing for `.` and `__` for a literal `_`:
//! `SNODRA_KAFKA_PROPERTY_SECURITY_PROTOCOL=SASL_SSL` is `security.protocol`,
//! `SNODRA_KAFKA_PROPERTY_SASL_MECHANISM=SCRAM-SHA-512` is `sasl.mechanism`, and
//! `SNODRA_KAFKA_PROPERTY_LOG__LEVEL=6` is `log_level` (the only string property of librdkafka
//! with an underscore; the others are callbacks set in code). The fixed keys ([`FIXED_KEYS`])
//! are refused when the store or browser opens, as when set in code. Values never appear in
//! `Debug` output or logs: [`KafkaConfig`] shows the property names only.
//!
//! **Which value wins** for one property: the environment ([`KafkaConfig::from_env`]) fills the
//! properties for every client; a [`KafkaConfig::producer_property`] or
//! [`KafkaConfig::consumer_property`] overrides them for its clients; a later
//! [`KafkaConfig::property`] (or `producer_property`, `consumer_property`) of the same name
//! replaces the earlier one, the environment's included. The fixed keys are set last, by the
//! store itself.
//!
//! **Partitions**: the producer partitions keys as the Java client's default partitioner does
//! (librdkafka `partitioner=murmur2_random`, [`DEFAULT_PARTITIONER`]), so one key from any
//! publisher lands on one partition and keeps its order; a `partitioner` producer property
//! (`SNODRA_KAFKA_PROPERTY_PARTITIONER`, which reaches the producer only, or
//! [`KafkaConfig::producer_property`]) chooses another.
//!
//! **TLS** (`security.protocol=SSL` or `SASL_SSL`) needs the cargo feature `ssl` of this crate,
//! which builds librdkafka with a vendored, statically linked OpenSSL (no system OpenSSL at run
//! time, so a distroless image works). Without it, a configuration asking for TLS is refused when
//! the store or browser opens, naming the feature.

/// The README's Rust blocks, run as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

use std::cmp::Ordering;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use rdkafka::config::ClientConfig;
use rdkafka::producer::FutureProducer;
use snodra_messaging::env;
use snodra_messaging::event_store::browse::BrowseSettings;
use snodra_messaging::event_store::{
    Capability, EventBrowser, EventStore, EventStoreError, OutgoingEvent, Subscription,
    SubscriptionAdmin, SubscriptionSpec,
};

mod admin;
mod browser;
mod external;
mod publish;
mod subscription;

pub use admin::KafkaAdmin;
pub use browser::{BROWSER_GROUP_PREFIX, CLOSE_GRACE, KafkaBrowser, MAX_GROUPS, TO_SKEW};
pub use external::{ExternalSource, FIXED_KEYS, KafkaExternalSource};
pub use publish::{DEFAULT_PARTITIONER, SEND_TIMEOUT};
pub use subscription::KafkaSubscription;

/// The name this add-on reports as the processors' event store.
pub const NAME: &str = "kafka";

/// What the store offers.
const CAPABILITIES: [Capability; 4] = Capability::ALL;

/// The prefix of the environment variables that carry extra properties
/// ([`KafkaConfig::from_env`]).
pub const PROPERTY_PREFIX: &str = "SNODRA_KAFKA_PROPERTY_";

/// The properties from the environment that only the producer reads: given to a consumer, librdkafka
/// would log them as ignored.
pub const PRODUCER_ONLY: [&str; 1] = ["partitioner"];

/// The bootstrap servers when none is configured (`SNODRA_KAFKA_BOOTSTRAP_SERVERS`).
pub const DEFAULT_BOOTSTRAP_SERVERS: &str = "broker:19092";
/// The most one call to the brokers waits when nothing sets it (`SNODRA_KAFKA_ADMIN_TIMEOUT_MS`).
pub const DEFAULT_ADMIN_TIMEOUT: Duration = Duration::from_secs(10);
/// How often a subscription refreshes the end offsets its lag is counted against when nothing sets
/// it (`SNODRA_KAFKA_STATUS_REFRESH_MS`).
pub const DEFAULT_STATUS_REFRESH: Duration = Duration::from_secs(1);
/// The most records a subscription's consumer keeps fetched ahead when nothing sets it
/// (`SNODRA_KAFKA_MAX_POLL_RECORDS`).
pub const DEFAULT_MAX_POLL_RECORDS: u32 = 100;

/// The values of `SNODRA_KAFKA_SECURITY_PROTOCOL`.
pub const SECURITY_PROTOCOLS: [&str; 4] = ["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"];
/// The values of `SNODRA_KAFKA_SASL_MECHANISM`.
pub const SASL_MECHANISMS: [&str; 3] = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"];

const PROTOCOL_VAR: &str = "SNODRA_KAFKA_SECURITY_PROTOCOL";
const MECHANISM_VAR: &str = "SNODRA_KAFKA_SASL_MECHANISM";
const USERNAME_VAR: &str = "SNODRA_KAFKA_SASL_USERNAME";
const PASSWORD_VAR: &str = "SNODRA_KAFKA_SASL_PASSWORD";
const PASSWORD_FILE_VAR: &str = "SNODRA_KAFKA_SASL_PASSWORD_FILE";
const CA_VAR: &str = "SNODRA_KAFKA_TLS_CA_FILE";
const CERT_VAR: &str = "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE";
const KEY_VAR: &str = "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE";

/// The add-on's old names, refused naming their replacement.
const OLD_NAMES: [(&str, &str); 1] = [("SNODRA_KAFKA_BOOTSTRAP", "SNODRA_KAFKA_BOOTSTRAP_SERVERS")];

/// How the store reaches Kafka. Its `Debug` shows the properties' names, never their values, and
/// never the SASL password.
///
/// The **shared security subset** (`SNODRA_KAFKA_SECURITY_PROTOCOL`, `SNODRA_KAFKA_SASL_*`,
/// `SNODRA_KAFKA_TLS_*`, the same variables in every Snodra library) maps onto librdkafka's keys:
/// `security.protocol`, `sasl.mechanism`, `sasl.username` and `sasl.password`, `ssl.ca.location`,
/// `ssl.certificate.location` and `ssl.key.location`, for every client. A subset field that is
/// `None` sets nothing (librdkafka's default applies, or the pass-through's). A subset field and
/// one of the keys it stands for in the pass-through (`properties`, `producer_properties`,
/// `consumer_properties`, `SNODRA_KAFKA_PROPERTY_<NAME>`) are refused together, naming both.
#[derive(Clone, PartialEq, Eq)]
pub struct KafkaConfig {
    /// `host:port` list (`bootstrap.servers`).
    pub bootstrap_servers: String,
    /// Extra librdkafka properties for every client (the pass-through), never one of
    /// [`FIXED_KEYS`] nor a key of the shared subset that is set.
    pub properties: HashMap<String, String>,
    /// Extra librdkafka properties for the producer only (a consumer would log them as ignored).
    pub producer_properties: HashMap<String, String>,
    /// Extra librdkafka properties for the consumers only (the subscriptions, the admins and the
    /// browser; the producer would log them as ignored), never one of [`FIXED_KEYS`].
    pub consumer_properties: HashMap<String, String>,
    /// `security.protocol`: one of [`SECURITY_PROTOCOLS`] (`SNODRA_KAFKA_SECURITY_PROTOCOL`).
    pub security_protocol: Option<String>,
    /// `sasl.mechanism`: one of [`SASL_MECHANISMS`] (`SNODRA_KAFKA_SASL_MECHANISM`).
    pub sasl_mechanism: Option<String>,
    /// `sasl.username` (`SNODRA_KAFKA_SASL_USERNAME`); needs the password and the mechanism.
    pub sasl_username: Option<String>,
    /// `sasl.password` (`SNODRA_KAFKA_SASL_PASSWORD`, or the content of
    /// `SNODRA_KAFKA_SASL_PASSWORD_FILE`, which wins); needs the user. Never shown.
    pub sasl_password: Option<String>,
    /// `ssl.ca.location` (`SNODRA_KAFKA_TLS_CA_FILE`): PEM CA certificates of the brokers.
    pub tls_ca_file: Option<PathBuf>,
    /// `ssl.certificate.location` (`SNODRA_KAFKA_TLS_CLIENT_CERT_FILE`); needs the key.
    pub tls_client_cert_file: Option<PathBuf>,
    /// `ssl.key.location` (`SNODRA_KAFKA_TLS_CLIENT_KEY_FILE`); needs the certificate.
    pub tls_client_key_file: Option<PathBuf>,
    /// The most one call to the brokers waits: an admin call of a reset, a status refresh's
    /// offsets (`SNODRA_KAFKA_ADMIN_TIMEOUT_MS`, default 10 s, positive).
    pub admin_timeout: Duration,
    /// How often a subscription refreshes the committed and end offsets its lag is counted
    /// against (`SNODRA_KAFKA_STATUS_REFRESH_MS`, default 1 s, positive).
    pub status_refresh: Duration,
    /// The most records a subscription's consumer keeps fetched ahead per partition (librdkafka
    /// `queued.min.messages`, which this sets unless the pass-through does;
    /// `SNODRA_KAFKA_MAX_POLL_RECORDS`, default 100, at least 1).
    pub max_poll_records: u32,
    /// The browser's topics (the first is the default) and bounds (the defaults, on
    /// `snodra.events`).
    pub browse: BrowseSettings,
}

impl KafkaConfig {
    /// The service's own Kafka at `bootstrap_servers`, everything else at its default.
    pub fn new(bootstrap_servers: &str) -> KafkaConfig {
        KafkaConfig {
            bootstrap_servers: bootstrap_servers.to_string(),
            properties: HashMap::new(),
            producer_properties: HashMap::new(),
            consumer_properties: HashMap::new(),
            security_protocol: None,
            sasl_mechanism: None,
            sasl_username: None,
            sasl_password: None,
            tls_ca_file: None,
            tls_client_cert_file: None,
            tls_client_key_file: None,
            admin_timeout: DEFAULT_ADMIN_TIMEOUT,
            status_refresh: DEFAULT_STATUS_REFRESH,
            max_poll_records: DEFAULT_MAX_POLL_RECORDS,
            browse: BrowseSettings::default(),
        }
    }

    /// The shared Kafka variables (`SNODRA_KAFKA_BOOTSTRAP_SERVERS`, default `broker:19092`;
    /// the security subset; `SNODRA_KAFKA_ADMIN_TIMEOUT_MS`, `SNODRA_KAFKA_STATUS_REFRESH_MS`,
    /// `SNODRA_KAFKA_MAX_POLL_RECORDS`, the durations also in their unit form), and every
    /// `SNODRA_KAFKA_PROPERTY_<NAME>` as a property for every client (see the crate docs for the
    /// names), except the producer's own [`PRODUCER_ONLY`] ones, which go to the producer only.
    /// A blank variable is unset. `Invalid`, naming the variables, for an old name
    /// (`SNODRA_KAFKA_BOOTSTRAP`), a duration in both forms, a value that does not parse or is
    /// outside its list, an incomplete pair, a password file that cannot be read, or a subset
    /// variable together with a pass-through variable for one of its keys.
    pub fn from_env() -> Result<KafkaConfig, EventStoreError> {
        KafkaConfig::from_vars(std::env::vars())
    }

    /// [`from_env`](Self::from_env) over `vars` (name, value).
    pub fn from_vars(
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> Result<KafkaConfig, EventStoreError> {
        let vars: HashMap<String, String> = vars.into_iter().collect();
        let lookup = |name: &str| vars.get(name).cloned();
        let lookup: &dyn Fn(&str) -> Option<String> = &lookup;
        let invalid = EventStoreError::Invalid;
        env::refuse_old_names(lookup, &OLD_NAMES).map_err(invalid)?;
        let value = |name: &str| env::value(lookup, name);
        let mut config = KafkaConfig::new(
            &value("SNODRA_KAFKA_BOOTSTRAP_SERVERS")
                .unwrap_or_else(|| DEFAULT_BOOTSTRAP_SERVERS.to_string()),
        );
        // The pass-through, with the variable that set each property.
        let mut set_by: HashMap<String, String> = HashMap::new();
        for (name, v) in &vars {
            let Some(property) = property_name(name) else {
                continue;
            };
            if v.trim().is_empty() {
                continue;
            }
            set_by.insert(property.clone(), name.clone());
            if PRODUCER_ONLY.contains(&property.as_str()) {
                config.producer_properties.insert(property, v.clone());
            } else {
                config.properties.insert(property, v.clone());
            }
        }
        config.security_protocol = value(PROTOCOL_VAR);
        config.sasl_mechanism = value(MECHANISM_VAR);
        config.sasl_username = value(USERNAME_VAR);
        config.sasl_password = match value(PASSWORD_FILE_VAR) {
            Some(path) => Some(read_secret(&path, PASSWORD_FILE_VAR).map_err(invalid)?),
            None => lookup(PASSWORD_VAR).filter(|v| !v.trim().is_empty()),
        };
        let password_set = value(PASSWORD_VAR).is_some() || value(PASSWORD_FILE_VAR).is_some();
        config.tls_ca_file = value(CA_VAR).map(PathBuf::from);
        config.tls_client_cert_file = value(CERT_VAR).map(PathBuf::from);
        config.tls_client_key_file = value(KEY_VAR).map(PathBuf::from);
        if let Some(d) =
            env::read_duration(lookup, "SNODRA_KAFKA_ADMIN_TIMEOUT_MS").map_err(invalid)?
        {
            config.admin_timeout = d;
        }
        if let Some(d) =
            env::read_duration(lookup, "SNODRA_KAFKA_STATUS_REFRESH_MS").map_err(invalid)?
        {
            config.status_refresh = d;
        }
        if let Some(n) =
            env::read_number(lookup, "SNODRA_KAFKA_MAX_POLL_RECORDS").map_err(invalid)?
        {
            config.max_poll_records = u32::try_from(n).map_err(|_| {
                invalid(format!("SNODRA_KAFKA_MAX_POLL_RECORDS is '{n}': too large"))
            })?;
        }
        // The pairs, named by their variables.
        let user = config.sasl_username.is_some();
        if user && !password_set {
            return Err(invalid(format!(
                "{USERNAME_VAR} is set but neither {PASSWORD_VAR} nor {PASSWORD_FILE_VAR} is: a SASL user needs its password"
            )));
        }
        if !user && password_set {
            return Err(invalid(format!(
                "{PASSWORD_VAR} / {PASSWORD_FILE_VAR} is set but {USERNAME_VAR} is not: a SASL password needs its user"
            )));
        }
        // A subset variable and a pass-through variable for one of its keys, even agreeing.
        let clashes: Vec<String> = config
            .subset_set()
            .into_iter()
            .flat_map(|(setting, keys)| {
                let set_by = &set_by;
                keys.iter().filter_map(move |key| {
                    set_by.get(*key).map(|variable| {
                        format!(
                            "{setting} and {variable} are both set: set the client setting once"
                        )
                    })
                })
            })
            .collect();
        if !clashes.is_empty() {
            return Err(invalid(clashes.join("; ")));
        }
        config.check_subset()?;
        config.check_numbers()?;
        Ok(config)
    }

    /// One more librdkafka property, for every client.
    pub fn property(mut self, key: &str, value: &str) -> KafkaConfig {
        self.properties.insert(key.to_string(), value.to_string());
        self
    }

    /// One more librdkafka property, for the producer only.
    pub fn producer_property(mut self, key: &str, value: &str) -> KafkaConfig {
        self.producer_properties
            .insert(key.to_string(), value.to_string());
        self
    }

    /// One more librdkafka property, for the consumers only.
    pub fn consumer_property(mut self, key: &str, value: &str) -> KafkaConfig {
        self.consumer_properties
            .insert(key.to_string(), value.to_string());
        self
    }

    /// The browser's topics and bounds.
    pub fn browse(mut self, settings: BrowseSettings) -> KafkaConfig {
        self.browse = settings;
        self
    }

    /// The librdkafka keys the shared subset sets, for every client.
    fn security(&self) -> HashMap<String, String> {
        let mut out = HashMap::new();
        let mut put = |k: &str, v: String| {
            out.insert(k.to_string(), v);
        };
        if let Some(p) = &self.security_protocol {
            put("security.protocol", p.trim().to_ascii_uppercase());
        }
        if let Some(m) = &self.sasl_mechanism {
            put("sasl.mechanism", m.trim().to_ascii_uppercase());
        }
        if let Some(u) = &self.sasl_username {
            put("sasl.username", u.clone());
        }
        if let Some(p) = &self.sasl_password {
            put("sasl.password", p.clone());
        }
        if let Some(ca) = &self.tls_ca_file {
            put("ssl.ca.location", ca.display().to_string());
        }
        if let Some(c) = &self.tls_client_cert_file {
            put("ssl.certificate.location", c.display().to_string());
        }
        if let Some(k) = &self.tls_client_key_file {
            put("ssl.key.location", k.display().to_string());
        }
        out
    }

    /// The subset settings that are set, each with the librdkafka keys it stands for.
    fn subset_set(&self) -> Vec<(&'static str, &'static [&'static str])> {
        let mut set: Vec<(&'static str, &'static [&'static str])> = Vec::new();
        if self.security_protocol.is_some() {
            set.push((PROTOCOL_VAR, &["security.protocol"]));
        }
        if self.sasl_mechanism.is_some() {
            set.push((MECHANISM_VAR, &["sasl.mechanism", "sasl.mechanisms"]));
        }
        if self.sasl_username.is_some() {
            set.push((USERNAME_VAR, &["sasl.username"]));
        }
        if self.sasl_password.is_some() {
            set.push((PASSWORD_VAR, &["sasl.password"]));
        }
        if self.tls_ca_file.is_some() {
            set.push((CA_VAR, &["ssl.ca.location", "ssl.ca.pem"]));
        }
        if self.tls_client_cert_file.is_some() {
            set.push((
                CERT_VAR,
                &["ssl.certificate.location", "ssl.certificate.pem"],
            ));
        }
        if self.tls_client_key_file.is_some() {
            set.push((KEY_VAR, &["ssl.key.location", "ssl.key.pem"]));
        }
        set
    }

    /// The timings positive and the poll size at least 1.
    fn check_numbers(&self) -> Result<(), EventStoreError> {
        if self.admin_timeout.is_zero() {
            return Err(EventStoreError::Invalid(
                "the Kafka admin timeout (SNODRA_KAFKA_ADMIN_TIMEOUT_MS) must be positive".into(),
            ));
        }
        if self.status_refresh.is_zero() {
            return Err(EventStoreError::Invalid(
                "the Kafka status refresh (SNODRA_KAFKA_STATUS_REFRESH_MS) must be positive".into(),
            ));
        }
        if self.max_poll_records == 0 {
            return Err(EventStoreError::Invalid(
                "the Kafka max poll records (SNODRA_KAFKA_MAX_POLL_RECORDS) must be at least 1"
                    .into(),
            ));
        }
        Ok(())
    }

    /// The subset's values and pairs, and its clash with the pass-through set in code.
    fn check_subset(&self) -> Result<(), EventStoreError> {
        let invalid = |m: String| Err(EventStoreError::Invalid(m));
        if let Some(p) = &self.security_protocol
            && !SECURITY_PROTOCOLS.contains(&p.trim().to_ascii_uppercase().as_str())
        {
            return invalid(format!(
                "{PROTOCOL_VAR} is '{p}': one of {}",
                SECURITY_PROTOCOLS.join(", ")
            ));
        }
        if let Some(m) = &self.sasl_mechanism
            && !SASL_MECHANISMS.contains(&m.trim().to_ascii_uppercase().as_str())
        {
            return invalid(format!(
                "{MECHANISM_VAR} is '{m}': one of {}",
                SASL_MECHANISMS.join(", ")
            ));
        }
        match (self.sasl_username.is_some(), self.sasl_password.is_some()) {
            (true, false) => {
                return invalid(format!(
                    "{USERNAME_VAR} is set but neither {PASSWORD_VAR} nor {PASSWORD_FILE_VAR} is: a SASL user needs its password"
                ));
            }
            (false, true) => {
                return invalid(format!(
                    "{PASSWORD_VAR} / {PASSWORD_FILE_VAR} is set but {USERNAME_VAR} is not: a SASL password needs its user"
                ));
            }
            _ => {}
        }
        if self.sasl_username.is_some() && self.sasl_mechanism.is_none() {
            return invalid(format!(
                "{USERNAME_VAR} is set but {MECHANISM_VAR} is not: name the mechanism ({})",
                SASL_MECHANISMS.join(", ")
            ));
        }
        match (
            self.tls_client_cert_file.is_some(),
            self.tls_client_key_file.is_some(),
        ) {
            (true, false) => {
                return invalid(format!(
                    "{CERT_VAR} is set but {KEY_VAR} is not: a client certificate needs its key"
                ));
            }
            (false, true) => {
                return invalid(format!(
                    "{KEY_VAR} is set but {CERT_VAR} is not: a client key needs its certificate"
                ));
            }
            _ => {}
        }
        let clashes: Vec<String> = self
            .subset_set()
            .into_iter()
            .flat_map(|(setting, keys)| {
                keys.iter()
                    .filter(|key| {
                        [
                            &self.properties,
                            &self.producer_properties,
                            &self.consumer_properties,
                        ]
                        .iter()
                        .any(|p| p.contains_key(**key))
                    })
                    .map(move |key| {
                        format!("{setting} and the property {key} are both set: set the client setting once")
                    })
            })
            .collect();
        if !clashes.is_empty() {
            return invalid(clashes.join("; "));
        }
        Ok(())
    }

    /// The properties of the producer: the subset's, every client's, then the producer's own.
    pub(crate) fn producer(&self) -> HashMap<String, String> {
        let mut all = self.security();
        all.extend(self.properties.clone());
        all.extend(self.producer_properties.clone());
        all
    }

    /// The properties of a consumer: the subset's, every client's, then the consumers' own.
    pub(crate) fn consumer(&self) -> HashMap<String, String> {
        let mut all = self.security();
        all.extend(self.properties.clone());
        all.extend(self.consumer_properties.clone());
        all
    }

    /// The timings and the poll size of the subscriptions and the admins.
    pub(crate) fn timings(&self) -> Timings {
        Timings {
            admin_timeout: self.admin_timeout,
            status_refresh: self.status_refresh,
            max_poll_records: self.max_poll_records,
        }
    }

    fn validate(&self) -> Result<(), EventStoreError> {
        if self.bootstrap_servers.trim().is_empty() {
            return Err(EventStoreError::Invalid(
                "the Kafka bootstrap servers are empty".into(),
            ));
        }
        self.check_numbers()?;
        self.check_subset()?;
        external::reject_fixed_keys("the Kafka properties", &self.consumer())
            .and_then(|()| {
                external::reject_fixed_keys("the Kafka producer properties", &self.producer())
            })
            .and_then(|()| reject_tls_without_feature(&self.producer()))
            .and_then(|()| reject_tls_without_feature(&self.consumer()))
            .and_then(|()| self.browse.validate())
            .map_err(EventStoreError::Invalid)
    }
}

/// What a subscription and an admin need of the configuration besides the properties.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Timings {
    pub admin_timeout: Duration,
    pub status_refresh: Duration,
    pub max_poll_records: u32,
}

impl Default for Timings {
    fn default() -> Timings {
        Timings {
            admin_timeout: DEFAULT_ADMIN_TIMEOUT,
            status_refresh: DEFAULT_STATUS_REFRESH,
            max_poll_records: DEFAULT_MAX_POLL_RECORDS,
        }
    }
}

/// The content of the file `path` (`name` set it), trimmed; a file that cannot be read or is empty
/// names the variable and the path, never the content.
fn read_secret(path: &str, name: &str) -> Result<String, String> {
    let content = std::fs::read_to_string(path)
        .map_err(|e| format!("{name} {path} cannot be read: {}", e.kind()))?;
    let content = content.trim();
    if content.is_empty() {
        return Err(format!("{name} {path} is empty"));
    }
    Ok(content.to_string())
}

impl std::fmt::Debug for KafkaConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KafkaConfig")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("properties", &names(&self.properties))
            .field("producer_properties", &names(&self.producer_properties))
            .field("consumer_properties", &names(&self.consumer_properties))
            .field("security_protocol", &self.security_protocol)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("sasl_username", &self.sasl_username)
            .field(
                "sasl_password",
                &self.sasl_password.as_ref().map(|_| "<hidden>"),
            )
            .field("tls_ca_file", &self.tls_ca_file)
            .field("tls_client_cert_file", &self.tls_client_cert_file)
            .field("tls_client_key_file", &self.tls_client_key_file)
            .field("admin_timeout", &self.admin_timeout)
            .field("status_refresh", &self.status_refresh)
            .field("max_poll_records", &self.max_poll_records)
            .field("browse", &self.browse)
            .finish()
    }
}

/// The names of `properties`, sorted (what `Debug` shows of them: never a value).
pub(crate) fn names(properties: &HashMap<String, String>) -> Vec<&str> {
    let mut names: Vec<&str> = properties.keys().map(String::as_str).collect();
    names.sort_unstable();
    names
}

/// The property a `SNODRA_KAFKA_PROPERTY_<NAME>` variable sets: `<NAME>` in lower case, `__` a
/// literal `_`, `_` a `.`; `None` for any other variable or an empty name.
fn property_name(variable: &str) -> Option<String> {
    let name = variable.strip_prefix(PROPERTY_PREFIX)?;
    if name.is_empty() {
        return None;
    }
    Some(
        name.to_ascii_lowercase()
            .split("__")
            .map(|part| part.replace('_', "."))
            .collect::<Vec<_>>()
            .join("_"),
    )
}

/// Whether this build can speak TLS to Kafka (the cargo feature `ssl`).
pub const TLS_SUPPORTED: bool = cfg!(feature = "ssl");

/// Refuses `security.protocol` `SSL` or `SASL_SSL` in a build without the feature `ssl`.
pub(crate) fn reject_tls_without_feature(
    properties: &HashMap<String, String>,
) -> Result<(), String> {
    let asks_tls = properties
        .get("security.protocol")
        .is_some_and(|p| p.eq_ignore_ascii_case("ssl") || p.eq_ignore_ascii_case("sasl_ssl"));
    if asks_tls && !TLS_SUPPORTED {
        return Err(
            "security.protocol asks for TLS, but snodra-messaging-kafka was built without its \
             `ssl` feature: enable it (snodra-messaging-kafka = { ..., features = [\"ssl\"] })"
                .into(),
        );
    }
    Ok(())
}

/// The Kafka event store: one producer shared by every publish; each subscription and each admin
/// gets a consumer of its own, and each browser call too.
pub struct KafkaEventStore {
    config: KafkaConfig,
    producer: FutureProducer,
    browser: Arc<KafkaBrowser>,
}

impl KafkaEventStore {
    /// Creates the producer (nothing connects before the first call). `Invalid` for empty
    /// bootstrap servers, a property that is one of [`FIXED_KEYS`] or browse settings without a
    /// topic or with a zero bound, `Failed` when librdkafka refuses the settings.
    pub fn new(config: KafkaConfig) -> Result<KafkaEventStore, EventStoreError> {
        config.validate()?;
        let producer = publish::producer(&config)?;
        let browser = Arc::new(KafkaBrowser::new(
            &config.bootstrap_servers,
            config.consumer(),
            config.browse.clone(),
        ));
        Ok(KafkaEventStore {
            config,
            producer,
            browser,
        })
    }
}

/// The consumer settings every client of the store starts from: the extra `properties`, then the
/// fixed keys (`bootstrap.servers`, `group.id`, no auto commit) on top.
pub(crate) fn consumer_config(
    bootstrap_servers: &str,
    group: &str,
    properties: &HashMap<String, String>,
) -> ClientConfig {
    let mut config = ClientConfig::new();
    config.set("auto.offset.reset", "earliest");
    for (k, v) in properties {
        config.set(k, v);
    }
    config
        .set("bootstrap.servers", bootstrap_servers)
        .set("group.id", group)
        .set("enable.auto.commit", "false");
    config
}

/// An empty subscription name or source is invalid (every add-on's text).
fn needs_name_and_source(spec: &SubscriptionSpec) -> Result<(), EventStoreError> {
    if spec.name.is_empty() || spec.source.is_empty() {
        return Err(EventStoreError::Invalid(
            "a subscription needs a name and a source".into(),
        ));
    }
    Ok(())
}

pub(crate) fn failed(e: impl std::fmt::Display) -> EventStoreError {
    EventStoreError::Failed(format!("kafka: {e}"))
}

impl EventStore for KafkaEventStore {
    fn name(&self) -> &'static str {
        NAME
    }

    fn capabilities(&self) -> &[Capability] {
        &CAPABILITIES
    }

    fn publish<'a>(
        &'a self,
        event: &'a OutgoingEvent,
    ) -> BoxFuture<'a, Result<(), EventStoreError>> {
        Box::pin(publish::send(&self.producer, event))
    }

    fn subscribe(
        &self,
        spec: SubscriptionSpec,
    ) -> BoxFuture<'_, Result<Box<dyn Subscription>, EventStoreError>> {
        Box::pin(async move {
            needs_name_and_source(&spec)?;
            let subscription = KafkaSubscription::join(
                &self.config.bootstrap_servers,
                &spec.name,
                &spec.source,
                &self.config.consumer(),
                true,
                self.config.timings(),
            )?;
            Ok(Box::new(subscription) as Box<dyn Subscription>)
        })
    }

    fn admin(
        &self,
        spec: &SubscriptionSpec,
    ) -> Result<Box<dyn SubscriptionAdmin>, EventStoreError> {
        needs_name_and_source(spec)?;
        Ok(Box::new(KafkaAdmin::new(
            &self.config.bootstrap_servers,
            &spec.name,
            &spec.source,
            &self.config.consumer(),
            self.config.admin_timeout,
        )?))
    }

    /// Offsets by value; a position that is not a canonical decimal offset (a sign, a leading
    /// zero, above 2^63-1, not a number) is invalid.
    fn compare(&self, a: &str, b: &str) -> Result<Ordering, EventStoreError> {
        snodra_messaging::event_store::compare_offsets(a, b)
    }

    fn browser(&self) -> Option<Arc<dyn EventBrowser>> {
        Some(Arc::clone(&self.browser) as Arc<dyn EventBrowser>)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn offsets_compare_by_value_and_any_other_text_is_invalid() {
        let store = KafkaEventStore::new(KafkaConfig::new("127.0.0.1:1")).unwrap();
        assert_eq!(store.compare("9", "10"), Ok(Ordering::Less));
        assert_eq!(store.compare("10", "9"), Ok(Ordering::Greater));
        assert_eq!(store.compare("7", "7"), Ok(Ordering::Equal));
        assert_eq!(store.compare("0", "0"), Ok(Ordering::Equal));
        for bad in ["x", "007", "+5", "-1", "", "00", "9223372036854775808"] {
            assert!(
                matches!(store.compare("7", bad), Err(EventStoreError::Invalid(_))),
                "{bad}"
            );
            assert!(
                matches!(store.compare(bad, "7"), Err(EventStoreError::Invalid(_))),
                "{bad}"
            );
        }
    }

    /// An empty name or source is invalid on every add-on: a subscribe and an admin.
    #[tokio::test]
    async fn an_empty_name_or_source_is_invalid() {
        let store = KafkaEventStore::new(KafkaConfig::new("127.0.0.1:1")).unwrap();
        for (name, source) in [("", "snodra.events"), ("svc.p", ""), ("", "")] {
            let spec = SubscriptionSpec {
                name: name.into(),
                source: source.into(),
            };
            assert!(
                matches!(store.subscribe(spec.clone()).await.err(),
                    Some(EventStoreError::Invalid(m)) if m == "a subscription needs a name and a source"),
                "subscribe {name:?} {source:?}"
            );
            assert!(
                matches!(store.admin(&spec).err(),
                    Some(EventStoreError::Invalid(m)) if m == "a subscription needs a name and a source"),
                "admin {name:?} {source:?}"
            );
        }
    }

    #[test]
    fn the_store_declares_all_four_capabilities() {
        let store = KafkaEventStore::new(KafkaConfig::new("127.0.0.1:1")).unwrap();
        assert_eq!(store.name(), "kafka");
        assert_eq!(store.capabilities(), Capability::ALL);
        assert!(store.browser().is_some(), "browse: a browser");
    }

    #[test]
    fn properties_come_from_the_environment_by_name() {
        assert_eq!(
            property_name("SNODRA_KAFKA_PROPERTY_SECURITY_PROTOCOL").as_deref(),
            Some("security.protocol")
        );
        assert_eq!(
            property_name("SNODRA_KAFKA_PROPERTY_SASL_MECHANISM").as_deref(),
            Some("sasl.mechanism")
        );
        assert_eq!(
            property_name("SNODRA_KAFKA_PROPERTY_LOG__LEVEL").as_deref(),
            Some("log_level")
        );
        assert_eq!(property_name("SNODRA_KAFKA_PROPERTY_"), None);
        assert_eq!(property_name("SNODRA_KAFKA_BOOTSTRAP_SERVERS"), None);
        let vars = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect::<Vec<_>>()
        };
        let config = KafkaConfig::from_vars(vars(&[
            ("SNODRA_KAFKA_BOOTSTRAP_SERVERS", "k1:9092"),
            ("SNODRA_KAFKA_PROPERTY_SASL_USERNAME", "svc"),
            ("SNODRA_KAFKA_PROPERTY_SASL_PASSWORD", "s3cr3t-value"),
            ("PATH", "/bin"),
        ]))
        .unwrap();
        assert_eq!(config.bootstrap_servers, "k1:9092");
        assert_eq!(config.properties["sasl.username"], "svc");
        assert_eq!(config.properties["sasl.password"], "s3cr3t-value");
        assert_eq!(config.properties.len(), 2);
        // A fixed key from the environment is refused when the store opens.
        let fixed =
            KafkaConfig::from_vars(vars(&[("SNODRA_KAFKA_PROPERTY_GROUP_ID", "x")])).unwrap();
        assert!(matches!(
            KafkaEventStore::new(fixed).err(),
            Some(EventStoreError::Invalid(m)) if m.contains("group.id")
        ));
    }

    /// `partitioner` is a producer property: from the environment it reaches the producer only
    /// (a consumer would log it as ignored).
    #[test]
    fn the_partitioner_from_the_environment_reaches_the_producer_only() {
        let config = KafkaConfig::from_vars([
            (
                "SNODRA_KAFKA_PROPERTY_PARTITIONER".to_string(),
                "fnv1a".to_string(),
            ),
            (
                "SNODRA_KAFKA_PROPERTY_SASL_USERNAME".to_string(),
                "svc".to_string(),
            ),
        ])
        .unwrap();
        assert_eq!(config.producer()["partitioner"], "fnv1a");
        assert!(!config.consumer().contains_key("partitioner"));
        assert!(!config.properties.contains_key("partitioner"));
        assert_eq!(config.consumer()["sasl.username"], "svc");
    }

    #[test]
    fn debug_shows_property_names_never_values() {
        let config = KafkaConfig::new("h:1")
            .property("sasl.password", "s3cr3t-value")
            .producer_property("ssl.key.password", "other-s3cr3t")
            .consumer_property("sasl.username", "svc-user");
        let shown = format!("{config:?}");
        assert!(shown.contains("sasl.password") && shown.contains("ssl.key.password"));
        for value in ["s3cr3t-value", "other-s3cr3t", "svc-user"] {
            assert!(!shown.contains(value), "{shown}");
        }
        let source = ExternalSource {
            properties: HashMap::from([("sasl.password".to_string(), "s3cr3t-value".to_string())]),
            ..ExternalSource::new("partner.topic")
        };
        assert!(!format!("{source:?}").contains("s3cr3t-value"));
    }

    /// Without the `ssl` feature, asking for TLS fails at open, naming the feature.
    #[cfg(not(feature = "ssl"))]
    #[test]
    fn tls_without_the_feature_is_refused_at_open() {
        for protocol in ["SSL", "sasl_ssl"] {
            let config = KafkaConfig::new("h:1").property("security.protocol", protocol);
            for refused in [
                KafkaEventStore::new(config.clone()).err(),
                KafkaBrowser::open(&config).err(),
            ] {
                assert!(
                    matches!(&refused, Some(EventStoreError::Invalid(m)) if m.contains("`ssl` feature")),
                    "{protocol}: {refused:?}"
                );
            }
        }
        assert!(
            KafkaEventStore::new(
                KafkaConfig::new("h:1").property("security.protocol", "PLAINTEXT")
            )
            .is_ok()
        );
    }

    /// With it, a TLS configuration opens (librdkafka accepts `security.protocol=SSL`).
    #[cfg(feature = "ssl")]
    #[test]
    fn tls_with_the_feature_opens() {
        let config = KafkaConfig::new("h:1").property("security.protocol", "SSL");
        assert!(KafkaEventStore::new(config.clone()).is_ok());
        assert!(KafkaBrowser::open(&config).is_ok());
    }

    #[test]
    fn a_browser_opens_alone_and_checks_its_configuration() {
        let browser = KafkaBrowser::open(&KafkaConfig::new("127.0.0.1:1")).expect("a browser");
        let _as_trait: Arc<dyn EventBrowser> = Arc::new(browser);
        assert!(matches!(
            KafkaBrowser::open(&KafkaConfig::new(" ")).err(),
            Some(EventStoreError::Invalid(_))
        ));
        assert!(matches!(
            KafkaBrowser::open(&KafkaConfig::new("h:1").consumer_property("group.id", "x")).err(),
            Some(EventStoreError::Invalid(_))
        ));
    }

    #[test]
    fn a_fixed_property_or_empty_servers_are_refused() {
        let refused = KafkaEventStore::new(KafkaConfig::new("h:1").property("group.id", "x"))
            .err()
            .expect("group.id is fixed");
        assert!(matches!(&refused, EventStoreError::Invalid(m) if m.contains("group.id")));
        assert!(matches!(
            KafkaEventStore::new(KafkaConfig::new(" ")),
            Err(EventStoreError::Invalid(_))
        ));
        let no_topic = KafkaConfig::new("h:1").browse(BrowseSettings {
            sources: vec![],
            ..BrowseSettings::default()
        });
        assert!(matches!(
            KafkaEventStore::new(no_topic),
            Err(EventStoreError::Invalid(_))
        ));
    }

    #[test]
    fn each_client_gets_the_common_properties_and_its_own_only() {
        let config = KafkaConfig::new("h:1")
            .property("security.protocol", "SSL")
            .producer_property("linger.ms", "5")
            .consumer_property("session.timeout.ms", "30000");
        let producer = config.producer();
        assert_eq!(
            producer.get("security.protocol").map(String::as_str),
            Some("SSL")
        );
        assert_eq!(producer.get("linger.ms").map(String::as_str), Some("5"));
        assert!(!producer.contains_key("session.timeout.ms"));
        let consumer = config.consumer();
        assert_eq!(
            consumer.get("security.protocol").map(String::as_str),
            Some("SSL")
        );
        assert_eq!(
            consumer.get("session.timeout.ms").map(String::as_str),
            Some("30000")
        );
        assert!(!consumer.contains_key("linger.ms"));
        assert!(
            KafkaEventStore::new(KafkaConfig::new("h:1").consumer_property("group.id", "x"))
                .is_err()
        );
    }

    fn env(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn refusal(pairs: &[(&str, &str)]) -> String {
        match KafkaConfig::from_vars(env(pairs)) {
            Err(EventStoreError::Invalid(m)) => m,
            other => panic!("{pairs:?}: {other:?}"),
        }
    }

    #[test]
    fn the_shared_bootstrap_name_its_default_and_the_old_name() {
        assert_eq!(
            KafkaConfig::from_vars(env(&[])).unwrap().bootstrap_servers,
            "broker:19092"
        );
        assert_eq!(KafkaConfig::new("k:9").bootstrap_servers, "k:9");
        assert_eq!(
            KafkaConfig::from_vars(env(&[("SNODRA_KAFKA_BOOTSTRAP_SERVERS", " k1:9092 ")]))
                .unwrap()
                .bootstrap_servers,
            "k1:9092"
        );
        // Blank is unset.
        assert_eq!(
            KafkaConfig::from_vars(env(&[("SNODRA_KAFKA_BOOTSTRAP_SERVERS", " ")]))
                .unwrap()
                .bootstrap_servers,
            "broker:19092"
        );
        for pairs in [
            vec![("SNODRA_KAFKA_BOOTSTRAP", "k1:9092")],
            vec![
                ("SNODRA_KAFKA_BOOTSTRAP", "k1:9092"),
                ("SNODRA_KAFKA_BOOTSTRAP_SERVERS", "k1:9092"),
            ],
        ] {
            let m = refusal(&pairs);
            assert!(
                m.contains(
                    "SNODRA_KAFKA_BOOTSTRAP is no longer read, use SNODRA_KAFKA_BOOTSTRAP_SERVERS"
                ),
                "{m}"
            );
        }
    }

    #[test]
    fn the_timings_and_the_poll_size_have_their_shared_names_and_defaults() {
        let c = KafkaConfig::from_vars(env(&[])).unwrap();
        assert_eq!(c.admin_timeout, Duration::from_secs(10));
        assert_eq!(c.status_refresh, Duration::from_secs(1));
        assert_eq!(c.max_poll_records, 100);
        let c = KafkaConfig::from_vars(env(&[
            ("SNODRA_KAFKA_ADMIN_TIMEOUT_MS", "2500"),
            ("SNODRA_KAFKA_STATUS_REFRESH", "3s"),
            ("SNODRA_KAFKA_MAX_POLL_RECORDS", "7"),
        ]))
        .unwrap();
        assert_eq!(c.admin_timeout, Duration::from_millis(2500));
        assert_eq!(c.status_refresh, Duration::from_secs(3));
        assert_eq!(c.max_poll_records, 7);
        // Review Focus 2: both forms, even agreeing.
        let m = refusal(&[
            ("SNODRA_KAFKA_STATUS_REFRESH_MS", "1000"),
            ("SNODRA_KAFKA_STATUS_REFRESH", "1s"),
        ]);
        assert!(
            m.contains(
                "SNODRA_KAFKA_STATUS_REFRESH_MS and SNODRA_KAFKA_STATUS_REFRESH are both set"
            ),
            "{m}"
        );
        for (name, value) in [
            ("SNODRA_KAFKA_ADMIN_TIMEOUT_MS", "0"),
            ("SNODRA_KAFKA_STATUS_REFRESH_MS", "0"),
            ("SNODRA_KAFKA_MAX_POLL_RECORDS", "0"),
            ("SNODRA_KAFKA_MAX_POLL_RECORDS", "many"),
            ("SNODRA_KAFKA_ADMIN_TIMEOUT", "1.5s"),
        ] {
            let m = refusal(&[(name, value)]);
            assert!(m.contains(name), "{name}={value}: {m}");
        }
    }

    #[test]
    fn the_security_subset_maps_onto_librdkafka() {
        let dir = std::env::temp_dir().join(format!("snodra-kafka-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let password = dir.join("password");
        std::fs::write(&password, "from-the-file\n").unwrap();
        let c = KafkaConfig::from_vars(env(&[
            ("SNODRA_KAFKA_SECURITY_PROTOCOL", "sasl_plaintext"),
            ("SNODRA_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
            ("SNODRA_KAFKA_SASL_USERNAME", "svc"),
            ("SNODRA_KAFKA_SASL_PASSWORD", "inline"),
            (
                "SNODRA_KAFKA_SASL_PASSWORD_FILE",
                password.to_str().unwrap(),
            ),
            ("SNODRA_KAFKA_TLS_CA_FILE", "/etc/kafka/ca.pem"),
            ("SNODRA_KAFKA_TLS_CLIENT_CERT_FILE", "/etc/kafka/client.pem"),
            ("SNODRA_KAFKA_TLS_CLIENT_KEY_FILE", "/etc/kafka/client.key"),
        ]))
        .unwrap();
        for client in [c.producer(), c.consumer()] {
            assert_eq!(client["security.protocol"], "SASL_PLAINTEXT");
            assert_eq!(client["sasl.mechanism"], "SCRAM-SHA-512");
            assert_eq!(client["sasl.username"], "svc");
            assert_eq!(client["sasl.password"], "from-the-file", "the file wins");
            assert_eq!(client["ssl.ca.location"], "/etc/kafka/ca.pem");
            assert_eq!(client["ssl.certificate.location"], "/etc/kafka/client.pem");
            assert_eq!(client["ssl.key.location"], "/etc/kafka/client.key");
        }
        let shown = format!("{c:?}");
        assert!(
            !shown.contains("inline") && !shown.contains("from-the-file"),
            "{shown}"
        );
        // Unset, nothing: the client's own default.
        let plain = KafkaConfig::from_vars(env(&[])).unwrap();
        assert!(!plain.consumer().contains_key("security.protocol"));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn a_subset_value_outside_its_list_or_an_incomplete_pair_is_refused() {
        let m = refusal(&[("SNODRA_KAFKA_SECURITY_PROTOCOL", "TLS")]);
        assert!(
            m.contains("SNODRA_KAFKA_SECURITY_PROTOCOL") && m.contains("SASL_SSL"),
            "{m}"
        );
        let m = refusal(&[("SNODRA_KAFKA_SASL_MECHANISM", "GSSAPI")]);
        assert!(m.contains("SNODRA_KAFKA_SASL_MECHANISM"), "{m}");
        for (pairs, set, needs) in [
            (
                vec![
                    ("SNODRA_KAFKA_SASL_USERNAME", "svc"),
                    ("SNODRA_KAFKA_SASL_MECHANISM", "PLAIN"),
                ],
                "SNODRA_KAFKA_SASL_USERNAME",
                "SNODRA_KAFKA_SASL_PASSWORD",
            ),
            (
                vec![("SNODRA_KAFKA_SASL_PASSWORD", "x")],
                "SNODRA_KAFKA_SASL_PASSWORD",
                "SNODRA_KAFKA_SASL_USERNAME",
            ),
            (
                vec![
                    ("SNODRA_KAFKA_SASL_USERNAME", "svc"),
                    ("SNODRA_KAFKA_SASL_PASSWORD", "x"),
                ],
                "SNODRA_KAFKA_SASL_USERNAME",
                "SNODRA_KAFKA_SASL_MECHANISM",
            ),
            (
                vec![("SNODRA_KAFKA_TLS_CLIENT_CERT_FILE", "/c.pem")],
                "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE",
                "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE",
            ),
            (
                vec![("SNODRA_KAFKA_TLS_CLIENT_KEY_FILE", "/c.key")],
                "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE",
                "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE",
            ),
        ] {
            let m = refusal(&pairs);
            assert!(m.contains(set) && m.contains(needs), "{pairs:?}: {m}");
        }
        // A mechanism alone, or a CA file alone, is complete.
        assert!(KafkaConfig::from_vars(env(&[("SNODRA_KAFKA_SASL_MECHANISM", "PLAIN")])).is_ok());
        assert!(KafkaConfig::from_vars(env(&[("SNODRA_KAFKA_TLS_CA_FILE", "/ca.pem")])).is_ok());
        // A password file that cannot be read names the variable, never a value.
        let m = refusal(&[
            ("SNODRA_KAFKA_SASL_MECHANISM", "PLAIN"),
            ("SNODRA_KAFKA_SASL_USERNAME", "svc"),
            (
                "SNODRA_KAFKA_SASL_PASSWORD_FILE",
                "/no/such/snodra/password",
            ),
        ]);
        assert!(m.contains("SNODRA_KAFKA_SASL_PASSWORD_FILE"), "{m}");
    }

    #[test]
    fn a_subset_setting_and_the_same_client_key_in_the_pass_through_are_refused_naming_both() {
        for (subset, key, property) in [
            (
                ("SNODRA_KAFKA_SECURITY_PROTOCOL", "SSL"),
                "security.protocol",
                "SNODRA_KAFKA_PROPERTY_SECURITY_PROTOCOL",
            ),
            (
                ("SNODRA_KAFKA_SASL_MECHANISM", "PLAIN"),
                "sasl.mechanisms",
                "SNODRA_KAFKA_PROPERTY_SASL_MECHANISMS",
            ),
            (
                ("SNODRA_KAFKA_TLS_CA_FILE", "/ca.pem"),
                "ssl.ca.pem",
                "SNODRA_KAFKA_PROPERTY_SSL_CA_PEM",
            ),
        ] {
            // Even when they agree.
            let m = refusal(&[subset, (property, subset.1)]);
            assert!(m.contains(subset.0) && m.contains(property), "{m}");
            // The same key set in code.
            let mut c = KafkaConfig::from_vars(env(&[subset])).unwrap();
            c = c.consumer_property(key, "x");
            let m = match c.validate() {
                Err(EventStoreError::Invalid(m)) => m,
                other => panic!("{other:?}"),
            };
            assert!(m.contains(subset.0) && m.contains(key), "{m}");
        }
        let m = refusal(&[
            ("SNODRA_KAFKA_SASL_MECHANISM", "PLAIN"),
            ("SNODRA_KAFKA_SASL_USERNAME", "svc"),
            ("SNODRA_KAFKA_SASL_PASSWORD", "x"),
            ("SNODRA_KAFKA_PROPERTY_SASL_PASSWORD", "x"),
        ]);
        assert!(
            m.contains("SNODRA_KAFKA_SASL_PASSWORD")
                && m.contains("SNODRA_KAFKA_PROPERTY_SASL_PASSWORD"),
            "{m}"
        );
    }

    /// A clash names the subset variable that sets the clashing key, not its group's first one.
    #[test]
    fn a_clash_names_the_subset_variable_of_the_clashing_key() {
        let m = refusal(&[
            ("SNODRA_KAFKA_SASL_MECHANISM", "PLAIN"),
            ("SNODRA_KAFKA_SASL_USERNAME", "svc"),
            ("SNODRA_KAFKA_SASL_PASSWORD", "x"),
            ("SNODRA_KAFKA_PROPERTY_SASL_PASSWORD", "x"),
        ]);
        assert!(
            m.contains("SNODRA_KAFKA_SASL_PASSWORD and SNODRA_KAFKA_PROPERTY_SASL_PASSWORD"),
            "{m}"
        );
        assert!(!m.contains("SNODRA_KAFKA_SASL_USERNAME and"), "{m}");
        let m = refusal(&[
            ("SNODRA_KAFKA_TLS_CLIENT_CERT_FILE", "/c.pem"),
            ("SNODRA_KAFKA_TLS_CLIENT_KEY_FILE", "/k.pem"),
            ("SNODRA_KAFKA_PROPERTY_SSL_KEY_LOCATION", "/other.pem"),
        ]);
        assert!(
            m.contains(
                "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE and SNODRA_KAFKA_PROPERTY_SSL_KEY_LOCATION"
            ),
            "{m}"
        );
        // In code: the field's variable is named too.
        let mut c = KafkaConfig::from_vars(env(&[
            ("SNODRA_KAFKA_TLS_CLIENT_CERT_FILE", "/c.pem"),
            ("SNODRA_KAFKA_TLS_CLIENT_KEY_FILE", "/k.pem"),
        ]))
        .unwrap();
        c = c.property("ssl.key.location", "/other.pem");
        let m = match c.validate() {
            Err(EventStoreError::Invalid(m)) => m,
            other => panic!("{other:?}"),
        };
        assert!(
            m.contains("SNODRA_KAFKA_TLS_CLIENT_KEY_FILE and the property ssl.key.location"),
            "{m}"
        );
    }

    /// Review Focus 3 on the add-on: a blank variable is unset.
    #[test]
    fn a_blank_kafka_variable_is_unset() {
        let c = KafkaConfig::from_vars(env(&[
            ("SNODRA_KAFKA_SECURITY_PROTOCOL", ""),
            ("SNODRA_KAFKA_SASL_USERNAME", " "),
            ("SNODRA_KAFKA_PROPERTY_LINGER_MS", " "),
            ("SNODRA_KAFKA_MAX_POLL_RECORDS", ""),
        ]))
        .unwrap();
        assert_eq!(c.security_protocol, None);
        assert_eq!(c.sasl_username, None);
        assert!(c.properties.is_empty());
        assert_eq!(c.max_poll_records, 100);
    }
}
