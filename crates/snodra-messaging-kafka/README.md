<p align="center">
  <img alt="Snodra Messaging for Rust mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-rs/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-kafka</h1>

<p align="center">
  The Kafka event store for the Snodra messaging suite, and a reader of a partner's Kafka topic.
</p>

<p align="center">
  <a href="https://crates.io/crates/snodra-messaging-kafka"><img alt="crates.io" src="https://img.shields.io/crates/v/snodra-messaging-kafka"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/kafka-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-rs/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The Kafka event-store add-on of `snodra-messaging`: `KafkaEventStore` implements the core's `EventStore` on Apache
Kafka, on the layout the published
[Kafka wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules) fix, so a
record any official Snodra library writes is read here and the other way round. `KafkaBrowser` is its event browser,
and `KafkaExternalSource` reads a partner's own topic into the service's events.

## Install

```toml
[dependencies]
snodra-messaging-kafka = "0.18"
```

It needs Rust 1.99 or later and depends on `snodra-messaging` of the same version and on `rdkafka`, which builds
librdkafka from source (CMake and a C toolchain at build time). TLS to Kafka needs the crate's feature `ssl`
(`features = ["ssl"]`), which builds librdkafka with a vendored, statically linked OpenSSL: no system OpenSSL at run
time, so a distroless image works.

## Usage

```rust,no_run
use std::sync::Arc;

use snodra_messaging::store::MessageStore;
use snodra_messaging::{Config, MessagingError, SnodraMessaging};
use snodra_messaging_kafka::{KafkaConfig, KafkaEventStore};

# async fn run(store: Arc<dyn MessageStore>) -> Result<(), MessagingError> {
// SNODRA_KAFKA_BOOTSTRAP_SERVERS, the shared security subset and SNODRA_KAFKA_PROPERTY_*;
// nothing connects before the first call.
let events = KafkaEventStore::new(KafkaConfig::from_env()?)?;
let app = SnodraMessaging::builder(Config::from_env()?)
    .await?
    .event_store(Arc::new(events)) // where the relay publishes and the processors read
    .store(store) // the message store: the outbox and the processed-event markers
    .start()
    .await?;
# Ok(())
# }
```

### Settings

`KafkaConfig::from_env()` reads the variables every Snodra library shares
([configuration](https://snodra.damoreira.com/docs/library-authors/configuration/#kafka-add-on)):

| Variable | Default | Sets |
|---|---|---|
| `SNODRA_KAFKA_BOOTSTRAP_SERVERS` | `broker:19092` | `bootstrap.servers` (`SNODRA_KAFKA_BOOTSTRAP` is refused, naming it) |
| `SNODRA_KAFKA_SECURITY_PROTOCOL` | none | `security.protocol`: `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` |
| `SNODRA_KAFKA_SASL_MECHANISM` | none | `sasl.mechanism`: `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `SNODRA_KAFKA_SASL_USERNAME`, `SNODRA_KAFKA_SASL_PASSWORD` (or `_PASSWORD_FILE`, which wins) | none | `sasl.username`, `sasl.password` |
| `SNODRA_KAFKA_TLS_CA_FILE` | none | `ssl.ca.location` |
| `SNODRA_KAFKA_TLS_CLIENT_CERT_FILE`, `SNODRA_KAFKA_TLS_CLIENT_KEY_FILE` | none | `ssl.certificate.location`, `ssl.key.location` |
| `SNODRA_KAFKA_ADMIN_TIMEOUT_MS` (or `SNODRA_KAFKA_ADMIN_TIMEOUT=10s`) | 10 s | the most one call to the brokers waits (a reset's calls, a status refresh's offsets) |
| `SNODRA_KAFKA_STATUS_REFRESH_MS` (or `SNODRA_KAFKA_STATUS_REFRESH=1s`) | 1 s | how often a subscription refreshes the offsets its lag is counted against |
| `SNODRA_KAFKA_MAX_POLL_RECORDS` | 100 | the records a subscription keeps fetched ahead per partition (`queued.min.messages`) |

A security variable left unset sets nothing: librdkafka's default applies. An incomplete pair fails at startup naming
what is set and what it needs (a user without a password or a mechanism, a password without a user, a certificate
without its key or the reverse), and so does a security variable together with the same librdkafka key in the
pass-through (`SNODRA_KAFKA_PROPERTY_SECURITY_PROTOCOL` with `SNODRA_KAFKA_SECURITY_PROTOCOL`, even when they agree).
A blank variable is unset.

The pass-through is every `SNODRA_KAFKA_PROPERTY_<NAME>`: a librdkafka property for every client the store creates,
its name the `<NAME>` in lower case with `_` standing for `.` and `__` for a literal `_`
(`SNODRA_KAFKA_PROPERTY_LINGER_MS=5` is `linger.ms`). In code, the `KafkaConfig` fields set the shared settings, and
`KafkaConfig::property`, `producer_property` and `consumer_property` add one for every client, the producer only or
the consumers only; a later one of the same name wins, and the keys the store fixes itself (`FIXED_KEYS`: the servers,
the group, the deserializers, auto-commit) are refused when the store or browser opens. `KafkaConfig::browse` sets the
browser's topics and bounds. Values never appear in `Debug` output or logs. The source topic and the dead-letter mode
are the core `Config`'s (`SNODRA_EVENTS_SOURCE`, `SNODRA_EVENTS_DEAD_LETTER_MODE`).

### Guarantees

A source is a topic, a segment one of its partitions and a position an offset (both in decimal); a subscription's
name is its consumer group, `<prefix>.<processor>`.

- One record per event: the value is the event's JSON payload, the key the event's key, and every header a record
  header.
- The producer partitions keys as the Java client's default partitioner does (`murmur2_random`), so one key from any
  publisher lands on one partition and keeps its order there; a `partitioner` producer property chooses another.
- The producer is idempotent (`enable.idempotence`); one send takes at most 40 s.
- The committed offset is the next one to read, after the record was acknowledged; a new group starts at the
  earliest offset. Processed-event markers suppress the redeliveries.
- A dead letter goes to `<topic>.dlt`.

The store declares all four capabilities: `replay` (a reset of a group's offsets, `KafkaAdmin`), `lag` (committed
offsets against the high watermarks, refreshed every second by default), `native-dead-letter` and `browse` (`KafkaBrowser`: search,
one record, the topics, the groups' lag and the tail, read-only, never a group of its own).

### A partner's topic

`KafkaExternalSource` reads a partner's own topic, in a consumer group of its own (`<service>.external.<name>` by
default), from the earliest offset unless its properties say otherwise. It is passed to the builder's `external_source`
under the same name, whatever the service's own event store is:

```rust,no_run
# use serde::{Deserialize, Serialize};
# use snodra_messaging::{Event, MessageSchema, message_type};
# #[derive(Serialize, Deserialize, MessageSchema)]
# struct BannerPrinted { job_id: String }
# message_type!(BannerPrinted, "examples.BannerPrinted");
# impl Event for BannerPrinted {}
# #[derive(Deserialize)]
# struct Notification { job_id: String, delivery_id: String }
use snodra_messaging::external::{ExternalRecord, TranslatedEvent};
use snodra_messaging::{MessagingError, SnodraMessagingBuilder};
use snodra_messaging_kafka::{ExternalSource, KafkaExternalSource};

# fn with_printer(builder: SnodraMessagingBuilder) -> Result<SnodraMessagingBuilder, MessagingError> {
let printer = KafkaExternalSource::new(
    "printer-banner",                                // the source's name: its group and dedupe ids
    ExternalSource::new("printer.banner.events"),    // the partner's topic
    "orders-service",                                // the group: orders-service.external.printer-banner
    "broker:19092",                                  // the cluster, unless the source names its own
)?;
Ok(builder.external_source("printer-banner", printer, |record: &ExternalRecord| {
    // A record that will never parse: InvalidMessage skips it at once.
    let n: Notification = serde_json::from_slice(&record.payload)
        .map_err(|e| MessagingError::InvalidMessage(format!("not a printer notification: {e}")))?;
    Ok(Some(TranslatedEvent::new(&BannerPrinted { job_id: n.job_id }, Some(n.delivery_id))?))
}))
# }
```

Each record is translated and dispatched locally to the service's event handlers and sagas, never republished, once
per dedupe key (`<name>:<partition>:<offset>` by default), and its offset is committed after the dispatch. A record
that keeps failing is retried, then logged and skipped: never a dead letter, never a stopped source. A partner's topic
is never created, whatever the source's properties say.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/kafka-event-store/>; the event-store
contract and the wire rules: <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/>; partner topics
and sagas: <https://snodra.damoreira.com/docs/messaging/rust/sagas/>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/rust/>; the crate's API: <https://docs.rs/snodra-messaging-kafka>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start Apache Kafka and MongoDB through Testcontainers and run the event-store conformance kit against them;
they need Docker:

```sh
cargo test -p snodra-messaging-kafka
```

`SNODRA_KAFKA_TEST_FLAVOUR=redpanda` runs them against Redpanda instead (`apache`, the default, is Apache Kafka), and
`SNODRA_KAFKA_TEST_IMAGE` replaces the flavour's pinned image. The `kafka-compat` workflow runs them against both on
every push to `main` and weekly; the results: <https://snodra.damoreira.com/docs/add-ons/kafka-compatible-brokers/>.

## Releases

Released with every crate of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-rs#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-rs/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
