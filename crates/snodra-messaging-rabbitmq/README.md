<p align="center">
  <img alt="Snodra Messaging for Rust mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-rs/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-rabbitmq</h1>

<p align="center">
  The RabbitMQ Streams event store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://crates.io/crates/snodra-messaging-rabbitmq"><img alt="crates.io" src="https://img.shields.io/crates/v/snodra-messaging-rabbitmq"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/rabbitmq-streams-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-rs/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The RabbitMQ Streams event-store add-on of `snodra-messaging`: `RabbitEventStore` implements the core's `EventStore`
on RabbitMQ 3.13 or later with the stream plugin, through the stream protocol, on the layout the published
[RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
fix, so the streams any official Snodra library writes are read here and the other way round. `RabbitBrowser` is its
event browser.

## Install

```toml
[dependencies]
snodra-messaging-rabbitmq = "0.16"
```

It needs Rust 1.99 or later and depends on `snodra-messaging` of the same version and on the pure-Rust
`rabbitmq-stream-client` (TLS through rustls; no OpenSSL).

## Usage

The library never creates the streams: the source is a super stream, the dead-letter source a plain stream.

```sh
rabbitmq-streams add_super_stream snodra.events --partitions 6
rabbitmqadmin declare queue --name snodra.events.dlt --type stream --durable true
```

```rust,no_run
use std::sync::Arc;

use snodra_messaging::store::MessageStore;
use snodra_messaging::{Config, MessagingError, SnodraMessaging};
use snodra_messaging_rabbitmq::{RabbitConfig, RabbitEventStore};

# async fn run(store: Arc<dyn MessageStore>) -> Result<(), MessagingError> {
// SNODRA_RABBITMQ_*; with a management API, open asks it once whether `replay` can be declared.
let events = RabbitEventStore::open(RabbitConfig::from_env()?).await?;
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

`RabbitConfig::from_env()` reads:

| Variable | Default | Meaning |
|---|---|---|
| `SNODRA_RABBITMQ_HOSTS` | `rabbitmq` | nodes to connect to first, `host` or `host:port`, comma-separated, tried in order |
| `SNODRA_RABBITMQ_PORT` | 5552 (5551 with TLS) | the port of a host given without one |
| `SNODRA_RABBITMQ_VIRTUAL_HOST` | `/` | |
| `SNODRA_RABBITMQ_USERNAME` | `guest` | |
| `SNODRA_RABBITMQ_PASSWORD` / `_PASSWORD_FILE` | `guest` | the password, or a file holding it (the file wins) |
| `SNODRA_RABBITMQ_TLS` | false | TLS (rustls) to every node (`true`/`false`, `on`/`off`, `yes`/`no`, `1`/`0`) |
| `SNODRA_RABBITMQ_TLS_CA_FILE` | none | PEM CA certificates the nodes are verified against; required with TLS |
| `SNODRA_RABBITMQ_LOAD_BALANCER` | false | the hosts are a load balancer: connect through it until it lands on the node needed |
| `SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS` | 30000 (30s) | the longest a publish waits for its confirm |
| `SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS` | 10000 (10s) | the longest one request on a stream connection waits; one that does not answer is replaced |
| `SNODRA_RABBITMQ_STATUS_REFRESH_MS` | 5000 (5s) | how often a subscription reads the end of each active partition |
| `SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES` | 10000 | store a subscription's position every so many acknowledgements... |
| `SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS` | 5000 (5s) | ...or this often, whichever comes first |
| `SNODRA_RABBITMQ_MANAGEMENT_URL` | none | the management API (no credentials in it): declares `replay`, lists live subscriptions |
| `SNODRA_RABBITMQ_MANAGEMENT_USERNAME` / `_PASSWORD` / `_PASSWORD_FILE` | the stream user's | the file wins over the password |
| `SNODRA_RABBITMQ_MANAGEMENT_CA_FILE` | none | PEM CA certificates of an `https` management API |
| `SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS` | 5000 (5s) | the longest one management API request waits |
| `SNODRA_RABBITMQ_KNOWN_SUBSCRIPTIONS` | none | subscription names the browser's lag view always lists |

Each `_MS` duration also takes its unit form, the name without `_MS` (`SNODRA_RABBITMQ_CONFIRM_TIMEOUT=30s`), never
both; a blank variable is unset; every duration is positive.

The source and its dead-letter source are the core `Config`'s (`SNODRA_EVENTS_SOURCE`, `<source>.dlt`). Passwords
never appear in `Debug` output or logs, and the store never connects unverified.

### Guarantees

- **Routing** is the stream clients' hash routing: murmur3 x86_32 of the event's key (else its id), seed 104729,
  unsigned, modulo the partitions in the broker's order, so one key from any publisher lands on one partition and keeps
  its order there.
- **A processor's subscription** `<service>.<processor>` is a single active consumer on every partition stream, so the
  broker spreads the partitions over the instances; every consumer carries the `snodra-member` property.
- **The stored position is the next offset to read**, stored every 10 000 acknowledgements or 5 s and always at a
  hand-over and at close: after a crash up to that much is delivered again, and the processed-event markers skip it.
- **No producer deduplication**: an event the outbox publishes again after a crash is a duplicate, which the markers
  skip. An event over the 1 MiB frame is refused.
- **Capabilities**: `browse`, `lag` and `native-dead-letter` always; `replay` only with the management API (metrics
  collection on), which is the only way to tell that nobody reads a subscription before a reset.
  With the API configured, `RabbitEventStore::new` declares it without asking; `open` asks once, fails when the API
  does not answer, and declares no `replay` when its metrics collection is off.

The bounds when something stalls (a lost node, a connection that stops reading, a slow broker) are in the crate docs.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/rabbitmq-streams-event-store/>; the
event-store contract and the wire rules: <https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/>; the
library's pages: <https://snodra.damoreira.com/docs/messaging/rust/>; the crate's API, with every wire rule and bound:
<https://docs.rs/snodra-messaging-rabbitmq>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start RabbitMQ with the stream plugin through Testcontainers and run the event-store conformance kit
against it, with and without the management API; they need Docker:

```sh
cargo test -p snodra-messaging-rabbitmq
```

## Releases

Released with every crate of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-rs#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-rs/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
