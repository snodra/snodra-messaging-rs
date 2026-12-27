<p align="center">
  <img alt="Snodra Messaging for Rust mascot" src="docs/assets/brand/svg/snodra-messaging.svg" width="160">
</p>

<h1 align="center">Snodra Messaging (Rust)</h1>

<p align="center">
  Commands, queries, events, sagas and event processors for Rust services, routed by Snodra Server and stored in Kafka, RabbitMQ, PostgreSQL, MySQL or MongoDB.
</p>

<p align="center">
  <a href="https://github.com/snodra/snodra-messaging-rs/actions/workflows/ci.yml"><img alt="ci" src="https://github.com/snodra/snodra-messaging-rs/actions/workflows/ci.yml/badge.svg"></a>
  <a href="https://crates.io/crates/snodra-messaging"><img alt="crates.io" src="https://img.shields.io/crates/v/snodra-messaging"></a>
  <img alt="Rust" src="https://img.shields.io/badge/Rust-1.99.1-000000?logo=rust&logoColor=white">
  <img alt="tonic" src="https://img.shields.io/badge/tonic-gRPC-244c5a">
  <a href="https://snodra.damoreira.com/docs/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

One builder that gives a Rust service everything it needs to take part in a Snodra system, with the
same wire protocol and the same stored records as every Snodra library: services written with any of
them are indistinguishable in front of the server and on the event store.

- **Commands and queries** through Snodra Server, with deadlines, retries and streaming queries. A command or unary
  query of a type the service handles itself (a query not registered as shared) is answered in-process by its own
  handler, without the hub; `SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB=true` (`Config::hub_always_route_through_hub`,
  or the builder's `always_route_through_hub(true)`) sends it through the hub like any other request. A service
  without a hub (`SNODRA_SERVER_ENABLED=false`, `Config::hub_enabled`) answers its own types in-process, a shared
  query too; another type is `NoHandler` at once (`No handler registered for '<type>'`), and a scatter-gather,
  stream or subscription is `HubUnavailable` (they need a hub). It refuses to start with
  `SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB=true`, naming both settings. Before `start()`, an idempotent command type
  of this service is not answered in-process: it goes through the hub like another service's command (its call
  records are bound by `start()`), so with no hub yet it fails as never sent with `HubUnavailable` and its handler
  does not run: at its deadline while a hub is awaited, at once with the hub turned off. Every call takes its own
  retry policy (`SendOptions`, `ScatterOptions`, `StreamOptions`, `SubscriptionOptions`: `retry`, else
  `SNODRA_SERVER_RETRY_*`); a stream or subscription is retried only before its first part.
- **Connection status**: `await_registered(timeout)` waits until every hub confirmed the registration and fails with
  `HubRegistrationRejected` as soon as one refuses it; `handlers_in_flight()` and `await_handlers_idle(timeout)` tell
  whether requests from the hubs are being handled.
- **Guards and refusals**: `requires::<T>(Guard)` checks the caller (`Guard::role`, `Guard::custom`) or the decoded
  message too (`Guard::message`) before the handler runs; a handler refuses with a plain message through
  `MessagingError::handler_failed`.
- **Message contracts**: every handled command and query type and every consumed event type is declared to the hub
  with its version and JSON Schema, derived from the Rust type or checked in; every request and published event
  carries its version, and the hub routes a request only to an instance serving exactly that contract.
- **Events** published through the outbox of a message store, never by a second write.
- **Event processors** that are idempotent by construction: processed-event markers in the same store, each processor
  in its own subscription `<prefix>.<processor>` (`SNODRA_EVENTS_SUBSCRIPTION_PREFIX`, default the service name).
- **Retentions** of what the message store keeps: sent outbox entries (`SNODRA_OUTBOX_RETENTION_MS`, 7 d) and
  processed-event markers (`SNODRA_IDEMPOTENCY_RETENTION_MS`, 30 d), as for dead letters, sagas, deadlines and
  external calls.
- **Sagas** with associations, deadlines and a relay that retries commands. The relay bounds each send
  (`SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS`, 1 min; through the hub never less than the hub's deadline for the command
  plus 10 s): a send with no answer by then is cancelled and retried. In a service without a hub, a command none of
  its handlers takes is a permanent `NO_HANDLER`.
- **Stores are add-ons**: Kafka or RabbitMQ Streams for events, MongoDB or SQL (PostgreSQL, MySQL) for state.
- **Conformance kits** for event stores and message stores, and an in-memory everything for tests.
- **A hub for tests too**: `testing::InProcessHub` (feature `testing`) serves the hub protocol on a free loopback
  port — `address()` is what `Config::new` takes as the hub (`static://host:port`). The instances of a test connect to
  it as to any hub, `await_registered`, and exchange commands, queries, scatter-gathers, streaming queries and
  subscriptions between them; `registered()` lists the instance ids, `control(instance_id, request)` sends one
  processor control (pause, resume, a reset) to exactly that instance, and `shutdown()` stops it. Its schema
  catalogue is on, as a hub started with it on has it: a request is routed only to an instance serving its exact
  `(type, payload version, response version)`, a version nobody serves is `NoHandler` naming the live ones, and a
  malformed version header is `INVALID_REQUEST` before any instance sees the request;
  `without_catalogue()` routes by type name at 1/1 instead. `Register` is judged as the hub judges it: a type listed
  twice with another kind or sharing, a subscription type that is not one of the register's queries, and
  `initial_permits` 0 are `INVALID_ARGUMENT`; a type whose live owner disagrees on its kind, sharing, exclusive service
  or subscription flag is `ALREADY_EXISTS` (so two services cannot own one command type), and a first message that is
  not a `Register` closes the stream. Each hub names itself in its ack (`hub_id`), so two `InProcessHub`s in one test
  are two hubs and the multi-hub path is exercised.
- **Checked by tests anyone can run**: the 40 checks of the conformance runner against its reference service, which is
  built on an earlier release of `snodra-messaging`, 0.12.0
  ([snodra-conformance](https://github.com/snodra/snodra-conformance)), the event-store and message-store kits on every
  store add-on, and end-to-end tests against the real hub image.

## Install

```toml
[dependencies]
snodra-messaging = "0.18"

# One event store and one message store, when the service publishes or handles events:
snodra-messaging-kafka = "0.18"      # Kafka event store, and partner topics
snodra-messaging-rabbitmq = "0.18"   # RabbitMQ Streams event store
snodra-messaging-mongo = "0.18"      # MongoDB message store
snodra-messaging-sqlx = "0.18"       # SQL message store (PostgreSQL, MySQL)
```

All six crates are on crates.io (`snodra-messaging-macros` is the derive, pulled in by the core); no git dependency
and no extra registry. They need Rust 1.99 or later and share one version; each add-on depends on the core of that
version, never the reverse.

## Add-ons

| Add-on | Crate | Holds |
|---|---|---|
| Kafka event store | [`snodra-messaging-kafka`](crates/snodra-messaging-kafka/) | Events, in ordered partitions, with `replay`, `lag`, `native-dead-letter` and `browse`; it also reads a partner's topic (`KafkaExternalSource`) |
| RabbitMQ Streams event store | [`snodra-messaging-rabbitmq`](crates/snodra-messaging-rabbitmq/) | Events, in a partitioned super stream, with `browse`, `lag` and `native-dead-letter`, and `replay` with the management API |
| MongoDB message store | [`snodra-messaging-mongo`](crates/snodra-messaging-mongo/) | Outbox, markers, dead letters, processor control, external calls and saga records, in the shared collections |
| SQL message store | [`snodra-messaging-sqlx`](crates/snodra-messaging-sqlx/) | The same ports on PostgreSQL or MySQL, in the shared V1 tables |

A service needs one event store and one message store, passed to the builder with `.event_store(...)` and
`.store(...)`; the core's in-memory `MemoryEventStore` and `MemoryStore` serve tests. The event stores follow the
shared wire layouts and declare their capabilities, and both have an event browser; the message stores follow the
shared SQL V1 and MongoDB layouts, so another Snodra library reads what they write. The settings and guarantees are on
<https://snodra.damoreira.com/docs/add-ons/>.

## A message type

```rust
use serde::{Deserialize, Serialize};
use snodra_messaging::{Command, MessageSchema, message_type};

#[derive(Clone, Debug, Serialize, Deserialize, MessageSchema)]
pub struct PlaceOrder {
    pub id: String,
    pub item: String,
}
message_type!(PlaceOrder, "orders.PlaceOrder"); // the wire name; `version = 2` is optional
impl Command for PlaceOrder {
    type Reply = String;
}
```

A message type has a wire name, a version (1 by default) and a JSON Schema, derived from its definition
(`#[derive(MessageSchema)]`, re-exported by `snodra-messaging`) or checked in with
`schema = include_str!("…")`; its payload is JSON, as `serde_json` writes it. The generated schema describes what
`serde_json` writes; a type it cannot describe (recursive, an enum with data, a duration) is refused with an error
that names the type and the field.

Every request carries its version and the response version it expects (`snodra-schema-version` and
`snodra-response-schema-version`), and every published event carries `snodra-schema-version`. A consumer
skips and acknowledges a record of another version of an event type than the one it consumes (never retried,
never a dead letter), so a service consumes one version of an event type at a time.

## A handler

```rust,no_run
# use serde::{Deserialize, Serialize};
# use snodra_messaging::{Command, MessageSchema, message_type};
# #[derive(Clone, Debug, Serialize, Deserialize, MessageSchema)]
# pub struct PlaceOrder { pub id: String, pub item: String }
# message_type!(PlaceOrder, "orders.PlaceOrder");
# impl Command for PlaceOrder { type Reply = String; }
use snodra_messaging::{Config, MessagingError, SnodraMessaging};

# async fn run() -> Result<(), MessagingError> {
let app = SnodraMessaging::builder(Config::from_env()?)
    .await?
    .command_handler::<PlaceOrder, _, _>(|order, _ctx| async move { Ok(order.id) })
    .start() // registers with every hub in the background
    .await?;
app.await_hub(std::time::Duration::from_secs(30)).await;
tokio::signal::ctrl_c().await.ok();
app.shutdown().await; // leaves the hubs, drains the handlers, stops the processors
# Ok(())
# }
```

A guard may read the message, and a handler may refuse with a plain message (the caller reads `HANDLER_ERROR` with
exactly that text):

```rust,no_run
# use serde::{Deserialize, Serialize};
# use snodra_messaging::{Command, MessageSchema, message_type};
# #[derive(Serialize, Deserialize, MessageSchema)]
# struct CancelOrder { owner: String, shipped: bool }
# message_type!(CancelOrder, "orders.CancelOrder");
# impl Command for CancelOrder { type Reply = (); }
use std::time::Duration;

use snodra_messaging::{Config, Guard, MessagingError, SnodraMessaging};

# async fn run() -> Result<(), MessagingError> {
// A guard needs a JWKS to verify the caller's token: SNODRA_JWKS_URL and SNODRA_ISSUER.
let app = SnodraMessaging::builder(Config::from_env()?)
    .await?
    .command_handler::<CancelOrder, _, _>(|command, _ctx| async move {
        if command.shipped {
            return Err(MessagingError::handler_failed("the order is already shipped"));
        }
        Ok(())
    })
    .requires::<CancelOrder>(Guard::message::<CancelOrder>(|id, _ctx, command| {
        id.user_id.as_deref() == Some(command.owner.as_str())
    }))
    .start()
    .await?;
app.await_registered(Duration::from_secs(30)).await?; // Ok(false) at the timeout; Err on a refusal
# Ok(())
# }
```

Settings come from the environment (`SNODRA_*`, and `SNODRA_SERVER_*` for the hub client) with
`Config::from_env()`. Sending is `app.commands().send(&command, SendOptions::default())` and
`app.queries().send(&query, options)` (`scatter_gather`, `scatter_gather_stream`, `stream` and `subscribe` too); inside
a handler the caller's correlation id and token are forwarded.

## An event

An event is a message type too. Build the service with one event store and one message store, publish inside the
transaction that holds the service's own writes, and handle it in the processor that owns the subscription. On the
SQL message store (`snodra-messaging-sqlx`, PostgreSQL here: `$1` is `?` on MySQL):

```rust,no_run
# use std::sync::Arc;
# use serde::{Deserialize, Serialize};
# use snodra_messaging::event_store::EventStore;
# use snodra_messaging::store::MessageStore;
# use snodra_messaging::{Command, Config, Event, MessageSchema, MessagingError, SnodraMessaging, message_type};
# use snodra_messaging::processors::EventOptions;
# use snodra_messaging_sqlx::{SqlxStore, SqlxTxExt};
# use sqlx::Postgres;
# #[derive(Clone, Debug, Serialize, Deserialize, MessageSchema)]
# pub struct PlaceOrder { pub id: String, pub item: String }
# message_type!(PlaceOrder, "orders.PlaceOrder");
# impl Command for PlaceOrder { type Reply = String; }
#[derive(Clone, Debug, Serialize, Deserialize, MessageSchema)]
pub struct OrderPlaced {
    pub id: String,
}
message_type!(OrderPlaced, "orders.OrderPlaced");
impl Event for OrderPlaced {}

# async fn run(events: Arc<dyn EventStore>, store: SqlxStore) -> Result<(), MessagingError> {
// events: an event-store add-on; store: an SqlxStore, built as in the snodra-messaging-sqlx README
let builder = SnodraMessaging::builder(Config::from_env()?)
    .await?
    .event_store(events); // where the relay publishes and the processors read
let bus = builder.events();
let txs = store.tx();
let app = builder
    .store(Arc::new(store)) // the outbox and the processed-event markers
    .command_handler::<PlaceOrder, _, _>(move |order, _ctx| {
        let (bus, txs) = (bus.clone(), Arc::clone(&txs));
        async move {
            // One transaction: the service's own row and the outbox entry commit together.
            let mut tx = txs.begin().await?;
            let written = async {
                sqlx::query("INSERT INTO orders (id, item, status) VALUES ($1, $2, 'PLACED')")
                    .bind(&order.id)
                    .bind(&order.item)
                    .execute(tx.connection::<Postgres>())
                    .await
                    .map_err(|e| MessagingError::Storage(e.to_string()))?;
                let placed = OrderPlaced { id: order.id.clone() };
                bus.publish_in(&placed, Some(&order.id), &mut tx).await
            }
            .await;
            match written {
                Ok(()) => {
                    txs.commit(&mut tx).await?;
                    Ok(order.id)
                }
                Err(e) => {
                    txs.abort(&mut tx).await;
                    Err(e)
                }
            }
        }
    })
    // In this service or any other: the handler's writes and its marker commit together.
    .event_handler_with::<OrderPlaced, _, _>(EventOptions::new().processing_group("orders"), |placed, ctx| async move {
        let mut tx = ctx.tx.lock().await;
        sqlx::query("UPDATE orders SET status = 'CONFIRMED' WHERE id = $1")
            .bind(&placed.id)
            .execute(tx.connection::<Postgres>())
            .await
            .map_err(|e| MessagingError::Storage(e.to_string()))?;
        Ok(())
    })
    .start()
    .await?;
# Ok(())
# }
```

The relay in every instance publishes what the outbox holds, at least once; a redelivered event finds its
`processor:orders:<eventId>` marker and is skipped. The key is the order key: events with one key reach a processor
in publish order. A handler registered with `.event_handler` instead, without a processing group, runs in the
`default` processor, with the sagas. `EventBus::publish(&event, key)` appends outside any transaction, and an event handler publishes in its own
with `events.publish_in(&event, key, &mut *ctx.tx.lock().await)`.

The service's own code works the dead letters and the pause as the hub's dashboard does: in mode `collection`,
`app.dead_letters().retry(id)` returns a `RetryResult` (`Retried`, `Failed`, `Blocked` behind its key's head and so
on) and `app.processor_control().pause("orders")` pauses the processor on every instance. It also works the parked
saga events, which the dashboard does not: `app.saga_failures().retry(id)` applies a parked saga event once.

## Hub notices

A hub with the `snodra-catalog` add-on tells an instance when a contract it sends, serves or consumes is deprecated or
breaks its type's compatibility policy (`ServerMessage.notice`). The library logs each one at WARN, once per (kind, type,
payload version, response version, event) per stream session, naming the hub, the contract and the hub's message; counts it in
`snodra_hub_client_notices_total{kind,type}` (`kind` = `deprecated`, `incompatible`, or `unknown` for a kind a later hub
added); and hands it to every `on_notice` callback:

```rust,no_run
use snodra_messaging::{Config, MessagingError, NoticeKind, SnodraMessaging};

# async fn run() -> Result<(), MessagingError> {
let app = SnodraMessaging::builder(Config::from_env()?)
    .await?
    .on_notice(|notice| {
        if notice.kind == NoticeKind::Deprecated {
            eprintln!("{} v{} is deprecated: {} (retires {:?})", notice.type_name, notice.payload_version, notice.message, notice.retire_at);
        }
    })
    .start()
    .await?;
# Ok(())
# }
```

Callbacks run one notice at a time on a lane of their own, never on the stream's read loop; one that panics is logged
and the stream goes on. A notice never stops the instance: it keeps working.

## Documentation

The library needs **Snodra Server 0.8 or later**: it speaks that release's `hub.proto`, and a 0.7 hub reports a
dead-letter retry the library answers `Skipped` as a failure. The hub's schema catalogue is on by default and refuses
a `Register` without contracts, which this library declares for every handled command and query type and every
consumed event type. A request for a version nobody serves is `NoHandler` with the hub's message in `detail`, naming
the versions that are live. The end-to-end tests run against `snodra/snodra-server:0.13.1`
(`SNODRA_SERVER_IMAGE`). Rust generates its own schemas and the generators of the libraries differ, so a service in
another language that serves the same type must declare the same checked-in schema as this one
([Services in different languages](https://snodra.damoreira.com/docs/library-authors/contracts/#services-in-different-languages)).

- [Quick start](https://snodra.damoreira.com/docs/messaging/rust/quickstart/),
  [configuration](https://snodra.damoreira.com/docs/messaging/rust/configuration/) (every `SNODRA_*` variable and
  hub credential), [API](https://snodra.damoreira.com/docs/messaging/rust/api/) (handlers, queries, processors and
  their control), [sagas](https://snodra.damoreira.com/docs/messaging/rust/sagas/),
  [dead letters](https://snodra.damoreira.com/docs/messaging/rust/dead-letters/) and
  [testing](https://snodra.damoreira.com/docs/messaging/rust/testing/) (the saga fixture and the in-process hub):
  **<https://snodra.damoreira.com/docs/messaging/rust/>**, and <https://docs.rs/snodra-messaging> for the crate.
- The add-ons: [Add-ons](https://snodra.damoreira.com/docs/add-ons/), and each crate's README; the conformance kits
  they pass (feature `testing`): [event stores](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#the-conformance-kit)
  and [message stores](https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/#the-conformance-kit).
- Complete services: [`examples/orders-sql`](examples/orders-sql/src/lib.rs) (the event above, on PostgreSQL) and
  [`examples/service-c`](examples/service-c/) (queries, a saga, a partner topic and a webhook, on Kafka and MongoDB).
- The library speaks the Snodra protocol (`snodra.hub.v1`, `proto/hub.proto`).
- The other languages: <https://snodra.damoreira.com/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

Versions are cut by CI from the commit types. Never push a tag. When the checks pass on a push to
`main`, the subjects since the last `v*` tag decide. Any `feat` is the next minor. Otherwise any `fix`
or `perf` is the next patch. Anything else (`docs`, `test`, `chore`, `ci`, `refactor`, `build`,
`style`) releases nothing.

All six crates share one version: `workspace.package.version` in `Cargo.toml`. CI checks that every
crate packages at the new version. Then it commits `release: X.Y.Z` (`Cargo.toml`, `Cargo.lock` and the install
lines of this README and of every crate README, which name the minor, `"X.Y"`: `scripts/bump-version.sh`) and tags
`vX.Y.Z`. The release workflow builds the tagged crates once more, publishes them to crates.io in dependency order
(the derive crate first, then the core), and then creates the GitHub release. Pull before you push: `main` then
carries that commit.

- Below 1.0.0, any `type!:` subject and any line starting `BREAKING CHANGE:` in a message count as a
  minor, never a major. 1.0.0 is declared by hand.
- A revert (`Revert "feat: ..."`, `revert:`) is not a release reason. The reverted change stays in the
  last published version until the next `feat`, `fix` or `perf`.
- Only tags shaped `vN.N.N` count. The highest one reachable from `main` is the last release.
- `scripts/next-version.sh` holds the rule. `for t in scripts/*.test.sh; do sh "$t"; done` tests it.

If a release fails halfway (the tag exists, some crates are not published), use **Re-run failed jobs**
on that run. Every step is safe to repeat: a crate already on crates.io is skipped. Or run the
`release` workflow by hand with the existing tag. **Re-run all jobs** on a run that released does
nothing, because `main` has moved to its release commit.

## License

[Apache-2.0](LICENSE) © 2026 Guilherme D'Amoreira.
