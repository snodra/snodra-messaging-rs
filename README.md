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

## Install

```toml
[dependencies]
snodra-messaging       = "0.16"
snodra-messaging-kafka = "0.16"   # or snodra-messaging-rabbitmq
snodra-messaging-mongo = "0.16"   # or snodra-messaging-sqlx
```

All six crates are on crates.io (`snodra-messaging-macros` is the derive, pulled in by the core); no git dependency and no extra registry.

## A message type

```rust
#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct PlaceOrder { order_id: String, quantity: i32 }

message_type!(PlaceOrder, "orders.PlaceOrder", version = 2);
```

A message type has a version (1 by default) and a JSON Schema, derived from its definition
(`#[derive(MessageSchema)]`, re-exported by `snodra-messaging`) or checked in with
`schema = include_str!("…")`. The generated schema describes what `serde_json` writes; a type it cannot
describe (recursive, an enum with data, a duration) is refused with an error that names the type and the
field.

The library needs **Snodra Server 0.8 or later**: the hub's schema catalogue is on by default and refuses a
`Register` without contracts, which this library declares for every handled command and query type and every
consumed event type. A request for a version nobody serves is `NoHandler` with the hub's message in `detail`, naming
the versions that are live. The end-to-end tests run against `snodra/snodra-server:0.8.0`
(`SNODRA_SERVER_IMAGE`). Rust generates its own schemas and the generators of the libraries differ, so a service in another language that serves the same type must declare the same checked-in schema as this one ([Services in different languages](https://snodra.damoreira.com/docs/library-authors/contracts/#services-in-different-languages)).

Every request carries its version and the response version it expects (`snodra-schema-version` and
`snodra-response-schema-version`), and every published event carries `snodra-schema-version`. A consumer
skips and acknowledges a record of another version of an event type than the one it consumes (never retried,
never a dead letter), so a service consumes one version of an event type at a time.

## A handler

```rust
let app = SnodraMessaging::builder(Config::from_env()?)
    .command::<PlaceOrder, _>(|command, _ctx| async move {
        events.publish(OrderPlaced { order_id: command.order_id }).await
    })
    .start()
    .await?;
```

A guard may read the message, and a handler may refuse with a plain message (the caller reads `HANDLER_ERROR` with
exactly that text):

```rust
// A guard needs a JWKS to verify the caller's token: SNODRA_JWKS_URL and SNODRA_ISSUER.
let app = SnodraMessaging::builder(Config::from_env()?)
    .await?
    .command::<CancelOrder, _, _>(|command, _ctx| async move {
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
```

Settings come from the environment (`SNODRA_*`, and `SNODRA_SERVER_*` for the hub client) with
`Config::from_env()`.

## Documentation

Quick start, the settings map, the add-ons and the conformance kits: **<https://snodra.damoreira.com/docs/messaging/rust/>**.
Other languages: <https://snodra.damoreira.com/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

Versions are cut by CI from the commit types. Never push a tag. When the checks pass on a push to
`main`, the subjects since the last `v*` tag decide. Any `feat` is the next minor. Otherwise any `fix`
or `perf` is the next patch. Anything else (`docs`, `test`, `chore`, `ci`, `refactor`, `build`,
`style`) releases nothing.

All six crates share one version: `workspace.package.version` in `Cargo.toml`. CI checks that every
crate packages at the new version. Then it commits `release: X.Y.Z` (`Cargo.toml`, `Cargo.lock` and
the install lines of this README) and tags `vX.Y.Z`. The release workflow builds the tagged crates
once more, publishes them to crates.io in dependency order (the derive crate first, then the core), and then creates the GitHub
release. Pull before you push: `main` then carries that commit.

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
