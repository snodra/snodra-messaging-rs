<p align="center">
  <img alt="Snodra Messaging for Rust mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-rs/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-mongo</h1>

<p align="center">
  The MongoDB message store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://crates.io/crates/snodra-messaging-mongo"><img alt="crates.io" src="https://img.shields.io/crates/v/snodra-messaging-mongo"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/mongodb-message-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-rs/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The MongoDB message-store add-on of `snodra-messaging`: every port of the core's `MessageStore` (the outbox, the
processed-event markers, the dead letters, the processor control, the external calls and the sagas) in the service's
own MongoDB database, in the collections and with the document fields the published
[MongoDB layout](https://snodra.damoreira.com/docs/library-authors/mongodb-layout/) fixes, so documents written by any
Snodra library stay readable without a migration.

## Install

```toml
[dependencies]
snodra-messaging-mongo = "0.16"
mongodb = "3"
```

It needs Rust 1.99 or later and depends on `snodra-messaging` of the same version and on the official `mongodb`
driver. The core never depends on a MongoDB client; this crate is where it lives.

## Usage

```rust,no_run
use std::sync::Arc;

use mongodb::bson::doc;
use serde::{Deserialize, Serialize};
use snodra_messaging::event_store::EventStore;
use snodra_messaging::{Config, Event, MessageSchema, MessagingError, SnodraMessaging, message_type};
use snodra_messaging_mongo::{MongoStore, MongoTxExt};

#[derive(Clone, Debug, Serialize, Deserialize, MessageSchema)]
struct OrderPlaced {
    id: String,
}
message_type!(OrderPlaced, "orders.OrderPlaced");
impl Event for OrderPlaced {}

# async fn run(events: Arc<dyn EventStore>) -> Result<(), MessagingError> {
let storage = |e: mongodb::error::Error| MessagingError::Storage(e.to_string());
// The client and the database are the service's: the store reads no connection setting.
let client = mongodb::Client::with_uri_str("mongodb://mongo:27017/?replicaSet=rs0")
    .await
    .map_err(storage)?;
let db = client.database("orders");
let app = SnodraMessaging::builder(Config::from_env()?)
    .await?
    .store(Arc::new(MongoStore::new(client, db.clone()))) // the outbox, the markers and every other port
    .event_store(events) // where the relay publishes and the processors read
    .event_handler::<OrderPlaced, _, _>(move |placed, ctx| {
        let orders = db.collection::<mongodb::bson::Document>("orders");
        async move {
            // The handler's writes join the transaction of the event, with its processed-event marker.
            let mut tx = ctx.tx.lock().await;
            orders
                .update_one(doc! { "_id": &placed.id }, doc! { "$set": { "status": "CONFIRMED" } })
                .session(tx.session())
                .await
                .map_err(|e| MessagingError::Storage(e.to_string()))?;
            Ok(())
        }
    })
    .start() // creates the indexes, with the retentions of the Config
    .await?;
# Ok(())
# }
```

### Settings

The store reads no variable of its own: the client, the database and the pool are the service's. The core's
`Config::from_env` gives it `SNODRA_STORE_INIT_SCHEMA` (`true`: `start()` creates every index) and the retentions, which
become TTL indexes: `SNODRA_OUTBOX_RETENTION_MS` (7 d), `SNODRA_IDEMPOTENCY_RETENTION_MS` (30 d),
`SNODRA_EXTERNAL_CALLS_RETENTION_MS` (30 d), `SNODRA_SAGAS_ENDED_RETENTION_MS` (30 d),
`SNODRA_SAGAS_DISPATCH_RETENTION_MS` (7 d), `SNODRA_SAGAS_FAILED_RETENTION_MS` (30 d) and
`SNODRA_DEADLINES_RETENTION_MS` (7 d); a dead letter carries its own `expireAt`
(`SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS`, 30 d). MongoDB's TTL monitor does the deleting. A retention changed on an
existing database fails `start()` (MongoDB refuses a TTL index of the same name with other options) until that index is
changed (`collMod` with the new `expireAfterSeconds`) or dropped. `MongoStore::ensure_indexes(&MongoIndexSettings)`
creates the indexes by hand; with `SNODRA_STORE_INIT_SCHEMA=false` `start()` creates none and checks none.

### Guarantees

- **Transactions are MongoDB sessions**, so the database must be a **replica set** (a single-node one is enough). A
  handler writes its own documents in the transaction of the event it handles with `MongoTxExt::session`
  (`ctx.tx.lock().await.session()`): its writes, the outbox appends and the processed-event marker commit or roll back
  together. A command handler begins one with `store.tx().begin()` and passes it to `EventBus::publish_in`.
- **The shared layout**: the collections `outbox`, `processed_events`, `dead_letters`, `processor_control`,
  `external_calls`, `sagas`, `saga_dispatch`, `saga_dispatch_leases`, `deadlines` and `saga_failures`, with the
  document fields and index names every Snodra library uses.
- **The application's clock**: the times the store stamps itself (an outbox entry's `sentAt`, `failedAt` and lease)
  are the builder's clock, never the database's.
- **Conflicts**: a duplicate key, a write conflict and an error MongoDB labels a transient transaction error are
  `StoreError::Conflict` (a retry of the whole attempt resolves it); any other driver error is a storage failure.
- **One database, one service**: instances of one service share it, whatever library they are written with; two
  different services keep separate databases, because the markers and claims carry no service name.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/mongodb-message-store/>; every field
and index: <https://snodra.damoreira.com/docs/library-authors/mongodb-layout/>; the message-store contract:
<https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/>; the library's pages:
<https://snodra.damoreira.com/docs/messaging/rust/>; the crate's API: <https://docs.rs/snodra-messaging-mongo>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start a MongoDB replica set through Testcontainers and run the message-store conformance kit against it;
they need Docker:

```sh
cargo test -p snodra-messaging-mongo
```

## Releases

Released with every crate of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-rs#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-rs/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
