//! Snodra messaging client for Rust.
//!
//! Wire- and storage-compatible with every Snodra library: same hub protocol (`proto/hub.proto`), same events on the
//! event store (an add-on: `snodra-messaging-kafka` or `snodra-messaging-rabbitmq`; the
//! in-memory [`event_store::memory`] for tests), same records in the message store (an add-on:
//! `snodra-messaging-mongo` or `snodra-messaging-sqlx` for PostgreSQL and MySQL; the
//! in-memory [`store::memory`] for tests). See README.md.
// The derive's output names this crate as `::snodra_messaging`, also inside it.
extern crate self as snodra_messaging;

/// The README's Rust blocks, run as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

pub mod app;
pub mod codec;
pub mod config;
pub mod context;
pub mod env;
pub mod error;
pub mod event_store;
pub mod events;
pub mod external;
pub mod hub;
pub mod identity;
pub mod metrics;
pub mod processors;
pub mod proto;
pub mod retry;
pub mod saga;
pub mod schema;
pub mod security;
pub mod store;
pub mod telemetry;
#[cfg(feature = "testing")]
pub mod testing;
pub mod time;
pub mod types;
pub mod versions;

pub use app::{SnodraMessaging, SnodraMessagingBuilder};
pub use config::Config;
pub use context::MessageContext;
pub use error::MessagingError;
/// [`Subscription`] here is an open subscription query to the hub ([`hub::Subscription`]); a
/// processor's subscription on the event store is [`event_store::Subscription`].
pub use hub::Subscription;
pub use hub::{CommandBus, QueryBus};
pub use hub::{EventContext, QueryUpdateEmitter, SendOptions, StreamOptions, SubscriptionOptions};
pub use hub::{Notice, NoticeKind};
pub use identity::{Guard, Identity};
pub use retry::RetryPolicy;
pub use saga::{FailureReason, SagaCommandFailed, SagaContext, SagaDefinition};
/// The trait and the derive of the same name: the JSON Schema of a message type ([`schema`]).
pub use schema::MessageSchema;
pub use security::{HubOAuth2, HubTls, SecretString};
pub use types::{Command, Event, MessageType, Query, StreamingQuery, SubscriptionQuery};
