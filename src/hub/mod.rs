//! The hub side: one bidirectional stream per hub ([`HubConnection`]; every hub of
//! `hub_address` through a [`HubPool`]), typed handler registration, inbound dispatch and outbound
//! sends. Protocol in `proto/hub.proto`; the specification:
//! <https://snodra.damoreira.com/docs/library-authors/protocol/>.

mod auth;
mod connection;
pub(crate) mod contracts;
mod dispatcher;
mod mtls;
mod notice;
mod pool;
mod registry;
pub(crate) mod sender;
mod subscriptions;
mod targets;
mod tls;

pub use auth::{
    AccessToken, AuthKind, AuthStatus, CertificateStatus, FetchResult, TokenError, TokenProvider,
    TokenStats, WAKE_INTERVAL, WallClock, refresh_margin,
};
pub use connection::{
    CLIENT_VERSION, HEARTBEAT_INTERVAL_BEFORE_ACK, HubConnection, HubRejection, HubSettings,
    Inbound, PERMIT_BATCH, PERMIT_FLUSH_AFTER, RegisteredTypes, ReplyTo, StreamId,
};
pub use contracts::{Declared, EventConsumer, contracts_of};
pub(crate) use dispatcher::{AbortOnDrop, invocation_error};
pub use dispatcher::{AdmissionHook, Dispatcher};
pub(crate) use mtls::{LoadError, check_valid_at, load as load_client_certificate};
pub use notice::{NOTICE_DRAIN_TIMEOUT, Notice, NoticeKind};
pub use pool::{
    DRAIN_LIMIT, HubPool, ProcessorStatusSource, ROLL_IDLE_LIMIT, ROLL_RECONNECT_LIMIT, Resolver,
};
pub use registry::{EventContext, HandlerRegistry};
pub use sender::{
    CommandBus, DEFAULT_CREDIT, DEFAULT_REQUEST_TIMEOUT, LOCAL_GUARD_MARGIN, QueryBus,
    RETRY_MIN_REMAINING, RemoteError, ScatterOptions, ScatterPart, ScatterResult, SendOptions,
    Sender, SenderSettings, StreamOptions, Subscription, SubscriptionOptions, request_timing,
    retry_budget,
};
pub use subscriptions::{DEFAULT_MAX_SUBSCRIPTIONS, QueryUpdateEmitter};
pub use targets::{
    DNS_REFRESH, HubTargets, permit_share, rendezvous_score, resolved_targets, target_id,
};
pub use tls::read_ca_file;

#[cfg(test)]
pub(crate) use mtls::test_pki;
