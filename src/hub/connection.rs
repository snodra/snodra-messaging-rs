//! The stream to the hub and its lifecycle: register, handshake, heartbeat, reconnect.
//!
//! Every stream starts with `Register` (with `client_version`) followed by a `Heartbeat`, and
//! every later `Register` on it (a re-registration, the empty one of a deregistration) is
//! followed by a `Heartbeat` too, which counts toward the silent-hub rule like any other. The hub
//! answers the `Register` with a `RegisterAck` (before it echoes the heartbeat): the ack completes
//! the handshake (the registration is confirmed), and its heartbeat interval and timeout limits
//! apply to this stream. A stream without an ack within `handshake_timeout` is abandoned and opened
//! again; an echo does not confirm anything. Only a handshaken stream accepts outgoing requests
//! ([`HubConnection::send_with`]). A request that cannot be written to a handshaken stream fails
//! with `HubUnavailable`.
//!
//! A silent hub: from the ack on, each heartbeat tick looks before sending its heartbeat, and the
//! stream is dropped (`UNAVAILABLE`, an ordinary reconnect) when more than three heartbeat
//! intervals have passed since the last echo (or the ack) and the three heartbeats written since
//! then (on a tick or after a later `Register`) are all unanswered: between three and four
//! intervals after the last echo. Before the ack the handshake timeout applies, not this check.
//!
//! Any failure closes the stream, notifies the owner with [`Inbound::Disconnected`] (carrying the
//! stream id and the requests still in its outbound buffer, never written) and reconnects with exponential backoff (`backoff_min` doubling up to `backoff_max`,
//! each wait jittered by ±20 % and clamped to `backoff_max`; at the cap 80-100 % of it), reset to `backoff_min` once an attempt
//! reached the handshake. A stream the hub closes with `ALREADY_EXISTS`, `INVALID_ARGUMENT`,
//! `UNAUTHENTICATED` or `PERMISSION_DENIED` is a registration rejection (the last two are the hub's
//! access control): it is kept in [`HubConnection::last_rejection`] (until a stream
//! registers), retried at `backoff_max` and logged at `error` once per distinct message, then at
//! `debug`. The exception is a session that reached the handshake with a client certificate
//! configured and that the hub ends with `UNAUTHENTICATED` and the message "certificate expired"
//! (its close at the certificate's notAfter): that is a normal reconnect from the backoff floor,
//! logged at `info`, not a rejection (the files are read again at the reconnect). Any other
//! `UNAUTHENTICATED` close of such a session is a rejection.
//!
//! Access control: the static token, from `HubSettings::token` or, winning over it, read from
//! `HubSettings::token_file` before every connect, goes in `Register.credentials.token` of every
//! stream; it is never logged. `HubSettings::tls` makes the channel TLS.
//!
//! JWT authentication: with `HubSettings::token_provider` every new stream asks the
//! provider for an access token before it connects and registers with it in
//! `Register.credentials.jwt`; if the provider cannot get one the stream is not opened, the attempt
//! fails locally with the endpoint's error (kept in [`HubConnection::last_rejection`], logged at
//! `error` once per distinct message, then `debug`) and is retried with the normal backoff. Each
//! token the provider publishes later is sent on the handshaken stream as
//! `ClientMessage.credentials`, so the session outlives the token (the hub closes it at `exp` plus
//! its grace otherwise). A static token session whose `token_file` changes does the same.
//!
//! Flow control: the `Register` offers `max_concurrent_handlers` permits; the hub forwards only
//! that many requests and queues the rest. Each completed inbound request gives one permit back
//! ([`ReplyTo::grant`]), on the stream it arrived on. Per stream the client counts `initial` (the
//! permits its `Register` offered), `received` (requests that arrived), `returned` (permits
//! written) and `pending` (completed, not written yet); the hub still holds
//! `initial - received + returned` permits for it (a top-up raises `initial`). A completion writes
//! the pending grants in one `Permits` message at once when that count is at or below the
//! low-water mark `min(PERMIT_BATCH, initial_permits / 2)` of the `Register` (a top-up does not
//! move it; with one permit: every completion) or when [`PERMIT_BATCH`]
//! grants are pending; otherwise they go [`PERMIT_FLUSH_AFTER`] after the first one not sent yet. Requests may arrive before the ack; their grants follow the same rule.
//!
//! The channel sends HTTP/2 keepalive pings (every 10 s, 5 s to answer, also while idle) so a
//! one-way partition is noticed by the transport too, not only by the missing heartbeat echoes.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;
use tonic::{Code, Status};

use crate::error::MessagingError;
use crate::proto::hub_client::HubClient;
use crate::proto::{
    self, ClientMessage, Heartbeat, Permits, Register, RegisterAck, RequestMode, client_message,
    server_message,
};
use crate::retry::{jittered, random_unit};
use crate::security::{HubTls, SecretString};
use crate::time::duration_text;

use super::auth::{
    AccessToken, AuthKind, AuthStatus, CertificateStatus, TokenProvider, TokenStats,
};
use super::mtls::{self, ClientIdentity, LoadError};
use super::notice::{Notice, NoticeKey, NoticeKind, Notices};
use super::tls;

/// The heartbeat period of a stream until its `RegisterAck` announces the hub's (the hub's
/// default).
pub const HEARTBEAT_INTERVAL_BEFORE_ACK: Duration = Duration::from_secs(3);
/// A `Permits` message is sent as soon as this many grants are pending, or as soon as the hub holds
/// no more than `min(PERMIT_BATCH, initial_permits / 2)` permits for the stream (the low-water mark)...
pub const PERMIT_BATCH: u32 = 16;
/// ... else this long after the first grant not sent yet.
pub const PERMIT_FLUSH_AFTER: Duration = Duration::from_millis(50);
/// `Register.client_version`, shown in the hub's topology view.
pub const CLIENT_VERSION: &str = concat!("snodra-messaging-rs/", env!("CARGO_PKG_VERSION"));

/// HTTP/2 PING period on the hub channel.
pub const KEEPALIVE_INTERVAL: Duration = Duration::from_secs(10);
/// How long a PING may stay unanswered before the channel is dropped.
pub const KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(5);
/// How long [`HubConnection::shutdown`] waits for the hub to finish a stream it half-closed.
pub const SHUTDOWN_CLOSE_TIMEOUT: Duration = Duration::from_secs(2);

/// Identifies one stream (one connect attempt); strictly increasing and unique in the process, so
/// streams of different hubs never share an id.
pub type StreamId = u64;

static NEXT_STREAM: AtomicU64 = AtomicU64::new(1);

#[derive(Clone, Debug)]
pub struct HubSettings {
    /// `host:port`, optionally prefixed with `static://`. For a [`super::HubPool`]:
    /// the whole `hub_address` (a list or `dns:///name:port`, see [`super::HubTargets`]).
    pub address: String,
    pub backoff_min: Duration,
    pub backoff_max: Duration,
    /// How long a new stream may take to complete the handshake (the hub's `RegisterAck`).
    pub handshake_timeout: Duration,
    /// Also `Register.initial_permits` (the hub forwards at most this many requests at once to
    /// the instance).
    pub max_concurrent_handlers: usize,
    /// `Register.load_factor` (100 = normal capacity).
    pub load_factor: u32,
    /// `Register.tags`.
    pub tags: HashMap<String, String>,
    /// [`super::HubPool`] only: how often `InstanceStatus` goes to every hub.
    pub status_interval: Duration,
    /// [`super::HubPool`] only: how often a `dns:///` address is resolved again.
    pub dns_refresh: Duration,
    /// The static token for `Register.credentials.token` (`Config.hub_token`); blank is none.
    /// Replaced by `token_file` when that is set.
    pub token: Option<SecretString>,
    /// A file holding the token, read before every connect (`Config.hub_token_file`); wins over
    /// `token`. When it cannot be read, or is empty after a good read (a rotation caught half
    /// way), the last token read from it is kept; empty at startup is no token.
    pub token_file: Option<PathBuf>,
    /// TLS to the hub (`Config.hub_tls`); `None` is plain text.
    pub tls: Option<HubTls>,
    /// The OAuth2 client-credentials token provider (`Config.hub_oauth2`): every stream
    /// registers with a JWT from it in `Register.credentials.jwt`, and the tokens it refreshes go
    /// to the hubs on the live streams. Share one provider between every connection
    /// of the process (a [`super::HubPool`] clones these settings for each of its hubs). Wins over
    /// `token` and `token_file`, which [`crate::Config::validate`] refuses to combine with it.
    pub token_provider: Option<Arc<TokenProvider>>,
    /// [`super::HubPool`] with a client certificate only: the bound of the random delay before a
    /// rollover to a renewed certificate starts. The delay is uniform in `[0, min(this, 10 % of
    /// the presented certificate's remaining validity)]`, so replicas that see the same renewal
    /// within one tick do not all deregister at once. Zero: no delay.
    pub certificate_roll_delay_max: Duration,
    /// [`super::HubPool`] with a client certificate only: how often the certificate files are
    /// looked at for a renewal (3 s, whatever the heartbeat period).
    pub certificate_check_interval: Duration,
}

impl Default for HubSettings {
    fn default() -> Self {
        HubSettings {
            address: "static://snodra-server:7000".into(),
            backoff_min: Duration::from_millis(500),
            backoff_max: Duration::from_secs(5),
            handshake_timeout: Duration::from_secs(10),
            max_concurrent_handlers: 256,
            load_factor: 100,
            tags: HashMap::new(),
            status_interval: Duration::from_secs(5),
            dns_refresh: super::targets::DNS_REFRESH,
            token: None,
            token_file: None,
            tls: None,
            token_provider: None,
            certificate_roll_delay_max: Duration::from_secs(30),
            certificate_check_interval: Duration::from_secs(3),
        }
    }
}

impl HubSettings {
    /// `InvalidMessage` when the settings cannot register: `max_concurrent_handlers` 0 would be a
    /// `Register.initial_permits` of 0, which the hub refuses.
    pub(crate) fn check(&self) -> Result<(), MessagingError> {
        if self.max_concurrent_handlers == 0 {
            return Err(MessagingError::InvalidMessage(
                "HubSettings.max_concurrent_handlers must be at least 1 (the hub refuses a Register without permits)".into(),
            ));
        }
        Ok(())
    }
}

/// The id of the hub that sent `ack` on a stream to `address`: `RegisterAck.hub_id`, or, should
/// it be empty, the target as `host:port` ([`super::targets::target_id`]).
pub(crate) fn hub_id(ack: &RegisterAck, address: &str) -> String {
    if ack.hub_id.is_empty() {
        super::targets::target_id(address)
    } else {
        ack.hub_id.clone()
    }
}

/// The permit accounting of one stream.
#[derive(Debug)]
struct GrantState {
    /// The permits this stream offered: its `Register.initial_permits` plus the top-ups.
    initial: u32,
    /// Its `Register.initial_permits` alone: the low-water mark is computed from it.
    registered: u32,
    /// Requests that arrived on this stream.
    received: u64,
    /// Permits written in `Permits` messages on this stream.
    returned: u64,
    /// Requests completed whose permit is not written yet.
    pending: u32,
    /// The flush timer is armed.
    timer: bool,
}

/// What a grant leaves to do once the lock is released.
enum Flush {
    /// Write a `Permits` message with this count now.
    Now(u32),
    /// Spawn the flush timer.
    Arm,
    Nothing,
}

impl GrantState {
    /// Permits the hub still holds for this stream: `initial - received + returned`.
    fn hub_held(&self) -> i128 {
        i128::from(self.initial) - i128::from(self.received) + i128::from(self.returned)
    }

    /// The flush rule for pending grants: at once when the hub is down to the low-water mark
    /// (`min(PERMIT_BATCH, initial_permits / 2)` permits, from the `Register` alone: a top-up
    /// raises what the hub holds, not the mark) or [`PERMIT_BATCH`] grants are pending, else
    /// with the timer (armed once).
    fn next(&mut self) -> Flush {
        if self.pending == 0 {
            return Flush::Nothing;
        }
        let low_water = i128::from(PERMIT_BATCH.min(self.registered / 2));
        if self.hub_held() <= low_water || self.pending >= PERMIT_BATCH {
            Flush::Now(self.take())
        } else if !self.timer {
            self.timer = true;
            Flush::Arm
        } else {
            Flush::Nothing
        }
    }

    /// Takes the pending grants for one `Permits` message.
    fn take(&mut self) -> u32 {
        let count = std::mem::take(&mut self.pending);
        self.returned += u64::from(count);
        count
    }
}

/// Permit grants of one stream: returned at once when the hub runs low, else batched.
#[derive(Debug)]
pub(crate) struct Grants {
    tx: mpsc::WeakSender<ClientMessage>,
    state: Mutex<GrantState>,
    /// Requests that arrived and are not finished yet (the connection's and the pool's count).
    in_flight: Vec<Arc<AtomicUsize>>,
}

impl Grants {
    #[cfg(test)]
    fn new(tx: mpsc::WeakSender<ClientMessage>, initial: u32) -> Arc<Grants> {
        Self::counting(tx, initial, vec![])
    }

    fn counting(
        tx: mpsc::WeakSender<ClientMessage>,
        initial: u32,
        in_flight: Vec<Arc<AtomicUsize>>,
    ) -> Arc<Grants> {
        Arc::new(Grants {
            in_flight,
            tx,
            state: Mutex::new(GrantState {
                initial,
                registered: initial,
                received: 0,
                returned: 0,
                pending: 0,
                timer: false,
            }),
        })
    }

    /// The permits this stream offered so far (its `Register` plus top-ups).
    fn initial(&self) -> u32 {
        self.state.lock().unwrap().initial
    }

    /// Raises the permits this stream offered to `share` when it offered fewer; returns the top-up
    /// to write. Never lowers them.
    fn raise(&self, share: u32) -> u32 {
        let mut s = self.state.lock().unwrap();
        if share <= s.initial {
            return 0;
        }
        let count = share - s.initial;
        s.initial = share;
        count
    }

    /// A request arrived on this stream (the hub spent one of our permits on it).
    fn received(&self) {
        self.state.lock().unwrap().received += 1;
        for c in &self.in_flight {
            c.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// The request is finished: one less in flight (never below zero).
    fn finished(&self) {
        for c in &self.in_flight {
            let _ = c.try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        }
    }

    async fn grant(self: &Arc<Self>) {
        self.finished();
        let next = {
            let mut s = self.state.lock().unwrap();
            s.pending += 1;
            s.next()
        };
        self.run(next).await;
    }

    async fn run(self: &Arc<Self>, next: Flush) {
        match next {
            Flush::Now(count) => self.send(count, 0).await,
            Flush::Arm => {
                let me = Arc::clone(self);
                tokio::spawn(async move { me.flush_later().await });
            }
            Flush::Nothing => {}
        }
    }

    async fn flush_later(self: Arc<Self>) {
        tokio::time::sleep(PERMIT_FLUSH_AFTER).await;
        let count = {
            let mut s = self.state.lock().unwrap();
            s.timer = false;
            s.take()
        };
        if count > 0 {
            self.send(count, 0).await;
        }
    }

    /// Writes `Permits{count, grant}` (`grant` 0: plain grants; see [`HubConnection::top_up`]).
    /// Best effort: a stream that is gone takes its permits with it (the hub resets them).
    async fn send(&self, count: u32, grant: u32) {
        if let Some(tx) = self.tx.upgrade() {
            let _ = tx
                .send(ClientMessage {
                    message: Some(client_message::Message::Permits(Permits { count, grant })),
                })
                .await;
        }
    }
}

/// The stream an inbound request arrived on. Holds only a weak handle, so an in-flight handler
/// never keeps a dead stream's request body open; replies to a stream that is gone are dropped.
#[derive(Clone, Debug)]
pub struct ReplyTo {
    stream: StreamId,
    tx: mpsc::WeakSender<ClientMessage>,
    grants: Arc<Grants>,
}

impl ReplyTo {
    pub fn stream(&self) -> StreamId {
        self.stream
    }

    /// Writes `msg` to the arrival stream; `HubUnavailable` when that stream has closed.
    pub async fn send(&self, msg: ClientMessage) -> Result<(), MessagingError> {
        let tx = self.tx.upgrade().ok_or_else(|| {
            MessagingError::HubUnavailable(format!("hub stream {} is gone", self.stream))
        })?;
        tx.send(msg).await.map_err(|_| {
            MessagingError::HubUnavailable(format!("hub stream {} closed", self.stream))
        })
    }

    /// One permit back to the arrival stream's hub, once the request is finished (its reply
    /// written or dropped). Written at once when the hub runs low on our permits, else batched
    /// (see the module docs); a no-op when the stream is gone.
    pub async fn grant(&self) {
        self.grants.grant().await;
    }
}

/// The types an instance announces in every `Register`.
///
/// `queries` are exclusive (one owning service), `shared_queries` may be owned by many services
///. Every registrant of a type must agree on exclusive vs shared: the hub rejects the
/// later `Register` with `ALREADY_EXISTS` otherwise.
///
/// A streaming query is a query type to the hub: the mode is the sender's choice.
/// `streaming_queries` are the
/// exclusive ones, announced in `Register.query_types` next to `queries`; a shared streaming
/// query is listed in `shared_queries` like any shared query. A subscription query is the
/// same: `subscription_queries` are the exclusive ones, a shared one is in `shared_queries` and
/// also in `shared_subscription_queries`. Every subscription type, exclusive or shared, is
/// declared in `Register.subscription_query_types`
/// ([`subscription_query_types`](Self::subscription_query_types)): the hub serves such a type in
/// mode `SUBSCRIPTION` only, and mode `SUBSCRIPTION` for declared types only.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RegisteredTypes {
    pub commands: Vec<String>,
    /// Exclusive unary queries.
    pub queries: Vec<String>,
    /// Shared queries, unary, streaming or subscription.
    pub shared_queries: Vec<String>,
    /// Exclusive streaming queries.
    pub streaming_queries: Vec<String>,
    /// Exclusive subscription queries.
    pub subscription_queries: Vec<String>,
    /// Shared subscription queries (also in `shared_queries`).
    pub shared_subscription_queries: Vec<String>,
    /// The contract of each command and query type above (`Register.contracts`): exactly one per
    /// type, its flags those of the lists. Empty for a `Register` that carries none.
    pub contracts: Vec<proto::MessageContract>,
    /// The contract of each event type this instance consumes (`Register.event_contracts`).
    pub event_contracts: Vec<proto::EventContract>,
}

impl RegisteredTypes {
    fn sorted(mut self) -> Self {
        self.commands.sort();
        self.queries.sort();
        self.shared_queries.sort();
        self.streaming_queries.sort();
        self.subscription_queries.sort();
        self.shared_subscription_queries.sort();
        self.contracts.sort_by(|a, b| a.r#type.cmp(&b.r#type));
        self.event_contracts.sort_by(|a, b| a.r#type.cmp(&b.r#type));
        self
    }

    /// `Register.subscription_query_types`: every subscription query type, exclusive and shared,
    /// sorted.
    pub fn subscription_query_types(&self) -> Vec<String> {
        let mut all = self.subscription_queries.clone();
        all.extend(self.shared_subscription_queries.iter().cloned());
        all.sort();
        all.dedup();
        all
    }

    /// `Register.query_types`: the exclusive queries, unary, streaming and subscription, sorted.
    fn exclusive_query_types(&self) -> Vec<String> {
        let mut all = self.queries.clone();
        all.extend(self.streaming_queries.iter().cloned());
        all.extend(self.subscription_queries.iter().cloned());
        all.sort();
        all.dedup();
        all
    }
}

/// What the hub sends us, handed to the owner (dispatcher and sender) in order.
pub enum Inbound {
    /// A request for one of our handlers; the reply goes to `reply_to`, the stream it arrived on.
    Request {
        request: proto::Request,
        reply_to: ReplyTo,
    },
    Reply(proto::Reply),
    Error(proto::Error),
    /// One answer of a scatter-gather, or one part of a streaming query, this client sent
    ///.
    Part(proto::ReplyPart),
    /// The end of a scatter-gather or of a streaming query this client sent.
    End(proto::ReplyEnd),
    /// Credits for a streaming query this instance handles: `request_id` is the
    /// handler-side id (`<id>#1`).
    Flow(proto::Flow),
    /// The hub asks this instance to act on one of its event processors: answered
    /// with one `ControlReply` on `reply_to`, the stream it arrived on.
    Control {
        request: proto::ControlRequest,
        reply_to: ReplyTo,
    },
    /// The hub cancels a request this instance handles: a streaming query (the sender
    /// left or stopped reading, the hub's limits), or a unary / scatter-gather target whose
    /// gather ended early. Nothing is to be sent for it any more.
    Cancel(proto::Cancel),
    /// That stream was lost. `unsent`: the ids of requests still in its outbound buffer when it
    /// was lost (never taken by the transport, so never written): they may go to another hub with
    /// the same id. Every other request written to it and still pending has an unknown outcome.
    Disconnected {
        stream: StreamId,
        unsent: Vec<String>,
    },
}

impl std::fmt::Debug for Inbound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never print payloads or headers (they may carry a bearer token).
        match self {
            Inbound::Request { request, reply_to } => write!(
                f,
                "Request(id={}, type={}, stream={})",
                request.id, request.r#type, reply_to.stream
            ),
            Inbound::Reply(r) => write!(f, "Reply(request_id={})", r.request_id),
            Inbound::Error(e) => write!(f, "Error(request_id={}, code={})", e.request_id, e.code),
            Inbound::Part(p) => write!(f, "Part(request_id={}, seq={})", p.request_id, p.seq),
            Inbound::End(e) => write!(f, "End(request_id={}, parts={})", e.request_id, e.parts),
            Inbound::Flow(x) => write!(
                f,
                "Flow(request_id={}, credits={})",
                x.request_id, x.credits
            ),
            Inbound::Cancel(c) => write!(
                f,
                "Cancel(request_id={}, reason={})",
                c.request_id, c.reason
            ),
            Inbound::Control { request, reply_to } => write!(
                f,
                "Control(control_id={}, processor={}, stream={})",
                request.control_id, request.processor, reply_to.stream
            ),
            Inbound::Disconnected { stream, unsent } => {
                write!(f, "Disconnected(stream={stream}, unsent={})", unsent.len())
            }
        }
    }
}

/// A hub's refusal of this instance's registration (a `Register` the hub closed the stream on
/// with `ALREADY_EXISTS`, `INVALID_ARGUMENT`, `FAILED_PRECONDITION` (a contract that is live with
/// a different schema), `UNAUTHENTICATED` or `PERMISSION_DENIED`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HubRejection {
    /// The hub's id when it registered this instance before, else the target dialled
    /// (`host:port`): a refused `Register` carries no hub id.
    pub hub: String,
    /// The gRPC status code's name, e.g. `PERMISSION_DENIED`.
    pub code: String,
    /// The hub's message; `None` when it gave none.
    pub description: Option<String>,
    /// When it was refused.
    pub at: SystemTime,
}

/// The name of a gRPC status code, as the protocol spells it.
fn code_name(code: Code) -> String {
    match code {
        Code::AlreadyExists => "ALREADY_EXISTS".into(),
        Code::InvalidArgument => "INVALID_ARGUMENT".into(),
        Code::FailedPrecondition => "FAILED_PRECONDITION".into(),
        Code::Unauthenticated => "UNAUTHENTICATED".into(),
        Code::PermissionDenied => "PERMISSION_DENIED".into(),
        other => format!("{other:?}"),
    }
}

/// The order refusals happened in, over every connection of the process: monotonic, whatever the
/// wall clock does (`HubRejection::at` is for display only).
static REJECTION_SEQ: AtomicU64 = AtomicU64::new(0);

/// A refusal with its place in [`REJECTION_SEQ`].
pub(crate) type Sequenced = (u64, HubRejection);

/// Keeps `rejection` in `latest` unless `latest` holds a later one (by sequence).
pub(crate) fn keep_newer(latest: &Mutex<Option<Sequenced>>, rejection: &Sequenced) {
    let mut latest = latest.lock().unwrap();
    if latest.as_ref().is_none_or(|(seq, _)| *seq < rejection.0) {
        *latest = Some(rejection.clone());
    }
}

/// A handshaken stream that accepts outgoing messages.
struct Live {
    stream: StreamId,
    tx: mpsc::Sender<ClientMessage>,
    ack: RegisterAck,
    grants: Arc<Grants>,
    /// The heartbeats written on the stream since its last echo (or its ack): the silent-hub
    /// count, shared with the stream's loop.
    unanswered: Arc<AtomicU32>,
}

pub struct HubConnection {
    settings: HubSettings,
    service_name: String,
    instance_id: String,
    inbound: mpsc::Sender<Inbound>,
    types: Mutex<RegisteredTypes>,
    live: Mutex<Option<Live>>,
    connected: AtomicBool,
    handshake: watch::Sender<Option<RegisterAck>>,
    /// The later `Register`s (after the handshake) of the current stream: (stream, written,
    /// acknowledged). The hub acks them in order, so the n-th written is acked once n acks came.
    later_registers: watch::Sender<(StreamId, u64, u64)>,
    last_rejection: Mutex<Option<String>>,
    /// What a wait for the registration fails with while [`last_rejection`](Self::last_rejection)
    /// is set: which hub refused this instance and why ([`refusal`](Self::refusal)).
    refusal: Mutex<Option<String>>,
    /// The newest refusal by the hub, kept after a later acceptance.
    latest_rejection: Mutex<Option<Sequenced>>,
    /// The id of the hub the last handshaken stream registered with, kept once that stream ended.
    last_hub_id: Mutex<Option<String>>,
    /// The token resolved for the stream being opened (the last one read from `token_file`); what
    /// every `Register` of the stream carries.
    token: Mutex<Option<SecretString>>,
    /// The access token the current (and next) stream registers with: the provider's latest.
    jwt: Mutex<Option<SecretString>>,
    /// The access token the current stream presented to its hub (its `Register`'s, or the last
    /// refresh it sent): the one to retire when the hub turns the stream down as unauthenticated.
    presented: Mutex<Option<SecretString>>,
    /// `ClientMessage.credentials` written on this connection's streams.
    refreshes_sent: AtomicU64,
    /// The client certificate pair last read and found good (mTLS): what a connect falls back to
    /// while the files cannot be read or are half way through a rotation.
    identity: Mutex<Option<ClientIdentity>>,
    /// The client certificate the last handshaken stream presented.
    certificate: Mutex<Option<Presented>>,
    /// The `credentials` problem logged for the files last, so a repeat goes to `debug`.
    logged_identity_problem: Mutex<Option<String>>,
    /// The stream to close gracefully and reconnect (a client certificate rollover); 0 is none.
    roll: watch::Sender<u64>,
    /// The stream that just ended did so for a rollover: reconnect at once, no backoff.
    rolling: AtomicBool,
    /// The empty-token-file warning was logged and no good read has followed it.
    empty_file_warned: AtomicBool,
    /// A stream of this connection failed or ended at least once.
    failed_once: AtomicBool,
    /// Requests that arrived on this connection's streams and are not finished yet.
    in_flight: Arc<AtomicUsize>,
    hooks: OnceLock<Hooks>,
    reregistering: tokio::sync::Mutex<()>,
    /// The outbound buffer of the current stream, also read by the transport ([`Outbound`]).
    outbound: Mutex<Option<OutboundBuffer>>,
    cancel: CancellationToken,
    task: Mutex<Option<JoinHandle<()>>>,
}

type OutboundBuffer = Arc<Mutex<mpsc::Receiver<ClientMessage>>>;

/// The client certificate a handshaken stream presented.
struct Presented {
    status: CertificateStatus,
    not_before: SystemTime,
    /// Digest of the pair's files ([`ClientIdentity::digest`]).
    digest: [u8; 32],
}

/// The client certificate the last handshaken stream presented, as the pool judges it.
#[derive(Clone, Debug)]
pub(crate) struct PresentedCertificate {
    pub status: CertificateStatus,
    pub not_before: SystemTime,
    /// Digest of the pair's files ([`ClientIdentity::digest`]): equal to the one on disk while
    /// no renewal has appeared.
    pub digest: [u8; 32],
}

/// Why a stream attempt ended.
enum StreamError {
    /// The stream failed, or the hub closed it with this status.
    Hub(Status),
    /// No stream was opened: the token provider could not give an access token (what the token
    /// endpoint said).
    Token(String),
}

impl From<Status> for StreamError {
    fn from(status: Status) -> Self {
        StreamError::Hub(status)
    }
}

/// A stream following the token provider: the tokens it publishes, and the generation of the one
/// this stream registered or refreshed with last.
struct Following {
    tokens: watch::Receiver<Option<Arc<AccessToken>>>,
    sent: u64,
}

/// The request body of a stream: the messages of its outbound buffer, taken one at a time by the
/// transport. The buffer is shared so that, once the stream is lost, what the transport never
/// took can be told apart ([`HubConnection::take_unsent`]).
struct Outbound(OutboundBuffer);

impl tokio_stream::Stream for Outbound {
    type Item = ClientMessage;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<ClientMessage>> {
        self.0.lock().unwrap().poll_recv(cx)
    }
}

/// How a [`super::HubPool`] takes part in a member connection's handshake.
pub(crate) struct Hooks {
    /// `Register.initial_permits` for the stream being opened.
    pub initial_permits: Box<dyn Fn() -> u32 + Send + Sync>,
    /// Called with the handshake before the stream goes live; `false` closes the connection for
    /// good (another connection already reaches that hub).
    pub accept: Box<dyn Fn(&RegisterAck) -> bool + Send + Sync>,
    /// A stream went live or was lost, or the first connect attempt failed.
    pub changed: Box<dyn Fn() + Send + Sync>,
    /// Also counts requests that arrived and are not finished (all connections of the pool).
    pub in_flight: Arc<AtomicUsize>,
    /// Also counts the credential refreshes written (all connections of the pool).
    pub refreshes_sent: Arc<AtomicU64>,
    /// Also keeps the newest refusal (all connections of the pool).
    pub latest_rejection: Arc<Mutex<Option<Sequenced>>>,
    /// Where the hub's notices go once logged (counted, then the callbacks).
    pub notices: Arc<Notices>,
}

impl HubConnection {
    /// A connection to `settings.address` (nothing starts yet). `InvalidMessage` when
    /// `settings.max_concurrent_handlers` is 0.
    pub fn new(
        settings: HubSettings,
        service_name: String,
        instance_id: String,
        inbound: mpsc::Sender<Inbound>,
    ) -> Result<Arc<HubConnection>, MessagingError> {
        settings.check()?;
        let (handshake, _) = watch::channel(None);
        let (later_registers, _) = watch::channel((0, 0, 0));
        let mut settings = settings;
        if settings
            .tls
            .as_ref()
            .is_some_and(HubTls::has_client_certificate)
        {
            // One credential kind per service: the certificate is the identity, and a token next to
            // it would be refused by the hub ([`crate::Config::validate`] refuses the combination;
            // this keeps settings built in code to the same rule).
            settings.token = None;
            settings.token_file = None;
            settings.token_provider = None;
        }
        Ok(Arc::new(HubConnection {
            settings,
            service_name,
            instance_id,
            inbound,
            types: Mutex::new(RegisteredTypes::default()),
            live: Mutex::new(None),
            connected: AtomicBool::new(false),
            handshake,
            later_registers,
            last_rejection: Mutex::new(None),
            refusal: Mutex::new(None),
            latest_rejection: Mutex::new(None),
            last_hub_id: Mutex::new(None),
            token: Mutex::new(None),
            jwt: Mutex::new(None),
            presented: Mutex::new(None),
            refreshes_sent: AtomicU64::new(0),
            identity: Mutex::new(None),
            certificate: Mutex::new(None),
            logged_identity_problem: Mutex::new(None),
            roll: watch::channel(0).0,
            rolling: AtomicBool::new(false),
            empty_file_warned: AtomicBool::new(false),
            failed_once: AtomicBool::new(false),
            in_flight: Arc::new(AtomicUsize::new(0)),
            hooks: OnceLock::new(),
            reregistering: tokio::sync::Mutex::new(()),
            outbound: Mutex::new(None),
            cancel: CancellationToken::new(),
            task: Mutex::new(None),
        }))
    }

    /// The command and exclusive query types announced in every `Register`, no shared query
    /// types; set before [`start`](Self::start). See
    /// [`set_registered_types`](Self::set_registered_types).
    pub fn set_types(&self, command_types: Vec<String>, query_types: Vec<String>) {
        self.set_registered_types(RegisteredTypes {
            commands: command_types,
            queries: query_types,
            ..RegisteredTypes::default()
        });
    }

    /// The types announced in every `Register`; set before [`start`](Self::start).
    pub fn set_registered_types(&self, types: RegisteredTypes) {
        *self.types.lock().unwrap() = types.sorted();
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// The target this connection dials (`HubSettings.address`).
    pub fn address(&self) -> &str {
        &self.settings.address
    }

    /// The id of the hub behind the current handshaken stream: its `RegisterAck.hub_id` (should
    /// it be empty, its target as `host:port`). `None` while there is no handshaken stream.
    pub fn hub_id(&self) -> Option<String> {
        self.handshake()
            .map(|ack| hub_id(&ack, &self.settings.address))
    }

    /// Requests that arrived on this connection and whose handler has not finished
    /// ([`ReplyTo::grant`] not called yet).
    pub fn inbound_in_flight(&self) -> usize {
        self.in_flight.load(Ordering::SeqCst)
    }

    /// True once a stream of this connection failed or ended (the first connect attempt is over
    /// without a lasting stream).
    pub(crate) fn failed_once(&self) -> bool {
        self.failed_once.load(Ordering::SeqCst)
    }

    pub(crate) fn set_hooks(&self, hooks: Hooks) {
        let _ = self.hooks.set(hooks);
    }

    fn changed(&self) {
        if let Some(h) = self.hooks.get() {
            (h.changed)();
        }
    }

    /// Spawns the connect loop. Returns immediately; use [`await_registered`](Self::await_registered).
    pub fn start(self: &Arc<Self>) {
        let me = Arc::clone(self);
        let handle = tokio::spawn(async move { me.connect_loop().await });
        *self.task.lock().unwrap() = Some(handle);
    }

    /// True once the current stream completed its handshake (the hub's `RegisterAck`), which
    /// confirms the registration.
    pub async fn await_registered(&self, timeout: Duration) -> bool {
        let mut rx = self.handshake.subscribe();
        if rx.borrow().is_some() {
            return true;
        }
        tokio::time::timeout(timeout, async {
            while rx.changed().await.is_ok() {
                if rx.borrow().is_some() {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap_or(false)
    }

    /// The `RegisterAck` of the current stream, `None` while there is no handshaken stream.
    pub fn handshake(&self) -> Option<RegisterAck> {
        self.handshake.borrow().clone()
    }

    /// The id of the current handshaken stream.
    pub fn current_stream(&self) -> Option<StreamId> {
        self.live.lock().unwrap().as_ref().map(|l| l.stream)
    }

    /// True while a stream is open (the `Register` was written), handshaken or not.
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    /// Why the hub refuses this instance now: the message of its latest refusal of a `Register`
    /// (or of the access token's endpoint, when no stream could be opened); `None` once a
    /// registration is accepted again.
    pub fn last_rejection(&self) -> Option<String> {
        self.last_rejection.lock().unwrap().clone()
    }

    /// While the hub refuses this instance now ([`last_rejection`](Self::last_rejection)), the
    /// error a wait for the registration fails with: `hub <target> rejected the registration of
    /// <service> (<instance>): <CODE> (<hub's message>)`, or for an access token it could not get
    /// `no access token for <service> (<instance>), not connecting to <target>: <reason>`.
    pub(crate) fn refusal(&self) -> Option<String> {
        self.refusal.lock().unwrap().clone()
    }

    /// Keeps a refusal: `message` for [`last_rejection`](Self::last_rejection), `error` for
    /// [`refusal`](Self::refusal).
    fn refused(&self, message: &str, error: String) {
        *self.last_rejection.lock().unwrap() = Some(message.to_string());
        *self.refusal.lock().unwrap() = Some(error);
    }

    /// The hub's newest refusal of a `Register`, kept after a later acceptance (replaced by a
    /// newer refusal only); `None` while it never refused. A failure to get an access token is
    /// not a hub's refusal and is not kept here.
    pub fn latest_rejection(&self) -> Option<HubRejection> {
        self.latest_rejection_sequenced().map(|(_, r)| r)
    }

    pub(crate) fn latest_rejection_sequenced(&self) -> Option<Sequenced> {
        self.latest_rejection.lock().unwrap().clone()
    }

    fn record_rejection(&self, status: &Status) {
        let rejection = HubRejection {
            hub: self
                .last_hub_id()
                .unwrap_or_else(|| super::targets::target_id(&self.settings.address)),
            code: code_name(status.code()),
            description: Some(status.message().to_string()).filter(|m| !m.is_empty()),
            at: SystemTime::now(),
        };
        let rejection = (REJECTION_SEQ.fetch_add(1, Ordering::SeqCst) + 1, rejection);
        // This connection's own slot: always the one just recorded.
        *self.latest_rejection.lock().unwrap() = Some(rejection.clone());
        if let Some(h) = self.hooks.get() {
            keep_newer(&h.latest_rejection, &rejection);
        }
    }

    /// The id of the hub this connection last registered with (as [`hub_id`](Self::hub_id)),
    /// kept after that stream ended; `None` until a first registration.
    pub fn last_hub_id(&self) -> Option<String> {
        self.last_hub_id.lock().unwrap().clone()
    }

    /// How this connection authenticates: the kind, for a JWT the expiry of the current access
    /// token, the last token fetch error and the fetch counts, for a client certificate the one
    /// the current stream presented (its fingerprint, `notAfter`, rotations).
    pub fn auth(&self) -> AuthStatus {
        let mut status = Self::auth_of(&self.settings);
        if status.kind == AuthKind::Certificate {
            status.certificate = self
                .certificate
                .lock()
                .unwrap()
                .as_ref()
                .map(|p| p.status.clone());
        }
        status
    }

    /// [`auth`](Self::auth) of connections made with `settings`.
    pub(crate) fn auth_of(settings: &HubSettings) -> AuthStatus {
        if settings
            .tls
            .as_ref()
            .is_some_and(HubTls::has_client_certificate)
        {
            return AuthStatus {
                kind: AuthKind::Certificate,
                token_expires_at: None,
                last_error: None,
                token_fetches: TokenStats::default(),
                certificate: None,
            };
        }
        if let Some(provider) = &settings.token_provider {
            return provider.status();
        }
        let token =
            settings.token_file.is_some() || settings.token.as_ref().is_some_and(|t| !t.is_blank());
        AuthStatus {
            kind: if token {
                AuthKind::Token
            } else {
                AuthKind::None
            },
            token_expires_at: None,
            last_error: None,
            token_fetches: TokenStats::default(),
            certificate: None,
        }
    }

    /// The credential refreshes (`ClientMessage.credentials`) written to hubs so far
    /// (`snodra_hub_client_credentials_refreshes_sent_total`).
    pub fn credentials_refreshes_sent(&self) -> u64 {
        self.refreshes_sent.load(Ordering::Relaxed)
    }

    /// Writes to the current handshaken stream and returns its id; `HubUnavailable` when there is
    /// none or the write fails.
    pub async fn send(&self, msg: ClientMessage) -> Result<StreamId, MessagingError> {
        self.send_with(|_, _| Ok((msg, ()))).await.map(|(s, ())| s)
    }

    /// Builds a message for the current handshaken stream and writes it there. `build` runs while
    /// the stream is still current, with its id and the hub's ack, so whatever it records (a
    /// pending request tagged with the stream id) happens before that stream's
    /// [`Inbound::Disconnected`] can be emitted; it may refuse the stream with an error, which is
    /// returned and nothing is written. Returns
    /// the stream id and `build`'s extra value; `HubUnavailable` when there is no handshaken
    /// stream or the write fails (nothing was written).
    pub async fn send_with<T>(
        &self,
        build: impl FnOnce(StreamId, &RegisterAck) -> Result<(ClientMessage, T), MessagingError>,
    ) -> Result<(StreamId, T), MessagingError> {
        let (stream, tx, msg, extra) = {
            let live = self.live.lock().unwrap();
            let Some(live) = live.as_ref() else {
                return Err(MessagingError::HubUnavailable(
                    "not connected to the hub".into(),
                ));
            };
            let (msg, extra) = build(live.stream, &live.ack)?;
            (live.stream, live.tx.clone(), msg, extra)
        };
        tx.send(msg)
            .await
            .map_err(|_| MessagingError::HubUnavailable("hub stream closed".into()))?;
        Ok((stream, extra))
    }

    /// Writes `msg` to the handshaken stream `stream` only: `HubUnavailable` when that stream is
    /// not the current one (it was lost, and so was whatever `msg` refers to) or the write
    /// fails. For a `Flow` or `Cancel` of a request written to `stream`: a newer stream is
    /// another session, which knows nothing of the request.
    pub async fn send_on(
        &self,
        stream: StreamId,
        msg: ClientMessage,
    ) -> Result<(), MessagingError> {
        let tx = {
            let live = self.live.lock().unwrap();
            match live.as_ref() {
                Some(live) if live.stream == stream => live.tx.clone(),
                _ => {
                    return Err(MessagingError::HubUnavailable(format!(
                        "hub stream {stream} is gone"
                    )));
                }
            }
        };
        tx.send(msg)
            .await
            .map_err(|_| MessagingError::HubUnavailable("hub stream closed".into()))
    }

    /// Tops the current stream up to `share` permits in all (the initial offer plus earlier
    /// top-ups) with one `Permits` message, when the stream offered fewer; never lowers them
    /// ([`super::HubPool`]: a hub left, the others take its share). The message is
    /// `Permits{count = share - offered, grant = share}`: the grant raises the hub's permit cap on
    /// the session (`initial_permits` until then) so the hub keeps the top-up.
    pub(crate) async fn top_up(&self, share: u32) {
        let Some((stream, grants)) = self
            .live
            .lock()
            .unwrap()
            .as_ref()
            .map(|l| (l.stream, Arc::clone(&l.grants)))
        else {
            return;
        };
        let count = grants.raise(share);
        if count > 0 {
            tracing::debug!(service = %self.service_name, address = %self.settings.address, stream, count, share, "permits topped up");
            grants.send(count, share).await;
        }
    }

    /// Writes the `Register` again, with the types set now ([`set_types`](Self::set_types)), to
    /// the current handshaken stream. With no types the hub stops routing to this instance there
    /// and hands its queue to other instances, while replies to requests it already forwarded
    /// still go through. `HubUnavailable` when there is no handshaken stream.
    pub(crate) async fn reregister(&self) -> Result<(StreamId, u64), MessagingError> {
        // One at a time: the message built last (with the types set last) is written last.
        let _order = self.reregistering.lock().await;
        let (tx, initial, stream, unanswered) = {
            let live = self.live.lock().unwrap();
            let live = live
                .as_ref()
                .ok_or_else(|| MessagingError::HubUnavailable("not connected to the hub".into()))?;
            (
                live.tx.clone(),
                live.grants.initial(),
                live.stream,
                Arc::clone(&live.unanswered),
            )
        };
        // Counted before it is written: its ack may be handled before `send` returns.
        let ours = self.count_later_register(stream);
        tx.send(self.register(initial))
            .await
            .map_err(|_| MessagingError::HubUnavailable("hub stream closed".into()))?;
        later_heartbeat(&tx, &unanswered).await?;
        Ok((stream, ours))
    }

    /// Counts one more `Register` written on `stream` after its handshake: its number.
    fn count_later_register(&self, stream: StreamId) -> u64 {
        let mut n = 0;
        self.later_registers.send_modify(|(s, written, acked)| {
            if *s != stream {
                *s = stream;
                *written = 0;
                *acked = 0;
            }
            *written += 1;
            n = *written;
        });
        n
    }

    /// Writes a `Register` with no types to the current handshaken stream, without changing the
    /// types later streams register with: the hub stops routing to this instance on this stream
    /// and hands its queue to other instances, while replies to requests it already forwarded
    /// still go through. The first step of a certificate rollover. `HubUnavailable` when there is
    /// no handshaken stream.
    pub(crate) async fn deregister(&self) -> Result<(), MessagingError> {
        let _order = self.reregistering.lock().await;
        let (tx, initial, unanswered) = {
            let live = self.live.lock().unwrap();
            let live = live
                .as_ref()
                .ok_or_else(|| MessagingError::HubUnavailable("not connected to the hub".into()))?;
            (
                live.tx.clone(),
                live.grants.initial(),
                Arc::clone(&live.unanswered),
            )
        };
        if let Some(stream) = self.live.lock().unwrap().as_ref().map(|l| l.stream) {
            self.count_later_register(stream);
        }
        tx.send(self.register_with(RegisteredTypes::default(), initial))
            .await
            .map_err(|_| MessagingError::HubUnavailable("hub stream closed".into()))?;
        later_heartbeat(&tx, &unanswered).await
    }

    /// The first step of a graceful shutdown: registers
    /// no types from now on (a stream opened later registers none either) and writes that
    /// `Register` to the current handshaken stream, then waits at most `within` for the hub's
    /// ack. The hub stops routing to this instance and hands its queue to other instances at
    /// once, while replies to requests it already forwarded still go through. False when there
    /// is no handshaken stream or the ack did not come in time.
    pub(crate) async fn deregister_for_shutdown(&self, within: Duration) -> bool {
        self.set_registered_types(RegisteredTypes::default());
        let mut acks = self.later_registers.subscribe();
        // The write too is bounded: a stalled stream must not hold the shutdown.
        tokio::time::timeout(within, async {
            let Ok((stream, ours)) = self.reregister().await else {
                return false;
            };
            // Only the ack of this very Register counts (the n-th later ack of the stream).
            loop {
                {
                    let (s, _, acked) = *acks.borrow_and_update();
                    if s == stream && acked >= ours {
                        return true;
                    }
                }
                if acks.changed().await.is_err() {
                    return false;
                }
            }
        })
        .await
        .unwrap_or(false)
    }

    /// Closes stream `stream` gracefully (half-close, then waiting for the hub, bounded) and
    /// reconnects at once, reading the certificate files again: the third and fourth steps of a
    /// certificate rollover. Does nothing when `stream` is not the one being served.
    pub(crate) fn roll_over(&self, stream: StreamId) {
        self.roll.send_replace(stream);
    }

    /// The client certificate the last handshaken stream presented (mTLS only).
    pub(crate) fn presented_certificate(&self) -> Option<PresentedCertificate> {
        self.certificate
            .lock()
            .unwrap()
            .as_ref()
            .map(|p| PresentedCertificate {
                status: p.status.clone(),
                not_before: p.not_before,
                digest: p.digest,
            })
    }

    /// Waits (at most `timeout`) until everything queued for the current stream has been taken by
    /// the transport, so closing it does not drop a last reply or `Register`.
    pub(crate) async fn flushed(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let pending = self
                .live
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|l| l.tx.capacity() < l.tx.max_capacity());
            if !pending || tokio::time::Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// Makes writes to the current stream fail as if it had just dropped and the connection had
    /// not noticed yet (tests of the failover of requests that were never written).
    #[doc(hidden)]
    pub fn sever_writes(&self) {
        if let Some(live) = self.live.lock().unwrap().as_mut() {
            let (closed, _) = mpsc::channel(1);
            live.tx = closed;
        }
    }

    /// Stops the loop and closes the stream (the hub then drops this instance immediately), after
    /// what was queued for it has been written: see [`close_stream`](Self::close_stream).
    pub async fn shutdown(&self) {
        self.cancel.cancel();
        let handle = self.task.lock().unwrap().take();
        if let Some(handle) = handle {
            let _ = handle.await;
        }
        *self.live.lock().unwrap() = None;
        self.connected.store(false, Ordering::SeqCst);
        self.handshake.send_replace(None);
    }

    async fn connect_loop(self: Arc<Self>) {
        let mut backoff = self.settings.backoff_min;
        let mut failures: u32 = 0;
        // The rejection logged at `error` last, so a repeat goes to `debug`.
        let mut logged_rejection: Option<(Code, String)> = None;
        // The same for a failure to get an access token.
        let mut logged_token_error: Option<String> = None;
        // The plain-text/TLS hint went to `warn` already (once, whatever the attempt number).
        let mut logged_hint = false;
        while !self.cancel.is_cancelled() {
            let stream = NEXT_STREAM.fetch_add(1, Ordering::SeqCst);
            let outcome = self.run_stream(stream).await;
            self.connected.store(false, Ordering::SeqCst);
            // The first attempt is over: the pool no longer counts this hub in its split.
            let first_failure = !self.failed_once.swap(true, Ordering::SeqCst);
            // Clear the live stream before announcing the loss: a request is tagged with a stream
            // only while that stream is live, so it is always failed by this Disconnected.
            *self.live.lock().unwrap() = None;
            let unsent = self.take_unsent();
            let reached_handshake = self.handshake.send_replace(None).is_some();
            let _ = self
                .inbound
                .send(Inbound::Disconnected { stream, unsent })
                .await;
            if reached_handshake || first_failure {
                self.changed();
            }
            if self.cancel.is_cancelled() {
                break;
            }
            if self.rolling.swap(false, Ordering::SeqCst) {
                // A certificate rollover closed the stream on purpose: back at once with the new pair.
                backoff = self.settings.backoff_min;
                failures = 0;
                continue;
            }
            let (status, token_error) = match outcome {
                Ok(()) => (Status::unavailable("hub closed the stream"), None),
                Err(StreamError::Hub(s)) => {
                    self.retire_refused_token(&s);
                    (s, None)
                }
                // Distinguishable from a hub refusal: the hub was never asked.
                Err(StreamError::Token(message)) => (
                    Status::unauthenticated(format!(
                        "no access token for {} ({}): {message}",
                        self.service_name, self.instance_id
                    )),
                    Some(message),
                ),
            };
            // A hub that acknowledged the Register is healthy: come back quickly. One that
            // accepts the stream and then rejects it never reaches the handshake.
            if reached_handshake {
                backoff = self.settings.backoff_min;
                failures = 0;
                logged_rejection = None;
                logged_token_error = None;
                logged_hint = false;
            }
            failures += 1;
            let max = self.settings.backoff_max;
            let wait = if let Some(reason) = token_error {
                // No stream was opened: the token endpoint refused or could not be reached. Surfaced
                // like a rejection, retried with the normal backoff (a recovered endpoint is used at
                // once).
                self.refused(
                    status.message(),
                    format!(
                        "no access token for {} ({}), not connecting to {}: {reason}",
                        self.service_name,
                        self.instance_id,
                        super::targets::target_id(&self.settings.address)
                    ),
                );
                let wait = jittered(backoff, max, random_unit());
                if logged_token_error.as_deref() == Some(status.message()) {
                    tracing::debug!(service = %self.service_name, instance = %self.instance_id, address = %self.settings.address, reason = status.message(), retry_in = %duration_text(wait), "could not get an access token for the hub");
                } else {
                    tracing::error!(service = %self.service_name, instance = %self.instance_id, address = %self.settings.address, reason = status.message(), retry_in = %duration_text(wait), "could not get an access token for the hub; no stream opened");
                    logged_token_error = Some(status.message().to_string());
                }
                backoff = (backoff * 2).min(max);
                wait
            } else if reached_handshake
                && status.code() == Code::Unauthenticated
                && self.presents_certificate()
                && status.message().contains(CERTIFICATE_EXPIRED)
            {
                // The hub ends a certificate session at the certificate's notAfter ("certificate
                // expired", no grace): not a refusal of the registration. Back from the backoff
                // floor, reading the files again (a renewed pair is presented; the expired one
                // fails the next attempt at the pair check, which is logged as such). Any other
                // UNAUTHENTICATED close is a refusal.
                let wait = jittered(self.settings.backoff_min, max, random_unit());
                tracing::info!(service = %self.service_name, instance = %self.instance_id, address = %self.settings.address, reason = status.message(), retry_in = %duration_text(wait), "the hub ended the certificate session; reconnecting with the certificate in the files");
                wait
            } else if is_rejection(status.code()) {
                let description = Some(status.message())
                    .filter(|m| !m.is_empty())
                    .map(|m| format!(" ({m})"))
                    .unwrap_or_default();
                self.refused(
                    status.message(),
                    format!(
                        "hub {} rejected the registration of {} ({}): {}{description}",
                        super::targets::target_id(&self.settings.address),
                        self.service_name,
                        self.instance_id,
                        code_name(status.code()),
                    ),
                );
                self.record_rejection(&status);
                let wait = jittered(max, max, random_unit());
                let key = (status.code(), status.message().to_string());
                if logged_rejection.as_ref() == Some(&key) {
                    tracing::debug!(service = %self.service_name, instance = %self.instance_id, address = %self.settings.address, code = ?status.code(), reason = status.message(), retry_in = %duration_text(wait), "hub rejected the registration");
                } else {
                    tracing::error!(service = %self.service_name, instance = %self.instance_id, address = %self.settings.address, code = ?status.code(), reason = status.message(), retry_in = %duration_text(wait), "hub rejected the registration");
                    logged_rejection = Some(key);
                }
                wait
            } else {
                let wait = jittered(backoff, max, random_unit());
                // The first failure is logged at `warn`; so is the first one that carries the TLS
                // hint, which a later attempt may be the first to show (the hub came up as a TLS
                // one after a refused connect).
                let hinted = status.message().contains(PLAIN_TEXT_HINT);
                let loud = if hinted {
                    !std::mem::replace(&mut logged_hint, true)
                } else {
                    failures == 1
                };
                if loud {
                    tracing::warn!(service = %self.service_name, instance = %self.instance_id, address = %self.settings.address, reason = %describe(&status), retry_in = %duration_text(wait), "hub stream closed; reconnecting");
                } else {
                    tracing::debug!(service = %self.service_name, instance = %self.instance_id, address = %self.settings.address, reason = %describe(&status), retry_in = %duration_text(wait), "hub stream closed; reconnecting");
                }
                backoff = (backoff * 2).min(max);
                wait
            };
            tokio::select! {
                _ = tokio::time::sleep(wait) => {}
                _ = self.cancel.cancelled() => break,
            }
        }
    }

    /// The hub ended the stream with `UNAUTHENTICATED` (a Register or refresh refused, "token
    /// expired", "unknown signing key", "credentials expired" ...): the access token it presented is
    /// not offered again, the next stream gets a new one. `PERMISSION_DENIED` (wrong `azp`, no ACL
    /// entry) leaves it: a new token would not help and the IdP is not to be hammered.
    fn retire_refused_token(&self, status: &Status) {
        if status.code() != Code::Unauthenticated {
            return;
        }
        // Only what this stream presented, and the provider drops it only while it is still the
        // current one: a newer token fetched meanwhile is not discarded.
        let (Some(provider), Some(token)) = (
            &self.settings.token_provider,
            self.presented.lock().unwrap().take(),
        ) else {
            return;
        };
        provider.invalidate(&token);
    }

    /// One stream from connect to failure. `Ok(())` when the hub ended it or we were cancelled.
    async fn run_stream(&self, stream_id: StreamId) -> Result<(), StreamError> {
        self.resolve_token()?;
        // JWT: the access token comes first, so that a token endpoint that refuses opens no stream.
        let mut following = match &self.settings.token_provider {
            Some(provider) => {
                // Subscribed before the fetch: a token published meanwhile is a change to follow.
                let tokens = provider.subscribe();
                let token = tokio::select! {
                    token = provider.token() => token,
                    _ = self.cancel.cancelled() => return Ok(()),
                }
                .map_err(|e| StreamError::Token(e.to_string()))?;
                *self.jwt.lock().unwrap() = Some(token.value().clone());
                *self.presented.lock().unwrap() = Some(token.value().clone());
                Some(Following {
                    tokens,
                    sent: token.generation(),
                })
            }
            None => None,
        };
        let tls = self.settings.tls.clone();
        let mut target = grpc_target(&self.settings.address);
        if tls.is_some() {
            // tonic speaks TLS only to an `https` URI, whatever the endpoint's TLS config says.
            if let Some(rest) = target.strip_prefix("http://") {
                target = format!("https://{rest}");
            }
        }
        let identity = match tls.as_ref().filter(|t| t.has_client_certificate()) {
            Some(t) => Some(self.load_identity(t)?),
            None => None,
        };
        let mut endpoint = Endpoint::from_shared(target)
            .map_err(|e| Status::invalid_argument(format!("bad hub address: {e}")))?
            .connect_timeout(self.settings.handshake_timeout)
            .http2_keep_alive_interval(KEEPALIVE_INTERVAL)
            .keep_alive_timeout(KEEPALIVE_TIMEOUT)
            .keep_alive_while_idle(true);
        if let Some(tls) = &tls {
            endpoint =
                tls::configure(endpoint, tls, identity.as_ref()).map_err(Status::unavailable)?;
        }
        let plain = tls.is_none();
        let hint = Hint {
            plain,
            client_certificate: identity.is_some(),
        };
        let channel = endpoint.connect().await.map_err(|e| {
            let cause = tls::chain(&e);
            Status::unavailable(if plain {
                cause
            } else if identity.is_some() {
                format!("{cause} (TLS to the hub failed: does it serve TLS, does its certificate match hub_tls ca_file and server_name, and does it trust the CA of the client certificate?)")
            } else {
                format!("{cause} (TLS to the hub failed: does it serve TLS, does its certificate match hub_tls ca_file and server_name, and does it require a client certificate?)")
            })
        })?;
        let mut client = HubClient::new(channel);
        let (tx, rx) = mpsc::channel::<ClientMessage>(256);
        let rx = Arc::new(Mutex::new(rx));
        *self.outbound.lock().unwrap() = Some(Arc::clone(&rx));
        // A peer that accepts TCP but never answers the HTTP/2 handshake must not hang the loop.
        let mut stream = tokio::time::timeout(
            self.settings.handshake_timeout,
            client.connect(Outbound(rx)),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("hub did not answer the connect handshake in time"))?
        .map_err(|s| hint.apply(s))?
        .into_inner();

        // The Register is the first message of every stream; its ack completes the handshake.
        let initial_permits = match self.hooks.get() {
            Some(h) => (h.initial_permits)(),
            None => self.settings.max_concurrent_handlers.min(u32::MAX as usize) as u32,
        };
        tx.send(self.register(initial_permits))
            .await
            .map_err(|_| Status::unavailable("stream closed before Register"))?;
        tx.send(heartbeat())
            .await
            .map_err(|_| Status::unavailable("stream closed before first heartbeat"))?;
        self.connected.store(true, Ordering::SeqCst);
        let mut counters = vec![Arc::clone(&self.in_flight)];
        counters.extend(self.hooks.get().map(|h| Arc::clone(&h.in_flight)));
        let grants = Grants::counting(tx.downgrade(), initial_permits, counters);
        let reply_to = ReplyTo {
            stream: stream_id,
            tx: tx.downgrade(),
            grants: Arc::clone(&grants),
        };

        let mut roll = self.roll.subscribe();
        let mut interval = HEARTBEAT_INTERVAL_BEFORE_ACK;
        let mut ticker = ticker(interval);
        // The silent-hub check, armed by the ack (before it the handshake timeout applies): the
        // last sign of life (the ack, then each echo) and the heartbeats sent since it.
        let mut last_echo = tokio::time::Instant::now();
        let unanswered = Arc::new(AtomicU32::new(0));
        let handshake_deadline = tokio::time::Instant::now() + self.settings.handshake_timeout;
        let mut handshake: Option<RegisterAck> = None;
        // The notices logged on this stream (each contract and kind once per session).
        let mut notices_logged = HashSet::new();
        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    self.close_stream(tx, &mut stream, handshake.as_ref(), &mut notices_logged).await;
                    return Ok(());
                }
                rolled = async {
                    loop {
                        if roll.changed().await.is_err() {
                            return false;
                        }
                        if *roll.borrow_and_update() == stream_id {
                            return true;
                        }
                    }
                } => {
                    if rolled {
                        self.rolling.store(true, Ordering::SeqCst);
                        self.close_stream(tx, &mut stream, handshake.as_ref(), &mut notices_logged).await;
                        return Ok(());
                    }
                }
                _ = tokio::time::sleep_until(handshake_deadline), if handshake.is_none() => {
                    return Err(Status::deadline_exceeded("registration not confirmed in time").into());
                }
                _ = ticker.tick() => {
                    if handshake.is_some() {
                        let since = last_echo.elapsed();
                        let count = unanswered.load(Ordering::SeqCst);
                        if hub_silent(since, count, interval) {
                            return Err(Status::unavailable(format!("no heartbeat echo for {since:?} ({count} heartbeats unanswered)")).into());
                        }
                        unanswered.fetch_add(1, Ordering::SeqCst);
                    }
                    tx.send(heartbeat()).await.map_err(|_| Status::unavailable("stream closed"))?;
                    self.follow_token_file(&tx, handshake.is_some()).await?;
                }
                changed = async {
                    match following.as_mut() {
                        Some(f) => f.tokens.changed().await.is_ok(),
                        None => std::future::pending().await,
                    }
                } => {
                    if changed {
                        self.follow_token(&tx, handshake.is_some(), following.as_mut()).await?;
                    } else {
                        following = None;
                    }
                }
                msg = stream.message() => match msg.map_err(|s| if handshake.is_none() { hint.apply(s) } else { s })? {
                    None => return Ok(()),
                    Some(proto::ServerMessage { message: None }) => {}
                    Some(proto::ServerMessage { message: Some(m) }) => match m {
                        server_message::Message::RegisterAck(ack) => {
                            if handshake.is_none() {
                                if ack.heartbeat_interval_ms > 0 {
                                    interval = Duration::from_millis(ack.heartbeat_interval_ms.into());
                                    ticker = self::ticker(interval);
                                }
                                if !self.accept(&ack) {
                                    return Ok(());
                                }
                                tracing::info!(service = %self.service_name, instance = %self.instance_id, hub = %ack.hub_id, address = %self.settings.address, heartbeat = ?interval, "registered with the hub");
                                last_echo = tokio::time::Instant::now();
                                unanswered.store(0, Ordering::SeqCst);
                                self.go_live(stream_id, &tx, &ack, &grants, &unanswered, identity.as_ref());
                                handshake = Some(ack);
                                // A token published since the Register went out.
                                self.follow_token(&tx, handshake.is_some(), following.as_mut()).await?;
                            } else {
                                // Every later Register is acked too; the values do not change.
                                self.go_live(stream_id, &tx, &ack, &grants, &unanswered, identity.as_ref());
                                handshake = Some(ack);
                            }
                        }
                        // Before the ack an echo confirms nothing; after it, it shows the hub alive.
                        server_message::Message::Heartbeat(_) => if handshake.is_some() {
                            last_echo = tokio::time::Instant::now();
                            unanswered.store(0, Ordering::SeqCst);
                        },
                        server_message::Message::Request(request) => {
                            // A subscription is passive: the hub spent no permit on it and no
                            // handler runs for it, so it is neither a permit to give back nor a
                            // handler in flight (it would stay counted for good).
                            if request.mode != RequestMode::Subscription as i32 {
                                grants.received();
                            }
                            self.forward(Inbound::Request { request, reply_to: reply_to.clone() }).await?
                        }
                        server_message::Message::Reply(r) => self.forward(Inbound::Reply(r)).await?,
                        server_message::Message::Error(e) => self.forward(Inbound::Error(e)).await?,
                        server_message::Message::Part(p) => self.forward(Inbound::Part(p)).await?,
                        server_message::Message::End(e) => self.forward(Inbound::End(e)).await?,
                        server_message::Message::Flow(x) => self.forward(Inbound::Flow(x)).await?,
                        server_message::Message::Cancel(c) => self.forward(Inbound::Cancel(c)).await?,
                        // Processor control: answered on this stream.
                        server_message::Message::Control(request) => {
                            self.forward(Inbound::Control { request, reply_to: reply_to.clone() }).await?
                        }
                        // Informational, before the ack as after it: logged, counted, passed on.
                        server_message::Message::Notice(n) => {
                            self.notice(n, handshake.as_ref(), &mut notices_logged);
                        }
                    },
                },
            }
        }
    }

    /// The provider published a token: it is what later `Register`s and streams carry; once the
    /// stream is handshaken and has not sent it yet, it goes to the hub as
    /// `ClientMessage.credentials` (before the ack it waits for the ack).
    async fn follow_token(
        &self,
        tx: &mpsc::Sender<ClientMessage>,
        handshaken: bool,
        following: Option<&mut Following>,
    ) -> Result<(), Status> {
        let Some(following) = following else {
            return Ok(());
        };
        let Some(token) = following.tokens.borrow_and_update().clone() else {
            return Ok(());
        };
        if token.generation() <= following.sent {
            return Ok(());
        }
        *self.jwt.lock().unwrap() = Some(token.value().clone());
        if !handshaken {
            return Ok(());
        }
        following.sent = token.generation();
        self.send_refresh(
            tx,
            proto::credentials::Kind::Jwt(token.value().expose().to_string()),
        )
        .await?;
        *self.presented.lock().unwrap() = Some(token.value().clone());
        tracing::debug!(service = %self.service_name, address = %self.settings.address, expires_at = ?token.expires_at(), "access token refreshed on the hub stream");
        Ok(())
    }

    /// A static token session whose `token_file` changed: the new token goes to the hub on the
    /// handshaken stream (rotation without a reconnect). A file that cannot be read or is empty
    /// changes nothing, as at a reconnect.
    async fn follow_token_file(
        &self,
        tx: &mpsc::Sender<ClientMessage>,
        handshaken: bool,
    ) -> Result<(), Status> {
        let Some(path) = self.settings.token_file.as_ref() else {
            return Ok(());
        };
        if self.settings.token_provider.is_some() || !handshaken {
            return Ok(());
        }
        let Ok(Some(token)) = crate::security::read_token_file(path) else {
            return Ok(());
        };
        {
            let mut current = self.token.lock().unwrap();
            if current.as_ref() == Some(&token) {
                return Ok(());
            }
            *current = Some(token.clone());
        }
        self.send_refresh(
            tx,
            proto::credentials::Kind::Token(token.expose().to_string()),
        )
        .await?;
        tracing::debug!(service = %self.service_name, address = %self.settings.address, "hub token file changed; refreshed on the hub stream");
        Ok(())
    }

    async fn send_refresh(
        &self,
        tx: &mpsc::Sender<ClientMessage>,
        kind: proto::credentials::Kind,
    ) -> Result<(), Status> {
        tx.send(ClientMessage {
            message: Some(client_message::Message::Credentials(proto::Credentials {
                kind: Some(kind),
            })),
        })
        .await
        .map_err(|_| Status::unavailable("stream closed"))?;
        self.refreshes_sent.fetch_add(1, Ordering::Relaxed);
        if let Some(h) = self.hooks.get() {
            h.refreshes_sent.fetch_add(1, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Closes the stream (on a shutdown or a certificate rollover) without losing what is still on
    /// its way to the hub (a subscription's last updates and `ReplyEnd`): the request side is
    /// half-closed once the transport has taken everything queued, and the hub finishing its side
    /// is awaited (bounded), handling what it sends meanwhile (late replies to our requests).
    /// Dropping the response stream at once would reset the RPC, discarding whatever the
    /// transport had not written yet, and a hub that never saw a subscription target's end would
    /// fail the subscription with HANDLER_DISCONNECTED.
    async fn close_stream(
        &self,
        tx: mpsc::Sender<ClientMessage>,
        stream: &mut tonic::Streaming<proto::ServerMessage>,
        handshake: Option<&RegisterAck>,
        notices_logged: &mut HashSet<NoticeKey>,
    ) {
        // The senders are the live stream's and ours: with none left the buffer ends after the
        // messages still in it, and the transport ends the request.
        *self.live.lock().unwrap() = None;
        drop(tx);
        // What the hub still sends meanwhile is handled as on a live stream: the replies, errors
        // and parts of our own requests reach their callers (a request the drain gave up waiting
        // for is answered late, not failed). A request pushed to us now cannot be answered any
        // more (our side is closed); the hub fails it when the stream ends.
        let finished = tokio::time::timeout(SHUTDOWN_CLOSE_TIMEOUT, async {
            while let Ok(Some(msg)) = stream.message().await {
                let Some(msg) = msg.message else { continue };
                let inbound = match msg {
                    server_message::Message::Reply(r) => Inbound::Reply(r),
                    server_message::Message::Error(e) => Inbound::Error(e),
                    server_message::Message::Part(p) => Inbound::Part(p),
                    server_message::Message::End(e) => Inbound::End(e),
                    server_message::Message::Flow(x) => Inbound::Flow(x),
                    server_message::Message::Cancel(c) => Inbound::Cancel(c),
                    server_message::Message::Request(_) => {
                        tracing::debug!(service = %self.service_name, address = %self.settings.address, "a request arrived while the stream was closing; the hub fails it when the stream ends");
                        continue;
                    }
                    server_message::Message::Notice(n) => {
                        self.notice(n, handshake, notices_logged);
                        continue;
                    }
                    server_message::Message::RegisterAck(_)
                    | server_message::Message::Heartbeat(_)
                    | server_message::Message::Control(_) => continue,
                };
                if self.forward(inbound).await.is_err() {
                    break;
                }
            }
        })
        .await;
        if finished.is_err() {
            tracing::warn!(service = %self.service_name, address = %self.settings.address, "the hub did not finish the stream in time, closing it anyway");
        }
    }

    /// A hub's `Notice` on the stream whose ack is `handshake` (`None` before it: the target stands
    /// for the hub): logged at `warn` once per (kind, type, payload version, response version,
    /// event) on the stream (`logged`), then handed to the pool's [`Notices`] (counted, then the
    /// callbacks, off this loop). A kind this library does not know is `unknown`.
    fn notice(
        &self,
        notice: proto::Notice,
        handshake: Option<&RegisterAck>,
        logged: &mut HashSet<NoticeKey>,
    ) {
        let hub = match handshake {
            Some(ack) => hub_id(ack, &self.settings.address),
            None => super::targets::target_id(&self.settings.address),
        };
        let notice = Notice::of(notice, hub);
        if logged.insert(notice.key()) {
            let retires = notice
                .retire_at
                .map(|at| {
                    format!(
                        " (retires at {})",
                        crate::time::rfc3339(crate::time::epoch_ms(at))
                    )
                })
                .unwrap_or_default();
            tracing::warn!(service = %self.service_name, instance = %self.instance_id, hub = %notice.hub_id, kind = notice.kind.as_str(), r#type = %notice.type_name, "Hub {} sent {} {} notice for {}: {}{retires}", notice.hub_id, if notice.kind == NoticeKind::Deprecated { "a" } else { "an" }, notice.kind, notice.contract(), notice.message);
        }
        if let Some(h) = self.hooks.get() {
            h.notices.received(notice);
        }
    }

    /// Closes the lost stream's outbound buffer (later writes fail and go to another hub) and
    /// returns the ids of the requests still in it: the transport never took them, so they were
    /// never written. One the transport took may be on the wire or lost with it: unknown.
    fn take_unsent(&self) -> Vec<String> {
        let Some(buffer) = self.outbound.lock().unwrap().take() else {
            return vec![];
        };
        let mut rx = buffer.lock().unwrap();
        rx.close();
        let mut unsent = Vec::new();
        while let Ok(msg) = rx.try_recv() {
            if let Some(client_message::Message::Request(r)) = msg.message {
                unsent.push(r.id);
            }
        }
        unsent
    }

    /// Fixes the token the stream about to open registers with: the one in `token_file` (read now,
    /// so a rotated secret is picked up; when the file cannot be read the last token read from it
    /// is kept, and with none the attempt fails; likewise an empty file after a good read; an empty file
    /// at startup is no token), else `token`. Blank is none. Nothing here is
    /// logged except the path and the I/O error, which never carry file content.
    fn resolve_token(&self) -> Result<(), Status> {
        let resolved = match &self.settings.token_file {
            Some(path) => match crate::security::read_token_file(path) {
                Ok(Some(token)) => {
                    self.empty_file_warned.store(false, Ordering::Relaxed);
                    Some(token)
                }
                // An empty file after a good read is a non-atomic rotation caught between the
                // truncate and the write: like a failed read, keep the last token. At startup it
                // is no token.
                Ok(None) => {
                    let last = self.token.lock().unwrap().clone();
                    if last.is_some() && !self.empty_file_warned.swap(true, Ordering::Relaxed) {
                        tracing::warn!(service = %self.service_name, path = %path.display(), "hub token file is empty (a rotation in progress?); keeping the last token");
                    }
                    last
                }
                Err(e) => {
                    let last = self.token.lock().unwrap().clone();
                    if last.is_none() {
                        return Err(Status::unavailable(format!(
                            "hub token file '{}' cannot be read: {e}",
                            path.display()
                        )));
                    }
                    tracing::warn!(service = %self.service_name, path = %path.display(), error = %e, "hub token file cannot be read; keeping the last token");
                    last
                }
            },
            None => self.settings.token.clone().filter(|t| !t.is_blank()),
        };
        *self.token.lock().unwrap() = resolved;
        Ok(())
    }

    /// The credential a `Register` carries: the access token of the provider (JWT), else the
    /// static token.
    fn credentials(&self) -> Option<proto::Credentials> {
        let kind = if self.settings.token_provider.is_some() {
            self.jwt
                .lock()
                .unwrap()
                .as_ref()
                .map(|t| proto::credentials::Kind::Jwt(t.expose().to_string()))
        } else {
            self.token
                .lock()
                .unwrap()
                .as_ref()
                .map(|t| proto::credentials::Kind::Token(t.expose().to_string()))
        };
        kind.map(|kind| proto::Credentials { kind: Some(kind) })
    }

    /// The `Register` of this instance with the types set now.
    fn register(&self, initial_permits: u32) -> ClientMessage {
        let types = self.types.lock().unwrap().clone();
        self.register_with(types, initial_permits)
    }

    fn register_with(&self, types: RegisteredTypes, initial_permits: u32) -> ClientMessage {
        let register = Register {
            service_name: self.service_name.clone(),
            instance_id: self.instance_id.clone(),
            command_types: types.commands.clone(),
            query_types: types.exclusive_query_types(),
            credentials: self.credentials(),
            client_version: CLIENT_VERSION.to_string(),
            initial_permits,
            load_factor: self.settings.load_factor,
            tags: self.settings.tags.clone(),
            shared_query_types: types.shared_queries.clone(),
            subscription_query_types: types.subscription_query_types(),
            contracts: types.contracts,
            event_contracts: types.event_contracts,
        };
        ClientMessage {
            message: Some(client_message::Message::Register(register)),
        }
    }

    /// The client certificate pair for the stream about to open: read from the files now (a
    /// renewal applies at the next connect), and checked: it parses, the key is the leaf's, the
    /// leaf names this service, it is valid now. Any problem with the files (a rotation caught
    /// half way, another service's pair, an expired or not yet valid one) falls back to the last
    /// good pair while that has not expired (one `warn` per distinct problem); without one the
    /// attempt fails before a stream is opened: [`Code::PermissionDenied`] (another service) /
    /// [`Code::Unauthenticated`] (expired) (a registration rejection, logged at `error` once per
    /// distinct message), else `Unavailable` (never `FailedPrecondition`: that is the hub's refusal of a
    /// contract).
    fn load_identity(&self, tls: &HubTls) -> Result<ClientIdentity, Status> {
        let (Some(cert), Some(key)) = (&tls.client_cert_file, &tls.client_key_file) else {
            return Err(Status::unavailable(
                "hub_tls needs both client_cert_file and client_key_file",
            ));
        };
        let now = SystemTime::now();
        let loaded = mtls::load(cert, key, &self.service_name).and_then(|identity| {
            mtls::check_valid_at(&identity, now)?;
            Ok(identity)
        });
        match loaded {
            Ok(identity) => {
                *self.logged_identity_problem.lock().unwrap() = None;
                *self.identity.lock().unwrap() = Some(identity.clone());
                Ok(identity)
            }
            Err(problem) => {
                // The last good pair, while it has not expired, serves every problem with the
                // files (a rotation caught half way, another service's pair, an expired or a
                // not yet valid one): the next reconnect or rollover reads them again.
                let last = self
                    .identity
                    .lock()
                    .unwrap()
                    .clone()
                    .filter(|i| now < i.not_after);
                let Some(last) = last else {
                    return Err(match problem {
                        LoadError::Unusable(m) | LoadError::NotYetValid(m) => {
                            Status::unavailable(m)
                        }
                        LoadError::WrongService(m) => Status::permission_denied(m),
                        LoadError::Expired(m) => Status::unauthenticated(m),
                    });
                };
                let message = problem.message().to_string();
                let first = self
                    .logged_identity_problem
                    .lock()
                    .unwrap()
                    .replace(message.clone())
                    .as_deref()
                    != Some(message.as_str());
                if first {
                    tracing::warn!(service = %self.service_name, reason = %message, fingerprint = %last.fingerprint, "client certificate files cannot be used; keeping the last good pair");
                }
                Ok(last)
            }
        }
    }

    /// True when a client certificate is configured (the session authenticates by it).
    fn presents_certificate(&self) -> bool {
        self.settings
            .tls
            .as_ref()
            .is_some_and(HubTls::has_client_certificate)
    }

    /// Records the client certificate the stream going live presents; a different one than the
    /// last stream's counts as a rotation.
    fn record_presented(&self, identity: &ClientIdentity) {
        let mut presented = self.certificate.lock().unwrap();
        let rotations = match presented.as_ref() {
            Some(p) if p.status.fingerprint == identity.fingerprint => p.status.rotations,
            Some(p) => p.status.rotations + 1,
            None => 0,
        };
        let changed = presented
            .as_ref()
            .is_some_and(|p| p.status.fingerprint != identity.fingerprint);
        if changed {
            tracing::info!(service = %self.service_name, address = %self.settings.address, fingerprint = %identity.fingerprint, not_after = ?identity.not_after, "presenting a renewed client certificate");
        } else if presented.is_none() {
            tracing::info!(service = %self.service_name, address = %self.settings.address, fingerprint = %identity.fingerprint, not_after = ?identity.not_after, "presenting the client certificate");
        }
        *presented = Some(Presented {
            status: CertificateStatus {
                service: identity.service.clone(),
                fingerprint: identity.fingerprint.clone(),
                not_after: identity.not_after,
                rotations,
            },
            not_before: identity.not_before,
            digest: identity.digest,
        });
    }

    fn go_live(
        &self,
        stream: StreamId,
        tx: &mpsc::Sender<ClientMessage>,
        ack: &RegisterAck,
        grants: &Arc<Grants>,
        unanswered: &Arc<AtomicU32>,
        identity: Option<&ClientIdentity>,
    ) {
        if let Some(identity) = identity {
            self.record_presented(identity);
        }
        *self.live.lock().unwrap() = Some(Live {
            stream,
            tx: tx.clone(),
            ack: ack.clone(),
            grants: Arc::clone(grants),
            unanswered: Arc::clone(unanswered),
        });
        // A registered stream is the end of any earlier rejection.
        *self.last_rejection.lock().unwrap() = None;
        *self.refusal.lock().unwrap() = None;
        *self.last_hub_id.lock().unwrap() = Some(hub_id(ack, &self.settings.address));
        let first = self.handshake.send_replace(Some(ack.clone())).is_none();
        if first {
            self.changed();
        }
        self.later_registers.send_modify(|(s, written, acked)| {
            if *s != stream {
                // The handshake of a new stream: nothing later written or acked on it yet.
                *s = stream;
                *written = 0;
                *acked = 0;
            } else if *acked < *written {
                *acked += 1;
            }
        });
    }

    /// Asks the pool (if any) whether this stream may go live; a refusal stops the connection.
    fn accept(&self, ack: &RegisterAck) -> bool {
        let accepted = self.hooks.get().is_none_or(|h| (h.accept)(ack));
        if !accepted {
            self.cancel.cancel();
        }
        accepted
    }

    async fn forward(&self, msg: Inbound) -> Result<(), Status> {
        self.inbound
            .send(msg)
            .await
            .map_err(|_| Status::cancelled("owner dropped the inbound channel"))
    }
}

/// How many heartbeat intervals without an echo make a hub silent.
pub(crate) const SILENT_INTERVALS: u32 = 3;

/// On a heartbeat tick of a handshaken stream, before that tick's heartbeat: true when the hub is
/// silent, so the stream is dropped. Silent is more than [`SILENT_INTERVALS`] intervals since the
/// last echo (or the ack, before any echo) *and* the [`SILENT_INTERVALS`] heartbeats sent since
/// then all unanswered: the drop comes on the tick after the third unanswered heartbeat, between
/// three and four intervals after the last echo, never before three full intervals (a tick that
/// fires a little late does not cut it short). Before the ack nothing is silent: the handshake
/// timeout covers a hub that never answers.
pub(crate) fn hub_silent(since_echo: Duration, unanswered: u32, interval: Duration) -> bool {
    unanswered >= SILENT_INTERVALS && since_echo > interval * SILENT_INTERVALS
}

/// A ticker whose first tick is one `period` from now (the first heartbeat is sent with the
/// `Register`).
fn ticker(period: Duration) -> tokio::time::Interval {
    let mut t = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
    t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    t
}

/// `static://host:port` or `host:port` → `http://host:port` (tonic's URI; TLS turns it into
/// `https://` when the settings ask for TLS).
pub(crate) fn grpc_target(address: &str) -> String {
    let stripped = address.strip_prefix("static://").unwrap_or(address);
    format!("http://{stripped}")
}

/// The status codes with which a hub closes a stream to refuse the registration: the hub's
/// existing refusals (`FAILED_PRECONDITION`: a contract that is live with a different schema) and
/// its access control.
fn is_rejection(code: Code) -> bool {
    matches!(
        code,
        Code::AlreadyExists
            | Code::InvalidArgument
            | Code::FailedPrecondition
            | Code::Unauthenticated
            | Code::PermissionDenied
    )
}

/// The hub's message when it ends a certificate session at the certificate's notAfter.
const CERTIFICATE_EXPIRED: &str = "certificate expired";

const PLAIN_TEXT_HINT: &str = "the connection was dropped before the registration; a hub that serves TLS does that to plain text: set hub_tls / SNODRA_SERVER_TLS_ENABLED=true";

const CLIENT_CERT_HINT: &str = "the connection was dropped before the registration; a hub that requires client certificates does that to a client that presents none: set hub_tls client_cert_file and client_key_file / SNODRA_SERVER_TLS_CLIENT_CERT_FILE and SNODRA_SERVER_TLS_CLIENT_KEY_FILE";

/// What a connection that the peer drops before the registration most likely means.
#[derive(Clone, Copy)]
struct Hint {
    /// No TLS: the hub probably serves TLS only (it drops anything that is not a TLS handshake).
    plain: bool,
    /// TLS with a client certificate presented.
    client_certificate: bool,
}

impl Hint {
    /// Says so on an `Unavailable`, `Unknown` or `Internal` status: over plain text the hub most
    /// likely serves TLS only; over TLS without a client certificate it may require one (TLS 1.3
    /// shows a refused client certificate only when the stream opens, as a transport error).
    fn apply(self, status: Status) -> Status {
        let hint = if self.plain {
            PLAIN_TEXT_HINT
        } else if !self.client_certificate {
            CLIENT_CERT_HINT
        } else {
            return status;
        };
        if matches!(
            status.code(),
            Code::Unavailable | Code::Unknown | Code::Internal
        ) {
            Status::new(status.code(), format!("{} ({hint})", status.message()))
        } else {
            status
        }
    }
}

/// The `Heartbeat` that follows a later `Register` on a handshaken stream, counted (before it is
/// written, as a tick's is) toward the silent-hub rule.
async fn later_heartbeat(
    tx: &mpsc::Sender<ClientMessage>,
    unanswered: &AtomicU32,
) -> Result<(), MessagingError> {
    unanswered.fetch_add(1, Ordering::SeqCst);
    tx.send(heartbeat())
        .await
        .map_err(|_| MessagingError::HubUnavailable("hub stream closed".into()))
}

fn heartbeat() -> ClientMessage {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    ClientMessage {
        message: Some(client_message::Message::Heartbeat(Heartbeat {
            sent_at_ms: now,
        })),
    }
}

fn describe(status: &Status) -> String {
    if status.message().is_empty() {
        format!("{:?}", status.code())
    } else {
        format!("{:?}: {}", status.code(), status.message())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The latest refusal is the one recorded last, whatever the wall clock says: a clock stepped
    /// back between two refusals must not keep the older one.
    #[test]
    fn the_latest_rejection_follows_the_order_of_refusals_not_the_wall_clock() {
        let refusal = |hub: &str, at: SystemTime| HubRejection {
            hub: hub.into(),
            code: "PERMISSION_DENIED".into(),
            description: None,
            at,
        };
        let now = SystemTime::now();
        let slot = Mutex::new(None);
        keep_newer(&slot, &(1, refusal("a", now)));
        // Recorded later, stamped earlier (the clock went back).
        keep_newer(&slot, &(2, refusal("b", now - Duration::from_secs(3600))));
        assert_eq!(slot.lock().unwrap().as_ref().unwrap().1.hub, "b");
        // An older one arriving late (a lower sequence) does not replace it.
        keep_newer(&slot, &(1, refusal("a", now + Duration::from_secs(3600))));
        assert_eq!(slot.lock().unwrap().as_ref().unwrap().1.hub, "b");
    }

    #[test]
    fn a_hub_is_silent_only_after_three_full_intervals_and_three_unanswered_heartbeats() {
        let i = Duration::from_millis(100);
        // Three intervals passed, but the tick came a little late: only two heartbeats unanswered.
        assert!(!hub_silent(i * 3 + Duration::from_millis(1), 2, i));
        // Three unanswered, but not more than three intervals yet.
        assert!(!hub_silent(i * 3, 3, i));
        assert!(!hub_silent(i * 2, 3, i));
        // Both: silent.
        assert!(hub_silent(i * 3 + Duration::from_millis(1), 3, i));
        assert!(hub_silent(i * 4, 4, i));
    }

    #[test]
    fn target_forms() {
        assert_eq!(grpc_target("static://hub:7000"), "http://hub:7000");
        assert_eq!(grpc_target("hub:7000"), "http://hub:7000");
    }

    fn permits_in(rx: &mut mpsc::Receiver<ClientMessage>) -> Vec<u32> {
        let mut out = Vec::new();
        while let Ok(m) = rx.try_recv() {
            if let Some(client_message::Message::Permits(p)) = m.message {
                out.push(p.count);
            }
        }
        out
    }

    /// Just past the flush timer.
    const AFTER_TIMER: Duration = PERMIT_FLUSH_AFTER.saturating_add(Duration::from_millis(1));

    /// Grants of a stream that offered `initial` permits and on which `received` requests arrived.
    /// The sender keeps the stream open.
    fn offered(
        initial: u32,
        received: u32,
    ) -> (
        Arc<Grants>,
        mpsc::Sender<ClientMessage>,
        mpsc::Receiver<ClientMessage>,
    ) {
        let (tx, rx) = mpsc::channel(64);
        let grants = Grants::new(tx.downgrade(), initial);
        for _ in 0..received {
            grants.received();
        }
        (grants, tx, rx)
    }

    /// One permit: while the request runs the hub holds none for us, so the permit goes back on
    /// completion, not after the flush timer (which would pace the instance at ~20 requests/s).
    #[tokio::test(start_paused = true)]
    async fn with_one_initial_permit_every_completion_is_returned_at_once() {
        let (grants, _tx, mut rx) = offered(1, 0);
        for round in 0..3 {
            grants.received();
            grants.grant().await;
            assert_eq!(permits_in(&mut rx), [1], "round {round}: not sent at once");
        }
    }

    /// 64 permits, low-water mark min(16, 64 / 2) = 16: grants are batched while the hub still
    /// holds more than 16 permits for us; 16 pending go at once; once the hub is down to the mark a
    /// completion goes back at once; what the rule leaves pending goes with the timer.
    #[tokio::test(start_paused = true)]
    async fn a_larger_initial_batches_until_the_hub_runs_low_or_16_are_pending() {
        let (grants, _tx, mut rx) = offered(64, 20); // the hub holds 44
        for _ in 0..15 {
            grants.grant().await;
        }
        assert!(
            permits_in(&mut rx).is_empty(),
            "15 pending while the hub holds 44: batched"
        );
        grants.grant().await;
        assert_eq!(permits_in(&mut rx), [16], "16 pending go at once");
        // The hub holds 60 again; 44 more requests arrive: it holds 16, the mark.
        for _ in 0..44 {
            grants.received();
        }
        grants.grant().await;
        assert_eq!(permits_in(&mut rx), [1], "at the mark: at once");
        // That permit put the hub at 17, above the mark: batched again, the timer sends it.
        grants.grant().await;
        assert!(permits_in(&mut rx).is_empty(), "above the mark: batched");
        tokio::time::sleep(AFTER_TIMER).await;
        assert_eq!(permits_in(&mut rx), [1], "the timer flushes the rest");
    }

    /// A top-up raises what the hub holds, not the mark: a stream that registered with 4 permits
    /// (mark 2) and was topped up to 64 still batches while the hub holds 14.
    #[tokio::test(start_paused = true)]
    async fn the_low_water_mark_is_the_registers_initial_permits_whatever_the_top_ups() {
        let (grants, _tx, mut rx) = offered(4, 0);
        assert_eq!(grants.raise(64), 60);
        for _ in 0..50 {
            grants.received();
        }
        grants.grant().await; // the hub holds 64 - 50 = 14: above 2
        assert!(
            permits_in(&mut rx).is_empty(),
            "above the Register's mark: batched"
        );
        tokio::time::sleep(AFTER_TIMER).await;
        assert_eq!(permits_in(&mut rx), [1], "the timer flushes it");
    }

    /// Below 32 permits the mark is half of them: 8 permits, mark 4.
    #[tokio::test(start_paused = true)]
    async fn the_low_water_mark_is_half_of_a_small_initial() {
        let (grants, _tx, mut rx) = offered(8, 3); // the hub holds 5
        grants.grant().await;
        assert!(permits_in(&mut rx).is_empty(), "the hub holds 5, above 4");
        grants.received(); // the hub holds 4
        grants.grant().await;
        assert_eq!(
            permits_in(&mut rx),
            [2],
            "both pending go once the hub is at the mark"
        );
    }

    #[test]
    fn client_identity_constants() {
        assert!(CLIENT_VERSION.starts_with("snodra-messaging-rs/"));
        assert_eq!(
            HubSettings::default().backoff_max,
            Duration::from_secs(5),
            "F2: reconnect backoff capped at 5 s"
        );
    }
}
