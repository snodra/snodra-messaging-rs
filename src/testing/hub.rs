//! A hub for a service's own tests (feature `testing`): a real gRPC hub on a free loopback port
//! that the instances of a test connect to as to any hub, and that routes their requests between
//! them: commands and point queries to one instance, scatter-gather to every instance serving the
//! query, streaming and subscriptions as the protocol says, and processor control to the instance
//! it names.
//!
//! ```no_run
//! # use std::time::Duration;
//! # use snodra_messaging::testing::InProcessHub;
//! # use snodra_messaging::{Config, SnodraMessaging};
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let hub = InProcessHub::start()?;
//! // `hub.address()` is `static://host:port`, what `Config::new` takes as the hub.
//! let caller = SnodraMessaging::builder(Config::new("orders", &hub.address()))
//!     .await?
//!     .start()
//!     .await?;
//! assert!(caller.await_registered(Duration::from_secs(5)).await?);
//! // ... send commands and queries through `caller`, then:
//! caller.shutdown().await;
//! hub.shutdown();
//! # Ok(())
//! # }
//! ```
//!
//! The hub has its schema catalogue on, as a hub started with it on has it: a `Register` is
//! judged for the shape of its contracts (one per handled type, flags that agree with the lists),
//! and a request is routed only to an instance serving its exact `(type, payload version, response
//! version)` contract, read from the two reserved headers (an absent header reads as 1; a
//! malformed one is `INVALID_REQUEST` before any instance sees the request). A request no instance
//! serves at those versions is `NO_HANDLER`, and when the type is live at other versions the
//! message names them, as the hub's does. [`InProcessHub::without_catalogue`] switches the
//! catalogue off, as a hub started with it off has it: contracts and the version headers are
//! ignored and every request is routed by type name at the implicit version 1/1.
//!
//! It sends a hub notice only when a test asks for one ([`InProcessHub::notify`]).
//!
//! Not implemented, because a test hub does not need them: consistent hashing on `routing_key`
//! (an unkeyed round-robin per type picks the handler), permit-based queueing and flow control
//! (requests are forwarded at once; `Permits` is ignored), the heartbeat eviction threshold
//! and owner grace period (a type is forgotten as soon as its last instance leaves), the streaming
//! idle timeout and maximum duration, the hub's byte caps, access control (authentication and
//! authorization) and `Topology`. The schema catalogue judges
//! the shape of a `Register` but not the JSON Schemas themselves nor a live contract's schema
//! conflicts (a changed schema needs a new version). A `Register` is judged for the hub's always-on
//! gates too: a type listed twice with another kind or sharing, a subscription type that is not a
//! query type, and `initial_permits` 0 are `INVALID_ARGUMENT`; a type whose live owner disagrees on
//! its kind, sharing, exclusive service or subscription flag is `ALREADY_EXISTS`.
//!
//! One limit of the duplicate-id gate: the check and the mode's own map update are not one
//! critical section, so two simultaneous requests whose client-chosen ids collide (a request id
//! with a derived `<id>#<n>`, or two bases deriving the same child) can both pass it and then
//! share a target id. The collision stays inside one hub: a part or an end may reach the wrong
//! parent or be dropped and the other request fails at its deadline, never a hang or a leak, and a
//! library's UUID request ids never collide. A subscription's update target id is not a pending
//! id (only its `<id>#0` initial request is), so a later request with an update target's id routes
//! normally.
//!
//! Every wait of the fixture is bounded: a unary request and a subscription's initial request end
//! with `TIMEOUT` after `Request.timeout_ms` (else 5 s, never past the announced 60 s maximum); a
//! gather ends at that deadline with `ReplyEnd{timed_out}` and no `Error`; and a control request
//! after 10 s (120 s for a reset execute). A stream has no idle timeout.

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status, Streaming};

use crate::error::MessagingError;
use crate::proto::hub_server::{Hub, HubServer};
use crate::proto::{
    self, ClientMessage, ContractKind, RequestKind, RequestMode, ServerMessage, client_message,
    server_message,
};
use crate::versions::parse_version;

/// The credit window a stream or a subscription starts with when the sender sends 0.
const DEFAULT_CREDIT: u32 = 64;
/// The most updates buffered for a subscriber before the subscription ends
/// `RESOURCE_EXHAUSTED` (the hub's default).
const SUBSCRIBER_BUFFER: usize = 256;
/// The wait for a control reply, and for a reset execute (the hub's control timeouts).
const CONTROL_TIMEOUT: Duration = Duration::from_secs(10);
const RESET_EXECUTE_TIMEOUT: Duration = Duration::from_secs(120);
/// The reply timeout of a request or a gather whose `timeout_ms` is 0.
const DEFAULT_TIMEOUT_MS: u32 = 5_000;
/// The reserved header naming the payload version a sender speaks.
const PAYLOAD_VERSION_HEADER: &str = "snodra-schema-version";
/// The reserved header naming the response version a sender expects.
const RESPONSE_VERSION_HEADER: &str = "snodra-response-schema-version";
/// The heartbeat cadence and the timeout values the fixture announces (the hub's defaults).
const HEARTBEAT_INTERVAL_MS: u32 = 3_000;
const HEARTBEAT_TIMEOUT_MS: u32 = 10_000;
const MAX_TIMEOUT_MS: u32 = 60_000;

/// The hub's answer to a [`ControlRequest`](proto::ControlRequest): the `ControlReply` with the
/// request's `control_id` (one per request).
pub type ControlResponse = proto::ControlReply;

type Outbound = mpsc::Sender<Result<ServerMessage, Status>>;

fn server(message: server_message::Message) -> ServerMessage {
    ServerMessage {
        message: Some(message),
    }
}

fn error_message(id: &str, code: proto::ErrorCode, message: &str) -> ServerMessage {
    server(server_message::Message::Error(proto::Error {
        request_id: id.to_string(),
        code: code as i32,
        message: message.to_string(),
        details: Vec::new(),
    }))
}

fn cancel_message(id: &str, reason: &str) -> ServerMessage {
    server(server_message::Message::Cancel(proto::Cancel {
        request_id: id.to_string(),
        reason: reason.to_string(),
    }))
}

fn label(payload: u32, response: u32) -> String {
    format!("(payload {payload}, response {response})")
}

fn mode_label(mode: i32) -> &'static str {
    match RequestMode::try_from(mode) {
        Ok(RequestMode::Unary) => "unary",
        Ok(RequestMode::ScatterGather) => "scatter_gather",
        Ok(RequestMode::Streaming) => "streaming",
        Ok(RequestMode::Subscription) => "subscription",
        Err(_) => "unknown",
    }
}

/// How a gather or a stream ends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Close {
    Complete,
    MaxResults,
    Deadline,
    SenderGone,
}

impl Close {
    fn reason(self) -> &'static str {
        match self {
            Close::Complete => "",
            Close::MaxResults => "max results",
            Close::Deadline => "deadline",
            Close::SenderGone => "sender disconnected",
        }
    }
}

/// One contract a `Register` declared, as routing reads it.
#[derive(Clone, Debug)]
struct Contract {
    type_name: String,
    kind: i32,
    payload: u32,
    response: u32,
    subscription: bool,
}

/// What one registered stream serves.
#[derive(Clone)]
struct Route {
    service: String,
    instance: String,
    /// The command types of its `Register`.
    commands: Vec<String>,
    /// Every query type of its `Register`, exclusive and shared.
    queries: Vec<String>,
    /// Its `shared_query_types`.
    shared: Vec<String>,
    /// Its `subscription_query_types`.
    subscriptions: Vec<String>,
    /// The contracts it declared (empty with the catalogue off).
    contracts: Vec<Contract>,
}

/// The handler instance a request may go to.
#[derive(Clone)]
struct Target {
    stream: usize,
    service: String,
    instance: String,
    /// The kind of the contract it serves: a command or a query.
    kind: ContractKind,
    /// Whether its contract is a subscription type.
    subscription: bool,
}

/// A registered instance and the stream that holds it.
struct Session {
    stream: usize,
    token: CancellationToken,
}

/// A unary request in flight.
struct Pending {
    sender: usize,
    target: usize,
}

/// A scatter-gather in progress.
struct Gather {
    sender: usize,
    /// The target id (`<id>#<n>`), the stream and the responder's names, in target order.
    outstanding: Vec<(String, usize, String, String)>,
    parts: u32,
    ok: u32,
    failed: u32,
    max_results: u32,
}

/// A streaming query in progress: the sender's id is the key.
struct OpenStream {
    sender: usize,
    target: usize,
    service: String,
    instance: String,
    credit: u32,
    parts: u32,
    max_results: u32,
}

/// A subscription in progress: the sender's id is the key.
struct OpenSubscription {
    sender: usize,
    /// The update targets (`<id>#<n>`, n >= 1): target id, stream, service, instance.
    targets: Vec<(String, usize, String, String)>,
    /// The initial request's target (`<id>#0`) while it is unanswered.
    initial: Option<(usize, String, String)>,
    initial_done: bool,
    credit: u32,
    /// Parts written to the sender (the hub's own `seq`).
    parts: u32,
    /// Updates relayed (for `max_results`).
    updates: u32,
    max_results: u32,
    /// Updates waiting for the initial part or for credit.
    buffered: VecDeque<(Vec<u8>, String, String)>,
}

impl OpenSubscription {
    /// Relays buffered updates while there is credit, with the hub's `seq`. True when
    /// `max_results` is reached.
    fn drain(&mut self, id: &str, out: &mut Vec<(usize, ServerMessage)>) -> bool {
        while self.credit > 0 {
            let Some((payload, service, instance)) = self.buffered.pop_front() else {
                return false;
            };
            self.credit -= 1;
            self.parts += 1;
            self.updates += 1;
            out.push((
                self.sender,
                server(server_message::Message::Part(proto::ReplyPart {
                    request_id: id.to_string(),
                    payload,
                    error: None,
                    responder_service: service,
                    responder_instance: instance,
                    seq: u64::from(self.parts),
                })),
            ));
            if self.max_results > 0 && self.updates >= self.max_results {
                return true;
            }
        }
        false
    }

    /// Nothing is left to relay and no update is buffered.
    fn complete(&self) -> bool {
        self.targets.is_empty() && self.initial_done && self.buffered.is_empty()
    }
}

/// Everything the hub's streams share.
struct State {
    /// `RegisterAck.hub_id`: unique per hub, as a real hub names itself, so a library connected to
    /// two `InProcessHub`s keeps both streams (it closes and parks a target that answers an id it
    /// already has).
    hub_id: String,
    /// The schema catalogue: a `Register`'s contracts are judged and kept, and requests are
    /// routed by their version headers.
    catalogue: AtomicBool,
    next_stream: AtomicUsize,
    next_control: AtomicU64,
    /// How the hub writes to every open stream.
    clients: StdMutex<HashMap<usize, Outbound>>,
    /// The registration of every open stream.
    routes: StdMutex<HashMap<usize, Route>>,
    /// The registered instance id of every open stream, with its cancellation token (a newer
    /// stream of the same instance id cancels it).
    sessions: StdMutex<HashMap<String, Session>>,
    /// Round-robin over the handler instances of a type.
    rotation: StdMutex<HashMap<String, usize>>,
    pending: StdMutex<HashMap<String, Pending>>,
    gathers: StdMutex<HashMap<String, Gather>>,
    /// A gather's target id (`<id>#<n>`) → the gather's id.
    gather_targets: StdMutex<HashMap<String, String>>,
    streams: StdMutex<HashMap<String, OpenStream>>,
    /// A stream's target id (`<id>#1`) → the sender's id.
    stream_targets: StdMutex<HashMap<String, String>>,
    subscriptions: StdMutex<HashMap<String, OpenSubscription>>,
    /// A subscription's target id (`<id>#<n>`, `<id>#0` included) → the subscription's id.
    subscription_targets: StdMutex<HashMap<String, String>>,
    /// A control request in flight: its id → (the stream it went to, where its reply goes).
    control_waiters: StdMutex<HashMap<String, (usize, oneshot::Sender<ControlResponse>)>>,
    /// The cancellation token of every open stream (a newer stream of the same instance id
    /// cancels the older one through its session's copy).
    tokens: StdMutex<HashMap<usize, CancellationToken>>,
}

/// One type a `Register` declares, with its kind, sharing and subscription flag.
struct Declared {
    type_name: String,
    kind: ContractKind,
    shared: bool,
    subscription: bool,
}

/// A live type and the first service that declared it.
struct Owner {
    service: String,
    kind: ContractKind,
    shared: bool,
    subscription: bool,
}

/// The types of a `Register`, judged whatever the catalogue: a type listed twice with another kind
/// or another sharing is `INVALID_ARGUMENT`, and a subscription type must be one of the query
/// types of the same `Register`.
fn declarations(r: &proto::Register) -> Result<Vec<Declared>, String> {
    let mut wanted: Vec<Declared> = vec![];
    let mut seen: HashMap<&str, (ContractKind, bool)> = HashMap::new();
    let lists = [
        (&r.command_types, ContractKind::Command, false),
        (&r.query_types, ContractKind::Query, false),
        (&r.shared_query_types, ContractKind::Query, true),
    ];
    for (types, kind, shared) in lists {
        for t in types {
            match seen.insert(t.as_str(), (kind, shared)) {
                None => {}
                Some((previous_kind, previous_shared)) => {
                    if previous_shared != shared {
                        return Err(format!(
                            "type {t} listed as a shared query type and as a command or \
                             exclusive query"
                        ));
                    }
                    if previous_kind != kind {
                        return Err(format!("type {t} listed as both command and query"));
                    }
                    // The very same declaration twice is still one type.
                    continue;
                }
            }
            wanted.push(Declared {
                type_name: t.clone(),
                kind,
                shared,
                subscription: false,
            });
        }
    }
    for t in &r.subscription_query_types {
        match wanted.iter_mut().find(|declared| &declared.type_name == t) {
            Some(declared) if declared.kind == ContractKind::Query => declared.subscription = true,
            _ => {
                return Err(format!(
                    "type {t} listed as a subscription type but not as a query type"
                ));
            }
        }
    }
    Ok(wanted)
}

impl State {
    fn new() -> State {
        State {
            hub_id: format!("in-process-hub-{}", uuid::Uuid::new_v4()),
            catalogue: AtomicBool::new(true),
            next_stream: AtomicUsize::new(0),
            next_control: AtomicU64::new(0),
            clients: StdMutex::new(HashMap::new()),
            routes: StdMutex::new(HashMap::new()),
            sessions: StdMutex::new(HashMap::new()),
            rotation: StdMutex::new(HashMap::new()),
            pending: StdMutex::new(HashMap::new()),
            gathers: StdMutex::new(HashMap::new()),
            gather_targets: StdMutex::new(HashMap::new()),
            streams: StdMutex::new(HashMap::new()),
            stream_targets: StdMutex::new(HashMap::new()),
            subscriptions: StdMutex::new(HashMap::new()),
            subscription_targets: StdMutex::new(HashMap::new()),
            control_waiters: StdMutex::new(HashMap::new()),
            tokens: StdMutex::new(HashMap::new()),
        }
    }

    fn catalogue_on(&self) -> bool {
        self.catalogue.load(Ordering::SeqCst)
    }

    /// Rounds the rotation of `type_name` up and returns the index it names.
    fn rotate(&self, type_name: &str, count: usize) -> usize {
        let mut rotation = self.rotation.lock().unwrap();
        let next = rotation.entry(type_name.to_string()).or_insert(0);
        let index = *next % count;
        *next = next.wrapping_add(1);
        index
    }

    /// The instances serving `type_name` at `versions`, sorted by service then instance, with the
    /// kind and subscription flag their contract declares; with the catalogue off, by the type
    /// lists at the implicit `(1, 1)`.
    fn live_targets(&self, type_name: &str, versions: (u32, u32)) -> Vec<Target> {
        let catalogue = self.catalogue_on();
        let mut targets: Vec<Target> = self
            .routes
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(stream, route)| {
                let (kind, subscription) = if catalogue {
                    let contract = route.contracts.iter().find(|c| {
                        c.type_name == type_name
                            && c.payload == versions.0
                            && c.response == versions.1
                    })?;
                    (
                        ContractKind::try_from(contract.kind).ok()?,
                        contract.subscription || route.subscriptions.iter().any(|t| t == type_name),
                    )
                } else {
                    let kind = if route.commands.iter().any(|t| t == type_name) {
                        ContractKind::Command
                    } else if route.queries.iter().any(|t| t == type_name) {
                        ContractKind::Query
                    } else {
                        return None;
                    };
                    (kind, route.subscriptions.iter().any(|t| t == type_name))
                };
                Some(Target {
                    stream: *stream,
                    service: route.service.clone(),
                    instance: route.instance.clone(),
                    kind,
                    subscription,
                })
            })
            .collect();
        targets.sort_by(|a, b| (&a.service, &a.instance).cmp(&(&b.service, &b.instance)));
        targets
    }

    /// The `(payload, response)` versions live for `type_name`, sorted and deduplicated.
    fn live_versions(&self, type_name: &str) -> Vec<(u32, u32)> {
        let mut live: Vec<(u32, u32)> = self
            .routes
            .lock()
            .unwrap()
            .values()
            .flat_map(|route| &route.contracts)
            .filter(|c| c.type_name == type_name)
            .map(|c| (c.payload, c.response))
            .collect();
        live.sort_unstable();
        live.dedup();
        live
    }

    /// The versions a request addresses, read from its reserved headers (catalogue on): absent
    /// reads as 1, malformed is a refused request. With the catalogue off: the implicit `(1, 1)`.
    fn versions_of(&self, headers: &HashMap<String, String>) -> Result<(u32, u32), &'static str> {
        if !self.catalogue_on() {
            return Ok((1, 1));
        }
        let read = |name: &'static str| match headers.get(name) {
            None => Some(1),
            Some(value) => parse_version(value),
        };
        let payload = read(PAYLOAD_VERSION_HEADER)
            .ok_or("invalid request: snodra-schema-version must be a positive integer")?;
        let response = read(RESPONSE_VERSION_HEADER)
            .ok_or("invalid request: snodra-response-schema-version must be a positive integer")?;
        Ok((payload, response))
    }

    /// The duplicate-id check of every mode: an id in flight in any of them. A gather's or a
    /// stream's target ids (`<id>#<n>`) are pending ids, as the hub keeps them; a subscription's
    /// *update* target ids are not (the hub matches an update through its subscription), so only
    /// its `<id>#0` initial request is. The check is a read: see the module doc's note on two
    /// simultaneous requests that choose colliding ids.
    fn in_flight(&self, id: &str) -> bool {
        let initial =
            id.ends_with("#0") && self.subscription_targets.lock().unwrap().contains_key(id);
        self.pending.lock().unwrap().contains_key(id)
            || self.gathers.lock().unwrap().contains_key(id)
            || self.streams.lock().unwrap().contains_key(id)
            || self.subscriptions.lock().unwrap().contains_key(id)
            || self.gather_targets.lock().unwrap().contains_key(id)
            || self.stream_targets.lock().unwrap().contains_key(id)
            || initial
    }

    /// The `NO_HANDLER` text: the versions when the type is live at others, as the hub says it.
    fn no_handler(&self, type_name: &str, versions: (u32, u32)) -> String {
        if self.catalogue_on() {
            let live = self.live_versions(type_name);
            if !live.is_empty() {
                let live = live
                    .iter()
                    .map(|&(payload, response)| label(payload, response))
                    .collect::<Vec<_>>()
                    .join(", ");
                return format!(
                    "no handler for {type_name} {}; live: {live}",
                    label(versions.0, versions.1)
                );
            }
        }
        format!("no handler registered for type {type_name}")
    }

    /// Writes `message` to `stream`, false when its stream is gone.
    async fn send(&self, stream: usize, message: ServerMessage) -> bool {
        let tx = self.clients.lock().unwrap().get(&stream).cloned();
        match tx {
            Some(tx) => tx.send(Ok(message)).await.is_ok(),
            None => false,
        }
    }

    async fn deliver(&self, out: Vec<(usize, ServerMessage)>) {
        for (stream, message) in out {
            let _ = self.send(stream, message).await;
        }
    }

    // ----- registration ----------------------------------------------------------------

    /// Judges the contracts of a `Register` (catalogue on) against the types it declares: every
    /// declared type has exactly one contract, and its kind and flags agree with its lists.
    fn judge(&self, r: &proto::Register, declared: &[Declared]) -> Result<Vec<Contract>, String> {
        let expected: HashMap<&str, &Declared> = declared
            .iter()
            .map(|declared| (declared.type_name.as_str(), declared))
            .collect();
        let mut seen: HashMap<&str, ()> = HashMap::new();
        for contract in &r.contracts {
            let name = contract.r#type.as_str();
            let Some(declared) = expected.get(name) else {
                return Err(format!(
                    "a contract for {name}, which the Register does not declare as a command or \
                     query"
                ));
            };
            if contract.kind != declared.kind as i32 || contract.shared != declared.shared {
                return Err(format!(
                    "the contract of {name} disagrees with the list it is in"
                ));
            }
            if contract.subscription != declared.subscription {
                return Err(format!(
                    "the contract of {name} disagrees with Register.subscription_query_types"
                ));
            }
            if seen.insert(name, ()).is_some() {
                return Err(format!("two contracts for {name}"));
            }
        }
        for declared in declared {
            if !seen.contains_key(declared.type_name.as_str()) {
                return Err(format!(
                    "type {} is declared without a contract; this hub's catalogue requires one \
                     contract per handled type (set the catalogue off to register none)",
                    declared.type_name
                ));
            }
        }
        Ok(r.contracts
            .iter()
            .map(|c| Contract {
                type_name: c.r#type.clone(),
                kind: c.kind,
                payload: c.payload_version.max(1),
                response: c.response_version.max(1),
                subscription: c.subscription,
            })
            .collect())
    }

    /// The live declaration of every type another stream registered: its kind, sharing and
    /// subscription flag, with the first owning service (by service name) for the messages.
    fn owners(routes: &HashMap<usize, Route>) -> HashMap<String, Owner> {
        let mut routes: Vec<(usize, Route)> = routes
            .iter()
            .map(|(stream, route)| (*stream, route.clone()))
            .collect();
        routes.sort_by(|a, b| (&a.1.service, &a.1.instance).cmp(&(&b.1.service, &b.1.instance)));
        let mut owners: HashMap<String, Owner> = HashMap::new();
        for (_, route) in routes {
            let subscription = |t: &str| route.subscriptions.iter().any(|s| s == t);
            for t in &route.commands {
                owners.entry(t.clone()).or_insert_with(|| Owner {
                    service: route.service.clone(),
                    kind: ContractKind::Command,
                    shared: false,
                    subscription: false,
                });
            }
            for t in &route.queries {
                owners.entry(t.clone()).or_insert_with(|| Owner {
                    service: route.service.clone(),
                    kind: ContractKind::Query,
                    shared: route.shared.iter().any(|s| s == t),
                    subscription: subscription(t),
                });
            }
        }
        owners
    }

    /// Refuses a `Register` that disagrees with the live owners of a type (`ALREADY_EXISTS`), as
    /// the hub does: the kind, the sharing, the exclusive owner service and the subscription flag.
    fn check_owners(
        routes: &HashMap<usize, Route>,
        r: &proto::Register,
        declared: &[Declared],
    ) -> Result<(), Status> {
        let owners = Self::owners(routes);
        for d in declared {
            let Some(owner) = owners.get(&d.type_name) else {
                continue;
            };
            if owner.kind != d.kind {
                return Err(Status::already_exists(format!(
                    "type {} is owned as {} by service {}",
                    d.type_name,
                    match owner.kind {
                        ContractKind::Command => "COMMAND",
                        _ => "QUERY",
                    },
                    owner.service
                )));
            }
            if owner.shared != d.shared {
                return Err(Status::already_exists(format!(
                    "type {} is registered as {} query type by service {}",
                    d.type_name,
                    if owner.shared {
                        "a shared"
                    } else {
                        "an exclusive"
                    },
                    owner.service
                )));
            }
            if !owner.shared && owner.service != r.service_name {
                return Err(Status::already_exists(format!(
                    "type {} is owned by service {}",
                    d.type_name, owner.service
                )));
            }
            if owner.subscription != d.subscription {
                return Err(Status::already_exists(format!(
                    "type {} is registered by service {} as {}",
                    d.type_name,
                    owner.service,
                    if owner.subscription {
                        "a subscription type"
                    } else {
                        "a query type, not a subscription type"
                    }
                )));
            }
        }
        Ok(())
    }

    /// Registers `r` on `stream`; the session of a replaced stream is cancelled.
    fn register(&self, stream: usize, r: &proto::Register) -> Result<(), Status> {
        if r.service_name.is_empty() {
            return Err(Status::invalid_argument("service_name must not be empty"));
        }
        if r.instance_id.is_empty() {
            return Err(Status::invalid_argument("instance_id must not be empty"));
        }
        let mut routes = self.routes.lock().unwrap();
        let first = !routes.contains_key(&stream);
        if first && r.initial_permits == 0 {
            return Err(Status::invalid_argument(
                "Register.initial_permits must be at least 1",
            ));
        }
        let declared = declarations(r).map_err(Status::invalid_argument)?;
        Self::check_owners(&routes, r, &declared)?;
        let contracts = if self.catalogue_on() {
            self.judge(r, &declared).map_err(Status::invalid_argument)?
        } else {
            Vec::new()
        };
        let route = Route {
            service: r.service_name.clone(),
            instance: r.instance_id.clone(),
            commands: r.command_types.clone(),
            queries: r
                .query_types
                .iter()
                .chain(&r.shared_query_types)
                .cloned()
                .collect(),
            shared: r.shared_query_types.clone(),
            subscriptions: r.subscription_query_types.clone(),
            contracts,
        };
        routes.insert(stream, route);
        if !first {
            // A later Register of a stream replaces its registration, not its session.
            return Ok(());
        }
        let token = self
            .tokens
            .lock()
            .unwrap()
            .get(&stream)
            .cloned()
            .unwrap_or_else(CancellationToken::new);
        let session = Session { stream, token };
        let replaced = self
            .sessions
            .lock()
            .unwrap()
            .insert(r.instance_id.clone(), session);
        if let Some(old) = replaced
            && old.stream != stream
        {
            // The newer session of the same instance id wins: the older stream is ended.
            routes.remove(&old.stream);
            old.token.cancel();
        }
        Ok(())
    }

    // ----- requests --------------------------------------------------------------------

    /// A `Request` from `stream`: refused, or routed.
    async fn on_request(self: &Arc<Self>, stream: usize, req: proto::Request) {
        let reject = |code, message: String| error_message(&req.id, code, &message);
        if req.id.is_empty() {
            self.deliver(vec![(
                stream,
                reject(
                    proto::ErrorCode::InvalidRequest,
                    "invalid request: missing id".to_string(),
                ),
            )])
            .await;
            return;
        }
        let kind = match RequestKind::try_from(req.kind) {
            Ok(RequestKind::Command) => RequestKind::Command,
            Ok(RequestKind::Query) => RequestKind::Query,
            _ => {
                self.deliver(vec![(
                    stream,
                    reject(
                        proto::ErrorCode::InvalidRequest,
                        "invalid request: missing kind or type".to_string(),
                    ),
                )])
                .await;
                return;
            }
        };
        if req.r#type.is_empty() {
            self.deliver(vec![(
                stream,
                reject(
                    proto::ErrorCode::InvalidRequest,
                    "invalid request: missing kind or type".to_string(),
                ),
            )])
            .await;
            return;
        }
        let versions = match self.versions_of(&req.headers) {
            Ok(versions) => versions,
            Err(message) => {
                self.deliver(vec![(
                    stream,
                    reject(proto::ErrorCode::InvalidRequest, message.to_string()),
                )])
                .await;
                return;
            }
        };
        let mode = match RequestMode::try_from(req.mode) {
            Ok(mode) => mode,
            Err(_) => {
                self.deliver(vec![(
                    stream,
                    reject(
                        proto::ErrorCode::InvalidRequest,
                        format!("invalid request: unknown request mode {}", req.mode),
                    ),
                )])
                .await;
                return;
            }
        };
        let mode_name = mode_label(req.mode);
        // The gates of every mode, in the hub's order: the request kind, a live target, the
        // registered kind, the subscription type, then the duplicate id.
        if kind == RequestKind::Command && mode != RequestMode::Unary {
            self.deliver(vec![(
                stream,
                reject(
                    proto::ErrorCode::InvalidRequest,
                    format!(
                        "invalid request: {} is a command; {mode_name} is for queries",
                        req.r#type
                    ),
                ),
            )])
            .await;
            return;
        }
        let live = self.live_targets(&req.r#type, versions);
        if live.is_empty() {
            let message = self.no_handler(&req.r#type, versions);
            self.send(
                stream,
                error_message(&req.id, proto::ErrorCode::NoHandler, &message),
            )
            .await;
            return;
        }
        if mode != RequestMode::Unary && live[0].kind == ContractKind::Command {
            self.deliver(vec![(
                stream,
                reject(
                    proto::ErrorCode::InvalidRequest,
                    format!(
                        "invalid request: {} is a command; {mode_name} is for queries",
                        req.r#type
                    ),
                ),
            )])
            .await;
            return;
        }
        let subscription_type = live[0].subscription;
        if mode != RequestMode::Subscription && subscription_type {
            self.deliver(vec![(
                stream,
                reject(
                    proto::ErrorCode::InvalidRequest,
                    format!(
                        "invalid request: {} is a subscription type; {mode_name} is not for it",
                        req.r#type
                    ),
                ),
            )])
            .await;
            return;
        }
        if mode == RequestMode::Subscription && !subscription_type {
            self.deliver(vec![(
                stream,
                reject(
                    proto::ErrorCode::InvalidRequest,
                    format!(
                        "invalid request: {} is not a subscription type \
                         (Register.subscription_query_types); subscription is for subscription \
                         types only",
                        req.r#type
                    ),
                ),
            )])
            .await;
            return;
        }
        if self.in_flight(&req.id) {
            self.deliver(vec![(
                stream,
                reject(
                    proto::ErrorCode::InvalidRequest,
                    "invalid request: duplicate id".to_string(),
                ),
            )])
            .await;
            return;
        }
        let targets = live;
        match mode {
            RequestMode::Unary => self.route_unary(stream, req, targets).await,
            RequestMode::ScatterGather => self.route_scatter(stream, req, targets).await,
            RequestMode::Streaming => self.route_stream(stream, req, targets).await,
            RequestMode::Subscription => self.route_subscription(stream, req, targets).await,
        }
    }

    /// The reply wait of a request: `timeout_ms` clamped to the announced maximum, else the
    /// announced default.
    fn timeout_of(timeout_ms: u32) -> Duration {
        Duration::from_millis(u64::from(if timeout_ms > 0 {
            timeout_ms.min(MAX_TIMEOUT_MS)
        } else {
            DEFAULT_TIMEOUT_MS
        }))
    }

    /// A unary request: one instance serving the exact contract, its `Reply` or `Error` relayed.
    async fn route_unary(
        self: &Arc<Self>,
        stream: usize,
        req: proto::Request,
        targets: Vec<Target>,
    ) {
        let pick = self.rotate(&req.r#type, targets.len());
        let target = &targets[pick];
        self.pending.lock().unwrap().insert(
            req.id.clone(),
            Pending {
                sender: stream,
                target: target.stream,
            },
        );
        let reached = self
            .send(
                target.stream,
                server(server_message::Message::Request(req.clone())),
            )
            .await;
        if !reached {
            self.pending.lock().unwrap().remove(&req.id);
            self.deliver(vec![(
                stream,
                error_message(
                    &req.id,
                    proto::ErrorCode::HandlerDisconnected,
                    "handler disconnected",
                ),
            )])
            .await;
            return;
        }
        let state = Arc::clone(self);
        let id = req.id.clone();
        let wait = Self::timeout_of(req.timeout_ms);
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let timed_out = state.pending.lock().unwrap().remove(&id);
            if let Some(pending) = timed_out {
                state
                    .deliver(vec![(
                        pending.sender,
                        error_message(&id, proto::ErrorCode::Timeout, "request timed out"),
                    )])
                    .await;
            }
        });
    }

    /// A scatter-gather: every instance serving the exact contract, one part per answer.
    async fn route_scatter(
        self: &Arc<Self>,
        stream: usize,
        req: proto::Request,
        targets: Vec<Target>,
    ) {
        let ids: Vec<String> = (0..targets.len())
            .map(|n| format!("{}#{n}", req.id))
            .collect();
        {
            let mut gathers = self.gathers.lock().unwrap();
            let mut target_of = self.gather_targets.lock().unwrap();
            gathers.insert(
                req.id.clone(),
                Gather {
                    sender: stream,
                    outstanding: ids
                        .iter()
                        .zip(&targets)
                        .map(|(id, target)| {
                            (
                                id.clone(),
                                target.stream,
                                target.service.clone(),
                                target.instance.clone(),
                            )
                        })
                        .collect(),
                    parts: 0,
                    ok: 0,
                    failed: 0,
                    max_results: req.max_results,
                },
            );
            for id in &ids {
                target_of.insert(id.clone(), req.id.clone());
            }
        }
        let state = Arc::clone(self);
        let id = req.id.clone();
        let wait = Self::timeout_of(req.timeout_ms);
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let out = state.close_gather(&id, Close::Deadline);
            state.deliver(out).await;
        });
        for (id, target) in ids.iter().zip(&targets) {
            let forwarded = proto::Request {
                id: id.clone(),
                mode: RequestMode::Unary as i32,
                initial_credit: 0,
                max_results: 0,
                ..req.clone()
            };
            let reached = self
                .send(
                    target.stream,
                    server(server_message::Message::Request(forwarded)),
                )
                .await;
            if !reached {
                let out = self.fail_gather_target(&req.id, id);
                self.deliver(out).await;
            }
        }
    }

    /// A gather target's stream is gone: its failed part, and the gather's end when it was the
    /// last outstanding target.
    fn fail_gather_target(&self, parent: &str, target_id: &str) -> Vec<(usize, ServerMessage)> {
        let mut out = vec![];
        let mut close = None;
        {
            let mut gathers = self.gathers.lock().unwrap();
            let Some(gather) = gathers.get_mut(parent) else {
                return vec![];
            };
            let Some(position) = gather
                .outstanding
                .iter()
                .position(|(target, ..)| target == target_id)
            else {
                return vec![];
            };
            let (target, _, service, instance) = gather.outstanding.remove(position);
            self.gather_targets.lock().unwrap().remove(&target);
            let seq = u64::from(gather.parts);
            gather.parts += 1;
            gather.failed += 1;
            out.push((
                gather.sender,
                server(server_message::Message::Part(proto::ReplyPart {
                    request_id: parent.to_string(),
                    payload: Vec::new(),
                    error: Some(proto::Error {
                        request_id: parent.to_string(),
                        code: proto::ErrorCode::HandlerDisconnected as i32,
                        message: "handler disconnected".to_string(),
                        details: Vec::new(),
                    }),
                    responder_service: service,
                    responder_instance: instance,
                    seq,
                })),
            ));
            if gather.outstanding.is_empty() {
                close = Some(Close::Complete);
            }
        }
        if let Some(how) = close {
            out.extend(self.close_gather(parent, how));
        }
        out
    }

    /// Ends gather `id` (if still open) with `how`: its `ReplyEnd` to the sender and a `Cancel` to
    /// every target still outstanding when it ends early.
    fn close_gather(&self, id: &str, how: Close) -> Vec<(usize, ServerMessage)> {
        let Some(gather) = self.gathers.lock().unwrap().remove(id) else {
            return vec![];
        };
        {
            let mut targets = self.gather_targets.lock().unwrap();
            for (target, ..) in &gather.outstanding {
                targets.remove(target);
            }
        }
        let mut out = vec![];
        if how != Close::SenderGone {
            out.push((
                gather.sender,
                server(server_message::Message::End(proto::ReplyEnd {
                    request_id: id.to_string(),
                    error: None,
                    parts: gather.parts,
                    failed: gather.failed,
                    timed_out: if how == Close::Deadline {
                        gather.outstanding.len() as u32
                    } else {
                        0
                    },
                })),
            ));
        }
        if how != Close::Complete {
            let reason = how.reason();
            for (target, stream, ..) in &gather.outstanding {
                out.push((*stream, cancel_message(target, reason)));
            }
        }
        out
    }

    /// A streaming query: one instance serving the exact contract, parts relayed under the
    /// sender's credits.
    async fn route_stream(
        self: &Arc<Self>,
        stream: usize,
        req: proto::Request,
        targets: Vec<Target>,
    ) {
        let pick = self.rotate(&req.r#type, targets.len());
        let target = targets[pick].clone();
        let credit = if req.initial_credit == 0 {
            DEFAULT_CREDIT
        } else {
            req.initial_credit
        };
        let target_id = format!("{}#1", req.id);
        self.streams.lock().unwrap().insert(
            req.id.clone(),
            OpenStream {
                sender: stream,
                target: target.stream,
                service: target.service.clone(),
                instance: target.instance.clone(),
                credit,
                parts: 0,
                max_results: req.max_results,
            },
        );
        self.stream_targets
            .lock()
            .unwrap()
            .insert(target_id.clone(), req.id.clone());
        let forwarded = proto::Request {
            id: target_id,
            mode: RequestMode::Streaming as i32,
            initial_credit: credit,
            max_results: 0,
            ..req.clone()
        };
        let reached = self
            .send(
                target.stream,
                server(server_message::Message::Request(forwarded)),
            )
            .await;
        if !reached {
            // The target left between the route snapshot and the write: the sender gets an end,
            // never a stream that waits for a handler that will not answer.
            let error = proto::Error {
                request_id: req.id.clone(),
                code: proto::ErrorCode::HandlerDisconnected as i32,
                message: "handler disconnected".to_string(),
                details: Vec::new(),
            };
            let out = self.end_stream(&req.id, Some(Some(error)), Some("closed before forward"));
            self.deliver(out).await;
        }
    }

    /// Ends stream `id` (if still open): `end` is `Some(error)` for a `ReplyEnd` to the sender
    /// (`None`: nothing more to the sender), `cancel` the reason of a `Cancel` to the handler.
    fn end_stream(
        &self,
        id: &str,
        end: Option<Option<proto::Error>>,
        cancel: Option<&str>,
    ) -> Vec<(usize, ServerMessage)> {
        let Some(stream) = self.streams.lock().unwrap().remove(id) else {
            return vec![];
        };
        let target_id = format!("{id}#1");
        self.stream_targets.lock().unwrap().remove(&target_id);
        let mut out = vec![];
        if let Some(error) = end {
            let error = error.map(|mut e| {
                e.request_id = id.to_string();
                e
            });
            out.push((
                stream.sender,
                server(server_message::Message::End(proto::ReplyEnd {
                    request_id: id.to_string(),
                    error,
                    parts: stream.parts,
                    failed: 0,
                    timed_out: 0,
                })),
            ));
        }
        if let Some(reason) = cancel {
            out.push((stream.target, cancel_message(&target_id, reason)));
        }
        out
    }

    /// A subscription: every instance serving the exact contract gets the subscription, one of
    /// them the initial unary request `<id>#0`.
    async fn route_subscription(
        self: &Arc<Self>,
        stream: usize,
        req: proto::Request,
        targets: Vec<Target>,
    ) {
        let pick = self.rotate(&req.r#type, targets.len());
        let initial = targets[pick].clone();
        let credit = if req.initial_credit == 0 {
            DEFAULT_CREDIT
        } else {
            req.initial_credit
        };
        let ids: Vec<String> = (1..=targets.len())
            .map(|n| format!("{}#{n}", req.id))
            .collect();
        let initial_id = format!("{}#0", req.id);
        {
            let mut subscriptions = self.subscriptions.lock().unwrap();
            let mut target_of = self.subscription_targets.lock().unwrap();
            subscriptions.insert(
                req.id.clone(),
                OpenSubscription {
                    sender: stream,
                    targets: ids
                        .iter()
                        .zip(&targets)
                        .map(|(id, target)| {
                            (
                                id.clone(),
                                target.stream,
                                target.service.clone(),
                                target.instance.clone(),
                            )
                        })
                        .collect(),
                    initial: Some((
                        initial.stream,
                        initial.service.clone(),
                        initial.instance.clone(),
                    )),
                    initial_done: false,
                    credit,
                    parts: 0,
                    updates: 0,
                    max_results: req.max_results,
                    buffered: VecDeque::new(),
                },
            );
            for id in &ids {
                target_of.insert(id.clone(), req.id.clone());
            }
            target_of.insert(initial_id.clone(), req.id.clone());
        }
        let state = Arc::clone(self);
        let id = req.id.clone();
        let wait = Self::timeout_of(req.timeout_ms);
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let pending = state
                .subscriptions
                .lock()
                .unwrap()
                .get(&id)
                .is_some_and(|s| !s.initial_done);
            if pending {
                let error = proto::Error {
                    request_id: id.clone(),
                    code: proto::ErrorCode::Timeout as i32,
                    message: "initial request timed out".to_string(),
                    details: Vec::new(),
                };
                let out =
                    state.end_subscription(&id, Some(Some(error)), Some("initial result failed"));
                state.deliver(out).await;
            }
        });
        for (id, target) in ids.iter().zip(&targets) {
            let forwarded = proto::Request {
                id: id.clone(),
                mode: RequestMode::Subscription as i32,
                initial_credit: 0,
                max_results: 0,
                ..req.clone()
            };
            let reached = self
                .send(
                    target.stream,
                    server(server_message::Message::Request(forwarded)),
                )
                .await;
            if !reached {
                let out = self.subscription_target_lost(&req.id, target.stream);
                self.deliver(out).await;
            }
        }
        let initial_request = proto::Request {
            id: initial_id,
            mode: RequestMode::Unary as i32,
            initial_credit: 0,
            max_results: 0,
            ..req.clone()
        };
        let reached = self
            .send(
                initial.stream,
                server(server_message::Message::Request(initial_request)),
            )
            .await;
        if !reached {
            let out = self.subscription_target_lost(&req.id, initial.stream);
            self.deliver(out).await;
        }
    }

    /// A subscription's target stream is gone: its target is removed, the initial one ends the
    /// subscription and the last update target ends it too (as a handler disconnect does).
    fn subscription_target_lost(&self, id: &str, stream: usize) -> Vec<(usize, ServerMessage)> {
        let resolved = {
            let mut subscriptions = self.subscriptions.lock().unwrap();
            let Some(subscription) = subscriptions.get_mut(id) else {
                return vec![];
            };
            let mut instance = String::new();
            for position in (0..subscription.targets.len()).rev() {
                if subscription.targets[position].1 == stream {
                    let (target, .., name) = subscription.targets.remove(position);
                    self.subscription_targets.lock().unwrap().remove(&target);
                    instance = name;
                }
            }
            let initial_lost = subscription
                .initial
                .as_ref()
                .is_some_and(|initial| initial.0 == stream);
            if initial_lost {
                subscription.initial = None;
            }
            (instance, initial_lost, subscription.targets.is_empty())
        };
        let (instance, initial_lost, last) = resolved;
        let error = proto::Error {
            request_id: id.to_string(),
            code: proto::ErrorCode::HandlerDisconnected as i32,
            message: format!("handler instance {instance} disconnected"),
            details: Vec::new(),
        };
        if initial_lost {
            self.end_subscription(id, Some(Some(error)), Some("initial result failed"))
        } else if last {
            self.end_subscription(id, Some(Some(error)), None)
        } else {
            vec![]
        }
    }

    /// Ends subscription `id` (if still open): `end` is `Some(error)` for a `ReplyEnd` to the
    /// sender (`None`: nothing more to the sender), `cancel` the reason of a `Cancel` to every
    /// target still serving (and to `<id>#0` while forwarded).
    fn end_subscription(
        &self,
        id: &str,
        end: Option<Option<proto::Error>>,
        cancel: Option<&str>,
    ) -> Vec<(usize, ServerMessage)> {
        let Some(subscription) = self.subscriptions.lock().unwrap().remove(id) else {
            return vec![];
        };
        {
            let mut targets = self.subscription_targets.lock().unwrap();
            for (target, ..) in &subscription.targets {
                targets.remove(target);
            }
            targets.remove(&format!("{id}#0"));
        }
        let mut out = vec![];
        if let Some(error) = end {
            let error = error.map(|mut e| {
                e.request_id = id.to_string();
                e
            });
            out.push((
                subscription.sender,
                server(server_message::Message::End(proto::ReplyEnd {
                    request_id: id.to_string(),
                    error,
                    parts: subscription.parts,
                    failed: 0,
                    timed_out: 0,
                })),
            ));
        }
        if let Some(reason) = cancel {
            if let Some((stream, ..)) = &subscription.initial {
                out.push((*stream, cancel_message(&format!("{id}#0"), reason)));
            }
            for (target, stream, ..) in &subscription.targets {
                out.push((*stream, cancel_message(target, reason)));
            }
        }
        out
    }

    /// The `Reply` to a subscription's initial request `<id>#0`: its first part, then the
    /// buffered updates under the credit; an error ends the subscription.
    async fn on_initial_reply(&self, stream: usize, reply: proto::Reply) {
        if !reply.request_id.ends_with("#0") {
            return;
        }
        let Some(parent) = self
            .subscription_targets
            .lock()
            .unwrap()
            .get(&reply.request_id)
            .cloned()
        else {
            return;
        };
        let result = match reply.result {
            Some(proto::reply::Result::Payload(payload)) => Ok(payload),
            Some(proto::reply::Result::Error(error)) => Err(error),
            None => Ok(b"{}".to_vec()),
        };
        let mut out = vec![];
        let mut ended: Option<(Option<proto::Error>, Option<&'static str>)> = None;
        {
            let mut subscriptions = self.subscriptions.lock().unwrap();
            let Some(subscription) = subscriptions.get_mut(&parent) else {
                return;
            };
            if !subscription
                .initial
                .as_ref()
                .is_some_and(|initial| initial.0 == stream)
            {
                return;
            }
            match result {
                Ok(payload) => {
                    let Some((_, service, instance)) = subscription.initial.take() else {
                        return;
                    };
                    subscription.initial_done = true;
                    subscription.parts += 1;
                    subscription.credit = subscription.credit.saturating_sub(1);
                    out.push((
                        subscription.sender,
                        server(server_message::Message::Part(proto::ReplyPart {
                            request_id: parent.clone(),
                            payload,
                            error: None,
                            responder_service: service,
                            responder_instance: instance,
                            seq: u64::from(subscription.parts),
                        })),
                    ));
                    let maxed = subscription.drain(&parent, &mut out);
                    let complete = subscription.complete();
                    if maxed {
                        ended = Some((None, Some("max results")));
                    } else if complete {
                        ended = Some((None, None));
                    }
                }
                Err(error) => ended = Some((Some(error), Some("initial result failed"))),
            }
        }
        self.subscription_targets
            .lock()
            .unwrap()
            .remove(&reply.request_id);
        if let Some((error, cancel)) = ended {
            out.extend(self.end_subscription(&parent, Some(error), cancel));
        }
        self.deliver(out).await;
    }

    /// A target's `ReplyPart` for `<id>#n`: an update, relayed under the credit (buffered behind
    /// the initial part and beyond the credit).
    async fn on_subscription_part(&self, stream: usize, part: proto::ReplyPart) {
        let Some(parent) = self
            .subscription_targets
            .lock()
            .unwrap()
            .get(&part.request_id)
            .cloned()
        else {
            return;
        };
        let mut out = vec![];
        let mut ended: Option<(Option<proto::Error>, Option<String>)> = None;
        {
            let mut subscriptions = self.subscriptions.lock().unwrap();
            let Some(subscription) = subscriptions.get_mut(&parent) else {
                return;
            };
            let Some(position) = subscription
                .targets
                .iter()
                .position(|(target, stream_of, ..)| {
                    target == &part.request_id && *stream_of == stream
                })
            else {
                return;
            };
            let (_, _, service, instance) = subscription.targets[position].clone();
            if let Some(error) = part.error {
                subscription.targets.remove(position);
                ended = Some((Some(error), Some(format!("target {instance} failed"))));
            } else if subscription.buffered.len() >= SUBSCRIBER_BUFFER {
                ended = Some((
                    Some(proto::Error {
                        request_id: parent.clone(),
                        code: proto::ErrorCode::ResourceExhausted as i32,
                        message: format!("subscriber buffer ({SUBSCRIBER_BUFFER}) exceeded"),
                        details: Vec::new(),
                    }),
                    Some("subscriber buffer exceeded".to_string()),
                ));
            } else {
                subscription
                    .buffered
                    .push_back((part.payload, service, instance));
                if subscription.initial_done && subscription.drain(&parent, &mut out) {
                    ended = Some((None, Some("max results".to_string())));
                }
            }
        }
        if let Some((error, cancel)) = ended {
            out.extend(self.end_subscription(&parent, Some(error), cancel.as_deref()));
        }
        self.deliver(out).await;
    }

    /// A target's `ReplyEnd` for `<id>#n`: that target is done; the last one's clean end ends the
    /// subscription once the buffer is out, an error ends it now.
    async fn on_subscription_end(&self, stream: usize, end: proto::ReplyEnd) {
        let Some(parent) = self
            .subscription_targets
            .lock()
            .unwrap()
            .get(&end.request_id)
            .cloned()
        else {
            return;
        };
        let resolved = {
            let mut subscriptions = self.subscriptions.lock().unwrap();
            let Some(subscription) = subscriptions.get_mut(&parent) else {
                return;
            };
            let Some(position) = subscription
                .targets
                .iter()
                .position(|(target, stream_of, ..)| {
                    target == &end.request_id && *stream_of == stream
                })
            else {
                return;
            };
            let (_, _, _, name) = subscription.targets.remove(position);
            (name, subscription.complete())
        };
        let (instance, complete) = resolved;
        self.subscription_targets
            .lock()
            .unwrap()
            .remove(&end.request_id);
        let out = match end.error {
            Some(error) => self.end_subscription(
                &parent,
                Some(Some(error)),
                Some(&format!("target {instance} failed")),
            ),
            None if complete => self.end_subscription(&parent, Some(None), None),
            None => vec![],
        };
        self.deliver(out).await;
    }

    /// A sender's `Flow` for a subscription: more credit, the buffer drains.
    async fn on_subscription_flow(&self, stream: usize, flow: proto::Flow) {
        let mut out = vec![];
        let mut ended: Option<Option<&'static str>> = None;
        {
            let mut subscriptions = self.subscriptions.lock().unwrap();
            let Some(subscription) = subscriptions
                .get_mut(&flow.request_id)
                .filter(|s| s.sender == stream)
            else {
                return;
            };
            subscription.credit = subscription.credit.saturating_add(flow.credits);
            if subscription.initial_done && subscription.drain(&flow.request_id, &mut out) {
                ended = Some(Some("max results"));
            } else if subscription.complete() {
                ended = Some(None);
            }
        }
        if let Some(cancel) = ended {
            out.extend(self.end_subscription(&flow.request_id, Some(None), cancel));
        }
        self.deliver(out).await;
    }

    // ----- answers ---------------------------------------------------------------------

    async fn on_reply(self: &Arc<Self>, stream: usize, reply: proto::Reply) {
        let pending = {
            let mut pending = self.pending.lock().unwrap();
            match pending.get(&reply.request_id) {
                Some(request) if request.target == stream => pending.remove(&reply.request_id),
                _ => None,
            }
        };
        if let Some(pending) = pending {
            self.deliver(vec![(
                pending.sender,
                server(server_message::Message::Reply(reply)),
            )])
            .await;
            return;
        }
        // A handler that does not stream answered a streaming request with one `Reply`: it is
        // the stream's one part (`seq` 1) and its end (`parts` 1), or its error.
        let targeted_stream = self
            .stream_targets
            .lock()
            .unwrap()
            .get(&reply.request_id)
            .cloned();
        if let Some(parent) = targeted_stream {
            let responder = {
                let mut streams = self.streams.lock().unwrap();
                match streams.get_mut(&parent) {
                    Some(open) if open.target == stream => {
                        if !matches!(reply.result, Some(proto::reply::Result::Error(_))) {
                            open.parts += 1;
                        }
                        Some((open.sender, open.service.clone(), open.instance.clone()))
                    }
                    _ => None,
                }
            };
            if let Some((sender, service, instance)) = responder {
                let mut out = vec![];
                match reply.result {
                    Some(proto::reply::Result::Error(error)) => {
                        out.extend(self.end_stream(&parent, Some(Some(error)), None));
                    }
                    payload => {
                        let payload = match payload {
                            Some(proto::reply::Result::Payload(payload)) => payload,
                            _ => b"{}".to_vec(),
                        };
                        out.push((
                            sender,
                            server(server_message::Message::Part(proto::ReplyPart {
                                request_id: parent.clone(),
                                payload,
                                error: None,
                                responder_service: service,
                                responder_instance: instance,
                                seq: 1,
                            })),
                        ));
                        out.extend(self.end_stream(&parent, Some(None), None));
                    }
                }
                self.deliver(out).await;
                return;
            }
        }
        let parent = self
            .gather_targets
            .lock()
            .unwrap()
            .remove(&reply.request_id);
        let Some(parent) = parent else {
            self.on_initial_reply(stream, reply).await;
            return;
        };
        let result = match reply.result {
            Some(proto::reply::Result::Payload(payload)) => Ok(payload),
            Some(proto::reply::Result::Error(error)) => Err(error),
            None => Ok(b"{}".to_vec()),
        };
        let mut out = vec![];
        let mut ended = None;
        {
            let mut gathers = self.gathers.lock().unwrap();
            let Some(gather) = gathers.get_mut(&parent) else {
                return;
            };
            let Some(position) = gather
                .outstanding
                .iter()
                .position(|(target, stream_of, ..)| {
                    target == &reply.request_id && *stream_of == stream
                })
            else {
                return;
            };
            let (_, _, service, instance) = gather.outstanding.remove(position);
            let seq = u64::from(gather.parts);
            gather.parts += 1;
            let (payload, error) = match result {
                Ok(payload) => {
                    gather.ok += 1;
                    (payload, None)
                }
                Err(mut error) => {
                    gather.failed += 1;
                    error.request_id = parent.clone();
                    (Vec::new(), Some(error))
                }
            };
            out.push((
                gather.sender,
                server(server_message::Message::Part(proto::ReplyPart {
                    request_id: parent.clone(),
                    payload,
                    error,
                    responder_service: service,
                    responder_instance: instance,
                    seq,
                })),
            ));
            if gather.outstanding.is_empty() {
                ended = Some(Close::Complete);
            } else if gather.max_results > 0 && gather.ok >= gather.max_results {
                ended = Some(Close::MaxResults);
            }
        }
        if let Some(how) = ended {
            out.extend(self.close_gather(&parent, how));
        }
        self.deliver(out).await;
    }

    async fn on_part(self: &Arc<Self>, stream: usize, part: proto::ReplyPart) {
        let parent = self
            .stream_targets
            .lock()
            .unwrap()
            .get(&part.request_id)
            .cloned();
        let Some(parent) = parent else {
            self.on_subscription_part(stream, part).await;
            return;
        };
        let mut out = vec![];
        let mut ended: Option<(Option<Option<proto::Error>>, Option<&'static str>)> = None;
        {
            let mut streams = self.streams.lock().unwrap();
            let Some(stream_state) = streams.get_mut(&parent).filter(|s| s.target == stream) else {
                return;
            };
            if let Some(error) = part.error {
                ended = Some((Some(Some(error)), None));
            } else if stream_state.credit == 0 {
                let error = proto::Error {
                    request_id: parent.clone(),
                    code: proto::ErrorCode::InvalidRequest as i32,
                    message: "part without credit".to_string(),
                    details: Vec::new(),
                };
                ended = Some((Some(Some(error)), Some("part without credit")));
            } else {
                stream_state.credit -= 1;
                stream_state.parts += 1;
                let maxed =
                    stream_state.max_results > 0 && stream_state.parts >= stream_state.max_results;
                out.push((
                    stream_state.sender,
                    server(server_message::Message::Part(proto::ReplyPart {
                        request_id: parent.clone(),
                        payload: part.payload,
                        error: None,
                        responder_service: stream_state.service.clone(),
                        responder_instance: stream_state.instance.clone(),
                        seq: part.seq,
                    })),
                ));
                if maxed {
                    ended = Some((Some(None), Some("max results")));
                }
            }
        }
        if let Some((end, cancel)) = ended {
            out.extend(self.end_stream(&parent, end, cancel));
        }
        self.deliver(out).await;
    }

    async fn on_end(self: &Arc<Self>, stream: usize, end: proto::ReplyEnd) {
        let parent = self
            .stream_targets
            .lock()
            .unwrap()
            .get(&end.request_id)
            .cloned();
        if let Some(parent) = parent {
            let targeted = self
                .streams
                .lock()
                .unwrap()
                .get(&parent)
                .is_some_and(|s| s.target == stream);
            if targeted {
                let out = self.end_stream(&parent, Some(end.error), None);
                self.deliver(out).await;
            }
            return;
        }
        self.on_subscription_end(stream, end).await;
    }

    async fn on_flow(self: &Arc<Self>, stream: usize, flow: proto::Flow) {
        let relayed: Option<Option<(usize, ServerMessage)>> = {
            let mut streams = self.streams.lock().unwrap();
            streams
                .get_mut(&flow.request_id)
                .filter(|s| s.sender == stream)
                .map(|stream_state| {
                    if flow.credits == 0 {
                        return None;
                    }
                    stream_state.credit = stream_state.credit.saturating_add(flow.credits);
                    Some((
                        stream_state.target,
                        server(server_message::Message::Flow(proto::Flow {
                            request_id: format!("{}#1", flow.request_id),
                            credits: flow.credits,
                        })),
                    ))
                })
        };
        match relayed {
            Some(message) => {
                if let Some(message) = message {
                    self.deliver(vec![message]).await;
                }
            }
            None => self.on_subscription_flow(stream, flow).await,
        }
    }

    async fn on_cancel(self: &Arc<Self>, stream: usize, cancel: proto::Cancel) {
        {
            let sent = self
                .streams
                .lock()
                .unwrap()
                .get(&cancel.request_id)
                .is_some_and(|s| s.sender == stream);
            if sent {
                let out = self.end_stream(&cancel.request_id, None, Some(&cancel.reason));
                self.deliver(out).await;
                return;
            }
        }
        let sent = self
            .subscriptions
            .lock()
            .unwrap()
            .get(&cancel.request_id)
            .is_some_and(|s| s.sender == stream);
        if sent {
            let out = self.end_subscription(&cancel.request_id, None, Some(&cancel.reason));
            self.deliver(out).await;
        }
    }

    // ----- a stream ends ----------------------------------------------------------------

    /// Stream `stream` ended (closed, lost, or replaced by a newer session of its instance): its
    /// registration goes, the requests it sent and the ones it served end.
    async fn closed(self: &Arc<Self>, stream: usize) {
        self.routes.lock().unwrap().remove(&stream);
        self.tokens.lock().unwrap().remove(&stream);
        {
            let mut sessions = self.sessions.lock().unwrap();
            let gone: Vec<String> = sessions
                .iter()
                .filter(|(_, session)| session.stream == stream)
                .map(|(id, _)| id.clone())
                .collect();
            for id in gone {
                sessions.remove(&id);
            }
        }
        let mut out = vec![];
        {
            let mut pending = self.pending.lock().unwrap();
            let lost: Vec<String> = pending
                .iter()
                .filter(|(_, request)| request.target == stream)
                .map(|(id, _)| id.clone())
                .collect();
            for id in lost {
                if let Some(request) = pending.remove(&id) {
                    out.push((
                        request.sender,
                        error_message(
                            &id,
                            proto::ErrorCode::HandlerDisconnected,
                            "handler disconnected",
                        ),
                    ));
                }
            }
        }
        let sent: Vec<String> = self
            .gathers
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, gather)| gather.sender == stream)
            .map(|(id, _)| id.clone())
            .collect();
        for id in sent {
            out.extend(self.close_gather(&id, Close::SenderGone));
        }
        let lost: Vec<(String, String)> = {
            let gathers = self.gathers.lock().unwrap();
            gathers
                .iter()
                .flat_map(|(id, gather)| {
                    gather
                        .outstanding
                        .iter()
                        .filter(|(_, target, ..)| *target == stream)
                        .map(move |(target, ..)| (id.clone(), target.clone()))
                })
                .collect()
        };
        for (id, target) in lost {
            out.extend(self.fail_gather_target(&id, &target));
        }
        let sent: Vec<String> = self
            .streams
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, open)| open.sender == stream)
            .map(|(id, _)| id.clone())
            .collect();
        for id in sent {
            out.extend(self.end_stream(&id, None, Some("sender disconnected")));
        }
        let served: Vec<String> = self
            .streams
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, open)| open.target == stream)
            .map(|(id, _)| id.clone())
            .collect();
        for id in served {
            let error = proto::Error {
                request_id: id.clone(),
                code: proto::ErrorCode::HandlerDisconnected as i32,
                message: "handler disconnected".to_string(),
                details: Vec::new(),
            };
            out.extend(self.end_stream(&id, Some(Some(error)), None));
        }
        let sent: Vec<String> = self
            .subscriptions
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, subscription)| subscription.sender == stream)
            .map(|(id, _)| id.clone())
            .collect();
        for id in sent {
            out.extend(self.end_subscription(&id, None, Some("sender disconnected")));
        }
        let served: Vec<String> = self
            .subscriptions
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, subscription)| {
                subscription
                    .targets
                    .iter()
                    .any(|(_, target, ..)| *target == stream)
                    || subscription
                        .initial
                        .as_ref()
                        .is_some_and(|initial| initial.0 == stream)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in served {
            out.extend(self.subscription_target_lost(&id, stream));
        }
        {
            let mut waiters = self.control_waiters.lock().unwrap();
            waiters.retain(|_, (target, _)| *target != stream);
        }
        self.deliver(out).await;
        self.clients.lock().unwrap().remove(&stream);
    }

    // ----- messages ---------------------------------------------------------------------

    /// One client message of `stream`. `Err` closes the stream with that status (a refused
    /// `Register`, as the hub does).
    async fn on_message(
        self: &Arc<Self>,
        stream: usize,
        message: client_message::Message,
    ) -> Result<(), Status> {
        // The first message of a stream must be a Register; a library that sends anything else
        // first is refused here as the hub refuses it.
        if !matches!(&message, client_message::Message::Register(_))
            && !self.routes.lock().unwrap().contains_key(&stream)
        {
            return Err(Status::failed_precondition(
                "the first message of a stream must be a Register",
            ));
        }
        match message {
            client_message::Message::Register(register) => {
                self.register(stream, &register)?;
                let ack = proto::RegisterAck {
                    hub_id: self.hub_id.clone(),
                    heartbeat_interval_ms: HEARTBEAT_INTERVAL_MS,
                    heartbeat_timeout_ms: HEARTBEAT_TIMEOUT_MS,
                    default_timeout_ms: DEFAULT_TIMEOUT_MS,
                    max_timeout_ms: MAX_TIMEOUT_MS,
                    context: "default".to_string(),
                    type_timeouts_ms: HashMap::new(),
                };
                self.send(stream, server(server_message::Message::RegisterAck(ack)))
                    .await;
                Ok(())
            }
            client_message::Message::Heartbeat(heartbeat) => {
                self.send(
                    stream,
                    server(server_message::Message::Heartbeat(heartbeat)),
                )
                .await;
                Ok(())
            }
            client_message::Message::Request(request) => {
                self.on_request(stream, request).await;
                Ok(())
            }
            client_message::Message::Reply(reply) => {
                self.on_reply(stream, reply).await;
                Ok(())
            }
            client_message::Message::Part(part) => {
                self.on_part(stream, part).await;
                Ok(())
            }
            client_message::Message::End(end) => {
                self.on_end(stream, end).await;
                Ok(())
            }
            client_message::Message::Flow(flow) => {
                self.on_flow(stream, flow).await;
                Ok(())
            }
            client_message::Message::Cancel(cancel) => {
                self.on_cancel(stream, cancel).await;
                Ok(())
            }
            client_message::Message::ControlReply(reply) => {
                // Only the instance the request was sent to answers it.
                let waiter = {
                    let mut waiters = self.control_waiters.lock().unwrap();
                    match waiters.get(&reply.control_id) {
                        Some((target, _)) if *target == stream => waiters.remove(&reply.control_id),
                        _ => None,
                    }
                };
                if let Some((_, tx)) = waiter {
                    let _ = tx.send(reply);
                }
                Ok(())
            }
            // Counted nowhere: the fixture neither queues on permits nor acts on status or
            // credentials.
            client_message::Message::Permits(_)
            | client_message::Message::Status(_)
            | client_message::Message::Credentials(_) => Ok(()),
        }
    }

    /// Ends `stream` with `status` (a refused `Register`).
    async fn close_with(&self, stream: usize, status: Status) {
        let tx = self.clients.lock().unwrap().get(&stream).cloned();
        if let Some(tx) = tx {
            let _ = tx.send(Err(status)).await;
        }
    }
}

// ----- the server and the fixture ------------------------------------------------------

#[derive(Clone)]
struct Service(Arc<State>);

#[tonic::async_trait]
impl Hub for Service {
    type ConnectStream =
        Pin<Box<dyn tokio_stream::Stream<Item = Result<ServerMessage, Status>> + Send + 'static>>;

    async fn connect(
        &self,
        request: Request<Streaming<ClientMessage>>,
    ) -> Result<Response<Self::ConnectStream>, Status> {
        let state = Arc::clone(&self.0);
        let mut inbound = request.into_inner();
        let stream = state.next_stream.fetch_add(1, Ordering::SeqCst) + 1;
        let (tx, rx) = mpsc::channel(256);
        let token = CancellationToken::new();
        state.clients.lock().unwrap().insert(stream, tx);
        state.tokens.lock().unwrap().insert(stream, token.clone());
        let serving = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                let message = tokio::select! {
                    _ = token.cancelled() => break,
                    message = inbound.message() => message,
                };
                match message {
                    Ok(Some(ClientMessage {
                        message: Some(message),
                    })) => {
                        if let Err(status) = serving.on_message(stream, message).await {
                            serving.close_with(stream, status).await;
                            break;
                        }
                    }
                    Ok(Some(ClientMessage { message: None })) => {}
                    Ok(None) | Err(_) => break,
                }
            }
            serving.closed(stream).await;
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::ReceiverStream::new(rx),
        )))
    }

    async fn topology(
        &self,
        _: Request<proto::TopologyRequest>,
    ) -> Result<Response<proto::TopologyResponse>, Status> {
        Err(Status::unimplemented(
            "the in-process hub serves no topology",
        ))
    }
}

/// A hub for a service's own tests: a real gRPC hub on a free loopback port (see the module
/// documentation). Start it inside a Tokio runtime (a `#[tokio::test]`), before the instances
/// that connect to it; outside one it panics, as a Tokio listener conversion does.
pub struct InProcessHub {
    address: String,
    state: Arc<State>,
    stop: Option<oneshot::Sender<()>>,
    server: Option<tokio::task::JoinHandle<()>>,
}

impl InProcessHub {
    /// A hub on a free loopback port, its schema catalogue on.
    pub fn start() -> io::Result<InProcessHub> {
        let listener = std::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let addr: SocketAddr = listener.local_addr()?;
        let listener = TcpListener::from_std(listener)?;
        let state = Arc::new(State::new());
        let (stop, stopped) = oneshot::channel();
        let incoming = futures::stream::unfold(listener, |listener| async move {
            let next = listener.accept().await.map(|(socket, _)| socket);
            Some((next, listener))
        });
        let serving = tonic::transport::Server::builder()
            .add_service(HubServer::new(Service(Arc::clone(&state))))
            .serve_with_incoming_shutdown(incoming, async move {
                let _ = stopped.await;
            });
        let server = tokio::spawn(async move {
            let _ = serving.await;
        });
        Ok(InProcessHub {
            address: format!("static://{addr}"),
            state,
            stop: Some(stop),
            server: Some(server),
        })
    }

    /// The hub's address, `static://host:port`, for `Config::new(service, address)`.
    pub fn address(&self) -> String {
        self.address.clone()
    }

    /// The instance ids registered with the hub now, sorted.
    pub fn registered(&self) -> Vec<String> {
        let mut ids: Vec<String> = self
            .state
            .sessions
            .lock()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        ids.sort();
        ids
    }

    /// The same hub with its schema catalogue off, as a hub started with it off: contracts and
    /// the version headers are ignored and every request is routed by type name at 1/1.
    pub fn without_catalogue(self) -> InProcessHub {
        self.state.catalogue.store(false, Ordering::SeqCst);
        self
    }

    /// One control request to the instance `instance_id` (its `control_id` is set here), its
    /// `ControlReply` (or the wait's `Timeout`).
    pub async fn control(
        &self,
        instance_id: &str,
        mut request: proto::ControlRequest,
    ) -> Result<ControlResponse, MessagingError> {
        let stream = self
            .state
            .sessions
            .lock()
            .unwrap()
            .get(instance_id)
            .map(|session| session.stream)
            .ok_or_else(|| {
                MessagingError::HubUnavailable(format!(
                    "instance {instance_id} is not registered with the in-process hub"
                ))
            })?;
        let control_id = format!(
            "in-process-control-{}",
            self.state.next_control.fetch_add(1, Ordering::SeqCst) + 1
        );
        request.control_id = control_id.clone();
        let (tx, rx) = oneshot::channel();
        self.state
            .control_waiters
            .lock()
            .unwrap()
            .insert(control_id.clone(), (stream, tx));
        let sent = self
            .state
            .send(
                stream,
                server(server_message::Message::Control(request.clone())),
            )
            .await;
        if !sent {
            self.state
                .control_waiters
                .lock()
                .unwrap()
                .remove(&control_id);
            return Err(MessagingError::HubUnavailable(format!(
                "instance {instance_id} left the in-process hub"
            )));
        }
        let wait = if matches!(
            request.action,
            Some(proto::control_request::Action::ResetExecute(_))
        ) {
            RESET_EXECUTE_TIMEOUT
        } else {
            CONTROL_TIMEOUT
        };
        match tokio::time::timeout(wait, rx).await {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(_)) => Err(MessagingError::HubUnavailable(format!(
                "instance {instance_id} left the in-process hub"
            ))),
            Err(_) => {
                self.state
                    .control_waiters
                    .lock()
                    .unwrap()
                    .remove(&control_id);
                Err(MessagingError::Timeout(instance_id.to_string()))
            }
        }
    }

    /// Sends `notice` to the instance `instance_id` on its stream, as a hub with the snodra-catalog
    /// add-on does (a deprecated or incompatible contract it uses); the fixture sends none by
    /// itself. `HubUnavailable` when the instance is not registered or has left.
    pub async fn notify(
        &self,
        instance_id: &str,
        notice: proto::Notice,
    ) -> Result<(), MessagingError> {
        let stream = self
            .state
            .sessions
            .lock()
            .unwrap()
            .get(instance_id)
            .map(|session| session.stream)
            .ok_or_else(|| {
                MessagingError::HubUnavailable(format!(
                    "instance {instance_id} is not registered with the in-process hub"
                ))
            })?;
        if self
            .state
            .send(stream, server(server_message::Message::Notice(notice)))
            .await
        {
            Ok(())
        } else {
            Err(MessagingError::HubUnavailable(format!(
                "instance {instance_id} left the in-process hub"
            )))
        }
    }

    /// Stops the hub: its listener closes and every open stream is cancelled.
    pub fn shutdown(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        if let Some(server) = self.server.take() {
            server.abort();
        }
        let tokens: Vec<CancellationToken> = self
            .state
            .sessions
            .lock()
            .unwrap()
            .values()
            .map(|session| session.token.clone())
            .collect();
        for token in tokens {
            token.cancel();
        }
    }
}

impl Drop for InProcessHub {
    fn drop(&mut self) {
        self.stop();
    }
}
