//! The hub protocol against the real hub image (`SNODRA_SERVER_IMAGE`, default `snodra-server:dev`):
//!
//! - The `RegisterAck` carries the configured values, per-type timeout overrides apply to requests
//!   sent with `timeout_ms` 0, a request lost with the stream is `HubConnectionLost`, one never
//!   written is `HubUnavailable`, and the client is back within the 5 s backoff cap after a hub
//!   restart.
//! - Flow control: a slow handler with one permit turns a burst into latency (the topology shows
//!   the instance's permits and queue), a single permit goes back at once so a burst to a fast
//!   handler is not paced by the flush timer, a full queue answers `HandlerBusy` and a retried
//!   command gets through once it drains, retry never repeats a handler error or a timed-out
//!   command, and queued requests are served by priority.
//! - Status: one target through a `HubPool` reports `InstanceStatus`, with the
//!   event processors' status, and the hub shows both in its topology.
//!
//! No Kafka or MongoDB: the participants are a `HubConnection` and a `Sender` each; a pass-through
//! (`PermitTap`) records the `Permits` and `InstanceStatus` messages a participant writes.
mod support;

use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use snodra_messaging::MessageSchema;
use snodra_messaging::hub::{
    CLIENT_VERSION, HubConnection, HubPool, HubSettings, Inbound, PERMIT_FLUSH_AFTER, SendOptions,
    Sender, SenderSettings,
};
use snodra_messaging::proto::{self, ClientMessage, client_message, reply};
use snodra_messaging::{Command, MessagingError, Query, RetryPolicy, message_type};
use support::containers::{HubContainer, HubOptions, free_port, hub_with, wait_until_reachable};
use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt};
use tonic::Status;

macro_rules! require_docker {
    () => {
        if !support::docker_available() {
            eprintln!("docker not available, skipping");
            return;
        }
    };
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Fast {}
message_type!(Fast, "proto.Fast");
impl Command for Fast {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Slow {}
message_type!(Slow, "proto.Slow");
impl Command for Slow {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Hang {}
message_type!(Hang, "proto.Hang");
impl Command for Hang {
    type Reply = ();
}

/// How long the handler side takes per type.
fn handler_delay(type_name: &str) -> Duration {
    match type_name {
        "proto.Fast" => Duration::from_millis(2_000), // under the 5 s default
        "proto.Slow" => Duration::from_millis(3_000), // over its 1.5 s override
        _ => Duration::from_secs(30),                 // proto.Hang: never in time
    }
}

struct Peer {
    conn: Arc<HubConnection>,
    sender: Arc<Sender>,
}

impl Peer {
    async fn shutdown(self) {
        self.conn.shutdown().await;
    }
}

/// A participant: registers `commands`, answers each after [`handler_delay`] on its arrival stream.
async fn peer(address: &str, service: &str, commands: &[&str]) -> Peer {
    let (tx, mut rx) = mpsc::channel::<Inbound>(64);
    let settings = HubSettings {
        address: address.to_string(),
        backoff_min: Duration::from_millis(500),
        backoff_max: Duration::from_secs(5),
        ..HubSettings::default()
    };
    let conn = HubConnection::new(
        settings,
        service.to_string(),
        uuid::Uuid::new_v4().to_string(),
        tx,
    )
    .expect("valid hub settings");
    conn.set_registered_types(support::raw_registration::raw_types(commands, &[]));
    let sender = Sender::new(Arc::clone(&conn), None, false);
    let forward = Arc::clone(&sender);
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            match msg {
                Inbound::Request { request, reply_to } => {
                    tokio::spawn(async move {
                        tokio::time::sleep(handler_delay(&request.r#type)).await;
                        let _ = reply_to
                            .send(ClientMessage {
                                message: Some(client_message::Message::Reply(proto::Reply {
                                    request_id: request.id,
                                    result: Some(reply::Result::Payload(b"{}".to_vec())),
                                })),
                            })
                            .await;
                        reply_to.grant().await; // a flow-controlled hub needs the permit back
                    });
                }
                other => forward.on_inbound(other),
            }
        }
    });
    conn.start();
    assert!(
        conn.await_registered(Duration::from_secs(15)).await,
        "{service} did not register"
    );
    Peer { conn, sender }
}

async fn topology(hub: &HubContainer) -> serde_json::Value {
    reqwest::get(format!("{}/api/v1/topology", hub.http))
        .await
        .unwrap()
        .json()
        .await
        .unwrap()
}

#[tokio::test]
async fn the_ack_carries_the_configured_values_and_type_overrides_apply() {
    require_docker!();
    let hub = hub_with(
        HubOptions::new()
            .env("SNODRA_SERVER_ID", "proto-hub")
            .env("SNODRA_SERVER_TIMEOUT_OVERRIDES", "proto.Slow=1500"),
    )
    .await;
    let b = peer(&hub.address, "proto-b", &["proto.Fast", "proto.Slow"]).await;
    let a = peer(&hub.address, "proto-a", &[]).await;

    let ack = a.conn.handshake().expect("registered");
    assert_eq!(ack.hub_id, "proto-hub");
    assert_eq!(ack.heartbeat_interval_ms, 3_000);
    assert_eq!(ack.heartbeat_timeout_ms, 10_000);
    assert_eq!(ack.default_timeout_ms, 5_000);
    assert_eq!(ack.max_timeout_ms, 60_000);
    assert_eq!(ack.context, "default");
    assert_eq!(ack.type_timeouts_ms.get("proto.Slow").copied(), Some(1_500));
    assert_eq!(ack.type_timeouts_ms.len(), 1);

    // No timeout chosen: proto.Fast gets the hub default (5 s) and its 2 s handler makes it.
    a.sender
        .commands()
        .send(&Fast {}, SendOptions::default())
        .await
        .expect("2 s handler within the 5 s default");
    // proto.Slow gets its 1.5 s override from the hub: TIMEOUT from the hub after ~1.5 s.
    let started = Instant::now();
    let err = a
        .sender
        .commands()
        .send(&Slow {}, SendOptions::default())
        .await
        .unwrap_err();
    let took = started.elapsed();
    assert!(
        matches!(err, MessagingError::Timeout(ref t) if t == "proto.Slow"),
        "{err:?}"
    );
    assert!(
        took >= Duration::from_millis(1_400) && took < Duration::from_millis(2_400),
        "override not applied: TIMEOUT after {took:?}"
    );
    eprintln!("proto.Slow timed out after {took:?} (override 1500 ms)");

    // The topology shows the hub id and each session's client version.
    let t = topology(&hub).await;
    assert_eq!(t["hubId"], "proto-hub", "{t}");
    let instances: Vec<&serde_json::Value> = t["services"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|s| s["instances"].as_array().unwrap())
        .collect();
    assert_eq!(instances.len(), 2, "{t}");
    for i in instances {
        assert_eq!(i["clientVersion"], CLIENT_VERSION, "{t}");
    }
    a.shutdown().await;
    b.shutdown().await;
}

/// A request in flight when the hub dies (SIGKILL) is `HubConnectionLost`; one sent while no
/// stream is up is `HubUnavailable`.
#[tokio::test]
async fn a_lost_request_is_connection_lost_and_an_unsent_one_is_unavailable() {
    require_docker!();
    let hub = hub_with(HubOptions::new()).await;
    let b = peer(&hub.address, "proto-b", &["proto.Hang"]).await;
    let a = peer(&hub.address, "proto-a", &[]).await;

    let in_flight = tokio::spawn({
        let sender = Arc::clone(&a.sender);
        async move {
            sender
                .commands()
                .send(
                    &Hang {},
                    SendOptions {
                        timeout: Some(Duration::from_secs(30)),
                        ..Default::default()
                    },
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    // SIGKILL: a graceful stop would let the hub answer the request (HANDLER_DISCONNECTED) first.
    let killed = std::process::Command::new("docker")
        .args(["kill", hub.container.id()])
        .output()
        .expect("docker kill");
    assert!(killed.status.success(), "docker kill failed: {killed:?}");
    let lost = tokio::time::timeout(Duration::from_secs(15), in_flight)
        .await
        .expect("in-flight request not failed after the hub stopped")
        .unwrap()
        .unwrap_err();
    assert!(
        matches!(lost, MessagingError::HubConnectionLost(_)),
        "{lost:?}"
    );

    let never_sent = a
        .sender
        .commands()
        .send(&Fast {}, SendOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(never_sent, MessagingError::HubUnavailable(_)),
        "{never_sent:?}"
    );
    a.shutdown().await;
    b.shutdown().await;
}

#[tokio::test]
async fn reconnects_within_the_backoff_cap_after_a_hub_restart() {
    require_docker!();
    support::init_tracing();
    let port = free_port();
    let hub = hub_with(HubOptions::new().port(port)).await;
    let b = peer(&hub.address, "proto-b", &["proto.Fast"]).await;
    let a = peer(&hub.address, "proto-a", &[]).await;

    hub.container.stop_with_timeout(Some(0)).await.unwrap();
    // Long enough for the backoff to climb to its 5 s cap (0.5 + 1 + 2 + 4 s of attempts).
    tokio::time::sleep(Duration::from_secs(8)).await;
    assert!(a.conn.handshake().is_none() && b.conn.handshake().is_none());
    hub.container.start().await.unwrap();
    // `start` returns before the host port forwarding works again (Rancher Desktop takes seconds):
    // measure from the first gRPC call that reaches the restarted hub from the host.
    let started = Instant::now();
    wait_until_reachable(&hub.address).await;
    let ready = Instant::now();
    eprintln!("hub reachable {:?} after start returned", ready - started);
    let (ra, rb) = tokio::join!(
        a.conn.await_registered(Duration::from_secs(15)),
        b.conn.await_registered(Duration::from_secs(15)),
    );
    let took = ready.elapsed();
    assert!(ra && rb, "did not re-register after the hub restart");
    eprintln!("re-registered {took:?} after the restarted hub was reachable");
    // Cap 5 s (jitter never exceeds it) plus connect and handshake time.
    assert!(
        took <= Duration::from_millis(5_500),
        "re-registered only after {took:?}"
    );
    a.sender
        .commands()
        .send(&Fast {}, SendOptions::default())
        .await
        .expect("round trip after the restart");
    a.shutdown().await;
    b.shutdown().await;
}

// ---- Flow control, priority, retry ----

#[derive(Serialize, Deserialize, MessageSchema)]
struct FlowSlow {}
message_type!(FlowSlow, "flow.Slow");
impl Command for FlowSlow {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct FlowGate {}
message_type!(FlowGate, "flow.Gate");
impl Command for FlowGate {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct FlowRec {
    label: String,
}
message_type!(FlowRec, "flow.Rec");
impl Command for FlowRec {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct FlowFail {}
message_type!(FlowFail, "flow.Fail");
impl Command for FlowFail {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct FlowHang {}
message_type!(FlowHang, "flow.Hang");
impl Command for FlowHang {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct FlowZero {}
message_type!(FlowZero, "flow.Zero");
impl Command for FlowZero {
    type Reply = ();
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct FlowHangQuery {}
message_type!(FlowHangQuery, "flow.HangQuery");
impl Query for FlowHangQuery {
    type Reply = ();
}

const FLOW_COMMANDS: &[&str] = &[
    "flow.Slow",
    "flow.Gate",
    "flow.Rec",
    "flow.Fail",
    "flow.Hang",
    "flow.Zero",
];
const FLOW_QUERIES: &[&str] = &["flow.HangQuery"];

/// What a flow peer handled, in the order it started handling: (type, payload, priority).
type Handled = Arc<std::sync::Mutex<Vec<(String, String, i32)>>>;

struct FlowPeer {
    peer: Peer,
    handled: Handled,
    /// Opens `flow.Gate` handlers, one per permit added.
    gate: Arc<tokio::sync::Semaphore>,
    /// Most handlers that ran at the same time.
    max_in_flight: Arc<AtomicUsize>,
}

/// A participant offering `permits` concurrent handlers (`max_concurrent_handlers`, which is also
/// `Register.initial_permits`). As a handler (`handles`) it registers the `flow.*` types:
/// `flow.Slow` takes 300 ms, `flow.Gate` waits for a permit of `gate`, `flow.Rec` 20 ms,
/// `flow.Fail` answers `HANDLER_ERROR "handler failed"`, `flow.Zero` at once, `flow.Hang` and
/// `flow.HangQuery` 30 s. Every finished request grants its permit back, like the library does.
/// `retry` is the sender's configured default.
async fn flow_peer(
    address: &str,
    service: &str,
    handles: bool,
    permits: usize,
    retry: Option<RetryPolicy>,
) -> FlowPeer {
    let (tx, mut rx) = mpsc::channel::<Inbound>(256);
    let settings = HubSettings {
        address: address.to_string(),
        backoff_min: Duration::from_millis(500),
        backoff_max: Duration::from_secs(5),
        max_concurrent_handlers: permits,
        ..HubSettings::default()
    };
    let conn = HubConnection::new(
        settings,
        service.to_string(),
        uuid::Uuid::new_v4().to_string(),
        tx,
    )
    .expect("valid hub settings");
    if handles {
        conn.set_registered_types(support::raw_registration::raw_types(
            FLOW_COMMANDS,
            FLOW_QUERIES,
        ));
    }
    let sender = Sender::with_settings(
        Arc::clone(&conn),
        SenderSettings {
            forward_jwt: false,
            retry,
            ..SenderSettings::default()
        },
    );
    let handled: Handled = Arc::default();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    let in_flight = Arc::new(AtomicUsize::new(0));
    let max_in_flight = Arc::new(AtomicUsize::new(0));
    let forward = Arc::clone(&sender);
    let (log, g, now, max) = (
        Arc::clone(&handled),
        Arc::clone(&gate),
        Arc::clone(&in_flight),
        Arc::clone(&max_in_flight),
    );
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            match msg {
                Inbound::Request { request, reply_to } => {
                    let (log, g, now, max) = (
                        Arc::clone(&log),
                        Arc::clone(&g),
                        Arc::clone(&now),
                        Arc::clone(&max),
                    );
                    tokio::spawn(async move {
                        max.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
                        log.lock().unwrap().push((
                            request.r#type.clone(),
                            String::from_utf8_lossy(&request.payload).into_owned(),
                            request.priority,
                        ));
                        let result = match request.r#type.as_str() {
                            "flow.Slow" => {
                                tokio::time::sleep(Duration::from_millis(300)).await;
                                reply::Result::Payload(b"{}".to_vec())
                            }
                            "flow.Gate" => {
                                g.acquire().await.unwrap().forget();
                                reply::Result::Payload(b"{}".to_vec())
                            }
                            "flow.Rec" => {
                                tokio::time::sleep(Duration::from_millis(20)).await;
                                reply::Result::Payload(b"{}".to_vec())
                            }
                            "flow.Zero" => reply::Result::Payload(b"{}".to_vec()),
                            "flow.Fail" => reply::Result::Error(proto::Error {
                                request_id: request.id.clone(),
                                code: proto::ErrorCode::HandlerError as i32,
                                message: "handler failed".into(),
                                details: vec![],
                            }),
                            _ => {
                                tokio::time::sleep(Duration::from_secs(30)).await;
                                reply::Result::Payload(b"{}".to_vec())
                            }
                        };
                        now.fetch_sub(1, Ordering::SeqCst);
                        let _ = reply_to
                            .send(ClientMessage {
                                message: Some(client_message::Message::Reply(proto::Reply {
                                    request_id: request.id,
                                    result: Some(result),
                                })),
                            })
                            .await;
                        reply_to.grant().await;
                    });
                }
                other => forward.on_inbound(other),
            }
        }
    });
    conn.start();
    assert!(
        conn.await_registered(Duration::from_secs(15)).await,
        "{service} did not register"
    );
    FlowPeer {
        peer: Peer { conn, sender },
        handled,
        gate,
        max_in_flight,
    }
}

impl FlowPeer {
    fn count(&self, type_name: &str) -> usize {
        self.handled
            .lock()
            .unwrap()
            .iter()
            .filter(|(t, _, _)| t == type_name)
            .count()
    }

    /// Waits until `n` requests reached the handler (bounded by 10 s).
    async fn handled_at_least(&self, n: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while self.handled.lock().unwrap().len() < n {
            assert!(
                Instant::now() < deadline,
                "only {:?} handled",
                self.handled.lock().unwrap()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}

/// A gRPC pass-through between one participant and a real hub that adds up the `Permits` and
/// `InstanceStatus` messages the participant writes: a hub image gives no view of what a client
/// sent.
struct PermitTap {
    address: String,
    permits: Arc<AtomicU64>,
    statuses: Arc<AtomicU64>,
    /// `InstanceStatus` messages that carried processors.
    with_processors: Arc<AtomicU64>,
}

impl PermitTap {
    async fn start(upstream: &str) -> PermitTap {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let tap = Tap {
            upstream: upstream.replace("static://", "http://"),
            permits: Arc::default(),
            statuses: Arc::default(),
            with_processors: Arc::default(),
        };
        let (permits, statuses, with_processors) = (
            Arc::clone(&tap.permits),
            Arc::clone(&tap.statuses),
            Arc::clone(&tap.with_processors),
        );
        tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(proto::hub_server::HubServer::new(tap))
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        PermitTap {
            address: format!("static://{addr}"),
            permits,
            statuses,
            with_processors,
        }
    }

    /// `InstanceStatus` messages with processors written so far.
    fn with_processors(&self) -> u64 {
        self.with_processors.load(Ordering::SeqCst)
    }

    /// Permits written so far (the sum of the counts).
    fn permits(&self) -> u64 {
        self.permits.load(Ordering::SeqCst)
    }

    /// `InstanceStatus` messages written so far.
    fn statuses(&self) -> u64 {
        self.statuses.load(Ordering::SeqCst)
    }
}

#[derive(Clone)]
struct Tap {
    upstream: String,
    permits: Arc<AtomicU64>,
    statuses: Arc<AtomicU64>,
    with_processors: Arc<AtomicU64>,
}

impl Tap {
    /// The RPC is called `Connect`, so the generated client has no `connect(url)` constructor.
    async fn hub(&self) -> Result<proto::hub_client::HubClient<tonic::transport::Channel>, Status> {
        let channel = tonic::transport::Endpoint::from_shared(self.upstream.clone())
            .map_err(|e| Status::internal(e.to_string()))?
            .connect()
            .await
            .map_err(|e| Status::unavailable(e.to_string()))?;
        Ok(proto::hub_client::HubClient::new(channel))
    }
}

#[tonic::async_trait]
impl proto::hub_server::Hub for Tap {
    type ConnectStream =
        Pin<Box<dyn Stream<Item = Result<proto::ServerMessage, Status>> + Send + 'static>>;

    async fn connect(
        &self,
        request: tonic::Request<tonic::Streaming<ClientMessage>>,
    ) -> Result<tonic::Response<Self::ConnectStream>, Status> {
        let (permits, statuses, with_processors) = (
            Arc::clone(&self.permits),
            Arc::clone(&self.statuses),
            Arc::clone(&self.with_processors),
        );
        let outbound = request.into_inner().map_while(Result::ok).map(move |m| {
            match &m.message {
                Some(client_message::Message::Permits(p)) => {
                    permits.fetch_add(p.count.into(), Ordering::SeqCst);
                }
                Some(client_message::Message::Status(s)) => {
                    statuses.fetch_add(1, Ordering::SeqCst);
                    if !s.processors.is_empty() {
                        with_processors.fetch_add(1, Ordering::SeqCst);
                    }
                }
                _ => {}
            }
            m
        });
        let inbound = self.hub().await?.connect(outbound).await?.into_inner();
        Ok(tonic::Response::new(Box::pin(inbound)))
    }

    async fn topology(
        &self,
        request: tonic::Request<proto::TopologyRequest>,
    ) -> Result<tonic::Response<proto::TopologyResponse>, Status> {
        self.hub().await?.topology(request.into_inner()).await
    }
}

/// `service`'s only instance in the hub's topology.
async fn instance_view(hub: &HubContainer, service: &str) -> serde_json::Value {
    let t = topology(hub).await;
    t["services"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["serviceName"] == service)
        .unwrap_or_else(|| panic!("{service} not in {t}"))["instances"][0]
        .clone()
}

/// Waits until the hub's topology shows `count` requests queued for `service` (bounded by 10 s).
async fn await_queued(hub: &HubContainer, service: &str, count: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let view = instance_view(hub, service).await;
        if view["queued"].as_u64().unwrap_or(0) >= count {
            return;
        }
        assert!(Instant::now() < deadline, "never {count} queued: {view}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// No retry configured on the sender.
fn no_retry() -> Option<RetryPolicy> {
    None
}

#[tokio::test]
async fn a_slow_handler_with_one_permit_turns_into_latency_not_timeouts() {
    require_docker!();
    let hub = hub_with(HubOptions::new()).await;
    let tap = PermitTap::start(&hub.address).await;
    let b = flow_peer(&tap.address, "flow-b", true, 1, no_retry()).await;
    let a = flow_peer(&hub.address, "flow-a", false, 256, no_retry()).await;

    let started = Instant::now();
    let calls: Vec<_> = (0..5)
        .map(|_| {
            let s = Arc::clone(&a.peer.sender);
            tokio::spawn(async move {
                s.commands()
                    .send(&FlowSlow {}, SendOptions::default())
                    .await
            })
        })
        .collect();
    // While they wait, the hub shows the instance's permits and its queue.
    let mut saw_queue = false;
    for _ in 0..20 {
        let view = instance_view(&hub, "flow-b").await;
        assert!(view["permitsAvailable"].as_u64().unwrap() <= 1, "{view}");
        saw_queue |= view["queued"].as_u64().unwrap() > 0;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for c in calls {
        c.await.unwrap().expect("queued, not timed out");
    }
    let elapsed = started.elapsed();
    eprintln!("5 calls to a 300 ms handler with one permit took {elapsed:?}");
    assert!(saw_queue, "the hub never queued a request");
    assert!(
        elapsed >= Duration::from_millis(1_500),
        "five 300 ms requests with one permit finished in {elapsed:?}"
    );
    assert_eq!(b.max_in_flight.load(Ordering::SeqCst), 1, "one at a time");
    // With one permit every grant is written at once; give the last one time to pass the tap.
    tokio::time::sleep(PERMIT_FLUSH_AFTER * 3).await;
    assert!(
        tap.permits() >= 5,
        "one permit back per request, got {}",
        tap.permits()
    );
    a.peer.shutdown().await;
    b.peer.shutdown().await;
}

/// One permit and a handler that takes no time: while a request runs the hub holds no permit for
/// the instance, so each completion returns its permit at once. Waiting for the 50 ms flush timer
/// instead would pace the instance at ~20 requests/s (100 calls in ~5 s).
#[tokio::test]
async fn a_single_permit_goes_back_at_once_so_a_burst_is_not_paced_by_the_timer() {
    require_docker!();
    let hub = hub_with(HubOptions::new()).await;
    let b = flow_peer(&hub.address, "flow-b", true, 1, no_retry()).await;
    let a = flow_peer(&hub.address, "flow-a", false, 256, no_retry()).await;

    let started = Instant::now();
    let calls: Vec<_> = (0..100)
        .map(|_| {
            let s = Arc::clone(&a.peer.sender);
            tokio::spawn(async move {
                s.commands()
                    .send(&FlowZero {}, SendOptions::default())
                    .await
            })
        })
        .collect();
    for c in calls {
        c.await.unwrap().expect("queued, then served");
    }
    let elapsed = started.elapsed();
    eprintln!("100 calls to a zero-time handler with one permit took {elapsed:?}");
    assert_eq!(b.count("flow.Zero"), 100);
    assert_eq!(b.max_in_flight.load(Ordering::SeqCst), 1, "one at a time");
    assert!(
        elapsed < Duration::from_secs(1),
        "100 calls through one permit took {elapsed:?}"
    );
    a.peer.shutdown().await;
    b.peer.shutdown().await;
}

#[tokio::test]
async fn a_full_queue_is_handler_busy_and_a_retried_command_gets_through() {
    require_docker!();
    let hub =
        hub_with(HubOptions::new().env("SNODRA_SERVER_QUEUE_CAPACITY_PER_INSTANCE", "1")).await;
    let b = flow_peer(&hub.address, "flow-b", true, 1, no_retry()).await;
    let a = flow_peer(&hub.address, "flow-a", false, 256, no_retry()).await;
    let gated = || {
        let s = Arc::clone(&a.peer.sender);
        tokio::spawn(async move {
            s.commands()
                .send(&FlowGate {}, SendOptions::default())
                .await
        })
    };
    let rec = || FlowRec {
        label: "after-busy".into(),
    };

    let first = gated(); // takes the only permit
    b.handled_at_least(1).await;
    let second = gated(); // fills the queue (capacity 1)
    await_queued(&hub, "flow-b", 1).await;

    let busy = a
        .peer
        .sender
        .commands()
        .send(
            &rec(),
            SendOptions {
                retry: Some(RetryPolicy::NONE),
                ..Default::default()
            },
        )
        .await;
    assert!(
        matches!(busy, Err(MessagingError::HandlerBusy { ref type_name, .. }) if type_name == "flow.Rec"),
        "{busy:?}"
    );

    let retried = {
        let s = Arc::clone(&a.peer.sender);
        let command = rec();
        tokio::spawn(async move {
            s.commands()
                .send(
                    &command,
                    SendOptions {
                        timeout: Some(Duration::from_secs(10)),
                        retry: Some(RetryPolicy {
                            max_attempts: 10,
                            initial_backoff: Duration::from_millis(200),
                            ..RetryPolicy::default()
                        }),
                        ..Default::default()
                    },
                )
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(300)).await;
    b.gate.add_permits(2); // the queue drains; a later attempt finds room
    tokio::time::timeout(Duration::from_secs(15), retried)
        .await
        .expect("retried command still pending")
        .unwrap()
        .expect("retried past the full queue");
    first.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(
        b.count("flow.Rec"),
        1,
        "rejected attempts never reached the handler"
    );
    a.peer.shutdown().await;
    b.peer.shutdown().await;
}

#[tokio::test]
async fn retry_never_repeats_a_handler_error_or_a_timed_out_command() {
    require_docker!();
    // The hub ends both hang types after 300 ms, well inside the 3 s budget the caller chooses, so
    // only the classification can stop a retry (a query is retried, a command is not).
    let hub = hub_with(HubOptions::new().env(
        "SNODRA_SERVER_TIMEOUT_OVERRIDES",
        "flow.Hang=300,flow.HangQuery=300",
    ))
    .await;
    let b = flow_peer(&hub.address, "flow-b", true, 8, no_retry()).await;
    let retry = RetryPolicy {
        max_attempts: 3,
        initial_backoff: Duration::from_millis(50),
        ..RetryPolicy::default()
    };
    let a = flow_peer(&hub.address, "flow-a", false, 256, Some(retry)).await;
    let budget = || SendOptions {
        timeout: Some(Duration::from_secs(3)),
        ..Default::default()
    };

    let failed = a.peer.sender.commands().send(&FlowFail {}, budget()).await;
    assert!(
        matches!(failed, Err(MessagingError::RemoteHandler { ref message, .. }) if message == "handler failed"),
        "{failed:?}"
    );

    let started = Instant::now();
    let timed_out = a.peer.sender.commands().send(&FlowHang {}, budget()).await;
    assert!(
        matches!(timed_out, Err(MessagingError::Timeout(ref t)) if t == "flow.Hang"),
        "{timed_out:?}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );

    let query = a
        .peer
        .sender
        .queries()
        .send(&FlowHangQuery {}, budget())
        .await;
    assert!(
        matches!(query, Err(MessagingError::Timeout(_))),
        "{query:?}"
    );

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(b.count("flow.Fail"), 1, "a handler error is not retried");
    assert_eq!(
        b.count("flow.Hang"),
        1,
        "a timed-out command is not retried"
    );
    assert_eq!(b.count("flow.HangQuery"), 3, "a timed-out query is retried");
    a.peer.shutdown().await;
    b.peer.shutdown().await;
}

#[tokio::test]
async fn queued_requests_are_served_by_priority() {
    require_docker!();
    let hub = hub_with(HubOptions::new()).await;
    let b = flow_peer(&hub.address, "flow-b", true, 1, no_retry()).await;
    let a = flow_peer(&hub.address, "flow-a", false, 256, no_retry()).await;

    // B's only permit is taken by a request that waits for the gate.
    let blocker = {
        let s = Arc::clone(&a.peer.sender);
        tokio::spawn(async move {
            s.commands()
                .send(&FlowGate {}, SendOptions::default())
                .await
        })
    };
    b.handled_at_least(1).await;
    // Three more queue at the hub, in this arrival order: low, low, high.
    let mut queued = Vec::new();
    for (n, (label, priority)) in [("low-1", 0), ("low-2", 0), ("high", 10)]
        .into_iter()
        .enumerate()
    {
        let s = Arc::clone(&a.peer.sender);
        queued.push(tokio::spawn(async move {
            let command = FlowRec {
                label: label.into(),
            };
            let opts = SendOptions {
                priority: Some(priority),
                ..Default::default()
            };
            s.commands().send(&command, opts).await
        }));
        await_queued(&hub, "flow-b", n as u64 + 1).await;
    }
    b.gate.add_permits(1);
    blocker.await.unwrap().unwrap();
    for q in queued {
        q.await.unwrap().unwrap();
    }
    let order: Vec<(String, i32)> = b
        .handled
        .lock()
        .unwrap()
        .iter()
        .skip(1)
        .map(|(_, payload, priority)| {
            let body: serde_json::Value = serde_json::from_str(payload).unwrap();
            (body["label"].as_str().unwrap().to_string(), *priority)
        })
        .collect();
    assert_eq!(
        order,
        [
            ("high".to_string(), 10),
            ("low-1".to_string(), 0),
            ("low-2".to_string(), 0)
        ],
        "higher priority first, then arrival"
    );
    a.peer.shutdown().await;
    b.peer.shutdown().await;
}

// ---- Status reports ----

/// One target through a `HubPool` (what `SnodraMessaging` uses) behaves as the single-hub client:
/// round trips work, the hub is known by its id, and `InstanceStatus` reports reach the hub, which
/// shows them in its topology.
#[tokio::test]
async fn a_single_target_pool_reports_its_status_to_the_hub() {
    require_docker!();
    let hub = hub_with(HubOptions::new().env("SNODRA_SERVER_ID", "status-hub")).await;
    let tap = PermitTap::start(&hub.address).await;
    let b = peer(&hub.address, "proto-b", &["proto.Fast"]).await;
    let (tx, mut rx) = mpsc::channel::<Inbound>(64);
    let pool = HubPool::new(
        HubSettings {
            address: tap.address.clone(),
            status_interval: Duration::from_millis(100),
            ..HubSettings::default()
        },
        "proto-pool".into(),
        uuid::Uuid::new_v4().to_string(),
        tx,
    )
    .unwrap();
    let sender = Sender::with_pool(Arc::clone(&pool), SenderSettings::default());
    let forward = Arc::clone(&sender);
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            forward.on_inbound(msg);
        }
    });
    pool.start();
    assert!(pool.await_registered(Duration::from_secs(15)).await);
    assert_eq!(pool.hub_ids(), ["status-hub"]);
    sender
        .commands()
        .send(&Fast {}, SendOptions::default())
        .await
        .expect("round trip through the single hub");
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(tap.statuses() >= 3, "{} reports to the hub", tap.statuses());
    let view = instance_view(&hub, "proto-pool").await;
    assert!(view["statusAgeMs"].as_i64().unwrap() >= 0, "{view}");
    assert_eq!(
        view["connectedHubIds"],
        serde_json::json!(["status-hub"]),
        "{view}"
    );
    pool.shutdown().await;
    b.shutdown().await;
}

/// The processors' status rides on `InstanceStatus`: the hub keeps and shows it.
#[tokio::test]
async fn the_hub_gets_and_shows_the_processor_status() {
    require_docker!();
    let hub = hub_with(HubOptions::new()).await;
    let tap = PermitTap::start(&hub.address).await;
    let (tx, mut rx) = mpsc::channel::<Inbound>(64);
    let pool = HubPool::new(
        HubSettings {
            address: tap.address.clone(),
            status_interval: Duration::from_millis(100),
            ..HubSettings::default()
        },
        "proto-processors".into(),
        uuid::Uuid::new_v4().to_string(),
        tx,
    )
    .unwrap();
    pool.set_processor_status(Arc::new(|| {
        vec![proto::ProcessorStatus {
            name: "orders".into(),
            subscription: "proto-processors.orders".into(),
            source: "snodra.events".into(),
            state: proto::ProcessorState::ProcessorRunning as i32,
            segments: vec![proto::SegmentStatus {
                segment: "0".into(),
                position: "10".into(),
                committed: "8".into(),
                head: "20".into(),
                lag: 12,
                replay_until: String::new(),
            }],
            event_store: "kafka".into(),
            capabilities: vec!["lag".into(), "replay".into()],
            dead_letter_mode: "collection".into(),
            ..Default::default()
        }]
    }));
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    pool.start();
    assert!(pool.await_registered(Duration::from_secs(15)).await);
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(tap.statuses() >= 3, "{} reports", tap.statuses());
    assert!(tap.with_processors() >= 3, "{}", tap.with_processors());
    let view = instance_view(&hub, "proto-processors").await;
    assert_eq!(view["processors"][0]["name"], "orders", "{view}");
    assert_eq!(view["processors"][0]["state"], "RUNNING", "{view}");
    assert_eq!(view["processors"][0]["segments"][0]["lag"], 12, "{view}");
    assert_eq!(view["processors"][0]["segments"][0]["head"], "20", "{view}");
    pool.shutdown().await;
}
