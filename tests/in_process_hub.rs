//! The in-process hub (feature `testing`): a real gRPC hub on a free loopback port routing the
//! requests of the instances of a test between them, with the schema catalogue on as a hub started
//! with it on has it (the implicit `(1, 1)` contract when it is off), and processor control
//! addressed to one instance.
#![cfg(feature = "testing")]

mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::StreamExt;
use futures::stream::BoxStream;
use serde::{Deserialize, Serialize};
use snodra_messaging::MessageSchema;
use snodra_messaging::hub::{ScatterOptions, StreamOptions, SubscriptionOptions};
use snodra_messaging::proto;
use snodra_messaging::proto::control_request::Action as ControlAction;
use snodra_messaging::testing::{InMemoryStores, InProcessHub};
use snodra_messaging::{
    Command, Config, Event, MessagingError, Query, SendOptions, SnodraMessaging, StreamingQuery,
    SubscriptionQuery, message_type,
};

const WITHIN: Duration = Duration::from_secs(15);

#[derive(Serialize, Deserialize, MessageSchema)]
struct Ping {
    text: String,
}
#[derive(Serialize, Deserialize, Debug, PartialEq, MessageSchema)]
struct Pong {
    echoed: String,
}
message_type!(Ping, "hub.Ping");
impl Command for Ping {
    type Reply = Pong;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Lookup {
    key: String,
}
#[derive(Serialize, Deserialize, Debug, PartialEq, MessageSchema)]
struct Found {
    value: String,
}
message_type!(Lookup, "hub.Lookup");
impl Query for Lookup {
    type Reply = Found;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Nobody {}
message_type!(Nobody, "hub.Nobody");
impl Command for Nobody {
    type Reply = ();
}

/// A shared query: every owner instance answers a scatter-gather.
#[derive(Serialize, Deserialize, MessageSchema)]
struct Search {
    term: String,
}
message_type!(Search, "hub.Search");
impl Query for Search {
    type Reply = Found;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Count {
    upto: u32,
}
message_type!(Count, "hub.Count");
impl StreamingQuery for Count {
    type Item = Pong;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Prices {
    symbol: String,
}
#[derive(Serialize, Deserialize, Debug, PartialEq, MessageSchema)]
struct Quote {
    symbol: String,
    price: u32,
}
#[derive(Serialize, Deserialize, Debug, PartialEq, Clone, MessageSchema)]
struct Tick {
    from: String,
    price: u32,
}
message_type!(Prices, "hub.Prices");
impl SubscriptionQuery for Prices {
    type Initial = Quote;
    type Update = Tick;
}

/// `hub.Versioned` as a handler serving version 2 declares it.
#[derive(Serialize, Deserialize, MessageSchema)]
struct VersionedV2 {
    text: String,
}
message_type!(VersionedV2, "hub.Versioned", version = 2);
impl Command for VersionedV2 {
    type Reply = ();
}

/// The same wire type at version 1, as a caller speaking the older contract declares it.
#[derive(Serialize, Deserialize, MessageSchema)]
struct VersionedV1 {
    text: String,
}
message_type!(VersionedV1, "hub.Versioned");
impl Command for VersionedV1 {
    type Reply = ();
}

/// `hub.Search` at version 2, owned by a handler a version 1 caller must never reach.
#[derive(Serialize, Deserialize, MessageSchema)]
struct SearchV2 {
    term: String,
}
message_type!(SearchV2, "hub.Search", version = 2);
impl Query for SearchV2 {
    type Reply = Found;
}

/// `hub.Count` at version 2, for the streaming mode's version filter.
#[derive(Serialize, Deserialize, MessageSchema)]
struct CountV2 {
    upto: u32,
}
message_type!(CountV2, "hub.Count", version = 2);
impl StreamingQuery for CountV2 {
    type Item = Pong;
}

/// `hub.Prices` at version 2, for the subscription mode's version filter.
#[derive(Serialize, Deserialize, MessageSchema)]
struct PricesV2 {
    symbol: String,
}
message_type!(PricesV2, "hub.Prices", version = 2);
impl SubscriptionQuery for PricesV2 {
    type Initial = Quote;
    type Update = Tick;
}

/// `hub.Ping` as a query, a streaming query and a subscription query: the same wire type a
/// command handler owns, to show the multi-part modes refuse a command type.
#[derive(Serialize, Deserialize, MessageSchema)]
struct PingQuery {
    text: String,
}
message_type!(PingQuery, "hub.Ping");
impl Query for PingQuery {
    type Reply = Pong;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct PingStream {
    text: String,
}
message_type!(PingStream, "hub.Ping");
impl StreamingQuery for PingStream {
    type Item = Pong;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct PingWatch {
    text: String,
}
message_type!(PingWatch, "hub.Ping");
impl SubscriptionQuery for PingWatch {
    type Initial = Pong;
    type Update = Tick;
}

/// `hub.Prices` as a plain query, to show registrants must agree on the subscription flag.
#[derive(Serialize, Deserialize, MessageSchema)]
struct PricesQuery {
    symbol: String,
}
message_type!(PricesQuery, "hub.Prices");
impl Query for PricesQuery {
    type Reply = Quote;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Noted {
    note: String,
}
message_type!(Noted, "hub.Noted");
impl Event for Noted {}

/// A service of the test: hub connection on, no outbox or consumer (unless asked), fast reconnects.
fn config(service: &str, hub: &str) -> Config {
    let mut c = Config::new(service, hub);
    c.outbox_enabled = false;
    c.consumer_enabled = false;
    c.reconnect_backoff_min = Duration::from_millis(50);
    c.reconnect_backoff_max = Duration::from_millis(500);
    c.hub_status_interval = Duration::from_millis(200);
    c
}

async fn app(cfg: Config) -> SnodraMessaging {
    SnodraMessaging::builder(cfg)
        .await
        .expect("a valid configuration")
        .start()
        .await
        .expect("the instance starts")
}

async fn registered(app: &SnodraMessaging) {
    assert!(
        app.await_registered(WITHIN).await.expect("a registration"),
        "{} never registered",
        app.instance_id()
    );
}

/// Polls `check` every 25 ms for at most 10 s.
async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !check().await {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// A command of one service reaches the handler of another through the hub, and so does a point
/// query; `registered()` lists both instances.
#[tokio::test]
async fn two_services_exchange_a_command_through_the_hub() {
    let hub = InProcessHub::start().expect("the hub starts");
    let b = SnodraMessaging::builder(config("hub-b", &hub.address()))
        .await
        .unwrap()
        .command_handler::<Ping, _, _>(|p, _| async move { Ok(Pong { echoed: p.text }) })
        .query_handler::<Lookup, _, _>(|q, _| async move { Ok(Found { value: q.key }) })
        .start()
        .await
        .unwrap();
    let a = app(config("hub-a", &hub.address())).await;
    registered(&b).await;
    registered(&a).await;

    let answer = a
        .commands()
        .send(&Ping { text: "hi".into() }, Default::default())
        .await
        .unwrap();
    assert_eq!(
        answer,
        Pong {
            echoed: "hi".into()
        }
    );
    let found = a
        .queries()
        .send(&Lookup { key: "k".into() }, Default::default())
        .await
        .unwrap();
    assert_eq!(found, Found { value: "k".into() });

    let mut expected = vec![a.instance_id().to_string(), b.instance_id().to_string()];
    expected.sort();
    let mut listed = hub.registered();
    listed.sort();
    assert_eq!(listed, expected);

    a.shutdown().await;
    b.shutdown().await;
    hub.shutdown();
}

/// A type no instance serves is `NO_HANDLER`, naming the type.
#[tokio::test]
async fn a_type_nobody_serves_is_no_handler() {
    let hub = InProcessHub::start().expect("the hub starts");
    let a = app(config("hub-a", &hub.address())).await;
    registered(&a).await;

    let err = a
        .commands()
        .send(&Nobody {}, Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&err, MessagingError::NoHandler { type_name, detail: None } if type_name == "hub.Nobody"),
        "{err:?}"
    );

    a.shutdown().await;
    hub.shutdown();
}

/// A scatter-gather reaches every instance serving the shared query, and collects each answer.
#[tokio::test]
async fn a_scatter_gather_collects_every_instance() {
    let hub = InProcessHub::start().expect("the hub starts");
    let mut owners = vec![];
    for (service, value) in [("hub-a", "a"), ("hub-b", "b")] {
        let builder = SnodraMessaging::builder(config(service, &hub.address()))
            .await
            .unwrap()
            .shared_query_handler::<Search, _, _>(move |s, _| {
                let value = value.to_string();
                async move {
                    Ok(Found {
                        value: format!("{value}:{}", s.term),
                    })
                }
            });
        owners.push(
            builder
                .start()
                .await
                .unwrap_or_else(|e| panic!("{service} starts: {e}")),
        );
    }
    let caller = app(config("hub-caller", &hub.address())).await;
    for owner in &owners {
        registered(owner).await;
    }
    registered(&caller).await;

    let gather = caller
        .queries()
        .scatter_gather(&Search { term: "x".into() }, ScatterOptions::default())
        .await
        .unwrap();
    let mut values: Vec<String> = gather
        .parts
        .iter()
        .map(|p| match &p.outcome {
            Ok(found) => found.value.clone(),
            Err(e) => panic!("a target failed: {e}"),
        })
        .collect();
    values.sort();
    assert_eq!(values, vec!["a:x".to_string(), "b:x".to_string()]);
    assert_eq!((gather.failed, gather.timed_out), (0, 0));

    caller.shutdown().await;
    for owner in owners {
        owner.shutdown().await;
    }
    hub.shutdown();
}

/// A streaming query's items arrive under the caller's credits (2 here, so the client refills).
#[tokio::test]
async fn a_streaming_query_yields_every_item() {
    let hub = InProcessHub::start().expect("the hub starts");
    let owner = SnodraMessaging::builder(config("hub-owner", &hub.address()))
        .await
        .unwrap()
        .streaming_query_handler::<Count, _, _, _>(|c, _| async move {
            Ok(futures::stream::iter((1..=c.upto).map(|n| {
                Ok(Pong {
                    echoed: n.to_string(),
                })
            })))
        })
        .start()
        .await
        .unwrap();
    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&owner).await;
    registered(&caller).await;

    let sender = caller.sender();
    let items: BoxStream<'_, Result<Pong, MessagingError>> = sender
        .queries()
        .stream(
            &Count { upto: 5 },
            StreamOptions {
                initial_credit: 2,
                ..StreamOptions::default()
            },
        )
        .await
        .unwrap();
    let got: Vec<String> = items.map(|item| item.unwrap().echoed).collect().await;
    assert_eq!(got, ["1", "2", "3", "4", "5"]);

    caller.shutdown().await;
    owner.shutdown().await;
    hub.shutdown();
}

/// A subscription gets its initial result from the owner instance and then its updates, under the
/// caller's credits, until the owner completes it.
#[tokio::test]
async fn a_subscription_receives_its_updates() {
    let hub = InProcessHub::start().expect("the hub starts");
    let owner = SnodraMessaging::builder(config("hub-prices", &hub.address()))
        .await
        .unwrap()
        .subscription_query_handler::<Prices, _, _>(|p, _| async move {
            Ok(Quote {
                symbol: p.symbol,
                price: 100,
            })
        })
        .start()
        .await
        .unwrap();
    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&owner).await;
    registered(&caller).await;

    let sub = caller
        .queries()
        .subscribe(
            &Prices {
                symbol: "acme".into(),
            },
            SubscriptionOptions {
                initial_credit: 2,
                ..SubscriptionOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        sub.initial,
        Quote {
            symbol: "acme".into(),
            price: 100
        }
    );
    eventually("the owner subscribed", async || {
        owner.emitter().open_subscriptions() == 1
    })
    .await;
    for price in 1..=3 {
        owner.emitter().emit::<Prices>(
            |p| p.symbol == "acme",
            &Tick {
                from: "owner".into(),
                price,
            },
        );
    }
    let mut updates = sub.updates;
    let mut got = vec![];
    for _ in 0..3 {
        let tick = tokio::time::timeout(WITHIN, updates.next())
            .await
            .expect("an update within the wait")
            .expect("the subscription is open")
            .unwrap();
        got.push(tick.price);
    }
    assert_eq!(got, [1, 2, 3]);
    owner.emitter().complete::<Prices>(|_| true);
    let end = tokio::time::timeout(WITHIN, updates.next())
        .await
        .expect("the end within the wait");
    assert!(end.is_none(), "a clean end, no error: {end:?}");

    caller.shutdown().await;
    owner.shutdown().await;
    hub.shutdown();
}

/// A processor control reaches the instance it names, and only that instance: paused, resumed, a
/// processor it does not run refused `UNKNOWN_PROCESSOR`.
#[tokio::test]
async fn a_processor_control_reaches_its_instance() {
    let hub = InProcessHub::start().expect("the hub starts");
    let stores = InMemoryStores::new();
    let mut cfg = stores.config("hub-processor");
    cfg.hub_enabled = true;
    cfg.hub_address = hub.address();
    cfg.reconnect_backoff_min = Duration::from_millis(50);
    cfg.reconnect_backoff_max = Duration::from_millis(500);
    let app = stores
        .install(SnodraMessaging::builder(cfg).await.unwrap())
        .event_handler::<Noted, _, _>(|_, _| async { Ok(()) })
        .start()
        .await
        .unwrap();
    registered(&app).await;

    let action = |action| proto::ControlRequest {
        control_id: String::new(),
        processor: "default".into(),
        action: Some(action),
    };
    let paused = hub
        .control(
            app.instance_id(),
            action(ControlAction::Pause(proto::ProcessorPause {})),
        )
        .await
        .unwrap();
    assert!(
        matches!(paused.result, Some(proto::control_reply::Result::Ok(_))),
        "{paused:?}"
    );
    assert_eq!(
        app.processors()[0].state,
        proto::ProcessorState::ProcessorPaused as i32
    );
    let resumed = hub
        .control(
            app.instance_id(),
            action(ControlAction::Resume(proto::ProcessorResume {})),
        )
        .await
        .unwrap();
    assert!(
        matches!(resumed.result, Some(proto::control_reply::Result::Ok(_))),
        "{resumed:?}"
    );

    let mut unknown = action(ControlAction::Pause(proto::ProcessorPause {}));
    unknown.processor = "nope".into();
    let refused = hub.control(app.instance_id(), unknown).await.unwrap();
    assert!(
        matches!(
            refused.result,
            Some(proto::control_reply::Result::Refused(ref r))
                if r.code == proto::ControlRefusal::UnknownProcessor as i32
        ),
        "{refused:?}"
    );

    let err = hub
        .control(
            "no-such-instance",
            action(ControlAction::Pause(proto::ProcessorPause {})),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, MessagingError::HubUnavailable(_)), "{err:?}");

    app.shutdown().await;
    hub.shutdown();
}

/// A notice the hub sends to one instance reaches that instance's `on_notice` callback.
#[tokio::test]
async fn a_notice_reaches_its_instance() {
    let hub = InProcessHub::start().expect("the hub starts");
    let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
    let keep = Arc::clone(&heard);
    let app = SnodraMessaging::builder(config("hub-notice", &hub.address()))
        .await
        .unwrap()
        .command_handler::<Ping, _, _>(|ping, _| async move { Ok(Pong { echoed: ping.text }) })
        .on_notice(move |n: &snodra_messaging::Notice| keep.lock().unwrap().push(n.clone()))
        .start()
        .await
        .unwrap();
    registered(&app).await;
    hub.notify(
        app.instance_id(),
        proto::Notice {
            kind: proto::NoticeKind::Deprecated as i32,
            r#type: "hub.Ping".into(),
            payload_version: 1,
            response_version: 1,
            message: "use hub.Ping v2".into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    eventually("the notice is heard", async || {
        heard.lock().unwrap().len() == 1
    })
    .await;
    let n = heard.lock().unwrap()[0].clone();
    assert_eq!(
        (n.kind, n.type_name.as_str(), n.message.as_str()),
        (
            snodra_messaging::NoticeKind::Deprecated,
            "hub.Ping",
            "use hub.Ping v2"
        )
    );
    let err = hub
        .notify("no-such-instance", proto::Notice::default())
        .await
        .unwrap_err();
    assert!(matches!(err, MessagingError::HubUnavailable(_)), "{err:?}");
    app.shutdown().await;
    hub.shutdown();
}

/// With the catalogue on, a request addresses the exact `(type, payload version, response
/// version)` contract: a handler serving version 2 never receives a version 1 command, and the
/// caller is `NO_HANDLER` naming the live contract.
#[tokio::test]
async fn a_wrong_version_handler_never_receives_the_command() {
    let hub = InProcessHub::start().expect("the hub starts");
    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = Arc::clone(&calls);
    let handler = SnodraMessaging::builder(config("hub-versioned", &hub.address()))
        .await
        .unwrap()
        .command_handler::<VersionedV2, _, _>(move |_, _| {
            handler_calls.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
        .start()
        .await
        .unwrap();
    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&handler).await;
    registered(&caller).await;

    let err = caller
        .commands()
        .send(&VersionedV1 { text: "hi".into() }, Default::default())
        .await
        .unwrap_err();
    match &err {
        MessagingError::NoHandler {
            type_name,
            detail: Some(detail),
        } => {
            assert_eq!(type_name, "hub.Versioned");
            assert_eq!(
                detail,
                "no handler for hub.Versioned (payload 1, response 1); \
                 live: (payload 2, response 1)",
                "{err:?}"
            );
        }
        other => panic!("expected NO_HANDLER naming the live version, got {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the handler never ran");

    caller.shutdown().await;
    handler.shutdown().await;
    hub.shutdown();
}

/// A malformed version header is refused `INVALID_REQUEST` before any instance sees the request.
#[tokio::test]
async fn a_malformed_version_header_is_refused() {
    let hub = InProcessHub::start().expect("the hub starts");
    let channel =
        tonic::transport::Endpoint::from_shared(hub.address().replace("static://", "http://"))
            .unwrap()
            .connect()
            .await
            .unwrap();
    let mut client = proto::hub_client::HubClient::new(channel);
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Register(proto::Register {
            service_name: "raw".into(),
            instance_id: "raw-1".into(),
            command_types: vec!["hub.Raw".into()],
            initial_permits: 1,
            contracts: vec![proto::MessageContract {
                r#type: "hub.Raw".into(),
                kind: proto::ContractKind::Command as i32,
                payload_version: 1,
                response_version: 1,
                payload_schema: br#"{"type":"object"}"#.to_vec(),
                response_schema: br#"{"type":"object"}"#.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let mut stream = client
        .connect(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    let ack = stream.message().await.unwrap().expect("the ack");
    assert!(matches!(
        ack.message,
        Some(proto::server_message::Message::RegisterAck(_))
    ));

    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Request(proto::Request {
            id: "r-1".into(),
            kind: proto::RequestKind::Command as i32,
            r#type: "hub.Raw".into(),
            payload: b"{}".to_vec(),
            headers: HashMap::from([("snodra-schema-version".to_string(), "01".to_string())]),
            timeout_ms: 1_000,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let answer = stream.message().await.unwrap().expect("an answer");
    match answer.message {
        Some(proto::server_message::Message::Error(e)) => {
            assert_eq!(e.request_id, "r-1");
            assert_eq!(e.code, proto::ErrorCode::InvalidRequest as i32);
            assert_eq!(
                e.message,
                "invalid request: snodra-schema-version must be a positive integer"
            );
        }
        other => panic!("expected INVALID_REQUEST, got {other:?}"),
    }
    // The response header has its own message.
    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Request(proto::Request {
            id: "r-2".into(),
            kind: proto::RequestKind::Command as i32,
            r#type: "hub.Raw".into(),
            payload: b"{}".to_vec(),
            headers: HashMap::from([(
                "snodra-response-schema-version".to_string(),
                "0".to_string(),
            )]),
            timeout_ms: 1_000,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let answer = stream.message().await.unwrap().expect("an answer");
    match answer.message {
        Some(proto::server_message::Message::Error(e)) => {
            assert_eq!(e.request_id, "r-2");
            assert_eq!(e.code, proto::ErrorCode::InvalidRequest as i32);
            assert_eq!(
                e.message,
                "invalid request: snodra-response-schema-version must be a positive integer"
            );
        }
        other => panic!("expected INVALID_REQUEST, got {other:?}"),
    }
    // Nothing was forwarded to the registered instance (the same stream).
    assert!(
        tokio::time::timeout(Duration::from_millis(300), stream.message())
            .await
            .is_err(),
        "the hub forwarded a refused request"
    );

    hub.shutdown();
}

/// With the catalogue off the hub routes by type name and serves the implicit version 1/1: the
/// version-1 caller reaches the version-2 handler.
#[tokio::test]
async fn without_the_catalogue_a_request_is_routed_by_type_name() {
    let hub = InProcessHub::start()
        .expect("the hub starts")
        .without_catalogue();
    let calls = Arc::new(AtomicUsize::new(0));
    let handler_calls = Arc::clone(&calls);
    let handler = SnodraMessaging::builder(config("hub-versioned", &hub.address()))
        .await
        .unwrap()
        .command_handler::<VersionedV2, _, _>(move |_, _| {
            handler_calls.fetch_add(1, Ordering::SeqCst);
            async { Ok(()) }
        })
        .start()
        .await
        .unwrap();
    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&handler).await;
    registered(&caller).await;

    caller
        .commands()
        .send(&VersionedV1 { text: "hi".into() }, Default::default())
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    caller.shutdown().await;
    handler.shutdown().await;
    hub.shutdown();
}

/// The multi-part modes route by the exact contract too: a scatter-gather, a streaming query and
/// a subscription for version 1 are `NO_HANDLER` when only a version-2 handler is live, and none
/// of its handlers runs.
#[tokio::test]
async fn every_multi_part_mode_routes_by_the_exact_contract() {
    let hub = InProcessHub::start().expect("the hub starts");
    let calls = Arc::new(AtomicUsize::new(0));
    let (gathered, streamed, subscribed) =
        (Arc::clone(&calls), Arc::clone(&calls), Arc::clone(&calls));
    let owner = SnodraMessaging::builder(config("hub-v2", &hub.address()))
        .await
        .unwrap()
        .shared_query_handler::<SearchV2, _, _>(move |_, _| {
            gathered.fetch_add(1, Ordering::SeqCst);
            async { Ok(Found { value: "v2".into() }) }
        })
        .streaming_query_handler::<CountV2, _, _, _>(move |_, _| {
            streamed.fetch_add(1, Ordering::SeqCst);
            async {
                Ok(futures::stream::iter(vec![Ok(Pong {
                    echoed: "v2".into(),
                })]))
            }
        })
        .subscription_query_handler::<PricesV2, _, _>(move |_, _| {
            subscribed.fetch_add(1, Ordering::SeqCst);
            async {
                Ok(Quote {
                    symbol: "v2".into(),
                    price: 2,
                })
            }
        })
        .start()
        .await
        .unwrap();
    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&owner).await;
    registered(&caller).await;
    let sender = caller.sender();

    let err = sender
        .queries()
        .scatter_gather(&Search { term: "x".into() }, ScatterOptions::default())
        .await
        .expect_err("a version-1 gather has no handler");
    assert!(
        matches!(&err, MessagingError::NoHandler { type_name, detail: Some(detail) }
            if type_name == "hub.Search" && detail.contains("live: (payload 2, response 1)")),
        "{err:?}"
    );
    let Err(err) = sender
        .queries()
        .stream(&Count { upto: 1 }, StreamOptions::default())
        .await
    else {
        panic!("a version-1 stream has no handler");
    };
    assert!(
        matches!(&err, MessagingError::NoHandler { type_name, detail: Some(_) } if type_name == "hub.Count"),
        "{err:?}"
    );
    let Err(err) = sender
        .queries()
        .subscribe(
            &Prices {
                symbol: "acme".into(),
            },
            SubscriptionOptions::default(),
        )
        .await
    else {
        panic!("a version-1 subscription has no handler");
    };
    assert!(
        matches!(&err, MessagingError::NoHandler { type_name, detail: Some(_) } if type_name == "hub.Prices"),
        "{err:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "a version-2 handler of any mode ran"
    );

    caller.shutdown().await;
    owner.shutdown().await;
    hub.shutdown();
}

/// A raw client, its write end and its open stream. The client is kept alive with them: dropping
/// it closes the connection.
type Raw = (
    proto::hub_client::HubClient<tonic::transport::Channel>,
    tokio::sync::mpsc::Sender<proto::ClientMessage>,
    tonic::Streaming<proto::ServerMessage>,
);

/// Opens a raw stream on `hub` with nothing sent yet.
async fn raw_open(hub: &InProcessHub) -> Raw {
    let channel =
        tonic::transport::Endpoint::from_shared(hub.address().replace("static://", "http://"))
            .unwrap()
            .connect()
            .await
            .unwrap();
    let mut client = proto::hub_client::HubClient::new(channel);
    let (tx, rx) = tokio::sync::mpsc::channel(8);
    let stream = client
        .connect(tokio_stream::wrappers::ReceiverStream::new(rx))
        .await
        .unwrap()
        .into_inner();
    (client, tx, stream)
}

/// Opens a raw stream on `hub` and sends `register` as its first message.
async fn raw_connect(hub: &InProcessHub, register: proto::Register) -> Raw {
    let (client, tx, stream) = raw_open(hub).await;
    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Register(register)),
    })
    .await
    .unwrap();
    (client, tx, stream)
}

/// A raw stream whose registration the hub accepted; the `RegisterAck` is read.
async fn raw_registered(hub: &InProcessHub, register: proto::Register) -> Raw {
    let (client, tx, mut stream) = raw_connect(hub, register).await;
    let ack = stream.message().await.unwrap().expect("the ack");
    assert!(
        matches!(
            ack.message,
            Some(proto::server_message::Message::RegisterAck(_))
        ),
        "{ack:?}"
    );
    (client, tx, stream)
}

/// A registration the hub refused: its status.
async fn raw_refused(hub: &InProcessHub, register: proto::Register) -> tonic::Status {
    let (_client, _tx, mut stream) = raw_connect(hub, register).await;
    stream
        .message()
        .await
        .expect_err("the hub refuses the registration")
}

/// A minimal contract for a raw registration.
fn contract(
    type_name: &str,
    kind: proto::ContractKind,
    shared: bool,
    subscription: bool,
) -> proto::MessageContract {
    proto::MessageContract {
        r#type: type_name.into(),
        kind: kind as i32,
        shared,
        subscription,
        payload_version: 1,
        response_version: 1,
        payload_schema: br#"{"type":"object"}"#.to_vec(),
        response_schema: br#"{"type":"object"}"#.to_vec(),
        ..Default::default()
    }
}

/// A raw `Register` with no types, for a sender.
fn register(service: &str, instance: &str) -> proto::Register {
    proto::Register {
        service_name: service.into(),
        instance_id: instance.into(),
        initial_permits: 1,
        ..Default::default()
    }
}

/// A multi-part mode of a type registered as a command is `INVALID_REQUEST`, never forwarded:
/// scatter-gather, streaming and subscription alike.
#[tokio::test]
async fn a_multi_part_mode_refuses_a_command_type() {
    let hub = InProcessHub::start().expect("the hub starts");
    let calls = Arc::new(AtomicUsize::new(0));
    let pings = Arc::clone(&calls);
    let owner = SnodraMessaging::builder(config("hub-owner", &hub.address()))
        .await
        .unwrap()
        .command_handler::<Ping, _, _>(move |p, _| {
            pings.fetch_add(1, Ordering::SeqCst);
            async move { Ok(Pong { echoed: p.text }) }
        })
        .start()
        .await
        .unwrap();
    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&owner).await;
    registered(&caller).await;
    let sender = caller.sender();

    let err = sender
        .queries()
        .scatter_gather(&PingQuery { text: "x".into() }, ScatterOptions::default())
        .await
        .expect_err("a command type is not gathered");
    assert!(
        matches!(&err, MessagingError::InvalidMessage(m)
            if m == "invalid request: hub.Ping is a command; scatter_gather is for queries"),
        "{err:?}"
    );
    let Err(err) = sender
        .queries()
        .stream(&PingStream { text: "x".into() }, StreamOptions::default())
        .await
    else {
        panic!("a command type is not streamed");
    };
    assert!(
        matches!(&err, MessagingError::InvalidMessage(m)
            if m == "invalid request: hub.Ping is a command; streaming is for queries"),
        "{err:?}"
    );
    let Err(err) = sender
        .queries()
        .subscribe(
            &PingWatch { text: "x".into() },
            SubscriptionOptions::default(),
        )
        .await
    else {
        panic!("a command type is not subscribed");
    };
    assert!(
        matches!(&err, MessagingError::InvalidMessage(m)
            if m == "invalid request: hub.Ping is a command; subscription is for queries"),
        "{err:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the command handler of the type ran"
    );

    caller.shutdown().await;
    owner.shutdown().await;
    hub.shutdown();
}

/// The other direction: a command request of a type registered as a query is `INVALID_REQUEST`
/// in a multi-part mode (the request kind gate), while a unary one is forwarded like the hub
/// forwards it and the query handler answers `NO_HANDLER` for the kind it does not serve.
#[tokio::test]
async fn a_command_of_a_query_type_refuses_a_multi_part_mode_and_is_no_handler_unary() {
    let hub = InProcessHub::start().expect("the hub starts");
    let calls = Arc::new(AtomicUsize::new(0));
    let searches = Arc::clone(&calls);
    let owner = SnodraMessaging::builder(config("hub-owner", &hub.address()))
        .await
        .unwrap()
        .shared_query_handler::<Search, _, _>(move |s, _| {
            searches.fetch_add(1, Ordering::SeqCst);
            async move { Ok(Found { value: s.term }) }
        })
        .start()
        .await
        .unwrap();
    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&owner).await;
    registered(&caller).await;

    #[derive(Serialize, Deserialize, MessageSchema)]
    struct WrongCommand {
        term: String,
    }
    message_type!(WrongCommand, "hub.Search");
    impl Command for WrongCommand {
        type Reply = Found;
    }
    let error = caller
        .commands()
        .send(&WrongCommand { term: "x".into() }, Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, MessagingError::NoHandler { type_name, .. } if type_name == "hub.Search"),
        "{error:?}"
    );
    let (_client, tx, mut stream) = raw_registered(&hub, register("raw-caller", "raw-1")).await;
    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Request(proto::Request {
            id: "c-1".into(),
            kind: proto::RequestKind::Command as i32,
            r#type: "hub.Search".into(),
            payload: br#"{"term":"x"}"#.to_vec(),
            timeout_ms: 1_000,
            mode: proto::RequestMode::ScatterGather as i32,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let answer = stream.message().await.unwrap().expect("an answer");
    match answer.message {
        Some(proto::server_message::Message::Error(e)) => {
            assert_eq!(e.request_id, "c-1");
            assert_eq!(e.code, proto::ErrorCode::InvalidRequest as i32);
            assert_eq!(
                e.message,
                "invalid request: hub.Search is a command; scatter_gather is for queries"
            );
        }
        other => panic!("expected INVALID_REQUEST, got {other:?}"),
    }
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the query handler ran");

    caller.shutdown().await;
    owner.shutdown().await;
    hub.shutdown();
}

/// Two services registering one exclusive command type: the second registration is refused
/// `ALREADY_EXISTS`, so the command has one owner instead of a round-robin between them.
#[tokio::test]
async fn two_services_cannot_own_one_command_type() {
    let hub = InProcessHub::start().expect("the hub starts");
    let owner_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&owner_calls);
    let owner = SnodraMessaging::builder(config("hub-owner", &hub.address()))
        .await
        .unwrap()
        .command_handler::<Ping, _, _>(move |p, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(Pong { echoed: p.text }) }
        })
        .start()
        .await
        .unwrap();
    registered(&owner).await;

    let second_calls = Arc::new(AtomicUsize::new(0));
    let calls = Arc::clone(&second_calls);
    let second = SnodraMessaging::builder(config("hub-second", &hub.address()))
        .await
        .unwrap()
        .command_handler::<Ping, _, _>(move |p, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            async move { Ok(Pong { echoed: p.text }) }
        })
        .start()
        .await
        .unwrap();
    let err = second
        .await_registered(WITHIN)
        .await
        .expect_err("a second owner of a command type is refused");
    match &err {
        MessagingError::HubRegistrationRejected(message) => {
            assert!(
                message.contains("type hub.Ping is owned by service hub-owner"),
                "{message}"
            );
        }
        other => panic!("expected HubRegistrationRejected, got {other:?}"),
    }

    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&caller).await;
    let answer = caller
        .commands()
        .send(&Ping { text: "hi".into() }, Default::default())
        .await
        .unwrap();
    assert_eq!(answer.echoed, "hi");
    assert_eq!(owner_calls.load(Ordering::SeqCst), 1);
    assert_eq!(second_calls.load(Ordering::SeqCst), 0);

    caller.shutdown().await;
    second.shutdown().await;
    owner.shutdown().await;
    hub.shutdown();
}

/// Registrants must agree on exclusive or shared: a shared query type refuses an exclusive
/// registrant of another service.
#[tokio::test]
async fn a_shared_and_an_exclusive_registrant_disagree() {
    let hub = InProcessHub::start().expect("the hub starts");
    let owner = SnodraMessaging::builder(config("hub-owner", &hub.address()))
        .await
        .unwrap()
        .shared_query_handler::<Search, _, _>(|s, _| async move { Ok(Found { value: s.term }) })
        .start()
        .await
        .unwrap();
    registered(&owner).await;
    let exclusive = SnodraMessaging::builder(config("hub-second", &hub.address()))
        .await
        .unwrap()
        .query_handler::<Search, _, _>(|s, _| async move { Ok(Found { value: s.term }) })
        .start()
        .await
        .unwrap();
    let err = exclusive
        .await_registered(WITHIN)
        .await
        .expect_err("an exclusive registrant of a shared type is refused");
    match &err {
        MessagingError::HubRegistrationRejected(message) => assert!(
            message.contains(
                "type hub.Search is registered as a shared query type by service hub-owner"
            ),
            "{message}"
        ),
        other => panic!("expected HubRegistrationRejected, got {other:?}"),
    }

    exclusive.shutdown().await;
    owner.shutdown().await;
    hub.shutdown();
}

/// Registrants must agree on the subscription flag too, also for a shared query type.
#[tokio::test]
async fn a_subscription_and_a_plain_query_registrant_disagree() {
    let hub = InProcessHub::start().expect("the hub starts");
    let owner = SnodraMessaging::builder(config("hub-owner", &hub.address()))
        .await
        .unwrap()
        .shared_subscription_query_handler::<Prices, _, _>(|p, _| async move {
            Ok(Quote {
                symbol: p.symbol,
                price: 1,
            })
        })
        .start()
        .await
        .unwrap();
    registered(&owner).await;
    let plain = SnodraMessaging::builder(config("hub-second", &hub.address()))
        .await
        .unwrap()
        .shared_query_handler::<PricesQuery, _, _>(|p, _| async move {
            Ok(Quote {
                symbol: p.symbol,
                price: 1,
            })
        })
        .start()
        .await
        .unwrap();
    let err = plain
        .await_registered(WITHIN)
        .await
        .expect_err("a plain query registrant of a subscription type is refused");
    match &err {
        MessagingError::HubRegistrationRejected(message) => assert!(
            message.contains(
                "type hub.Prices is registered by service hub-owner as a subscription type"
            ),
            "{message}"
        ),
        other => panic!("expected HubRegistrationRejected, got {other:?}"),
    }

    plain.shutdown().await;
    owner.shutdown().await;
    hub.shutdown();
}

/// A subscription type that is not one of the Register's query types is `INVALID_ARGUMENT`.
#[tokio::test]
async fn a_subscription_type_must_be_a_query_type() {
    let hub = InProcessHub::start().expect("the hub starts");
    let mut registration = register("raw", "raw-1");
    registration.subscription_query_types = vec!["hub.Raw".into()];
    registration.contracts = vec![contract("hub.Raw", proto::ContractKind::Query, false, true)];
    let status = raw_refused(&hub, registration).await;
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "type hub.Raw listed as a subscription type but not as a query type"
    );
    hub.shutdown();
}

/// `initial_permits == 0` is refused whatever the catalogue.
#[tokio::test]
async fn initial_permits_zero_is_refused_without_the_catalogue() {
    let hub = InProcessHub::start()
        .expect("the hub starts")
        .without_catalogue();
    let mut registration = register("raw", "raw-1");
    registration.initial_permits = 0;
    let status = raw_refused(&hub, registration).await;
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "Register.initial_permits must be at least 1"
    );
    hub.shutdown();
}

/// Two hubs in one test are two hubs: each names itself in its ack, so the library keeps both
/// streams instead of parking the second as a duplicate of the first.
#[tokio::test]
async fn two_hubs_in_one_test_are_two_hubs() {
    let hub_a = InProcessHub::start().expect("the first hub starts");
    let hub_b = InProcessHub::start().expect("the second hub starts");
    let both = format!("{},{}", hub_a.address(), hub_b.address());
    let owner = SnodraMessaging::builder(config("hub-owner", &both))
        .await
        .unwrap()
        .command_handler::<Ping, _, _>(|p, _| async move { Ok(Pong { echoed: p.text }) })
        .start()
        .await
        .unwrap();
    registered(&owner).await;
    eventually("both hubs are live and used", async || {
        owner.hub_ids().len() == 2
    })
    .await;
    for hub in [&hub_a, &hub_b] {
        assert!(
            hub.registered().contains(&owner.instance_id().to_string()),
            "{} lists {:?}, not {}",
            hub.address(),
            hub.registered(),
            owner.instance_id()
        );
    }

    let caller = app(config("hub-caller", &hub_a.address())).await;
    registered(&caller).await;
    let answer = caller
        .commands()
        .send(&Ping { text: "hi".into() }, Default::default())
        .await
        .unwrap();
    assert_eq!(answer.echoed, "hi");

    caller.shutdown().await;
    owner.shutdown().await;
    hub_a.shutdown();
    hub_b.shutdown();
}

/// `hub.RawStream`, a streaming query a raw handler serves with a single unary `Reply`.
#[derive(Serialize, Deserialize, MessageSchema)]
struct RawStream {
    text: String,
}
message_type!(RawStream, "hub.RawStream");
impl StreamingQuery for RawStream {
    type Item = Pong;
}

/// The two reserved version headers stay in the request the handler receives, and no header is
/// added to the forwarded frame.
#[tokio::test]
async fn forwarded_headers_reach_the_handler_unchanged() {
    let hub = InProcessHub::start().expect("the hub starts");
    let mut handler = register("raw-handler", "raw-h");
    handler.command_types = vec!["hub.Raw".into()];
    handler.contracts = vec![contract(
        "hub.Raw",
        proto::ContractKind::Command,
        false,
        false,
    )];
    let (_handler_client, handler_tx, mut handler_stream) = raw_registered(&hub, handler).await;
    let (_sender_client, tx, mut sender_stream) =
        raw_registered(&hub, register("raw-sender", "raw-s")).await;

    let headers = HashMap::from([
        ("snodra-schema-version".to_string(), "1".to_string()),
        ("x-test".to_string(), "one".to_string()),
    ]);
    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Request(proto::Request {
            id: "h-1".into(),
            kind: proto::RequestKind::Command as i32,
            r#type: "hub.Raw".into(),
            payload: b"{}".to_vec(),
            headers: headers.clone(),
            timeout_ms: 1_000,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let forwarded = handler_stream.message().await.unwrap().expect("a request");
    match forwarded.message {
        Some(proto::server_message::Message::Request(request)) => {
            assert_eq!(request.id, "h-1");
            assert_eq!(request.r#type, "hub.Raw");
            assert_eq!(request.kind, proto::RequestKind::Command as i32);
            assert_eq!(request.headers, headers);
        }
        other => panic!("expected the forwarded request, got {other:?}"),
    }
    handler_tx
        .send(proto::ClientMessage {
            message: Some(proto::client_message::Message::Reply(proto::Reply {
                request_id: "h-1".into(),
                result: Some(proto::reply::Result::Payload(b"{}".to_vec())),
            })),
        })
        .await
        .unwrap();
    let answer = sender_stream.message().await.unwrap().expect("the reply");
    assert!(matches!(
        answer.message,
        Some(proto::server_message::Message::Reply(_))
    ));
    hub.shutdown();
}

/// The ack names this hub uniquely and announces the server's timings; a first message that is
/// not a `Register` closes the stream `FAILED_PRECONDITION`.
#[tokio::test]
async fn the_ack_names_this_hub_and_the_first_message_must_register() {
    let hub = InProcessHub::start().expect("the hub starts");
    let (_client, _tx, mut stream) = raw_connect(&hub, register("raw", "raw-1")).await;
    let ack = stream.message().await.unwrap().expect("the ack");
    match ack.message {
        Some(proto::server_message::Message::RegisterAck(ack)) => {
            assert!(ack.hub_id.starts_with("in-process-hub-"), "{ack:?}");
            assert_eq!(ack.heartbeat_interval_ms, 3_000);
            assert_eq!(ack.heartbeat_timeout_ms, 10_000);
            assert_eq!(ack.default_timeout_ms, 5_000);
            assert_eq!(ack.max_timeout_ms, 60_000);
            assert_eq!(ack.context, "default");
        }
        other => panic!("expected the ack, got {other:?}"),
    }

    let (_client, tx, mut stream) = raw_open(&hub).await;
    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Heartbeat(
            proto::Heartbeat { sent_at_ms: 1 },
        )),
    })
    .await
    .unwrap();
    let status = stream
        .message()
        .await
        .expect_err("a stream that does not register first is closed");
    assert_eq!(status.code(), tonic::Code::FailedPrecondition, "{status:?}");
    hub.shutdown();
}

/// A gather ends at its deadline with `ReplyEnd{timed_out}`, no `Error{TIMEOUT}`; its derived
/// target id is reserved while it is in flight, and the live-target gate still comes before the
/// duplicate one.
#[tokio::test]
async fn a_gather_deadline_counts_the_silent_target() {
    let hub = InProcessHub::start().expect("the hub starts");
    let mut handler = register("raw-handler", "raw-h");
    handler.shared_query_types = vec!["hub.RawQuery".into()];
    handler.contracts = vec![contract(
        "hub.RawQuery",
        proto::ContractKind::Query,
        true,
        false,
    )];
    let (_handler_client, _handler_tx, mut handler_stream) = raw_registered(&hub, handler).await;
    let (_client, tx, mut stream) = raw_registered(&hub, register("raw-sender", "raw-s")).await;

    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Request(proto::Request {
            id: "g".into(),
            kind: proto::RequestKind::Query as i32,
            r#type: "hub.RawQuery".into(),
            payload: b"{}".to_vec(),
            timeout_ms: 300,
            mode: proto::RequestMode::ScatterGather as i32,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    // The silent target got its unary request and answers nothing.
    let forwarded = handler_stream.message().await.unwrap().expect("a target");
    match forwarded.message {
        Some(proto::server_message::Message::Request(request)) => assert_eq!(request.id, "g#0"),
        other => panic!("expected the target request, got {other:?}"),
    }

    // An unknown type with the gather's id is NO_HANDLER: the live-target gate comes first.
    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Request(proto::Request {
            id: "g".into(),
            kind: proto::RequestKind::Query as i32,
            r#type: "hub.Nowhere".into(),
            payload: b"{}".to_vec(),
            timeout_ms: 1_000,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let answer = stream.message().await.unwrap().expect("an answer");
    match answer.message {
        Some(proto::server_message::Message::Error(e)) => {
            assert_eq!(e.request_id, "g");
            assert_eq!(e.code, proto::ErrorCode::NoHandler as i32);
        }
        other => panic!("expected NO_HANDLER, got {other:?}"),
    }

    // The gather's own derived id is in flight.
    tx.send(proto::ClientMessage {
        message: Some(proto::client_message::Message::Request(proto::Request {
            id: "g#0".into(),
            kind: proto::RequestKind::Query as i32,
            r#type: "hub.RawQuery".into(),
            payload: b"{}".to_vec(),
            timeout_ms: 1_000,
            ..Default::default()
        })),
    })
    .await
    .unwrap();
    let answer = stream.message().await.unwrap().expect("an answer");
    match answer.message {
        Some(proto::server_message::Message::Error(e)) => {
            assert_eq!(e.request_id, "g#0");
            assert_eq!(e.code, proto::ErrorCode::InvalidRequest as i32);
            assert_eq!(e.message, "invalid request: duplicate id");
        }
        other => panic!("expected INVALID_REQUEST, got {other:?}"),
    }

    let end = stream.message().await.unwrap().expect("the end");
    match end.message {
        Some(proto::server_message::Message::End(end)) => {
            assert_eq!(end.request_id, "g");
            assert!(end.error.is_none(), "{end:?}");
            assert_eq!((end.parts, end.failed, end.timed_out), (0, 0, 1));
        }
        other => panic!("expected the gather's end, got {other:?}"),
    }
    hub.shutdown();
}

/// A newer stream of the same instance id replaces the older one: the older stream ends and the
/// hub holds the instance once.
#[tokio::test]
async fn a_newer_stream_replaces_the_instance() {
    let hub = InProcessHub::start().expect("the hub starts");
    let (_first_client, _first_tx, mut first) = raw_registered(&hub, register("raw", "same")).await;
    let (_second_client, _second_tx, mut second) =
        raw_registered(&hub, register("raw", "same")).await;

    let ended = first
        .message()
        .await
        .expect("the older stream ends cleanly");
    assert!(ended.is_none(), "the replaced stream got {ended:?}");
    assert_eq!(hub.registered(), vec!["same".to_string()]);
    // The newer stream is live: a registration can still be replaced by a third and the hub
    // holds the id once.
    let (_third_client, _third_tx, _third) = raw_registered(&hub, register("raw", "same")).await;
    assert_eq!(hub.registered(), vec!["same".to_string()]);
    second.message().await.ok();
    hub.shutdown();
}

/// `shutdown` closes the listener and every open stream; requests fail as never sent.
#[tokio::test]
async fn shutdown_closes_the_hub() {
    let hub = InProcessHub::start().expect("the hub starts");
    let address = hub.address();
    let app = app(config("hub-a", &address)).await;
    registered(&app).await;
    hub.shutdown();

    let refused = tonic::transport::Endpoint::from_shared(address.replace("static://", "http://"))
        .unwrap()
        .connect()
        .await;
    assert!(refused.is_err(), "the hub's listener is still open");
    eventually("the hub's stream is gone", async || {
        matches!(
            app.commands()
                .send(
                    &Ping { text: "x".into() },
                    SendOptions {
                        timeout: Some(Duration::from_millis(200)),
                        ..SendOptions::default()
                    },
                )
                .await,
            Err(MessagingError::HubUnavailable(_))
        )
    })
    .await;
    app.shutdown().await;
}

/// A handler that answers a streaming request with one unary `Reply` ends the stream: the sender
/// gets that one part (`seq` 1) and a `ReplyEnd{parts 1}`.
#[tokio::test]
async fn a_unary_reply_ends_a_stream() {
    let hub = InProcessHub::start().expect("the hub starts");
    let mut handler = register("raw-handler", "raw-h");
    handler.query_types = vec!["hub.RawStream".into()];
    handler.contracts = vec![contract(
        "hub.RawStream",
        proto::ContractKind::Query,
        false,
        false,
    )];
    let (_handler_client, handler_tx, mut handler_stream) = raw_registered(&hub, handler).await;
    let caller = app(config("hub-caller", &hub.address())).await;
    registered(&caller).await;

    // The stream waits for its first part, so the handler answers beside it.
    let _handler = tokio::spawn(async move {
        let forwarded = handler_stream.message().await.unwrap().expect("a request");
        let request_id = match forwarded.message {
            Some(proto::server_message::Message::Request(request)) => {
                assert_eq!(request.mode, proto::RequestMode::Streaming as i32);
                request.id
            }
            other => panic!("expected the streaming request, got {other:?}"),
        };
        handler_tx
            .send(proto::ClientMessage {
                message: Some(proto::client_message::Message::Reply(proto::Reply {
                    request_id,
                    result: Some(proto::reply::Result::Payload(
                        br#"{"echoed":"one"}"#.to_vec(),
                    )),
                })),
            })
            .await
            .unwrap();
        // The reply is written by the client's call driver: keep the stream alive until it is on
        // the wire (dropping it cancels the call).
        let _ = handler_stream.message().await;
    });
    let sender = caller.sender();
    let items = sender
        .queries()
        .stream(&RawStream { text: "x".into() }, StreamOptions::default())
        .await
        .expect("the stream opens");
    let got: Vec<Pong> = items.map(|item| item.unwrap()).collect().await;
    assert_eq!(
        got,
        vec![Pong {
            echoed: "one".into()
        }]
    );

    caller.shutdown().await;
    hub.shutdown();
}

/// The catalogue judges a `Register`'s contracts and the always-on list gates, as the hub does.
#[tokio::test]
async fn a_register_is_judged_for_its_contracts_and_lists() {
    let hub = InProcessHub::start().expect("the hub starts");

    let mut bare = register("raw", "raw-1");
    bare.command_types = vec!["hub.Raw".into()];
    let status = raw_refused(&hub, bare).await;
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "type hub.Raw is declared without a contract; this hub's catalogue requires one \
         contract per handled type (set the catalogue off to register none)"
    );

    let mut twice = register("raw", "raw-2");
    twice.command_types = vec!["hub.Raw".into()];
    twice.contracts = vec![
        contract("hub.Raw", proto::ContractKind::Command, false, false),
        contract("hub.Raw", proto::ContractKind::Command, false, false),
    ];
    let status = raw_refused(&hub, twice).await;
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(status.message(), "two contracts for hub.Raw");

    let mut wrong = register("raw", "raw-3");
    wrong.command_types = vec!["hub.Raw".into()];
    wrong.contracts = vec![contract(
        "hub.Raw",
        proto::ContractKind::Query,
        false,
        false,
    )];
    let status = raw_refused(&hub, wrong).await;
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "the contract of hub.Raw disagrees with the list it is in"
    );

    let mut both = register("raw", "raw-4");
    both.command_types = vec!["hub.Raw".into()];
    both.query_types = vec!["hub.Raw".into()];
    let status = raw_refused(&hub, both).await;
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "type hub.Raw listed as both command and query"
    );

    let mut sharing = register("raw", "raw-5");
    sharing.query_types = vec!["hub.Raw".into()];
    sharing.shared_query_types = vec!["hub.Raw".into()];
    let status = raw_refused(&hub, sharing).await;
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "type hub.Raw listed as a shared query type and as a command or exclusive query"
    );
    hub.shutdown();
}

/// A subscription's update-target id is no pending id: a later request with it is routed
/// normally, while the initial `<id>#0` is pending and a duplicate.
#[tokio::test]
async fn a_subscription_update_target_id_is_not_pending() {
    let hub = InProcessHub::start().expect("the hub starts");
    let mut owner = register("raw-owner", "raw-o");
    owner.query_types = vec!["hub.Watch".into(), "hub.Echo".into()];
    owner.subscription_query_types = vec!["hub.Watch".into()];
    owner.contracts = vec![
        contract("hub.Watch", proto::ContractKind::Query, false, true),
        contract("hub.Echo", proto::ContractKind::Query, false, false),
    ];
    let (_owner_client, owner_tx, mut owner_stream) = raw_registered(&hub, owner).await;
    let (_sender_client, sender_tx, mut sender_stream) =
        raw_registered(&hub, register("raw-sender", "raw-s")).await;

    sender_tx
        .send(proto::ClientMessage {
            message: Some(proto::client_message::Message::Request(proto::Request {
                id: "w".into(),
                kind: proto::RequestKind::Query as i32,
                r#type: "hub.Watch".into(),
                payload: b"{}".to_vec(),
                timeout_ms: 30_000,
                mode: proto::RequestMode::Subscription as i32,
                initial_credit: 1,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    // The update target and the initial request; the initial is left unanswered, so it stays
    // pending.
    let mut ids = vec![];
    for _ in 0..2 {
        let message = owner_stream.message().await.unwrap().expect("a request");
        match message.message {
            Some(proto::server_message::Message::Request(request)) => ids.push(request.id),
            other => panic!("expected a subscription request, got {other:?}"),
        }
    }
    ids.sort();
    assert_eq!(ids, vec!["w#0".to_string(), "w#1".to_string()]);

    // The initial request's id is pending.
    sender_tx
        .send(proto::ClientMessage {
            message: Some(proto::client_message::Message::Request(proto::Request {
                id: "w#0".into(),
                kind: proto::RequestKind::Query as i32,
                r#type: "hub.Echo".into(),
                payload: b"{}".to_vec(),
                timeout_ms: 1_000,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let answer = sender_stream.message().await.unwrap().expect("an answer");
    match answer.message {
        Some(proto::server_message::Message::Error(e)) => {
            assert_eq!(e.request_id, "w#0");
            assert_eq!(e.code, proto::ErrorCode::InvalidRequest as i32);
            assert_eq!(e.message, "invalid request: duplicate id");
        }
        other => panic!("expected INVALID_REQUEST, got {other:?}"),
    }

    // The update target's id is not pending: the request goes to the owner.
    sender_tx
        .send(proto::ClientMessage {
            message: Some(proto::client_message::Message::Request(proto::Request {
                id: "w#1".into(),
                kind: proto::RequestKind::Query as i32,
                r#type: "hub.Echo".into(),
                payload: b"{}".to_vec(),
                timeout_ms: 1_000,
                ..Default::default()
            })),
        })
        .await
        .unwrap();
    let forwarded = tokio::time::timeout(Duration::from_secs(1), owner_stream.message())
        .await
        .expect("the update target's id is no pending id: the request must be routed")
        .unwrap()
        .expect("the request");
    match forwarded.message {
        Some(proto::server_message::Message::Request(request)) => {
            assert_eq!(request.id, "w#1");
            assert_eq!(request.r#type, "hub.Echo");
        }
        other => panic!("expected the forwarded request, got {other:?}"),
    }
    owner_tx
        .send(proto::ClientMessage {
            message: Some(proto::client_message::Message::Reply(proto::Reply {
                request_id: "w#1".into(),
                result: Some(proto::reply::Result::Payload(b"{}".to_vec())),
            })),
        })
        .await
        .unwrap();
    let answer = sender_stream.message().await.unwrap().expect("the reply");
    assert!(matches!(
        answer.message,
        Some(proto::server_message::Message::Reply(_))
    ));
    hub.shutdown();
}
