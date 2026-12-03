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
    Command, Config, Event, MessagingError, Query, SnodraMessaging, StreamingQuery,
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
        .command::<Ping, _, _>(|p, _| async move { Ok(Pong { echoed: p.text }) })
        .query::<Lookup, _, _>(|q, _| async move { Ok(Found { value: q.key }) })
        .start()
        .await
        .unwrap();
    let a = app(config("hub-a", &hub.address())).await;
    registered(&b).await;
    registered(&a).await;

    let answer = a
        .commands()
        .send_command(&Ping { text: "hi".into() }, Default::default())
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
        .send_query(&Lookup { key: "k".into() }, Default::default())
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
        .send_command(&Nobody {}, Default::default())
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
            .shared_query::<Search, _, _>(move |s, _| {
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
        .sender()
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
        .streaming_query::<Count, _, _, _>(|c, _| async move {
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
        .subscription_query::<Prices, _, _>(|p, _| async move {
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
        .sender()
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
        .event::<Noted, _, _>(|_, _| async { Ok(()) })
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
        .command::<VersionedV2, _, _>(move |_, _| {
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
        .send_command(&VersionedV1 { text: "hi".into() }, Default::default())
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
        .command::<VersionedV2, _, _>(move |_, _| {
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
        .send_command(&VersionedV1 { text: "hi".into() }, Default::default())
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
        .shared_query::<SearchV2, _, _>(move |_, _| {
            gathered.fetch_add(1, Ordering::SeqCst);
            async { Ok(Found { value: "v2".into() }) }
        })
        .streaming_query::<CountV2, _, _, _>(move |_, _| {
            streamed.fetch_add(1, Ordering::SeqCst);
            async {
                Ok(futures::stream::iter(vec![Ok(Pong {
                    echoed: "v2".into(),
                })]))
            }
        })
        .subscription_query::<PricesV2, _, _>(move |_, _| {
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
        .scatter_gather(&Search { term: "x".into() }, ScatterOptions::default())
        .await
        .expect_err("a version-1 gather has no handler");
    assert!(
        matches!(&err, MessagingError::NoHandler { type_name, detail: Some(detail) }
            if type_name == "hub.Search" && detail.contains("live: (payload 2, response 1)")),
        "{err:?}"
    );
    let Err(err) = sender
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
