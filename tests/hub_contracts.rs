//! What a `Register` declares: one contract per handled command and query type with its flags,
//! one event contract per consumed event type across handlers, named processors and sagas; the
//! saga failure notice never; conflicts and unbuildable schemas failing the start before any hub is
//! dialled; full contracts on every `Register` with types (the first, a reconnect, a revived
//! address) and none on an empty one; and a hub's `FAILED_PRECONDITION` as a refusal with no
//! reconnect storm. Against the in-process fake hub with the schema catalogue on (the default).
#![cfg(feature = "testing")]

mod support;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use snodra_messaging::hub::{HandlerRegistry, contracts_of};
use snodra_messaging::processors::EventOptions;
use snodra_messaging::proto::{self, ContractKind};
use snodra_messaging::testing::InMemoryStores;
use snodra_messaging::{
    Command, Config, Event, MessageSchema, MessagingError, Query, SnodraMessaging, StreamingQuery,
    SubscriptionQuery, message_type,
};
use support::fake_hub::FakeHub;

// ---- the fixture types ---------------------------------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct Place {
    order_id: String,
}
message_type!(Place, "ct.Place", version = 2);

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct Placed {
    order_id: String,
}
message_type!(Placed, "ct.Placed", version = 3);
impl Command for Place {
    type Reply = Placed;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Find {}
message_type!(Find, "ct.Find");
impl Query for Find {
    type Reply = Option<Placed>;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct FindShared {}
message_type!(FindShared, "ct.FindShared");
impl Query for FindShared {
    type Reply = Vec<String>;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Rows {}
message_type!(Rows, "ct.Rows");
impl StreamingQuery for Rows {
    type Item = Placed;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Watch {}
message_type!(Watch, "ct.Watch");
impl SubscriptionQuery for Watch {
    type Initial = Placed;
    type Update = Placed;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct WatchShared {}
message_type!(WatchShared, "ct.WatchShared");
impl SubscriptionQuery for WatchShared {
    type Initial = Vec<Placed>;
    type Update = Placed;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Ping {}
message_type!(
    Ping,
    "ct.Ping",
    response_schema = r#"{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"ct.Ping.Response","type":"object"}"#
);
impl Command for Ping {
    type Reply = ();
}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct Paid {
    order_id: String,
}
message_type!(Paid, "ct.Paid");
impl Event for Paid {}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct SagaStarted {
    order_id: String,
}
message_type!(SagaStarted, "ct.SagaStarted", version = 4);
impl Event for SagaStarted {}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct TickOne {
    n: u32,
}
message_type!(TickOne, "ct.Tick");
impl Event for TickOne {}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct TickTwo {
    n: u32,
}
message_type!(TickTwo, "ct.Tick", version = 2);
impl Event for TickTwo {}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct TickWider {
    n: u32,
    extra: Option<String>,
}
message_type!(TickWider, "ct.Tick");
impl Event for TickWider {}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct TickSame {
    n: u32,
}
message_type!(TickSame, "ct.Tick");
impl Event for TickSame {}

// ---- helpers -------------------------------------------------------------------------------

fn config(hub: &FakeHub, service: &str) -> Config {
    let mut c = Config::new(service, &hub.address());
    c.reconnect_backoff_min = Duration::from_millis(100);
    c.reconnect_backoff_max = Duration::from_millis(1250);
    c
}

async fn eventually<F: FnMut() -> bool>(what: &str, mut check: F) {
    let started = Instant::now();
    while !check() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "timed out: {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn contract<'a>(r: &'a proto::Register, name: &str) -> &'a proto::MessageContract {
    r.contracts
        .iter()
        .find(|c| c.r#type == name)
        .unwrap_or_else(|| panic!("no contract for {name} in {:?}", r.contracts))
}

fn schema_of(bytes: &[u8]) -> serde_json::Value {
    serde_json::from_slice(bytes).unwrap()
}

/// An app with the handlers of the fixture, stores in memory, against `hub`.
async fn started(hub: &FakeHub, service: &str) -> SnodraMessaging {
    let stores = InMemoryStores::new();
    let mut cfg = config(hub, service);
    cfg.hub_enabled = true;
    stores
        .install(SnodraMessaging::builder(cfg).await.unwrap())
        .command_handler::<Place, _, _>(|_, _| async {
            Ok(Placed {
                order_id: "o".into(),
            })
        })
        .query_handler::<Find, _, _>(|_, _| async { Ok(None) })
        .shared_query_handler::<FindShared, _, _>(|_, _| async { Ok(vec![]) })
        .streaming_query_handler::<Rows, _, _, _>(|_, _| async {
            Ok(tokio_stream::empty::<Result<Placed, MessagingError>>())
        })
        .subscription_query_handler::<Watch, _, _>(|_, _| async {
            Ok(Placed {
                order_id: "o".into(),
            })
        })
        .shared_subscription_query_handler::<WatchShared, _, _>(|_, _| async { Ok(vec![]) })
        .command_handler::<Ping, _, _>(|_, _| async { Ok(()) })
        .event_handler::<Paid, _, _>(|_, _| async { Ok(()) })
        .start()
        .await
        .unwrap()
}

// ---- the contract of each handled type ---------------------------------------------------------

#[tokio::test]
async fn register_carries_one_contract_per_handled_type_with_matching_flags() {
    let hub = FakeHub::start().await;
    let app = started(&hub, "svc-ct").await;
    assert!(app.await_hub(Duration::from_secs(5)).await);
    let r = hub.registers().await.remove(0);

    let names: Vec<&str> = r.contracts.iter().map(|c| c.r#type.as_str()).collect();
    assert_eq!(
        names,
        [
            "ct.Find",
            "ct.FindShared",
            "ct.Ping",
            "ct.Place",
            "ct.Rows",
            "ct.Watch",
            "ct.WatchShared"
        ],
        "one per handled type, sorted"
    );
    // The flags equal the lists the type is in.
    for c in &r.contracts {
        let command = r.command_types.contains(&c.r#type);
        assert_eq!(
            c.kind,
            if command {
                ContractKind::Command as i32
            } else {
                ContractKind::Query as i32
            },
            "{}",
            c.r#type
        );
        assert_eq!(
            c.shared,
            r.shared_query_types.contains(&c.r#type),
            "{}",
            c.r#type
        );
        assert_eq!(
            c.subscription,
            r.subscription_query_types.contains(&c.r#type),
            "{}",
            c.r#type
        );
    }

    let place = contract(&r, "ct.Place");
    assert_eq!((place.payload_version, place.response_version), (2, 3));
    assert!(!place.schema_override);
    assert_eq!(schema_of(&place.payload_schema)["title"], "ct.Place");
    assert_eq!(schema_of(&place.response_schema)["title"], "ct.Placed");

    // A reply with no message type name is titled `<request>.Response` at version 1.
    let find = contract(&r, "ct.Find");
    assert_eq!((find.payload_version, find.response_version), (1, 3));
    let rows = contract(&r, "ct.Rows");
    assert_eq!((rows.payload_version, rows.response_version), (1, 3));
    let shared = contract(&r, "ct.FindShared");
    assert_eq!(
        schema_of(&shared.response_schema)["title"],
        "ct.FindShared.Response"
    );

    // The hub kept them live.
    assert_eq!(hub.contracts().len(), 7);
    app.shutdown().await;
}

#[tokio::test]
async fn a_shared_query_and_a_subscription_query_carry_their_flags() {
    let hub = FakeHub::start().await;
    let app = started(&hub, "svc-ct").await;
    assert!(app.await_hub(Duration::from_secs(5)).await);
    let r = hub.registers().await.remove(0);
    let flags = |name: &str| {
        let c = contract(&r, name);
        (c.kind, c.shared, c.subscription)
    };
    let (command, query) = (ContractKind::Command as i32, ContractKind::Query as i32);
    assert_eq!(flags("ct.Place"), (command, false, false));
    assert_eq!(flags("ct.Find"), (query, false, false));
    assert_eq!(flags("ct.FindShared"), (query, true, false));
    assert_eq!(flags("ct.Rows"), (query, false, false));
    assert_eq!(flags("ct.Watch"), (query, false, true));
    assert_eq!(flags("ct.WatchShared"), (query, true, true));
    assert_eq!(r.shared_query_types, ["ct.FindShared", "ct.WatchShared"]);
    assert_eq!(r.subscription_query_types, ["ct.Watch", "ct.WatchShared"]);

    // A subscription's response holds the initial and the update, titled `<request>.Response`, at
    // the version of the initial type (1 when the initial is a list).
    let watch = contract(&r, "ct.Watch");
    assert_eq!(watch.response_version, 3);
    let response = schema_of(&watch.response_schema);
    assert_eq!(response["title"], "ct.Watch.Response");
    assert!(response["$defs"]["initial"].is_object() && response["$defs"]["update"].is_object());
    assert_eq!(contract(&r, "ct.WatchShared").response_version, 1);
    app.shutdown().await;
}

#[tokio::test]
async fn the_override_flag_is_either_documents_override() {
    let hub = FakeHub::start().await;
    let app = started(&hub, "svc-ct").await;
    assert!(app.await_hub(Duration::from_secs(5)).await);
    let r = hub.registers().await.remove(0);
    // `ct.Ping` has a whole-response override: the flag is set, the document sent as written.
    let ping = contract(&r, "ct.Ping");
    assert!(ping.schema_override);
    assert!(
        std::str::from_utf8(&ping.response_schema)
            .unwrap()
            .starts_with(r#"{"$schema":"https://json-schema.org/draft/2020-12/schema","title":"ct.Ping.Response""#)
    );
    assert!(!ping_payload_is_override(&r));
    assert!(!contract(&r, "ct.Place").schema_override);
    app.shutdown().await;
}

fn ping_payload_is_override(r: &proto::Register) -> bool {
    schema_of(&contract(r, "ct.Ping").payload_schema)["title"] != "ct.Ping"
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Raw {}
message_type!(
    Raw,
    "ct.Raw",
    schema = r#"{"title":"ct.Raw","type":"object"}"#
);
impl Command for Raw {
    type Reply = ();
}

#[test]
fn a_payload_override_alone_sets_the_flag() {
    let mut r = HandlerRegistry::new();
    r.command_handler::<Raw, _, _>(|_, _| async { Ok(()) });
    let declared = contracts_of(&r, &BTreeMap::new(), &[]).unwrap();
    assert!(declared.contracts[0].schema_override);
    assert_eq!(
        declared.contracts[0].payload_schema, br#"{"title":"ct.Raw","type":"object"}"#,
        "sent as written"
    );
}

// ---- idempotent commands ----------------------------------------------------------------------

#[tokio::test]
async fn an_idempotent_command_declares_its_contract() {
    use snodra_messaging::external::IdempotencyKey;
    let hub = FakeHub::start().await;
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(config(&hub, "svc-idem"))
                .await
                .unwrap(),
        )
        .idempotent_command_handler::<Place, _, _>(IdempotencyKey::default(), false, |_, _| async {
            Ok(Placed {
                order_id: "o".into(),
            })
        })
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    let r = hub.registers().await.remove(0);
    assert_eq!(r.command_types, ["ct.Place"]);
    let place = contract(&r, "ct.Place");
    assert_eq!(place.kind, ContractKind::Command as i32);
    assert_eq!((place.payload_version, place.response_version), (2, 3));
    app.shutdown().await;
}

// ---- event contracts ---------------------------------------------------------------------------

#[derive(Clone, Default, Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct Fulfilment {
    order_id: Option<String>,
}

#[tokio::test]
async fn consumed_events_and_saga_events_carry_event_contracts() {
    let hub = FakeHub::start().await;
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(config(&hub, "svc-ev"))
                .await
                .unwrap(),
        )
        .event_handler::<Paid, _, _>(|_, _| async { Ok(()) })
        .event_handler_with::<TickOne, _, _>(
            EventOptions::new().processing_group("projections"),
            |_, _| async { Ok(()) },
        )
        .saga::<Fulfilment>("fulfilment", |d| {
            d.start_on::<SagaStarted>(
                "orderId",
                |e| Some(e.order_id.clone()),
                |s, e, _| {
                    s.order_id = Some(e.order_id.clone());
                    Ok(())
                },
            )
        })
        .command_handler::<Place, _, _>(|_, _| async {
            Ok(Placed {
                order_id: "o".into(),
            })
        })
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    let r = hub.registers().await.remove(0);
    let events: Vec<(&str, u32)> = r
        .event_contracts
        .iter()
        .map(|e| (e.r#type.as_str(), e.payload_version))
        .collect();
    assert_eq!(
        events,
        [("ct.Paid", 1), ("ct.SagaStarted", 4), ("ct.Tick", 1)]
    );
    let paid = &r.event_contracts[0];
    assert_eq!(schema_of(&paid.payload_schema)["title"], "ct.Paid");
    assert!(!paid.schema_override);
    assert_eq!(hub.event_contracts().len(), 3);
    app.shutdown().await;
}

#[tokio::test]
async fn a_service_that_only_publishes_an_event_type_declares_nothing_for_it() {
    let hub = FakeHub::start().await;
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(config(&hub, "svc-pub"))
                .await
                .unwrap(),
        )
        .command_handler::<Place, _, _>(|_, _| async {
            Ok(Placed {
                order_id: "o".into(),
            })
        })
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    let r = hub.registers().await.remove(0);
    assert!(r.event_contracts.is_empty(), "{:?}", r.event_contracts);
    // Publishing a `Paid` needs no contract either.
    stores
        .publish(
            &Paid {
                order_id: "o".into(),
            },
            None,
        )
        .await
        .unwrap();
    app.shutdown().await;
}

/// The library-local saga failure notice is dispatched inside the instance and never published:
/// whoever handles it, in a saga or in a processor, declares nothing for it.
#[tokio::test]
async fn the_saga_failure_notice_is_never_declared_as_an_event_contract() {
    let hub = FakeHub::start().await;
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(config(&hub, "svc-failed"))
                .await
                .unwrap(),
        )
        .saga::<Fulfilment>("fulfilment", |d| {
            d.start_on::<SagaStarted>("orderId", |e| Some(e.order_id.clone()), |_, _, _| Ok(()))
                .on_command_failed(|_, _, _| Ok(()))
        })
        .event_handler::<snodra_messaging::SagaCommandFailed, _, _>(|_, _| async { Ok(()) })
        .event_handler_with::<snodra_messaging::SagaCommandFailed, _, _>(
            EventOptions::new().processing_group("audit"),
            |_, _| async { Ok(()) },
        )
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    let r = hub.registers().await.remove(0);
    let types: Vec<&str> = r
        .event_contracts
        .iter()
        .map(|e| e.r#type.as_str())
        .collect();
    assert_eq!(types, ["ct.SagaStarted"], "no snodra.SagaCommandFailed");
    assert!(
        !hub.event_contracts()
            .iter()
            .any(|e| e.r#type.starts_with("snodra."))
    );
    app.shutdown().await;
}

#[tokio::test]
async fn two_handlers_of_one_event_type_that_agree_declare_it_once() {
    let hub = FakeHub::start().await;
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(config(&hub, "svc-agree"))
                .await
                .unwrap(),
        )
        .event_handler::<TickOne, _, _>(|_, _| async { Ok(()) })
        .event_handler_with::<TickSame, _, _>(
            EventOptions::new().processing_group("projections"),
            |_, _| async { Ok(()) },
        )
        .event_handler_with::<TickOne, _, _>(
            EventOptions::new().processing_group("audit"),
            |_, _| async { Ok(()) },
        )
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    let r = hub.registers().await.remove(0);
    assert_eq!(r.event_contracts.len(), 1);
    assert_eq!(r.event_contracts[0].r#type, "ct.Tick");
    app.shutdown().await;
}

async fn start_error(
    build: impl FnOnce(SnodraMessaging_builder) -> SnodraMessaging_builder,
) -> (String, usize) {
    let hub = FakeHub::start().await;
    let stores = InMemoryStores::new();
    let builder = stores.install(
        SnodraMessaging::builder(config(&hub, "svc-fail"))
            .await
            .unwrap(),
    );
    let error = match build(builder).start().await {
        Ok(_) => panic!("the start must fail"),
        Err(e) => e,
    };
    assert!(
        matches!(error, MessagingError::InvalidContract(_)),
        "{error:?}"
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    (error.to_string(), hub.streams())
}

#[allow(non_camel_case_types)]
type SnodraMessaging_builder = snodra_messaging::SnodraMessagingBuilder;

#[tokio::test]
async fn two_handlers_of_one_event_type_with_different_versions_fail_start_naming_both() {
    let (text, streams) = start_error(|b| {
        b.event_handler::<TickOne, _, _>(|_, _| async { Ok(()) })
            .event_handler_with::<TickTwo, _, _>(
                EventOptions::new().processing_group("projections"),
                |_, _| async { Ok(()) },
            )
    })
    .await;
    assert!(
        text.contains("'ct.Tick'") && text.contains("different versions"),
        "{text}"
    );
    assert!(
        text.contains("processor 'default'") && text.contains("processor 'projections'"),
        "names both handlers: {text}"
    );
    assert_eq!(streams, 0, "no hub was dialled");
}

#[tokio::test]
async fn two_handlers_of_one_event_type_with_different_schemas_fail_start() {
    let (text, streams) = start_error(|b| {
        b.event_handler::<TickOne, _, _>(|_, _| async { Ok(()) })
            .event_handler_with::<TickWider, _, _>(
                EventOptions::new().processing_group("audit"),
                |_, _| async { Ok(()) },
            )
    })
    .await;
    assert!(
        text.contains("'ct.Tick'") && text.contains("different schemas"),
        "{text}"
    );
    assert_eq!(streams, 0);
}

#[tokio::test]
async fn an_event_handler_and_a_saga_of_one_event_type_must_agree_too() {
    let (text, _) = start_error(|b| {
        b.event_handler::<TickOne, _, _>(|_, _| async { Ok(()) })
            .saga::<Fulfilment>("fulfilment", |d| {
                d.start_on::<TickTwo>("n", |e| Some(e.n.to_string()), |_, _, _| Ok(()))
            })
    })
    .await;
    assert!(
        text.contains("'ct.Tick'") && text.contains("different versions"),
        "{text}"
    );
    assert!(text.contains("saga 'fulfilment'"), "names the saga: {text}");
}

/// Two handlers of one event type in one processor with different versions fail at registration,
/// even without a hub.
#[test]
fn two_handlers_of_one_event_type_in_one_processor_with_different_versions_fail_at_registration() {
    let mut r = HandlerRegistry::new();
    r.event_handler::<TickOne, _, _>(|_, _| async { Ok(()) });
    let error = r
        .try_event_handler::<TickTwo, _, _>(|_, _| async { Ok(()) })
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("'ct.Tick'") && error.contains("different versions"),
        "{error}"
    );
    assert!(
        error.contains("version 1") && error.contains("version 2"),
        "{error}"
    );
    // Nothing of the refused handler is registered.
    assert_eq!(r.event_consumers().len(), 1);
    // And with a panicking registration.
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        r.event_handler::<TickTwo, _, _>(|_, _| async { Ok(()) });
    }));
    assert!(panicked.is_err());
}

#[test]
fn a_saga_stage_that_lists_an_event_type_without_its_handlers_stops_the_start_naming_the_type() {
    use snodra_messaging::MessageContext;
    use snodra_messaging::events::SagaStage;
    struct Opaque;
    impl SagaStage for Opaque {
        fn interested(&self, _: &str) -> bool {
            true
        }
        fn event_types(&self) -> Vec<String> {
            vec!["ct.Opaque".into(), "snodra.SagaCommandFailed".into()]
        }
        fn process<'a>(
            &'a self,
            _: &'a str,
            _: &'a [u8],
            _: &'a MessageContext,
        ) -> futures::future::BoxFuture<'a, Result<bool, MessagingError>> {
            Box::pin(async { Ok(false) })
        }
    }
    let error = contracts_of(&HandlerRegistry::new(), &BTreeMap::new(), &[&Opaque])
        .unwrap_err()
        .to_string();
    assert!(error.contains("'ct.Opaque'"), "{error}");
    assert!(!error.contains("SagaCommandFailed"), "{error}");
}

// ---- contracts that cannot be built ---------------------------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema)]
struct Loop {
    next: Option<Box<Loop>>,
}
message_type!(Loop, "ct.Loop");
impl Command for Loop {
    type Reply = ();
}

#[tokio::test]
async fn a_type_no_schema_can_describe_fails_the_start_naming_the_type_before_connecting() {
    let (text, streams) =
        start_error(|b| b.command_handler::<Loop, _, _>(|_, _| async { Ok(()) })).await;
    assert!(
        text.contains("ct.Loop") && text.contains("recursive"),
        "{text}"
    );
    assert!(text.contains("command"), "names the handler kind: {text}");
    assert_eq!(streams, 0, "no connection attempt");
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Zero {}
impl snodra_messaging::MessageType for Zero {
    const TYPE: &'static str = "ct.Zero";
    const VERSION: u32 = 0;
}
impl Command for Zero {
    type Reply = ();
}

#[tokio::test]
async fn a_version_below_one_fails_the_start_naming_the_type() {
    let (text, streams) =
        start_error(|b| b.command_handler::<Zero, _, _>(|_, _| async { Ok(()) })).await;
    assert!(
        text.contains("'ct.Zero'") && text.contains("version 0"),
        "{text}"
    );
    assert_eq!(streams, 0);
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct HugeAsk {}
message_type!(
    HugeAsk,
    "ct.HugeAsk",
    response_schema = include_str!("fixtures/schemas/too-deep.json")
);
impl Command for HugeAsk {
    type Reply = ();
}

#[tokio::test]
async fn an_override_over_the_limits_fails_the_start_naming_the_type() {
    let (text, streams) =
        start_error(|b| b.command_handler::<HugeAsk, _, _>(|_, _| async { Ok(()) })).await;
    assert!(
        text.contains("'ct.HugeAsk.Response'") && text.contains("levels deep"),
        "{text}"
    );
    assert_eq!(streams, 0);
}

// A `response_schema` on a type that is not a request is refused where it is detectable.

#[derive(Serialize, Deserialize, MessageSchema)]
struct ReplyWithResponse {}
message_type!(
    ReplyWithResponse,
    "ct.ReplyResp",
    response_schema = r#"{"type":"object"}"#
);

#[derive(Serialize, Deserialize, MessageSchema)]
struct AsksReplyWithResponse {}
message_type!(AsksReplyWithResponse, "ct.AsksReplyResp");
impl Query for AsksReplyWithResponse {
    type Reply = ReplyWithResponse;
}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct EventWithResponse {}
message_type!(
    EventWithResponse,
    "ct.EvResp",
    response_schema = r#"{"type":"object"}"#
);
impl Event for EventWithResponse {}

#[tokio::test]
async fn a_response_schema_on_a_type_that_is_not_a_request_fails_the_start_naming_both_types() {
    let (text, streams) = start_error(|b| {
        b.query_handler::<AsksReplyWithResponse, _, _>(|_, _| async { Ok(ReplyWithResponse {}) })
    })
    .await;
    assert!(
        text.contains("'ct.ReplyResp'")
            && text.contains("'ct.AsksReplyResp'")
            && text.contains("response_schema"),
        "{text}"
    );
    assert_eq!(streams, 0);
    let (text, _) =
        start_error(|b| b.event_handler::<EventWithResponse, _, _>(|_, _| async { Ok(()) })).await;
    assert!(
        text.contains("'ct.EvResp'") && text.contains("response_schema"),
        "{text}"
    );
    let (text, _) = start_error(|b| {
        b.saga::<Fulfilment>("fulfilment", |d| {
            d.start_on::<EventWithResponse>("n", |_| Some("k".into()), |_, _, _| Ok(()))
        })
    })
    .await;
    assert!(
        text.contains("'ct.EvResp'") && text.contains("response_schema"),
        "{text}"
    );
}

// ---- Register on every stream ------------------------------------------------------------------------

#[tokio::test]
async fn every_register_with_types_carries_the_contracts_a_reconnect_too() {
    let hub = FakeHub::start().await;
    let app = started(&hub, "svc-re").await;
    assert!(app.await_hub(Duration::from_secs(5)).await);
    assert_eq!(hub.registers().await[0].contracts.len(), 7);
    assert_eq!(hub.registers().await[0].event_contracts.len(), 1);
    hub.drop_streams();
    eventually("registered again", || {
        futures::executor::block_on(hub.registers()).len() >= 2
    })
    .await;
    let again = hub.registers().await.remove(1);
    assert_eq!(again.contracts.len(), 7);
    assert_eq!(again.event_contracts.len(), 1);
    // The same instance registering again with the same contracts is no conflict.
    assert_eq!(hub.contracts().len(), 7);
    app.shutdown().await;
}

#[tokio::test]
async fn the_empty_register_of_a_shutdown_carries_no_contracts() {
    let hub = FakeHub::start().await;
    let app = started(&hub, "svc-down").await;
    assert!(app.await_hub(Duration::from_secs(5)).await);
    assert_eq!(hub.contracts().len(), 7);
    app.shutdown().await;
    let registers = hub.registers().await;
    let last = registers.last().unwrap();
    assert!(
        last.command_types.is_empty()
            && last.query_types.is_empty()
            && last.shared_query_types.is_empty()
    );
    assert!(
        last.contracts.is_empty() && last.event_contracts.is_empty(),
        "{last:?}"
    );
    assert!(registers.len() >= 2);
    assert!(
        hub.contracts().is_empty() && hub.event_contracts().is_empty(),
        "the hub holds none"
    );
}

#[tokio::test]
async fn a_draining_register_carries_no_contracts_and_the_revived_one_carries_them_again() {
    use snodra_messaging::hub::{HubPool, HubSettings};
    use std::net::SocketAddr;
    let hub = FakeHub::start_with_id("hub-a").await;
    let resolved: Arc<Mutex<Vec<SocketAddr>>> = Arc::new(Mutex::new(vec![hub.addr]));
    let (tx, mut rx) = tokio::sync::mpsc::channel(64);
    let settings = HubSettings {
        dns_refresh: Duration::from_millis(50),
        backoff_min: Duration::from_millis(50),
        backoff_max: Duration::from_millis(200),
        address: "dns:///hubs.test:7000".into(),
        ..HubSettings::default()
    };
    let pool = HubPool::new(settings, "svc".into(), "i-1".into(), tx).unwrap();
    let mut registry = HandlerRegistry::new();
    registry.command_handler::<Place, _, _>(|_, _| async {
        Ok(Placed {
            order_id: "o".into(),
        })
    });
    registry.event_handler::<Paid, _, _>(|_, _| async { Ok(()) });
    pool.set_registered_types(
        contracts_registered(&registry).expect("the contracts of the registry are valid"),
    );
    let resolver = Arc::clone(&resolved);
    pool.set_resolver(Arc::new(move |_, _| {
        let addrs = resolver.lock().unwrap().clone();
        Box::pin(async move { Ok(addrs) })
    }));
    tokio::spawn(async move { while rx.recv().await.is_some() {} });
    pool.start();
    eventually("registered", || pool.hub_ids() == ["hub-a"]).await;
    let first = hub.registers().await.remove(0);
    assert_eq!((first.contracts.len(), first.event_contracts.len()), (1, 1));
    assert_eq!(hub.contracts().len(), 1);

    // The address leaves DNS (another one replaces it): an empty Register, with no contracts; the
    // hub holds none of them now.
    let other = FakeHub::start_with_id("hub-b").await;
    *resolved.lock().unwrap() = vec![other.addr];
    eventually("the drain registered nothing", || {
        futures::executor::block_on(hub.registers())
            .iter()
            .any(|r| {
                r.command_types.is_empty() && r.contracts.is_empty() && r.event_contracts.is_empty()
            })
    })
    .await;
    eventually("the hub holds no contract", || {
        hub.contracts().is_empty() && hub.event_contracts().is_empty()
    })
    .await;
    eventually("the other hub has them", || {
        other.contracts().len() == 1 && other.event_contracts().len() == 1
    })
    .await;

    // The address comes back: it registers everything again.
    *resolved.lock().unwrap() = vec![hub.addr, other.addr];
    eventually("registered with contracts again", || {
        futures::executor::block_on(hub.registers())
            .iter()
            .skip(1)
            .any(|r| {
                !r.command_types.is_empty()
                    && r.contracts.len() == 1
                    && r.event_contracts.len() == 1
            })
    })
    .await;
    assert_eq!(hub.contracts().len(), 1);
    pool.shutdown().await;
}

fn contracts_registered(
    registry: &HandlerRegistry,
) -> Result<snodra_messaging::hub::RegisteredTypes, MessagingError> {
    let declared = contracts_of(registry, &BTreeMap::new(), &[])?;
    Ok(snodra_messaging::hub::RegisteredTypes {
        contracts: declared.contracts,
        event_contracts: declared.event_contracts,
        ..registry.registered_types()
    })
}

// ---- refusals -----------------------------------------------------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct PlaceWider {
    order_id: String,
    note: Option<String>,
}
message_type!(PlaceWider, "ct.Place", version = 2);
impl Command for PlaceWider {
    type Reply = Placed;
}

/// `FAILED_PRECONDITION` is a refusal: the instance keeps running, exposes it and waits the backoff
/// cap, with no reconnect storm (at most one `Register` to that hub within a second).
#[tokio::test]
async fn failed_precondition_is_a_refusal_with_at_most_one_register_in_a_second() {
    let hub = FakeHub::start().await;
    let first = started(&hub, "svc-a").await;
    assert!(first.await_hub(Duration::from_secs(5)).await);
    assert!(first.hub_rejections().is_empty());

    // Another instance declares ct.Place with another schema at the same versions.
    let stores = InMemoryStores::new();
    let mut cfg = config(&hub, "svc-b");
    cfg.reconnect_backoff_min = Duration::from_millis(500);
    cfg.reconnect_backoff_max = Duration::from_millis(1250);
    let second = stores
        .install(SnodraMessaging::builder(cfg).await.unwrap())
        .command_handler::<PlaceWider, _, _>(|_, _| async {
            Ok(Placed {
                order_id: "o".into(),
            })
        })
        .start()
        .await
        .unwrap();
    eventually("refused", || !hub.rejections().is_empty()).await;
    let refused = hub.rejections().remove(0);
    assert_eq!(refused.code, tonic::Code::FailedPrecondition);
    assert!(
        refused.message.contains("ct.Place (payload 2, response 3)")
            && refused
                .message
                .contains("a changed schema needs a new version"),
        "{}",
        refused.message
    );
    let started_at = Instant::now();
    let seen = hub.rejections().len();
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(
        hub.rejections().len() - seen <= 1,
        "at most one more Register within a second, got {}",
        hub.rejections().len() - seen
    );
    assert!(started_at.elapsed() < Duration::from_secs(5));
    let rejection = second.latest_rejection().expect("the refusal is exposed");
    assert_eq!(rejection.code, "FAILED_PRECONDITION");
    assert!(
        rejection
            .description
            .as_deref()
            .unwrap()
            .contains("a changed schema needs a new version"),
        "{rejection:?}"
    );
    assert!(first.latest_rejection().is_none());
    assert!(!second.hub_rejections().is_empty());
    // The instance keeps running.
    second.shutdown().await;
    first.shutdown().await;
}

/// A conflict with the instance's own earlier registration is refused too (the changed schema at
/// the same version, from the same instance id).
#[tokio::test]
async fn a_live_conflict_with_the_same_instances_earlier_registration_is_failed_precondition() {
    let hub = FakeHub::start().await;
    let register = |wider: bool| {
        let mut registry = HandlerRegistry::new();
        if wider {
            registry.command_handler::<PlaceWider, _, _>(|_, _| async {
                Ok(Placed {
                    order_id: "o".into(),
                })
            });
        } else {
            registry.command_handler::<Place, _, _>(|_, _| async {
                Ok(Placed {
                    order_id: "o".into(),
                })
            });
        }
        contracts_registered(&registry).unwrap()
    };
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    let conn = snodra_messaging::hub::HubConnection::new(
        snodra_messaging::hub::HubSettings {
            address: hub.address(),
            ..Default::default()
        },
        "svc".into(),
        "same".into(),
        tx,
    )
    .unwrap();
    conn.set_registered_types(register(false));
    conn.start();
    assert!(conn.await_registered(Duration::from_secs(5)).await);
    assert_eq!(hub.contracts().len(), 1);
    // Another stream of the same instance, with the changed schema at the same versions.
    let (tx2, _rx2) = tokio::sync::mpsc::channel(8);
    let again = snodra_messaging::hub::HubConnection::new(
        snodra_messaging::hub::HubSettings {
            address: hub.address(),
            ..Default::default()
        },
        "svc".into(),
        "same".into(),
        tx2,
    )
    .unwrap();
    again.set_registered_types(register(true));
    again.start();
    eventually("refused", || !hub.rejections().is_empty()).await;
    assert_eq!(hub.rejections()[0].code, tonic::Code::FailedPrecondition);
    conn.shutdown().await;
    again.shutdown().await;
}

// ---- the fake hub validates like the server -----------------------------------------------------

fn raw_register(contracts: Vec<proto::MessageContract>, commands: &[&str]) -> proto::Register {
    proto::Register {
        service_name: "raw".into(),
        instance_id: "raw-1".into(),
        command_types: commands.iter().map(|c| c.to_string()).collect(),
        initial_permits: 1,
        contracts,
        ..Default::default()
    }
}

fn raw_contract(name: &str, kind: ContractKind, schema: &str) -> proto::MessageContract {
    proto::MessageContract {
        r#type: name.into(),
        kind: kind as i32,
        payload_version: 1,
        response_version: 1,
        payload_schema: schema.as_bytes().to_vec(),
        response_schema: schema.as_bytes().to_vec(),
        ..Default::default()
    }
}

#[test]
fn a_missing_contract_is_invalid_argument_and_a_live_conflict_is_failed_precondition() {
    use support::catalogue::Catalogue;
    let mut hub = Catalogue::default();
    let ok = raw_contract("raw.A", ContractKind::Command, r#"{"type":"object"}"#);
    // No contract for a listed type.
    let missing = hub.admit(1, &raw_register(vec![], &["raw.A"])).unwrap_err();
    assert_eq!(missing.code(), tonic::Code::InvalidArgument);
    assert!(missing.message().contains("raw.A"), "{missing}");
    // A contract for a type that is not listed, a kind that disagrees with the lists, a duplicate,
    // no kind, and a schema over the limits.
    for (register, why) in [
        (raw_register(vec![ok.clone()], &[]), "not declared"),
        (
            raw_register(
                vec![raw_contract(
                    "raw.A",
                    ContractKind::Query,
                    r#"{"type":"object"}"#,
                )],
                &["raw.A"],
            ),
            "disagrees",
        ),
        (
            raw_register(vec![ok.clone(), ok.clone()], &["raw.A"]),
            "more than once",
        ),
        (
            raw_register(
                vec![raw_contract("raw.A", ContractKind::Unspecified, "{}")],
                &["raw.A"],
            ),
            "no kind",
        ),
        (
            raw_register(
                vec![raw_contract("raw.A", ContractKind::Command, "[1]")],
                &["raw.A"],
            ),
            "JSON object",
        ),
        (
            raw_register(
                vec![raw_contract(
                    "raw.A",
                    ContractKind::Command,
                    &format!("{{\"a\":\"{}\"}}", "x".repeat(65 * 1024)),
                )],
                &["raw.A"],
            ),
            "64 KiB",
        ),
    ] {
        let e = hub.admit(1, &register).unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument, "{why}: {e}");
        assert!(e.message().contains(why), "{why}: {e}");
    }
    // An accepted contract is live; the same schema from another instance is fine; another schema
    // at the same versions is FAILED_PRECONDITION; another version is fine.
    hub.admit(1, &raw_register(vec![ok.clone()], &["raw.A"]))
        .unwrap();
    assert_eq!(hub.contracts().len(), 1);
    let mut other = raw_register(vec![ok.clone()], &["raw.A"]);
    other.instance_id = "raw-2".into();
    hub.admit(2, &other).unwrap();
    let mut changed = raw_register(
        vec![raw_contract(
            "raw.A",
            ContractKind::Command,
            r#"{"type":"object","x":1}"#,
        )],
        &["raw.A"],
    );
    changed.instance_id = "raw-3".into();
    let e = hub.admit(3, &changed).unwrap_err();
    assert_eq!(e.code(), tonic::Code::FailedPrecondition);
    assert!(
        e.message().contains("a changed schema needs a new version"),
        "{e}"
    );
    changed.contracts[0].payload_version = 2;
    hub.admit(3, &changed).unwrap();
    // The end of a stream strips its contracts; an empty Register strips them too.
    hub.strip(3);
    hub.admit(1, &raw_register(vec![], &[])).unwrap();
    hub.strip(2);
    assert!(hub.contracts().is_empty());
}

#[test]
fn a_subscription_type_that_is_not_a_listed_query_is_invalid_argument() {
    use support::catalogue::Catalogue;
    let mut register = raw_register(
        vec![raw_contract(
            "raw.S",
            ContractKind::Query,
            r#"{"type":"object"}"#,
        )],
        &[],
    );
    register.command_types.clear();
    register.query_types = vec!["raw.S".into()];
    register.subscription_query_types = vec!["raw.Other".into()];
    let e = Catalogue::default().admit(1, &register).unwrap_err();
    assert_eq!(e.code(), tonic::Code::InvalidArgument);
    assert!(
        e.message().contains("raw.Other")
            && e.message()
                .contains("listed as a subscription type but not as a query type"),
        "{e}"
    );
    register.subscription_query_types = vec!["raw.S".into()];
    assert!(
        Catalogue::default().admit(1, &register).is_err(),
        "the flag of the contract disagrees"
    );
}

#[test]
fn registered_types_falls_back_to_the_lists_when_a_contract_cannot_be_built() {
    let mut registry = HandlerRegistry::new();
    registry.command_handler::<Loop, _, _>(|_, _| async { Ok(()) });
    let types = registry.registered_types();
    assert_eq!(types.commands, ["ct.Loop"]);
    assert!(types.contracts.is_empty());
}

#[tokio::test]
async fn a_hub_with_its_catalogue_off_ignores_contracts() {
    let hub = FakeHub::start().await.without_catalogue();
    let (tx, _rx) = tokio::sync::mpsc::channel(8);
    let conn = snodra_messaging::hub::HubConnection::new(
        snodra_messaging::hub::HubSettings {
            address: hub.address(),
            ..Default::default()
        },
        "svc".into(),
        "off".into(),
        tx,
    )
    .unwrap();
    conn.set_types(vec!["raw.A".into()], vec![]);
    conn.start();
    assert!(conn.await_registered(Duration::from_secs(5)).await);
    assert!(hub.rejections().is_empty());
    assert!(hub.contracts().is_empty());
    conn.shutdown().await;
}
