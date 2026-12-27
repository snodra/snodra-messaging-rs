//! The schema catalogue end to end: this library's `Register` (the contracts it generates) against
//! the real hub image, which keeps its catalogue on (hub 0.8.0 and later). Two instances of one
//! service at `(1,1)` and `(2,2)` of one type route exactly, `Catalog.List` shows what they
//! declared, a changed schema at the same version is refused with the hub's own text, an event
//! consumer's contract is declared, and a request for a version nobody serves is `NO_HANDLER`
//! naming the live ones.
#![cfg(feature = "testing")]

mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use snodra_messaging::hub::{HandlerRegistry, contracts_of};
use snodra_messaging::proto::catalog_client::CatalogClient;
use snodra_messaging::proto::{ContractKind, ListCatalogRequest};
use snodra_messaging::schema::{self, canonical};
use snodra_messaging::testing::InMemoryStores;
use snodra_messaging::{
    Command, Config, Event, MessageContext, MessageSchema, MessagingError, SendOptions,
    SnodraMessaging, message_type,
};
use support::containers::{HubContainer, hub_with};

macro_rules! require_docker {
    () => {
        if !support::docker_available() {
            eprintln!("docker not available, skipping");
            return;
        }
    };
}

/// The two shapes of one command a rollout serves side by side: version 1 answers a reply of
/// version 1, version 2 a reply of version 2.
#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct PlaceOrderV1 {
    order_id: String,
}
message_type!(PlaceOrderV1, "cat.PlaceOrder");
impl Command for PlaceOrderV1 {
    type Reply = ReceiptV1;
}

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct ReceiptV1 {
    order_id: String,
}
message_type!(ReceiptV1, "cat.Receipt");

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct PlaceOrderV2 {
    order_id: String,
    quantity: i32,
}
message_type!(PlaceOrderV2, "cat.PlaceOrder", version = 2);
impl Command for PlaceOrderV2 {
    type Reply = ReceiptV2;
}

#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct ReceiptV2 {
    order_id: String,
    total: i32,
}
message_type!(ReceiptV2, "cat.Receipt", version = 2);

/// The same type and version as [`PlaceOrderV1`] with another shape: a changed schema that did not
/// get a new version.
#[derive(Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct PlaceOrderChanged {
    order_id: String,
    express: bool,
}
message_type!(PlaceOrderChanged, "cat.PlaceOrder");
impl Command for PlaceOrderChanged {
    type Reply = ReceiptV1;
}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
#[serde(rename_all = "camelCase")]
struct Shipped {
    order_id: String,
}
message_type!(Shipped, "cat.Shipped", version = 3);
impl Event for Shipped {}

/// The contexts a handler saw.
type Seen = Arc<Mutex<Vec<MessageContext>>>;

fn config(hub: &HubContainer, service: &str) -> Config {
    let mut c = Config::new(service, &hub.address);
    c.reconnect_backoff_min = Duration::from_millis(200);
    c.reconnect_backoff_max = Duration::from_secs(1);
    c
}

/// An instance of `service` serving the `ReceiptV1` command `PlaceOrderV1`.
async fn serve_v1(hub: &HubContainer, service: &str, seen: &Seen) -> SnodraMessaging {
    let seen = Arc::clone(seen);
    let stores = InMemoryStores::new();
    stores
        .install(
            SnodraMessaging::builder(config(hub, service))
                .await
                .unwrap(),
        )
        .command_handler::<PlaceOrderV1, _, _>(move |c, ctx| {
            let seen = Arc::clone(&seen);
            async move {
                seen.lock().unwrap().push(ctx);
                Ok(ReceiptV1 {
                    order_id: format!("v1:{}", c.order_id),
                })
            }
        })
        .start()
        .await
        .unwrap()
}

async fn serve_v2(hub: &HubContainer, service: &str, seen: &Seen) -> SnodraMessaging {
    let seen = Arc::clone(seen);
    let stores = InMemoryStores::new();
    stores
        .install(
            SnodraMessaging::builder(config(hub, service))
                .await
                .unwrap(),
        )
        .command_handler::<PlaceOrderV2, _, _>(move |c, ctx| {
            let seen = Arc::clone(&seen);
            async move {
                seen.lock().unwrap().push(ctx);
                Ok(ReceiptV2 {
                    order_id: format!("v2:{}", c.order_id),
                    total: c.quantity * 10,
                })
            }
        })
        .start()
        .await
        .unwrap()
}

/// A service that only sends: its own types are not served here.
async fn sender_app(hub: &HubContainer) -> SnodraMessaging {
    let stores = InMemoryStores::new();
    stores
        .install(
            SnodraMessaging::builder(config(hub, "cat-sender"))
                .await
                .unwrap(),
        )
        .start()
        .await
        .unwrap()
}

async fn catalogue(hub: &HubContainer) -> Vec<snodra_messaging::proto::CatalogEntry> {
    let address = hub.address.trim_start_matches("static://").to_string();
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
        .expect("a hub address")
        .connect()
        .await
        .expect("the hub's Catalog service");
    let mut client = CatalogClient::new(channel);
    client
        .list(ListCatalogRequest::default())
        .await
        .expect("Catalog.List")
        .into_inner()
        .entries
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8(bytes.to_vec()).expect("a UTF-8 schema")
}

async fn registered(app: &SnodraMessaging) {
    assert!(
        app.await_hub(Duration::from_secs(15)).await,
        "did not register: {:?}",
        app.hub_rejections()
    );
}

#[tokio::test]
async fn two_instances_of_one_type_at_1_1_and_2_2_route_exactly_and_catalog_list_shows_both() {
    require_docker!();
    let hub = hub_with(Default::default()).await;
    let (seen_v1, seen_v2): (Seen, Seen) = (Seen::default(), Seen::default());
    // The hub owns a type per service: the two versions are served by instances of one service,
    // as during a rollout.
    let v1 = serve_v1(&hub, "cat-orders", &seen_v1).await;
    let v2 = serve_v2(&hub, "cat-orders", &seen_v2).await;
    let sender = sender_app(&hub).await;
    registered(&v1).await;
    registered(&v2).await;
    registered(&sender).await;

    let r1 = sender
        .commands()
        .send(
            &PlaceOrderV1 {
                order_id: "a".into(),
            },
            SendOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(r1.order_id, "v1:a");
    let r2 = sender
        .commands()
        .send(
            &PlaceOrderV2 {
                order_id: "b".into(),
                quantity: 4,
            },
            SendOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!((r2.order_id.as_str(), r2.total), ("v2:b", 40));
    // Each request reached the instance serving exactly its contract, carrying its two headers.
    let headers = |seen: &Seen| {
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 1);
        (
            seen[0].headers["snodra-schema-version"].clone(),
            seen[0].headers["snodra-response-schema-version"].clone(),
        )
    };
    assert_eq!(headers(&seen_v1), ("1".to_string(), "1".to_string()));
    assert_eq!(headers(&seen_v2), ("2".to_string(), "2".to_string()));

    // Catalog.List: both contracts, the canonical documents the library generated.
    let entries: Vec<_> = catalogue(&hub)
        .await
        .into_iter()
        .filter(|e| e.r#type == "cat.PlaceOrder")
        .collect();
    assert_eq!(
        entries
            .iter()
            .map(|e| (e.payload_version, e.response_version))
            .collect::<Vec<_>>(),
        [(1, 1), (2, 2)]
    );
    for entry in &entries {
        assert_eq!(entry.kind, ContractKind::Command as i32);
        assert_eq!(entry.services, ["cat-orders"]);
    }
    let canonical_of =
        |doc: Result<schema::Document, MessagingError>| canonical(&doc.unwrap().schema).unwrap();
    assert_eq!(
        text(&entries[0].payload_schema),
        canonical_of(schema::payload::<PlaceOrderV1>()),
        "the hub keeps the canonical generated schema"
    );
    assert_eq!(
        text(&entries[1].payload_schema),
        canonical_of(schema::payload::<PlaceOrderV2>())
    );
    assert_eq!(
        text(&entries[0].response_schema),
        canonical_of(schema::command_response::<PlaceOrderV1>())
    );
    assert_eq!(
        text(&entries[1].response_schema),
        canonical_of(schema::command_response::<PlaceOrderV2>())
    );
    assert!(
        text(&entries[1].payload_schema).contains("\"quantity\"")
            && !text(&entries[0].payload_schema).contains("\"quantity\"")
    );
    for app in [v1, v2, sender] {
        app.shutdown().await;
    }
}

#[tokio::test]
async fn a_changed_schema_at_the_same_version_is_refused_with_the_hubs_text_and_the_live_contract_is_unharmed()
 {
    require_docker!();
    let hub = hub_with(Default::default()).await;
    let seen = Seen::default();
    let live = serve_v1(&hub, "cat-orders", &seen).await;
    registered(&live).await;

    let stores = InMemoryStores::new();
    let changed = stores
        .install(
            SnodraMessaging::builder(config(&hub, "cat-orders"))
                .await
                .unwrap(),
        )
        .command_handler::<PlaceOrderChanged, _, _>(|c, _| async move {
            Ok(ReceiptV1 {
                order_id: c.order_id,
            })
        })
        .start()
        .await
        .unwrap();
    // The instance keeps running, marked rejected, with the hub's message.
    let started = std::time::Instant::now();
    while changed.latest_rejection().is_none() {
        assert!(
            started.elapsed() < Duration::from_secs(15),
            "no refusal: {:?}",
            changed.hub_rejections()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let rejection = changed.latest_rejection().unwrap();
    assert_eq!(rejection.code, "FAILED_PRECONDITION");
    let message = rejection.description.expect("the hub's message");
    assert!(
        message.contains(
            "cat.PlaceOrder (payload 1, response 1) already has a live definition with a different schema"
        ),
        "{message}"
    );
    assert!(
        message.contains("a changed schema needs a new version"),
        "{message}"
    );
    assert!(!changed.hub_rejections().is_empty());
    assert!(
        !changed.await_hub(Duration::from_millis(300)).await,
        "never registered"
    );

    // The live contract is untouched, and the refusal listed nothing of the changed one.
    let entries: Vec<_> = catalogue(&hub)
        .await
        .into_iter()
        .filter(|e| e.r#type == "cat.PlaceOrder")
        .collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(
        (entries[0].payload_version, entries[0].response_version),
        (1, 1)
    );
    assert!(!text(&entries[0].payload_schema).contains("\"express\""));
    assert!(live.latest_rejection().is_none());
    changed.shutdown().await;
    live.shutdown().await;
}

#[tokio::test]
async fn an_event_consumers_contract_is_listed_with_its_version_service_and_schema() {
    require_docker!();
    let hub = hub_with(Default::default()).await;
    let stores = InMemoryStores::new();
    let consumer = stores
        .install(
            SnodraMessaging::builder(config(&hub, "cat-shipping"))
                .await
                .unwrap(),
        )
        .event_handler::<Shipped, _, _>(|_, _| async { Ok(()) })
        .start()
        .await
        .unwrap();
    registered(&consumer).await;

    // Events are not part of the Catalog service: the hub lists them on its HTTP API.
    let body: serde_json::Value = reqwest::get(format!("{}/api/v1/catalog", hub.http))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let events: Vec<&serde_json::Value> = body["events"]
        .as_array()
        .expect("events")
        .iter()
        .filter(|e| e["type"] == "cat.Shipped")
        .collect();
    assert_eq!(events.len(), 1, "{body}");
    let event = events[0];
    assert_eq!(event["version"], 3, "{body}");
    assert_eq!(
        event["services"],
        serde_json::json!(["cat-shipping"]),
        "{body}"
    );
    assert_eq!(event["schemaOverride"], false, "{body}");
    let listed = match &event["schema"] {
        serde_json::Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    assert_eq!(
        canonical(&listed).unwrap(),
        canonical(&schema::event::<Shipped>().unwrap().schema).unwrap(),
        "the hub keeps the generated schema"
    );
    consumer.shutdown().await;
}

#[tokio::test]
async fn a_request_for_a_version_nobody_serves_is_no_handler_with_the_hubs_exact_text() {
    require_docker!();
    let hub = hub_with(Default::default()).await;
    let seen = Seen::default();
    let orders = serve_v2(&hub, "cat-orders", &seen).await;
    let sender = sender_app(&hub).await;
    registered(&orders).await;
    registered(&sender).await;

    let error = sender
        .commands()
        .send(
            &PlaceOrderV1 {
                order_id: "lonely".into(),
            },
            SendOptions::default(),
        )
        .await
        .err()
        .expect("nobody serves version 1");
    const TEXT: &str =
        "no handler for cat.PlaceOrder (payload 1, response 1); live: (payload 2, response 2)";
    match &error {
        MessagingError::NoHandler { type_name, detail } => {
            assert_eq!(type_name, "cat.PlaceOrder");
            assert_eq!(detail.as_deref(), Some(TEXT), "the hub's own text");
        }
        other => panic!("{other:?}"),
    }
    assert!(
        error.to_string().contains("live: (payload 2, response 2)"),
        "{error}"
    );
    // The served version still answers.
    let ok = sender
        .commands()
        .send(
            &PlaceOrderV2 {
                order_id: "ok".into(),
                quantity: 1,
            },
            SendOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(ok.order_id, "v2:ok");
    orders.shutdown().await;
    sender.shutdown().await;
}

/// The library's own registration is what the hub judged above: the contracts `start()` declares
/// are the ones `contracts_of` builds, with no help from a test-only helper.
#[test]
fn the_contracts_the_hub_judged_are_the_ones_the_library_builds() {
    let mut registry = HandlerRegistry::new();
    registry.command_handler::<PlaceOrderV2, _, _>(|_, _| async {
        Ok(ReceiptV2 {
            order_id: String::new(),
            total: 0,
        })
    });
    let declared = contracts_of(&registry, &Default::default(), &[]).unwrap();
    assert_eq!(declared.contracts.len(), 1);
    assert_eq!(
        (
            declared.contracts[0].payload_version,
            declared.contracts[0].response_version
        ),
        (2, 2)
    );
}
