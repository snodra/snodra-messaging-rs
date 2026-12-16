//! The schema versions of requests and events: both request headers on every request in every mode
//! (unary, scatter-gather, streaming, subscription, in-process) and through the saga relay, always
//! explicit; the reserved names; the one function that decides the response version, its parity
//! with the contract; the version of a published event, of a saga-published one and of an external
//! one; and the consumer's rule for another version (skipped, acknowledged, counted, never a dead
//! letter), the bounded log, and the dead-letter retry.
#![cfg(feature = "testing")]

mod support;

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use snodra_messaging::hub::{
    HubConnection, HubSettings, Inbound, ScatterOptions, SendOptions, Sender, StreamOptions,
    SubscriptionOptions,
};
use snodra_messaging::processors::EventOptions;
use snodra_messaging::proto::{self, ServerMessage, reply, server_message};
use snodra_messaging::schema;
use snodra_messaging::versions::{
    PAYLOAD_VERSION_HEADER, RESPONSE_VERSION_HEADER, RequestVersions, header_version, parse_version,
};
use snodra_messaging::{
    Command, MessageSchema, MessagingError, Query, StreamingQuery, SubscriptionQuery, message_type,
};
use support::fake_hub::FakeHub;
use tokio::sync::mpsc;

// ---- the messages -----------------------------------------------------------------------------

#[derive(Serialize, Deserialize, MessageSchema)]
struct Reply2 {
    n: u32,
}
message_type!(Reply2, "v.Reply2", version = 2);

#[derive(Serialize, Deserialize, MessageSchema)]
struct Item5 {
    n: u32,
}
message_type!(Item5, "v.Item5", version = 5);

#[derive(Serialize, Deserialize, MessageSchema)]
struct Plain {
    n: u32,
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Update9 {
    n: u32,
}
message_type!(Update9, "v.Update9", version = 9);

#[derive(Serialize, Deserialize, MessageSchema)]
struct Place {}
message_type!(Place, "v.Place", version = 3);
impl Command for Place {
    type Reply = Reply2;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Find {}
message_type!(Find, "v.Find", version = 4);
impl Query for Find {
    type Reply = Reply2;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Export {}
message_type!(Export, "v.Export", version = 6);
impl StreamingQuery for Export {
    type Item = Item5;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Watch {}
message_type!(Watch, "v.Watch", version = 7);
impl SubscriptionQuery for Watch {
    type Initial = Reply2;
    type Update = Update9;
}

#[derive(Serialize, Deserialize, MessageSchema)]
struct Quiet {}
message_type!(Quiet, "v.Quiet");
impl Command for Quiet {
    type Reply = ();
}

// ---- the shapes of a reply: one function decides ------------------------------------------------

macro_rules! shape {
    ($name:ident, $wire:literal, $reply:ty) => {
        #[derive(Serialize, Deserialize, MessageSchema)]
        struct $name {}
        message_type!($name, $wire, version = 11);
        impl Query for $name {
            type Reply = $reply;
        }
    };
}

shape!(AsNamed, "v.s.Named", Reply2);
shape!(AsOption, "v.s.Option", Option<Reply2>);
shape!(AsBox, "v.s.Box", Box<Reply2>);
shape!(AsNested, "v.s.Nested", Option<Box<Option<Reply2>>>);
shape!(AsPlain, "v.s.Plain", Plain);
shape!(AsUnit, "v.s.Unit", ());
shape!(AsList, "v.s.List", Vec<Reply2>);
shape!(AsText, "v.s.Text", String);
shape!(AsOptionPlain, "v.s.OptionPlain", Option<Plain>);

/// The contract's response version and the request header's are the same function's: they agree
/// for every reply shape.
#[test]
fn the_response_version_of_the_contract_and_of_the_header_agree_for_every_reply_shape() {
    fn agree<Q: Query>(expected: u32) {
        let from_contract = schema::query_response::<Q>().unwrap().version;
        let from_header = RequestVersions::of::<Q, Q::Reply>().unwrap();
        assert_eq!(from_contract, expected, "{}", Q::TYPE);
        assert_eq!(from_header.response, expected, "{}", Q::TYPE);
        assert_eq!(from_header.payload, 11, "{}", Q::TYPE);
    }
    agree::<AsNamed>(2);
    agree::<AsOption>(2);
    agree::<AsBox>(2);
    agree::<AsNested>(2);
    agree::<AsPlain>(1);
    agree::<AsUnit>(1);
    agree::<AsList>(1);
    agree::<AsText>(1);
    agree::<AsOptionPlain>(1);
    // Arc and Rc hold the identity too (they cannot be reply types, serde needs `rc` for Arc and
    // Rc is not Send).
    assert_eq!(
        schema::response_version::<std::sync::Arc<Reply2>>().unwrap(),
        2
    );
    assert_eq!(schema::response_version::<Rc<Reply2>>().unwrap(), 2);
    // A stream item and a subscription's initial type decide it the same way.
    assert_eq!(
        schema::streaming_response::<Export>().unwrap().version,
        RequestVersions::of::<Export, <Export as StreamingQuery>::Item>()
            .unwrap()
            .response
    );
    assert_eq!(
        schema::subscription_response::<Watch>().unwrap().version,
        RequestVersions::of::<Watch, <Watch as SubscriptionQuery>::Initial>()
            .unwrap()
            .response
    );
}

// ---- the sender ---------------------------------------------------------------------------------

fn reply_with(req: &proto::Request, payload: &str) -> ServerMessage {
    ServerMessage {
        message: Some(server_message::Message::Reply(proto::Reply {
            request_id: req.id.clone(),
            result: Some(reply::Result::Payload(payload.as_bytes().to_vec())),
        })),
    }
}

async fn sender_on(hub: &FakeHub) -> (Arc<Sender>, Arc<HubConnection>) {
    let (tx, mut rx) = mpsc::channel::<Inbound>(64);
    let settings = HubSettings {
        address: hub.address(),
        backoff_min: Duration::from_millis(50),
        backoff_max: Duration::from_millis(500),
        ..HubSettings::default()
    };
    let conn = HubConnection::new(settings, "svc".into(), uuid::Uuid::new_v4().to_string(), tx)
        .expect("valid hub settings");
    conn.start();
    assert!(conn.await_registered(Duration::from_secs(5)).await);
    let sender = Sender::with_settings(Arc::clone(&conn), Default::default());
    let forward = Arc::clone(&sender);
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            forward.on_inbound(msg);
        }
    });
    (sender, conn)
}

fn versions_of(request: &proto::Request) -> (String, String) {
    (
        request.headers[PAYLOAD_VERSION_HEADER].clone(),
        request.headers[RESPONSE_VERSION_HEADER].clone(),
    )
}

fn pair(payload: &str, response: &str) -> (String, String) {
    (payload.to_string(), response.to_string())
}

#[tokio::test]
async fn a_command_and_a_query_carry_both_versions() {
    let hub = FakeHub::start().await.without_catalogue();
    hub.set_responder(|req| {
        Some(reply_with(
            &req,
            if req.r#type == "v.Quiet" {
                "{}"
            } else {
                r#"{"n":1}"#
            },
        ))
    })
    .await;
    let (sender, conn) = sender_on(&hub).await;
    sender
        .commands()
        .send(&Place {}, SendOptions::default())
        .await
        .unwrap();
    sender
        .queries()
        .send(&Find {}, SendOptions::default())
        .await
        .unwrap();
    // A reply with no version of its own is 1; the header is still explicit.
    sender
        .commands()
        .send(&Quiet {}, SendOptions::default())
        .await
        .unwrap();
    let sent = hub.requests().await;
    assert_eq!(versions_of(&sent[0]), pair("3", "2"));
    assert_eq!(versions_of(&sent[1]), pair("4", "2"));
    assert_eq!(versions_of(&sent[2]), pair("1", "1"));
    conn.shutdown().await;
}

#[tokio::test]
async fn scatter_gather_streaming_and_subscription_carry_both_versions() {
    let hub = FakeHub::start().await.without_catalogue();
    hub.set_responder(|req| Some(reply_with(&req, r#"{"n":1}"#)))
        .await;
    let (sender, conn) = sender_on(&hub).await;
    // Nobody serves them: the requests are written, and recorded by the hub, before they fail.
    let _ = sender
        .queries()
        .scatter_gather(&Find {}, ScatterOptions::default())
        .await;
    let _ = sender
        .queries()
        .stream(&Export {}, StreamOptions::default())
        .await;
    let _ = sender
        .queries()
        .subscribe(&Watch {}, SubscriptionOptions::default())
        .await;
    let sent = hub.requests().await;
    let of = |wire: &str, mode: proto::RequestMode| {
        sent.iter()
            .find(|r| r.r#type == wire && r.mode == mode as i32)
            .unwrap_or_else(|| panic!("no {wire} request in mode {mode:?}"))
    };
    assert_eq!(
        versions_of(of("v.Find", proto::RequestMode::ScatterGather)),
        pair("4", "2")
    );
    assert_eq!(
        versions_of(of("v.Export", proto::RequestMode::Streaming)),
        pair("6", "5"),
        "the item type's version"
    );
    assert_eq!(
        versions_of(of("v.Watch", proto::RequestMode::Subscription)),
        pair("7", "2"),
        "the initial type's version"
    );
    conn.shutdown().await;
}

#[tokio::test]
async fn the_scatter_gather_stream_carries_both_versions() {
    let hub = FakeHub::start().await.without_catalogue();
    let (sender, conn) = sender_on(&hub).await;
    let mut parts = std::pin::pin!(
        sender
            .queries()
            .scatter_gather_stream(&Find {}, ScatterOptions::default())
    );
    let _ = parts.next().await;
    let sent = hub.requests().await;
    assert_eq!(
        versions_of(sent.iter().find(|r| r.r#type == "v.Find").unwrap()),
        pair("4", "2")
    );
    conn.shutdown().await;
}

#[tokio::test]
async fn a_user_header_named_like_a_version_header_is_refused_as_reserved_in_any_letter_case() {
    let hub = FakeHub::start().await.without_catalogue();
    hub.set_responder(|req| Some(reply_with(&req, r#"{"n":1}"#)))
        .await;
    let (sender, conn) = sender_on(&hub).await;
    for name in [
        "snodra-schema-version",
        "Snodra-Schema-Version",
        "SNODRA-RESPONSE-SCHEMA-VERSION",
        "snodra-Response-Schema-version",
    ] {
        let options = SendOptions {
            headers: HashMap::from([(name.to_string(), "9".to_string())]),
            ..SendOptions::default()
        };
        for error in [
            sender
                .commands()
                .send(&Place {}, options.clone())
                .await
                .err(),
            sender.queries().send(&Find {}, options.clone()).await.err(),
            match sender
                .send_raw(
                    "v.Place",
                    b"{}".to_vec(),
                    options.clone(),
                    RequestVersions::default(),
                )
                .await
            {
                snodra_messaging::saga::RawOutcome::Permanent(_, m) => {
                    Some(MessagingError::InvalidMessage(m))
                }
                other => panic!("{other:?}"),
            },
        ] {
            let text = error
                .unwrap_or_else(|| panic!("{name} was accepted"))
                .to_string();
            assert!(
                text.contains(name) && text.contains("set by the library"),
                "{text}"
            );
        }
    }
    assert!(
        hub.requests().await.is_empty(),
        "refused before anything is sent, never silently overwritten"
    );
    conn.shutdown().await;
}

#[tokio::test]
async fn the_library_never_sends_a_user_value_in_place_of_its_version() {
    let hub = FakeHub::start().await.without_catalogue();
    hub.set_responder(|req| Some(reply_with(&req, r#"{"n":1}"#)))
        .await;
    let (sender, conn) = sender_on(&hub).await;
    let options = SendOptions {
        headers: HashMap::from([("x-other".to_string(), "kept".to_string())]),
        ..SendOptions::default()
    };
    sender.commands().send(&Place {}, options).await.unwrap();
    let sent = hub.requests().await;
    assert_eq!(sent[0].headers["x-other"], "kept");
    assert_eq!(versions_of(&sent[0]), pair("3", "2"));
    conn.shutdown().await;
}

// ---- the parser ----------------------------------------------------------------------------------

#[test]
fn an_absent_header_reads_one_and_a_malformed_one_is_not_a_version() {
    assert_eq!(header_version(None), Some(1));
    assert_eq!(header_version(Some("12")), Some(12));
    for bad in [
        "0",
        "01",
        "+1",
        "-1",
        " 1",
        "1.5",
        "1e3",
        "x",
        "",
        "4294967296",
    ] {
        assert_eq!(header_version(Some(bad)), None, "{bad:?}");
    }
    assert_eq!(parse_version("4294967295"), Some(u32::MAX));
}

// ---- the in-process path ---------------------------------------------------------------------------

use snodra_messaging::testing::InMemoryStores;
use snodra_messaging::{Config, Event, MessageContext, SnodraMessaging};

fn local_config(hub: &FakeHub, service: &str) -> Config {
    let mut c = Config::new(service, &hub.address());
    c.reconnect_backoff_min = Duration::from_millis(50);
    c
}

/// A request this instance handles itself is answered by its own handler, without the hub, with the
/// same two headers the hub path sends.
#[tokio::test]
async fn the_in_process_path_carries_both_versions_too() {
    let hub = FakeHub::start().await.without_catalogue();
    type Handled = Vec<(String, HashMap<String, String>)>;
    let seen: Arc<std::sync::Mutex<Handled>> = Arc::default();
    let stores = InMemoryStores::new();
    let (a, b) = (Arc::clone(&seen), Arc::clone(&seen));
    let app = stores
        .install(
            SnodraMessaging::builder(local_config(&hub, "svc-local"))
                .await
                .unwrap(),
        )
        .command_handler::<Place, _, _>(move |_, ctx: MessageContext| {
            let a = Arc::clone(&a);
            async move {
                a.lock().unwrap().push(("place".into(), ctx.headers));
                Ok(Reply2 { n: 1 })
            }
        })
        .query_handler::<Find, _, _>(move |_, ctx: MessageContext| {
            let b = Arc::clone(&b);
            async move {
                b.lock().unwrap().push(("find".into(), ctx.headers));
                Ok(Reply2 { n: 1 })
            }
        })
        .start()
        .await
        .unwrap();
    app.commands()
        .send(&Place {}, SendOptions::default())
        .await
        .unwrap();
    app.queries()
        .send(&Find {}, SendOptions::default())
        .await
        .unwrap();
    assert!(hub.requests().await.is_empty(), "answered in-process");
    let seen = seen.lock().unwrap().clone();
    let get =
        |which: &str, name: &str| seen.iter().find(|(w, _)| w == which).unwrap().1[name].clone();
    assert_eq!(get("place", PAYLOAD_VERSION_HEADER), "3");
    assert_eq!(get("place", RESPONSE_VERSION_HEADER), "2");
    assert_eq!(get("find", PAYLOAD_VERSION_HEADER), "4");
    assert_eq!(get("find", RESPONSE_VERSION_HEADER), "2");
    // And the reserved names are refused on the local path too.
    let refused = app
        .commands()
        .send(
            &Place {},
            SendOptions {
                headers: HashMap::from([("Snodra-Schema-Version".into(), "9".into())]),
                ..SendOptions::default()
            },
        )
        .await
        .err()
        .expect("the reserved header is refused");
    assert!(
        matches!(refused, MessagingError::InvalidMessage(_)),
        "{refused:?}"
    );
    app.shutdown().await;
}

// ---- events: published, consumed ---------------------------------------------------------------------

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct Ticked {
    n: u32,
}
message_type!(Ticked, "v.Ticked", version = 2);
impl Event for Ticked {}

/// The same wire type, as an older publisher writes it.
#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct TickedV1 {
    n: u32,
}
message_type!(TickedV1, "v.Ticked");
impl Event for TickedV1 {}

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct Plainly {
    n: u32,
}
message_type!(Plainly, "v.Plainly");
impl Event for Plainly {}

#[tokio::test]
async fn a_published_event_carries_its_version_always_explicit() {
    let stores = InMemoryStores::new();
    let entry =
        snodra_messaging::events::new_outbox_entry(&Ticked { n: 1 }, None, None, 1).unwrap();
    assert_eq!(entry.headers[PAYLOAD_VERSION_HEADER], "2");
    let entry =
        snodra_messaging::events::new_outbox_entry(&Plainly { n: 1 }, None, None, 1).unwrap();
    assert_eq!(
        entry.headers[PAYLOAD_VERSION_HEADER], "1",
        "explicit also for 1"
    );
    // On the event store, next to the seven standard headers, which stay seven.
    assert_eq!(snodra_messaging::event_store::headers::ALL.len(), 7);
    assert!(!snodra_messaging::event_store::headers::ALL.contains(&PAYLOAD_VERSION_HEADER));
    let id = stores.publish(&Ticked { n: 1 }, None).await.unwrap();
    let delivered = stores
        .event_store()
        .events(&stores.config("x").events_source)
        .into_iter()
        .find(|d| d.headers.get("id") == Some(&id))
        .unwrap();
    assert_eq!(delivered.headers[PAYLOAD_VERSION_HEADER], "2");
}

/// What a consumer saw, for one processor.
#[derive(Default)]
struct Seen {
    default: Mutex<Vec<u32>>,
    audit: Mutex<Vec<u32>>,
}

use std::sync::Mutex;

async fn consumer_app(
    stores: &InMemoryStores,
    seen: &Arc<Seen>,
    meter: &support::metrics::TestMeter,
) -> SnodraMessaging {
    let mut config = stores.config("v-consumer");
    config.consumer_max_attempts = 2;
    let (d, a) = (Arc::clone(seen), Arc::clone(seen));
    stores
        .install(
            SnodraMessaging::builder_with_meter(config, meter.meter())
                .await
                .unwrap(),
        )
        .event_handler::<Ticked, _, _>(move |e, _| {
            let d = Arc::clone(&d);
            async move {
                d.default.lock().unwrap().push(e.n);
                Ok(())
            }
        })
        .event_handler_with::<Ticked, _, _>(
            EventOptions::new().processing_group("audit"),
            move |e, _| {
                let a = Arc::clone(&a);
                async move {
                    a.audit.lock().unwrap().push(e.n);
                    Ok(())
                }
            },
        )
        .start()
        .await
        .unwrap()
}

async fn eventually<F: FnMut() -> bool>(what: &str, mut check: F) {
    let started = std::time::Instant::now();
    while !check() {
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "timed out: {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Publishes a record of `type_name` the way a library does, with the version header `version`
/// (`None`: no header, as an event from before versions).
async fn publish_raw(
    stores: &InMemoryStores,
    type_name: &str,
    n: u32,
    version: Option<&str>,
) -> String {
    let id = uuid::Uuid::new_v4().to_string();
    let mut headers = HashMap::from([
        ("type".to_string(), type_name.to_string()),
        ("id".to_string(), id.clone()),
        ("correlationId".to_string(), id.clone()),
        ("source".to_string(), "other-service".to_string()),
    ]);
    if let Some(v) = version {
        headers.insert(PAYLOAD_VERSION_HEADER.to_string(), v.to_string());
    }
    use snodra_messaging::event_store::{EventStore, OutgoingEvent};
    stores
        .event_store()
        .publish(&OutgoingEvent {
            source: stores.config("x").events_source,
            id: id.clone(),
            type_name: type_name.to_string(),
            key: None,
            headers,
            payload: format!(r#"{{"n":{n}}}"#).into_bytes(),
        })
        .await
        .unwrap();
    id
}

/// A record of another version is skipped and acknowledged: no handler runs, nothing is retried
/// and nothing is dead-lettered, the processor's position advances (the record after it is
/// handled), and it counts as skipped.
#[tokio::test]
async fn a_record_of_another_version_is_skipped_acknowledged_and_not_dead_lettered() {
    let stores = InMemoryStores::new();
    let seen = Arc::new(Seen::default());
    let meter = support::metrics::TestMeter::new();
    let app = consumer_app(&stores, &seen, &meter).await;
    publish_raw(&stores, "v.Ticked", 1, Some("1")).await; // an older publisher
    publish_raw(&stores, "v.Ticked", 2, Some("3")).await; // a newer one
    publish_raw(&stores, "v.Ticked", 3, Some("2")).await; // the consumed version
    eventually("the version this service consumes was handled", || {
        seen.default.lock().unwrap().contains(&3)
    })
    .await;
    eventually("the other processor handled it too", || {
        seen.audit.lock().unwrap().contains(&3)
    })
    .await;
    assert_eq!(*seen.default.lock().unwrap(), [3]);
    assert_eq!(*seen.audit.lock().unwrap(), [3]);
    assert!(
        stores.dead_letters().await.unwrap().is_empty(),
        "never a dead letter"
    );
    // Counted in the existing metric, per processor: two records skipped by each.
    eventually("both skips are counted", || {
        ["default", "audit"].iter().all(|p| {
            meter
                .value(
                    "snodra.events.consumed",
                    &[
                        ("processor", p),
                        ("type", "v.Ticked"),
                        ("outcome", "skipped"),
                    ],
                )
                .is_some_and(|v| v >= 2.0)
        })
    })
    .await;
    for p in app.processors() {
        assert_eq!(p.failed_total, 0, "{}", p.name);
    }
    app.shutdown().await;
}

#[tokio::test]
async fn an_absent_header_reads_as_version_one() {
    let stores = InMemoryStores::new();
    let handled: Arc<Mutex<Vec<u32>>> = Arc::default();
    let h = Arc::clone(&handled);
    let app = stores
        .install(
            SnodraMessaging::builder(stores.config("v-absent"))
                .await
                .unwrap(),
        )
        .event_handler::<Plainly, _, _>(move |e, _| {
            let h = Arc::clone(&h);
            async move {
                h.lock().unwrap().push(e.n);
                Ok(())
            }
        })
        .start()
        .await
        .unwrap();
    publish_raw(&stores, "v.Plainly", 1, None).await; // no header: version 1, which is consumed
    publish_raw(&stores, "v.Plainly", 2, Some("2")).await; // skipped
    publish_raw(&stores, "v.Plainly", 3, Some("1")).await;
    eventually("both version-1 records were handled", || {
        handled.lock().unwrap().len() >= 2
    })
    .await;
    assert_eq!(*handled.lock().unwrap(), [1, 3]);
    assert!(stores.dead_letters().await.unwrap().is_empty());
    app.shutdown().await;
}

#[tokio::test]
async fn a_malformed_header_is_an_invalid_record_and_goes_the_invalid_record_path() {
    let stores = InMemoryStores::new();
    let handled: Arc<Mutex<Vec<u32>>> = Arc::default();
    let h = Arc::clone(&handled);
    let app = stores
        .install(
            SnodraMessaging::builder(stores.config("v-bad"))
                .await
                .unwrap(),
        )
        .event_handler::<Plainly, _, _>(move |e, _| {
            let h = Arc::clone(&h);
            async move {
                h.lock().unwrap().push(e.n);
                Ok(())
            }
        })
        .start()
        .await
        .unwrap();
    for (n, bad) in [(1, "0"), (2, "01"), (3, "x"), (4, "4294967296"), (5, "-1")] {
        publish_raw(&stores, "v.Plainly", n, Some(bad)).await;
    }
    publish_raw(&stores, "v.Plainly", 6, Some("1")).await;
    let letters = stores
        .wait_dead_letters(5, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(letters.len(), 5);
    assert!(
        letters
            .iter()
            .all(|l| l.reason == snodra_messaging::store::DeadLetterReason::Invalid),
        "{letters:?}"
    );
    eventually("the good record after them was handled", || {
        handled.lock().unwrap().contains(&6)
    })
    .await;
    assert_eq!(*handled.lock().unwrap(), [6]);
    app.shutdown().await;
}

/// The order is the type, then the interest, then the version, then the payload: a type nobody
/// handles is skipped whatever its version header says, and a record of another version is skipped
/// before its payload is looked at.
#[test]
fn the_consumers_order_is_type_interest_version_payload() {
    use snodra_messaging::events::{RecordDisposition, classify_versioned};
    let headers = |type_name: &str, version: Option<&str>| {
        let mut h = HashMap::from([("type".to_string(), type_name.to_string())]);
        if let Some(v) = version {
            h.insert(PAYLOAD_VERSION_HEADER.to_string(), v.to_string());
        }
        h
    };
    let classify = |h: &HashMap<String, String>, payload: &[u8]| {
        classify_versioned(
            h,
            payload,
            "s",
            "0",
            "1",
            |t| t == "v.E",
            |t| (t == "v.E").then_some(2),
        )
    };
    // A type nobody handles: the version is never read.
    assert_eq!(
        classify(&headers("v.Other", Some("garbage")), b"{}"),
        RecordDisposition::Skip("no handler for this type")
    );
    // Another version: skipped before the payload (here not even JSON) is looked at.
    assert!(matches!(
        classify(&headers("v.E", Some("3")), b"not json"),
        RecordDisposition::SkipVersion {
            version: 3,
            consumes: 2,
            ..
        }
    ));
    // The consumed version, then the payload.
    assert_eq!(
        classify(&headers("v.E", Some("2")), b"not json"),
        RecordDisposition::Skip("payload is not a JSON object")
    );
    assert!(matches!(
        classify(&headers("v.E", Some("2")), b"{}"),
        RecordDisposition::Handle { .. }
    ));
    // Absent reads 1 (not the 2 consumed here), malformed is invalid.
    assert!(matches!(
        classify(&headers("v.E", None), b"{}"),
        RecordDisposition::SkipVersion {
            version: 1,
            consumes: 2,
            ..
        }
    ));
    assert_eq!(
        classify(&headers("v.E", Some("2.0")), b"{}"),
        RecordDisposition::Skip("snodra-schema-version header is not a version")
    );
}

// ---- a saga consumes the version of its event class ------------------------------------------------

#[derive(Clone, Serialize, Deserialize, MessageSchema)]
struct SagaIn {
    n: u32,
}
message_type!(SagaIn, "v.SagaIn", version = 3);
impl Event for SagaIn {}

#[derive(Default, Serialize, Deserialize, MessageSchema)]
#[serde(default)]
struct Counter {
    seen: Vec<u32>,
}

#[tokio::test]
async fn a_saga_skips_a_record_of_another_version_too() {
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(stores.config("v-saga"))
                .await
                .unwrap(),
        )
        .saga::<Counter>("v.Counter", |d| {
            d.start_on::<SagaIn>(
                "n",
                |e| Some(e.n.to_string()),
                |s, e, _| {
                    s.seen.push(e.n);
                    Ok(())
                },
            )
        })
        .start()
        .await
        .unwrap();
    publish_raw(&stores, "v.SagaIn", 1, Some("1")).await;
    publish_raw(&stores, "v.SagaIn", 2, Some("3")).await;
    publish_raw(&stores, "v.SagaIn", 3, None).await;
    eventually("the version-3 record started a saga", || {
        stores
            .store()
            .contents()
            .sagas
            .iter()
            .any(|s| s.state.contains("[2]"))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let sagas = stores.store().contents().sagas;
    assert_eq!(sagas.len(), 1, "only the consumed version: {sagas:?}");
    assert!(stores.dead_letters().await.unwrap().is_empty());
    app.shutdown().await;
}

// ---- partner sources and the webhook ingress -------------------------------------------------------------

use snodra_messaging::event_store::{
    EventStore, Subscription, SubscriptionSpec, memory::MemoryEventStore,
};
use snodra_messaging::external::{
    ExternalEventIngress, ExternalRecord, ExternalSourceProvider, ExternalSources, IngressResult,
    TranslatedEvent, Translator,
};

/// A partner source read from an in-memory event store.
struct MemorySource {
    events: MemoryEventStore,
    source: String,
}

impl ExternalSourceProvider for MemorySource {
    fn source(&self) -> &str {
        &self.source
    }
    fn subscription(&self) -> &str {
        "v.partner"
    }
    fn subscribe(
        &self,
    ) -> futures::future::BoxFuture<
        '_,
        Result<Box<dyn Subscription>, snodra_messaging::event_store::EventStoreError>,
    > {
        self.events.subscribe(SubscriptionSpec {
            name: "v.partner".into(),
            source: self.source.clone(),
        })
    }
}

/// A partner record is translated into the version of the event type (whatever header it carried),
/// and a handler that consumes another version of the type does not get it.
#[tokio::test]
async fn a_partner_source_overwrites_the_version_and_skips_another_one() {
    use snodra_messaging::event_store::OutgoingEvent;
    let partner = MemoryEventStore::default();
    let stores = InMemoryStores::new();
    let consumed: Arc<Mutex<Vec<(u32, String)>>> = Arc::default();
    let c = Arc::clone(&consumed);
    let mut registry = snodra_messaging::hub::HandlerRegistry::new();
    registry.event_handler::<Ticked, _, _>(move |e, ctx| {
        let c = Arc::clone(&c);
        async move {
            c.lock()
                .unwrap()
                .push((e.n, ctx.message.headers[PAYLOAD_VERSION_HEADER].clone()));
            Ok(())
        }
    });
    let dispatcher = Arc::new(snodra_messaging::events::LocalEventDispatcher::new(
        Some(Arc::new(stores.store().clone())),
        Arc::new(registry),
        Arc::new(snodra_messaging::events::NoSagas),
    ));
    // The translator turns each record into a `Ticked` (version 2) or a `TickedV1` (version 1).
    let translator: Translator = Arc::new(|record: &ExternalRecord| {
        let n: u32 = serde_json::from_slice::<serde_json::Value>(&record.payload).unwrap()["n"]
            .as_u64()
            .unwrap() as u32;
        Ok(Some(if n.is_multiple_of(2) {
            TranslatedEvent::new(&Ticked { n }, Some(format!("k{n}")))?
        } else {
            TranslatedEvent::new(&TickedV1 { n }, Some(format!("k{n}")))?
        }))
    });
    let sources = ExternalSources::new(
        vec![snodra_messaging::external::sources::SourceRegistration {
            name: "partner".into(),
            provider: Arc::new(MemorySource {
                events: partner.clone(),
                source: "partner.ticks".into(),
            }),
            translator,
        }],
        dispatcher,
        2,
        Duration::from_millis(10),
    )
    .unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let done = sources.start(cancel.clone());
    for n in [1u32, 2, 3, 4] {
        // The partner's own header must not matter: it says 99 on every record.
        partner
            .publish(&OutgoingEvent {
                source: "partner.ticks".into(),
                id: format!("p{n}"),
                type_name: "ignored".into(),
                key: None,
                headers: HashMap::from([(PAYLOAD_VERSION_HEADER.to_string(), "99".to_string())]),
                payload: format!(r#"{{"n":{n}}}"#).into_bytes(),
            })
            .await
            .unwrap();
    }
    eventually("the even records were handled", || {
        consumed.lock().unwrap().len() >= 2
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        *consumed.lock().unwrap(),
        [(2, "2".to_string()), (4, "2".to_string())],
        "the version of the type the record became, never the partner's 99; the others skipped"
    );
    cancel.cancel();
    let _ = done.await;
}

#[tokio::test]
async fn the_webhook_ingress_overwrites_the_version_and_skips_another_one_rate_limited() {
    let stores = InMemoryStores::new();
    let consumed: Arc<Mutex<Vec<String>>> = Arc::default();
    let c = Arc::clone(&consumed);
    let mut registry = snodra_messaging::hub::HandlerRegistry::new();
    registry.event_handler::<Ticked, _, _>(move |e, ctx| {
        let c = Arc::clone(&c);
        async move {
            c.lock().unwrap().push(format!(
                "{}@{}",
                e.n, ctx.message.headers[PAYLOAD_VERSION_HEADER]
            ));
            Ok(())
        }
    });
    let dispatcher = Arc::new(snodra_messaging::events::LocalEventDispatcher::new(
        Some(Arc::new(stores.store().clone())),
        Arc::new(registry),
        Arc::new(snodra_messaging::events::NoSagas),
    ));
    let ingress = ExternalEventIngress::new(
        Arc::clone(&dispatcher),
        Some(Arc::new(stores.store().clone())),
        snodra_messaging::saga::Clock::system(),
    );
    // The caller's own header is overwritten by the type's version.
    let hostile = HashMap::from([(PAYLOAD_VERSION_HEADER.to_string(), "99".to_string())]);
    assert_eq!(
        ingress
            .accept("hook", "a", &Ticked { n: 1 }, &hostile)
            .await
            .unwrap(),
        IngressResult::Accepted
    );
    assert_eq!(*consumed.lock().unwrap(), ["1@2"]);
    // The other version of the type: accepted (nothing to retry), not handled, no marker.
    for key in ["b", "c", "d"] {
        assert_eq!(
            ingress
                .accept("hook", key, &TickedV1 { n: 7 }, &HashMap::new())
                .await
                .unwrap(),
            IngressResult::Accepted
        );
    }
    assert_eq!(*consumed.lock().unwrap(), ["1@2"]);
    assert!(
        !stores
            .store()
            .contents()
            .processed
            .iter()
            .any(|m| m.id == "ingress:hook:b"),
        "no marker for a skipped event"
    );
    // The rate-limited log is bounded: one key for the three skips of one source and version.
    assert_eq!(dispatcher.skipped_versions().len(), 1);
}

// ---- the bounded log ----------------------------------------------------------------------------------

/// The table of skipped versions is the instance's: a publisher that invents versions cannot grow it
/// past its bound, and the instance says so once.
#[tokio::test]
async fn the_skipped_version_table_is_bounded_per_instance_through_the_dispatcher() {
    let stores = InMemoryStores::new();
    let mut registry = snodra_messaging::hub::HandlerRegistry::new();
    registry.event_handler::<Ticked, _, _>(|_, _| async { Ok(()) });
    let dispatcher = snodra_messaging::events::LocalEventDispatcher::new(
        Some(Arc::new(stores.store().clone())),
        Arc::new(registry),
        Arc::new(snodra_messaging::events::NoSagas),
    );
    for version in 3..(3 + 3000u32) {
        dispatcher.skip_version("default", "v.Ticked", "id", version, 2);
    }
    assert_eq!(
        dispatcher.skipped_versions().len(),
        snodra_messaging::events::MAX_SKIPPED_KEYS
    );
    assert_eq!(snodra_messaging::events::MAX_SKIPPED_KEYS, 1024);
}

// ---- dead-letter retry -------------------------------------------------------------------------------------

use snodra_messaging::processors::{RetryAllResult, RetryResult};
use snodra_messaging::store::MessageStore;

/// An app whose handler of `v.Ticked` (version 2) fails for `n >= 100`, so a failing record is
/// parked as a letter, and the letters can then be retried against what the processor consumes.
async fn app_with_letters(stores: &InMemoryStores) -> (SnodraMessaging, Arc<Mutex<Vec<u32>>>) {
    let mut config = stores.config("v-letters");
    config.consumer_max_attempts = 1;
    let handled: Arc<Mutex<Vec<u32>>> = Arc::default();
    let h = Arc::clone(&handled);
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let f = Arc::clone(&fail);
    let app = stores
        .install(SnodraMessaging::builder(config).await.unwrap())
        .event_handler::<Ticked, _, _>(move |e, _| {
            let (h, f) = (Arc::clone(&h), Arc::clone(&f));
            async move {
                if e.n >= 100 && f.load(std::sync::atomic::Ordering::SeqCst) {
                    return Err(MessagingError::Storage("not now".into()));
                }
                h.lock().unwrap().push(e.n);
                Ok(())
            }
        })
        .start()
        .await
        .unwrap();
    // Park: version 2 (consumed) twice, then letters with the other versions are written straight
    // into the store below.
    publish_raw(stores, "v.Ticked", 100, Some("2")).await;
    publish_raw(stores, "v.Ticked", 101, Some("2")).await;
    stores
        .wait_dead_letters(2, Duration::from_secs(10))
        .await
        .unwrap();
    fail.store(false, std::sync::atomic::Ordering::SeqCst);
    (app, handled)
}

/// Re-writes a parked letter's version header (a letter parked while the processor consumed another
/// version of the type, as after a deploy).
async fn set_letter_version(stores: &InMemoryStores, letter: &str, version: Option<&str>) {
    let dead = stores.store().dead_letters();
    let mut doc = dead.get(letter).await.unwrap().expect("the letter");
    match version {
        Some(v) => {
            doc.headers
                .insert(PAYLOAD_VERSION_HEADER.to_string(), v.to_string());
        }
        None => {
            doc.headers.remove(PAYLOAD_VERSION_HEADER);
        }
    }
    dead.delete(letter).await.unwrap();
    dead.park(&doc).await.unwrap();
}

/// A letter whose record names another version than the one the processor consumes is deleted, not
/// handled; the result is `Skipped`, and the hub's control reply says so.
#[tokio::test]
async fn a_dead_letter_retry_of_another_version_is_deleted_and_skipped() {
    let stores = InMemoryStores::new();
    let (app, handled) = app_with_letters(&stores).await;
    let letters = stores.dead_letters().await.unwrap();
    let (other, same) = (letters[0].id.clone(), letters[1].id.clone());
    set_letter_version(&stores, &other, Some("1")).await;

    let result = app.dead_letters().retry(&other).await.unwrap();
    assert_eq!(
        result,
        RetryResult::Skipped {
            letter_version: 1,
            consumed_version: 2
        }
    );
    assert!(
        stores
            .store()
            .dead_letters()
            .get(&other)
            .await
            .unwrap()
            .is_none(),
        "deleted"
    );
    assert!(
        !handled.lock().unwrap().contains(&100),
        "the handler never ran"
    );

    // The same version is retried as before.
    assert_eq!(
        app.dead_letters().retry(&same).await.unwrap(),
        RetryResult::Retried
    );
    assert_eq!(*handled.lock().unwrap(), [101]);
    app.shutdown().await;
}

#[tokio::test]
async fn the_control_reply_of_a_skipped_retry_is_skipped_with_the_versions() {
    use snodra_messaging::proto::{ControlRequest, control_reply, control_request};
    let stores = InMemoryStores::new();
    let (app, _) = app_with_letters(&stores).await;
    let letter = stores.dead_letters().await.unwrap()[0].id.clone();
    set_letter_version(&stores, &letter, Some("5")).await;
    let reply = app
        .processor_control()
        .handle(ControlRequest {
            control_id: "c1".into(),
            processor: "default".into(),
            action: Some(control_request::Action::DeadLetterRetry(
                proto::DeadLetterRetry { letter_id: letter },
            )),
        })
        .await;
    match reply.result {
        Some(control_reply::Result::Retry(outcome)) => {
            assert_eq!(outcome.result, "Skipped");
            assert_eq!(
                outcome.detail,
                "letter is version 5, the processor consumes version 2"
            );
        }
        other => panic!("{other:?}"),
    }
    app.shutdown().await;
}

#[tokio::test]
async fn retry_all_counts_a_skipped_letter_as_skipped_and_an_absent_header_reads_one() {
    let stores = InMemoryStores::new();
    let (app, handled) = app_with_letters(&stores).await;
    let letters = stores.dead_letters().await.unwrap();
    // 100: no header (version 1, not the 2 consumed): skipped. 101: the consumed version: retried.
    set_letter_version(&stores, &letters[0].id, None).await;
    let result = app.dead_letters().retry_all("default").await.unwrap();
    assert_eq!(
        result,
        RetryAllResult {
            retried: 1,
            failed: 0,
            blocked: 0,
            skipped: 1
        }
    );
    assert_eq!(*handled.lock().unwrap(), [101]);
    assert!(stores.dead_letters().await.unwrap().is_empty());
    app.shutdown().await;
}

#[tokio::test]
async fn a_dead_letter_whose_version_header_is_malformed_is_not_retriable() {
    let stores = InMemoryStores::new();
    let (app, handled) = app_with_letters(&stores).await;
    let letter = stores.dead_letters().await.unwrap()[0].id.clone();
    set_letter_version(&stores, &letter, Some("0")).await;
    assert_eq!(
        app.dead_letters().retry(&letter).await.unwrap(),
        RetryResult::NotRetriable
    );
    assert!(
        stores
            .store()
            .dead_letters()
            .get(&letter)
            .await
            .unwrap()
            .is_some(),
        "kept"
    );
    assert!(handled.lock().unwrap().is_empty());
    app.shutdown().await;
}

// ---- the saga stage's version, built once; a letter that is gone ---------------------------------------

#[tokio::test]
async fn the_saga_runtime_answers_the_version_of_an_event_type_from_a_map_built_once() {
    use snodra_messaging::events::SagaStage;
    let store = support::saga::Store::start().await;
    let runtime = snodra_messaging::saga::SagaRuntime::new(
        vec![
            snodra_messaging::saga::SagaDefinition::<Counter>::new("v.Counter")
                .start_on::<SagaIn>("n", |e| Some(e.n.to_string()), |_, _, _| Ok(()))
                .build()
                .unwrap(),
        ],
        store.ports(),
        snodra_messaging::saga::Clock::system(),
        snodra_messaging::saga::SagaRetry::new(snodra_messaging::RetryPolicy::default()),
        Arc::new(snodra_messaging::saga::NoopSagaMetrics),
    );
    assert_eq!(runtime.event_version("v.SagaIn"), Some(3));
    assert_eq!(runtime.event_version("v.Other"), None);
}

/// A dead-letter store whose `delete` finds nothing: another instance deleted the letter in between.
struct DeleteLosesTheRace(Arc<dyn snodra_messaging::store::DeadLetterStore>);

mod racing {
    use super::DeleteLosesTheRace;
    use futures::future::BoxFuture;
    use snodra_messaging::store::{
        DeadLetter, DeadLetterError, DeadLetterStore, DeadLetterSummary, Parked, StoreError, Tx,
    };
    use std::collections::HashSet;

    impl DeadLetterStore for DeleteLosesTheRace {
        fn park<'a>(&'a self, l: &'a DeadLetter) -> BoxFuture<'a, Result<Parked, StoreError>> {
            self.0.park(l)
        }
        fn head<'a>(
            &'a self,
            p: &'a str,
            k: &'a str,
        ) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
            self.0.head(p, k)
        }
        fn earlier<'a>(
            &'a self,
            p: &'a str,
            k: &'a str,
            pos: &'a str,
        ) -> BoxFuture<'a, Result<Option<String>, StoreError>> {
            self.0.earlier(p, k, pos)
        }
        fn parked_keys<'a>(
            &'a self,
            p: &'a str,
            s: &'a str,
            seg: &'a [String],
        ) -> BoxFuture<'a, Result<HashSet<String>, StoreError>> {
            self.0.parked_keys(p, s, seg)
        }
        fn get<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<Option<DeadLetter>, StoreError>> {
            self.0.get(id)
        }
        fn list<'a>(
            &'a self,
            p: Option<&'a str>,
            l: Option<usize>,
        ) -> BoxFuture<'a, Result<Vec<DeadLetter>, StoreError>> {
            self.0.list(p, l)
        }
        fn summaries<'a>(
            &'a self,
            p: &'a str,
        ) -> BoxFuture<'a, Result<Vec<DeadLetterSummary>, StoreError>> {
            self.0.summaries(p)
        }
        fn count<'a>(&'a self, p: Option<&'a str>) -> BoxFuture<'a, Result<u64, StoreError>> {
            self.0.count(p)
        }
        fn delete<'a>(&'a self, id: &'a str) -> BoxFuture<'a, Result<bool, StoreError>> {
            Box::pin(async move {
                self.0.delete(id).await?; // the other instance's delete wins ...
                Ok(false) // ... so ours finds no letter
            })
        }
        fn delete_in<'a>(
            &'a self,
            tx: &'a mut Tx,
            id: &'a str,
        ) -> BoxFuture<'a, Result<bool, StoreError>> {
            self.0.delete_in(tx, id)
        }
        fn record_failure<'a>(
            &'a self,
            id: &'a str,
            e: &'a DeadLetterError,
            now_ms: i64,
        ) -> BoxFuture<'a, Result<bool, StoreError>> {
            self.0.record_failure(id, e, now_ms)
        }
    }
}

/// A letter another instance deleted while this one retried it is not "skipped": it was not found.
#[tokio::test]
async fn a_skipped_retry_whose_delete_finds_no_letter_answers_not_found() {
    use snodra_messaging::config::DeadLetterMode;
    use snodra_messaging::events::{LocalEventDispatcher, NoSagas};
    use snodra_messaging::processors::DeadLetters;
    let stores = InMemoryStores::new();
    let (app, _) = app_with_letters(&stores).await;
    let letter = stores.dead_letters().await.unwrap()[0].id.clone();
    set_letter_version(&stores, &letter, Some("1")).await;
    let mut registry = snodra_messaging::hub::HandlerRegistry::new();
    registry.event_handler::<Ticked, _, _>(|_, _| async { Ok(()) });
    let dispatcher = Arc::new(LocalEventDispatcher::new(
        Some(Arc::new(stores.store().clone())),
        Arc::new(registry),
        Arc::new(NoSagas),
    ));
    let racing: Arc<dyn snodra_messaging::store::DeadLetterStore> =
        Arc::new(DeleteLosesTheRace(stores.store().dead_letters()));
    let admin = DeadLetters::new(
        Some(racing),
        DeadLetterMode::Collection,
        vec![("default".to_string(), dispatcher)],
    );
    assert_eq!(admin.retry(&letter).await.unwrap(), RetryResult::NotFound);
    app.shutdown().await;
}
