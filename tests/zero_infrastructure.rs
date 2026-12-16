//! The zero-infrastructure mode (feature `testing`): a service's messaging on the in-memory
//! event store and message store (`testing::InMemoryStores`), with no container: an event
//! published to it is handled, what its handlers publish is read back, a failing record becomes a
//! dead letter. (The startup warnings are pinned in `tests/store_required.rs`.)
#![cfg(feature = "testing")]

mod support;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use snodra_messaging::MessageSchema;
use snodra_messaging::processors::EventOptions;
use snodra_messaging::store::DeadLetterReason;
use snodra_messaging::testing::InMemoryStores;
use snodra_messaging::{Event, MessagingError, SendOptions, SnodraMessaging, message_type};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct OrderPlaced {
    order: String,
}
message_type!(OrderPlaced, "zero.OrderPlaced");
impl Event for OrderPlaced {}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct OrderConfirmed {
    order: String,
}
message_type!(OrderConfirmed, "zero.OrderConfirmed");
impl Event for OrderConfirmed {}

const WITHIN: Duration = Duration::from_secs(10);

/// An event published to the service is handled once; what the handler publishes in its
/// transaction is read back, and so is a record its handler fails on, as a dead letter.
#[tokio::test]
async fn a_service_runs_on_the_in_memory_stores() {
    let stores = InMemoryStores::new();
    let mut config = stores.config("zero");
    config.consumer_max_attempts = 2;
    let builder = stores.install(SnodraMessaging::builder(config).await.unwrap());
    let events = builder.events();
    let handled: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = Arc::clone(&handled);
    let app = builder
        .event_handler::<OrderPlaced, _, _>(move |e, ctx| {
            let (events, seen) = (events.clone(), Arc::clone(&seen));
            async move {
                if e.order.starts_with("poison") {
                    return Err(MessagingError::RetryableExternal("cannot place it".into()));
                }
                seen.lock().unwrap().push(e.order.clone());
                let mut tx = ctx.tx.lock().await;
                events
                    .publish_in(
                        &OrderConfirmed {
                            order: e.order.clone(),
                        },
                        Some(&e.order),
                        &mut tx,
                    )
                    .await
            }
        })
        .start()
        .await
        .unwrap();

    let placed = stores
        .publish(
            &OrderPlaced {
                order: "o-1".into(),
            },
            Some("o-1"),
        )
        .await
        .unwrap();
    let confirmed = stores
        .wait_published::<OrderConfirmed>(1, WITHIN)
        .await
        .unwrap();
    assert_eq!(
        confirmed,
        [OrderConfirmed {
            order: "o-1".into()
        }]
    );
    assert!(stores.processed(&placed), "the handler's marker");
    assert!(!stores.processed("no-such-event"));
    assert_eq!(
        stores.published::<OrderPlaced>(),
        [],
        "what the test published is not the service's"
    );

    stores
        .publish(
            &OrderPlaced {
                order: "poison-1".into(),
            },
            Some("poison-1"),
        )
        .await
        .unwrap();
    let letters = stores.wait_dead_letters(1, WITHIN).await.unwrap();
    assert_eq!(letters[0].reason, DeadLetterReason::HandlerFailed);
    assert_eq!(letters[0].event_type.as_deref(), Some("zero.OrderPlaced"));
    assert_eq!(letters[0].key.as_deref(), Some("poison-1"));
    assert_eq!(*handled.lock().unwrap(), ["o-1"], "each handled once");
    app.shutdown().await;
}

/// Every processor's subscription is `<prefix>.<processor>`, `default` included: the prefix is
/// `events_subscription_prefix` (`SNODRA_EVENTS_SUBSCRIPTION_PREFIX`) when set, else the
/// service name, as before.
#[tokio::test]
async fn the_subscription_prefix_names_the_subscriptions() {
    async fn subscriptions(prefix: Option<&str>) -> Vec<(String, String)> {
        let stores = InMemoryStores::new();
        let mut config = stores.config("orders-service");
        config.events_subscription_prefix = prefix.map(str::to_string);
        let app = stores
            .install(SnodraMessaging::builder(config).await.unwrap())
            .event_handler::<OrderPlaced, _, _>(|_, _| async { Ok(()) })
            .event_handler_with::<OrderPlaced, _, _>(
                EventOptions::new().processing_group("billing"),
                |_, _| async { Ok(()) },
            )
            .start()
            .await
            .unwrap();
        let mut names: Vec<(String, String)> = app
            .processors()
            .into_iter()
            .map(|p| (p.name, p.subscription))
            .collect();
        names.sort();
        app.shutdown().await;
        names
    }
    let pair = |p: &str, s: &str| (p.to_string(), s.to_string());
    assert_eq!(
        subscriptions(None).await,
        [
            pair("billing", "orders-service.billing"),
            pair("default", "orders-service.default"),
        ],
        "unset: the service name"
    );
    assert_eq!(
        subscriptions(Some("orders-v2")).await,
        [
            pair("billing", "orders-v2.billing"),
            pair("default", "orders-v2.default"),
        ]
    );
}

/// Waiting for what never comes ends with an error naming it, after the time given.
#[tokio::test(start_paused = true)]
async fn waiting_for_what_never_comes_ends() {
    let stores = InMemoryStores::new();
    let missing = stores
        .wait_published::<OrderConfirmed>(1, Duration::from_secs(5))
        .await
        .unwrap_err();
    assert!(
        missing.to_string().contains("zero.OrderConfirmed"),
        "{missing}"
    );
    assert!(
        stores
            .wait_dead_letters(1, Duration::from_secs(5))
            .await
            .is_err()
    );
}

/// The relay publishes an append at once (the store wakes it), not at its next poll; its
/// listener goes with it.
#[tokio::test]
async fn an_event_is_relayed_without_waiting_for_the_poll() {
    let stores = InMemoryStores::new();
    let mut config = stores.config("zero");
    config.outbox_poll_interval = Duration::from_secs(600);
    let builder = stores.install(SnodraMessaging::builder(config).await.unwrap());
    let events = builder.events();
    let app = builder.start().await.unwrap();
    assert_eq!(stores.store().append_listeners(), 1, "the relay listens");
    let confirmed = |order: &str| OrderConfirmed {
        order: order.into(),
    };
    // The first may go out with the relay's first poll; the second only through the wake-up
    // (the next poll is 10 minutes away).
    for (n, order) in ["o-1", "o-2"].into_iter().enumerate() {
        events
            .publish(&confirmed(order), Some(order))
            .await
            .unwrap();
        let relayed = stores
            .wait_published::<OrderConfirmed>(n + 1, Duration::from_secs(5))
            .await
            .unwrap();
        assert_eq!(relayed[n], confirmed(order));
    }
    app.shutdown().await;
    assert_eq!(
        stores.store().append_listeners(),
        0,
        "no listener outlives its relay"
    );
}

/// The application's clock is tokio's: on paused time a saga's deadline an hour away fires when
/// an hour passes, not before.
#[tokio::test(start_paused = true)]
async fn paused_time_moves_the_applications_clock() {
    #[derive(Default, Serialize, Deserialize, MessageSchema)]
    struct Timed {
        order: String,
    }
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(stores.config("zero"))
                .await
                .unwrap(),
        )
        .saga::<Timed>("zero.Timed", |saga| {
            saga.start_on::<OrderPlaced>(
                "order",
                |e| Some(e.order.clone()),
                |s, e, ctx| {
                    s.order = e.order.clone();
                    ctx.deadlines()
                        .schedule(Duration::from_secs(3600), "timeout", None::<&()>)?;
                    Ok(())
                },
            )
            .on_deadline::<serde::de::IgnoredAny>("timeout", |s, _, ctx| {
                ctx.publish(
                    &OrderConfirmed {
                        order: s.order.clone(),
                    },
                    None,
                )?;
                ctx.end();
                Ok(())
            })
        })
        .start()
        .await
        .unwrap();
    stores
        .publish(
            &OrderPlaced {
                order: "o-1".into(),
            },
            Some("o-1"),
        )
        .await
        .unwrap();
    tokio::time::timeout(WITHIN, async {
        while stores.store().contents().deadlines.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the saga's deadline is scheduled");
    tokio::time::sleep(Duration::from_secs(3000)).await;
    assert!(
        stores.published::<OrderConfirmed>().is_empty(),
        "not before the hour"
    );
    tokio::time::sleep(Duration::from_secs(700)).await;
    let fired = stores
        .wait_published::<OrderConfirmed>(1, WITHIN)
        .await
        .unwrap();
    assert_eq!(
        fired,
        [OrderConfirmed {
            order: "o-1".into()
        }]
    );
    app.shutdown().await;
}

/// With the hub turned off, nothing connects, and a command nobody here handles fails at once as
/// no handler (permanent: no hub will ever bring an owner, so it is not retried even with a
/// policy).
#[tokio::test]
async fn without_a_hub_a_command_nobody_handles_is_no_handler_at_once() {
    let logs = support::logs::Captured::default();
    let _guard = logs.install();
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(stores.config("zero"))
                .await
                .unwrap(),
        )
        .start()
        .await
        .unwrap();
    let started = std::time::Instant::now();
    let refused = app
        .commands()
        .send(
            &PlaceOrder {
                order: "o-1".into(),
            },
            SendOptions {
                retry: Some(snodra_messaging::RetryPolicy {
                    max_attempts: 5,
                    initial_backoff: Duration::from_millis(300),
                    ..Default::default()
                }),
                ..SendOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(&refused, MessagingError::NoHandler { type_name, detail: None } if type_name == "zero.PlaceOrder"),
        "{refused:?}"
    );
    assert_eq!(
        refused.to_string(),
        "No handler registered for 'zero.PlaceOrder'"
    );
    assert!(started.elapsed() < Duration::from_secs(1), "at once");
    // The builder's sender says the same before the start, with no handler registered yet.
    let builder = SnodraMessaging::builder(stores.config("zero"))
        .await
        .unwrap();
    let early = builder
        .commands()
        .send(
            &PlaceOrder {
                order: "o-2".into(),
            },
            SendOptions::default(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(early, MessagingError::NoHandler { .. }),
        "{early:?}"
    );
    assert!(!app.await_hub(Duration::from_millis(300)).await);
    app.shutdown().await;
    assert!(
        !logs.text().contains("127.0.0.1:1"),
        "nothing dials the hub address:\n{}",
        logs.text()
    );
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct PlaceOrder {
    order: String,
}
message_type!(PlaceOrder, "zero.PlaceOrder");
impl snodra_messaging::Command for PlaceOrder {
    type Reply = ();
}

/// With the hub turned off, waiting for it answers `false` at once rather than at the timeout.
#[tokio::test]
async fn awaiting_a_hub_that_is_off_answers_false_at_once() {
    let stores = InMemoryStores::new();
    let app = stores
        .install(
            SnodraMessaging::builder(stores.config("zero"))
                .await
                .unwrap(),
        )
        .start()
        .await
        .unwrap();
    let started = std::time::Instant::now();
    assert!(!app.await_hub(Duration::from_secs(30)).await);
    assert!(!app.await_registered(Duration::from_secs(30)).await.unwrap());
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "answered after {:?}",
        started.elapsed()
    );
    app.shutdown().await;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct Ship {
    order: String,
}
message_type!(Ship, "zero.Ship");
impl snodra_messaging::Command for Ship {
    type Reply = ();
}

/// The refusal of a service without a hub that should route everything through a hub: it names
/// both settings.
fn names_both_settings(e: &MessagingError) -> bool {
    let m = e.to_string();
    [
        "hub_enabled",
        "SNODRA_SERVER_ENABLED",
        "hub_always_route_through_hub",
        "always_route_through_hub(true)",
        "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB",
    ]
    .iter()
    .all(|name| m.contains(name))
}

/// With the hub turned off, routing everything through a hub cannot be done: the service does
/// not start, whether the setting is in the configuration or given to the builder.
#[tokio::test]
async fn with_the_hub_off_always_routing_through_the_hub_is_refused_at_startup() {
    let stores = InMemoryStores::new();
    let mut config = stores.config("zero");
    config.hub_always_route_through_hub = true;
    let refused = SnodraMessaging::builder(config).await.err().unwrap();
    assert!(names_both_settings(&refused), "{refused}");

    let refused = stores
        .install(
            SnodraMessaging::builder(stores.config("zero"))
                .await
                .unwrap(),
        )
        .always_route_through_hub(true)
        .start()
        .await
        .err()
        .unwrap();
    assert!(names_both_settings(&refused), "{refused}");
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct Stock {
    item: String,
}
message_type!(Stock, "zero.Stock");
impl snodra_messaging::Query for Stock {
    type Reply = u32;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct Everywhere {}
message_type!(Everywhere, "zero.Everywhere");
impl snodra_messaging::Query for Everywhere {
    type Reply = u32;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct Nobody {}
message_type!(Nobody, "zero.Nobody");
impl snodra_messaging::Query for Nobody {
    type Reply = u32;
}

/// With the hub turned off, the service answers its own types in-process: a command, a query, a
/// shared query (no hub can spread it, the instance's own answer is the answer), and a command a
/// saga sends to a type it handles; a type nobody here handles fails at once, sent nowhere.
#[tokio::test]
async fn with_the_hub_off_own_types_are_answered_in_process() {
    #[derive(Default, Serialize, Deserialize, MessageSchema)]
    struct Shipping {
        order: String,
    }
    let stores = InMemoryStores::new();
    let shipped: Arc<Mutex<Vec<String>>> = Arc::default();
    let seen = Arc::clone(&shipped);
    let app = stores
        .install(
            SnodraMessaging::builder(stores.config("zero"))
                .await
                .unwrap(),
        )
        .command_handler::<Ship, _, _>(move |c, _| {
            let seen = Arc::clone(&seen);
            async move {
                seen.lock().unwrap().push(c.order);
                Ok(())
            }
        })
        .query_handler::<Stock, _, _>(|q, _| async move { Ok(q.item.len() as u32) })
        .shared_query_handler::<Everywhere, _, _>(|_, _| async move { Ok(42) })
        .saga::<Shipping>("zero.Shipping", |saga| {
            saga.start_on::<OrderPlaced>(
                "order",
                |e| Some(e.order.clone()),
                |s, e, ctx| {
                    s.order = e.order.clone();
                    ctx.send(
                        &Ship {
                            order: e.order.clone(),
                        },
                        None,
                    )?;
                    ctx.end();
                    Ok(())
                },
            )
        })
        .start()
        .await
        .unwrap();
    app.commands()
        .send(
            &Ship {
                order: "direct".into(),
            },
            SendOptions::default(),
        )
        .await
        .unwrap();
    let stock: u32 = app
        .queries()
        .send(
            &Stock {
                item: "chair".into(),
            },
            SendOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(stock, 5);
    let shared: u32 = app
        .queries()
        .send(&Everywhere {}, SendOptions::default())
        .await
        .unwrap();
    assert_eq!(shared, 42, "the instance's own answer");
    stores
        .publish(
            &OrderPlaced {
                order: "o-9".into(),
            },
            Some("o-9"),
        )
        .await
        .unwrap();
    tokio::time::timeout(WITHIN, async {
        while shipped.lock().unwrap().len() < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("both delivered");
    assert_eq!(*shipped.lock().unwrap(), ["direct", "o-9"]);

    let started = std::time::Instant::now();
    let e = app
        .queries()
        .send(&Nobody {}, SendOptions::default())
        .await
        .unwrap_err();
    assert!(
        matches!(&e, MessagingError::NoHandler { type_name, detail: None } if type_name == "zero.Nobody"),
        "{e:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(1), "at once");
    app.shutdown().await;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct Export {}
message_type!(Export, "zero.Export");
impl snodra_messaging::StreamingQuery for Export {
    type Item = u32;
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, MessageSchema)]
struct Watch {}
message_type!(Watch, "zero.Watch");
impl snodra_messaging::SubscriptionQuery for Watch {
    type Initial = u32;
    type Update = u32;
}

/// With the hub turned off, a scatter-gather, a stream and a subscription need a hub, also of a
/// type the service handles itself: each fails at once with `HubUnavailable` naming the setting,
/// and no handler runs.
#[tokio::test]
async fn with_the_hub_off_a_gather_a_stream_and_a_subscription_need_a_hub() {
    use futures::StreamExt;
    use snodra_messaging::hub::{ScatterOptions, StreamOptions, SubscriptionOptions};
    let stores = InMemoryStores::new();
    let ran: Arc<Mutex<u32>> = Arc::default();
    let (r1, r2, r3) = (Arc::clone(&ran), Arc::clone(&ran), Arc::clone(&ran));
    let app = stores
        .install(
            SnodraMessaging::builder(stores.config("zero"))
                .await
                .unwrap(),
        )
        .shared_query_handler::<Everywhere, _, _>(move |_, _| {
            *r1.lock().unwrap() += 1;
            async move { Ok(42) }
        })
        .streaming_query_handler::<Export, _, _, _>(move |_, _| {
            *r2.lock().unwrap() += 1;
            async move { Ok(futures::stream::iter([Ok(1u32)])) }
        })
        .subscription_query_handler::<Watch, _, _>(move |_, _| {
            *r3.lock().unwrap() += 1;
            async move { Ok(1) }
        })
        .start()
        .await
        .unwrap();
    let needs_hub = |e: &MessagingError| matches!(e, MessagingError::HubUnavailable(why) if why.contains("SNODRA_SERVER_ENABLED"));
    let started = std::time::Instant::now();
    let e = app
        .queries()
        .scatter_gather(&Everywhere {}, ScatterOptions::default())
        .await
        .err()
        .unwrap();
    assert!(needs_hub(&e), "{e:?}");
    let parts: Vec<_> = app
        .queries()
        .scatter_gather_stream(&Everywhere {}, ScatterOptions::default())
        .collect()
        .await;
    assert!(
        matches!(parts.as_slice(), [Err(e)] if needs_hub(e)),
        "{parts:?}"
    );
    let e = app
        .queries()
        .stream(&Export {}, StreamOptions::default())
        .await
        .err()
        .unwrap();
    assert!(needs_hub(&e), "{e:?}");
    let e = app
        .queries()
        .subscribe(&Watch {}, SubscriptionOptions::default())
        .await
        .err()
        .unwrap();
    assert!(needs_hub(&e), "{e:?}");
    assert!(started.elapsed() < Duration::from_secs(1), "at once");
    assert_eq!(*ran.lock().unwrap(), 0, "no handler ran");
    app.shutdown().await;
}
