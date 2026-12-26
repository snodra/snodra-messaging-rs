//! Hub notices (`ServerMessage.notice`): each one is logged at `warn` once per (kind, type,
//! payload version, response version, event) per stream session, counted in
//! `snodra.hub.client.notices{kind,type}` and handed to every `on_notice` callback off the read
//! loop; an unknown kind is `unknown`, a panicking callback is logged and the stream goes on, and a
//! notice before the `RegisterAck` is handled the same way. Against the in-process fake hub.
mod support;

use std::sync::{Arc, Mutex};
use std::time::{Duration, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use snodra_messaging::metrics::HUB_CLIENT_NOTICES;
use snodra_messaging::proto::{self, ServerMessage, server_message};
use snodra_messaging::{
    Command, Config, MessageSchema, Notice, NoticeKind, SnodraMessaging, SnodraMessagingBuilder,
    message_type,
};
use support::fake_hub::FakeHub;
use support::logs::Captured;
use support::metrics::TestMeter;

#[derive(Serialize, Deserialize, MessageSchema)]
struct Ping {}
message_type!(Ping, "notice.Ping");
impl Command for Ping {
    type Reply = ();
}

fn config(hub: &FakeHub) -> Config {
    let mut c = Config::new("svc-notices", &hub.address());
    c.reconnect_backoff_min = Duration::from_millis(50);
    c.reconnect_backoff_max = Duration::from_millis(200);
    c
}

async fn builder(hub: &FakeHub, meter: &TestMeter) -> SnodraMessagingBuilder {
    SnodraMessaging::builder_with_meter(config(hub), meter.meter())
        .await
        .unwrap()
        .command_handler::<Ping, _, _>(|_, _| async { Ok(()) })
}

/// A callback that keeps every notice it hears.
fn collecting() -> (
    Arc<Mutex<Vec<Notice>>>,
    impl Fn(&Notice) + Send + Sync + 'static,
) {
    let heard = Arc::new(Mutex::new(Vec::new()));
    let keep = Arc::clone(&heard);
    (heard, move |n: &Notice| {
        keep.lock().unwrap().push(n.clone())
    })
}

fn notice(kind: i32, type_name: &str, payload_version: u32, message: &str) -> ServerMessage {
    ServerMessage {
        message: Some(server_message::Message::Notice(proto::Notice {
            kind,
            r#type: type_name.into(),
            payload_version,
            response_version: 1,
            event: false,
            message: message.into(),
            retire_at_ms: 0,
        })),
    }
}

const DEPRECATED: i32 = proto::NoticeKind::Deprecated as i32;

async fn eventually(what: &str, mut check: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !check().await {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

fn warnings_for(captured: &Captured, contract: &str) -> usize {
    captured
        .lines()
        .iter()
        .filter(|l| l.contains("WARN") && l.contains(&format!("notice for {contract}")))
        .count()
}

#[tokio::test]
async fn notice_is_logged_counted_and_passed_to_callback() {
    let captured = Captured::default();
    let _logs = captured.install();
    let hub = FakeHub::start().await;
    let meter = TestMeter::new();
    let (heard, keep) = collecting();
    let app = builder(&hub, &meter)
        .await
        .on_notice(keep)
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    hub.send_to_clients(ServerMessage {
        message: Some(server_message::Message::Notice(proto::Notice {
            kind: DEPRECATED,
            r#type: "orders.PlaceOrder".into(),
            payload_version: 1,
            response_version: 2,
            event: false,
            message: "use orders.PlaceOrder v2".into(),
            retire_at_ms: 1_800_000_000_000,
        })),
    })
    .await;
    eventually("the callback hears it", async || {
        heard.lock().unwrap().len() == 1
    })
    .await;
    let n = heard.lock().unwrap()[0].clone();
    assert_eq!(
        n,
        Notice {
            kind: NoticeKind::Deprecated,
            type_name: "orders.PlaceOrder".into(),
            payload_version: 1,
            response_version: 2,
            event: false,
            message: "use orders.PlaceOrder v2".into(),
            retire_at: Some(UNIX_EPOCH + Duration::from_millis(1_800_000_000_000)),
            hub_id: "fake-hub".into(),
        }
    );
    assert_eq!(
        meter.value(
            HUB_CLIENT_NOTICES,
            &[("kind", "deprecated"), ("type", "orders.PlaceOrder")]
        ),
        Some(1.0)
    );
    let line = captured
        .lines()
        .into_iter()
        .find(|l| l.contains("notice for orders.PlaceOrder v1 (response v2)"))
        .unwrap_or_else(|| panic!("no log line: {}", captured.text()));
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains("sent a deprecated notice"), "{line}");
    assert!(line.contains("fake-hub"), "{line}");
    assert!(line.contains("deprecated"), "{line}");
    assert!(line.contains("use orders.PlaceOrder v2"), "{line}");
    assert!(line.contains("2027-01-15T08:00:00.000Z"), "{line}");

    // An event contract: no response version.
    hub.send_to_clients(ServerMessage {
        message: Some(server_message::Message::Notice(proto::Notice {
            kind: proto::NoticeKind::Incompatible as i32,
            r#type: "orders.OrderPlaced".into(),
            payload_version: 3,
            response_version: 0,
            event: true,
            message: "breaks BACKWARD".into(),
            retire_at_ms: 0,
        })),
    })
    .await;
    eventually("the event notice", async || {
        heard.lock().unwrap().len() == 2
    })
    .await;
    let n = heard.lock().unwrap()[1].clone();
    assert_eq!(
        (n.kind, n.event, n.retire_at),
        (NoticeKind::Incompatible, true, None)
    );
    assert_eq!(warnings_for(&captured, "event orders.OrderPlaced v3"), 1);
    assert!(
        captured
            .lines()
            .iter()
            .any(|l| l.contains("sent an incompatible notice for event orders.OrderPlaced v3")),
        "{}",
        captured.text()
    );
    assert_eq!(
        meter.value(
            HUB_CLIENT_NOTICES,
            &[("kind", "incompatible"), ("type", "orders.OrderPlaced")]
        ),
        Some(1.0)
    );
    app.shutdown().await;
}

#[tokio::test]
async fn notice_logged_once_per_contract_per_session() {
    let captured = Captured::default();
    let _logs = captured.install();
    let hub = FakeHub::start().await;
    let meter = TestMeter::new();
    let (heard, keep) = collecting();
    let app = builder(&hub, &meter)
        .await
        .on_notice(keep)
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    for _ in 0..3 {
        hub.send_to_clients(notice(DEPRECATED, "orders.Find", 1, "deprecated"))
            .await;
    }
    // Another payload version is another contract.
    hub.send_to_clients(notice(DEPRECATED, "orders.Find", 2, "deprecated"))
        .await;
    eventually("four notices heard", async || {
        heard.lock().unwrap().len() == 4
    })
    .await;
    assert_eq!(warnings_for(&captured, "orders.Find v1 (response v1)"), 1);
    assert_eq!(warnings_for(&captured, "orders.Find v2 (response v1)"), 1);
    assert_eq!(
        meter.value(
            HUB_CLIENT_NOTICES,
            &[("kind", "deprecated"), ("type", "orders.Find")]
        ),
        Some(4.0),
        "every notice is counted"
    );

    // A new stream session logs it again.
    hub.drop_streams();
    eventually("a second stream", async || hub.streams() == 2).await;
    assert!(app.await_hub(Duration::from_secs(5)).await);
    eventually("the old stream gone from the hub", async || {
        hub.connected_clients().await == 1
    })
    .await;
    hub.send_to_clients(notice(DEPRECATED, "orders.Find", 1, "deprecated"))
        .await;
    eventually("the notice of the new session", async || {
        heard.lock().unwrap().len() == 5
    })
    .await;
    assert_eq!(warnings_for(&captured, "orders.Find v1 (response v1)"), 2);
    app.shutdown().await;
}

#[tokio::test]
async fn unknown_notice_kind_is_counted_as_unknown() {
    let captured = Captured::default();
    let _logs = captured.install();
    let hub = FakeHub::start().await;
    let meter = TestMeter::new();
    let (heard, keep) = collecting();
    let app = builder(&hub, &meter)
        .await
        .on_notice(keep)
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    // A kind a later hub added, and none at all.
    hub.send_to_clients(notice(7, "orders.Later", 1, "something new"))
        .await;
    hub.send_to_clients(notice(0, "orders.Later", 1, "unspecified"))
        .await;
    eventually("both heard", async || heard.lock().unwrap().len() == 2).await;
    assert!(
        heard
            .lock()
            .unwrap()
            .iter()
            .all(|n| n.kind == NoticeKind::Unknown)
    );
    assert_eq!(
        meter.value(
            HUB_CLIENT_NOTICES,
            &[("kind", "unknown"), ("type", "orders.Later")]
        ),
        Some(2.0)
    );
    assert!(
        captured
            .lines()
            .iter()
            .any(|l| l.contains("WARN") && l.contains("unknown notice for orders.Later v1")),
        "{}",
        captured.text()
    );
    // Never a closed stream.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hub.streams(), 1);
    assert!(app.await_hub(Duration::from_millis(10)).await);
    app.shutdown().await;
}

#[tokio::test]
async fn notice_callback_failure_does_not_break_the_stream() {
    let captured = Captured::default();
    let _logs = captured.install();
    let hub = FakeHub::start().await;
    let meter = TestMeter::new();
    let (heard, keep) = collecting();
    let app = builder(&hub, &meter)
        .await
        .on_notice(|n: &Notice| panic!("callback broke on {}", n.type_name))
        .on_notice(keep)
        .start()
        .await
        .unwrap();
    assert!(app.await_hub(Duration::from_secs(5)).await);
    hub.send_to_clients(notice(DEPRECATED, "orders.First", 1, "old"))
        .await;
    hub.send_to_clients(notice(DEPRECATED, "orders.Second", 1, "old"))
        .await;
    eventually("the second callback hears both", async || {
        heard.lock().unwrap().len() == 2
    })
    .await;
    eventually("the panic is logged", async || {
        captured
            .lines()
            .iter()
            .filter(|l| l.contains("WARN") && l.contains("callback broke on orders."))
            .count()
            == 2
    })
    .await;
    // The stream still serves requests.
    hub.send_to_clients(ServerMessage {
        message: Some(server_message::Message::Request(proto::Request {
            id: "r-1".into(),
            kind: proto::RequestKind::Command as i32,
            r#type: "notice.Ping".into(),
            payload: b"{}".to_vec(),
            ..Default::default()
        })),
    })
    .await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !hub.replies().await.iter().any(|r| r.request_id == "r-1") {
        assert!(tokio::time::Instant::now() < deadline, "no reply");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // And later notices still reach the callbacks.
    hub.send_to_clients(notice(DEPRECATED, "orders.Third", 1, "old"))
        .await;
    eventually("a third notice", async || heard.lock().unwrap().len() == 3).await;
    assert_eq!(hub.streams(), 1);
    app.shutdown().await;
}

#[tokio::test]
async fn a_notice_before_the_register_ack_is_handled_the_same_way() {
    let captured = Captured::default();
    let _logs = captured.install();
    let hub = FakeHub::start().await;
    hub.set_ack_delay(Duration::from_millis(500));
    let meter = TestMeter::new();
    let (heard, keep) = collecting();
    let app = builder(&hub, &meter)
        .await
        .on_notice(keep)
        .start()
        .await
        .unwrap();
    eventually("the stream is open", async || hub.streams() == 1).await;
    eventually("the Register arrived", async || {
        !hub.registers().await.is_empty()
    })
    .await;
    assert!(app.hub_ids().is_empty(), "not acknowledged yet");
    hub.send_to_clients(notice(DEPRECATED, "orders.Early", 1, "early"))
        .await;
    eventually("heard before the ack", async || {
        heard.lock().unwrap().len() == 1
    })
    .await;
    let n = heard.lock().unwrap()[0].clone();
    let target = hub.address().trim_start_matches("static://").to_string();
    assert_eq!(
        n.hub_id, target,
        "the target stands for the hub before its ack"
    );
    assert_eq!(warnings_for(&captured, "orders.Early v1 (response v1)"), 1);
    assert_eq!(
        meter.value(
            HUB_CLIENT_NOTICES,
            &[("kind", "deprecated"), ("type", "orders.Early")]
        ),
        Some(1.0)
    );
    assert!(app.await_hub(Duration::from_secs(5)).await);
    app.shutdown().await;
}
