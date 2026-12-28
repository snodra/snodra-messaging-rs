//! The broker `SNODRA_KAFKA_TEST_FLAVOUR` names starts and carries a record there and back, and
//! refuses an offset commit from outside a group while the group has a member (the reset relies
//! on that refusal; the add-on's own member check runs before it, so the kit alone never reaches
//! the broker's).

use std::time::{Duration, Instant};

use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer};
use rdkafka::error::{KafkaError, RDKafkaErrorCode};
use rdkafka::message::{Header, Headers, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::{Message, Offset, TopicPartitionList};

#[path = "support/broker.rs"]
mod broker;

use broker::{Flavour, parse_flavour, split_image};

async fn create_topic(bootstrap: &str, topic: &str, partitions: i32) {
    broker::create_topics(bootstrap, &[(topic, partitions)]).await
}

fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", uuid::Uuid::new_v4().simple())
}

#[test]
fn the_flavour_variable_names_apache_or_redpanda_and_nothing_else() {
    assert_eq!(parse_flavour(None), Ok(Flavour::Apache));
    assert_eq!(parse_flavour(Some("")), Ok(Flavour::Apache));
    assert_eq!(parse_flavour(Some("apache")), Ok(Flavour::Apache));
    assert_eq!(parse_flavour(Some("redpanda")), Ok(Flavour::Redpanda));
    let unknown = parse_flavour(Some("confluent")).unwrap_err();
    assert!(
        unknown.contains("confluent") && unknown.contains("apache or redpanda"),
        "{unknown}"
    );
}

/// Prints the broker the environment selects, the line `kafka-compat` reports (run it with
/// `--nocapture`).
#[test]
fn the_selected_broker_is_printed() {
    let (flavour, image) = broker::selected();
    println!("kafka-compat-broker: {} {image}", flavour.name());
}

#[test]
fn an_image_reference_splits_into_name_and_tag() {
    assert_eq!(
        split_image("apache/kafka-native:3.8.0"),
        ("apache/kafka-native".into(), "3.8.0".into())
    );
    assert_eq!(
        split_image(broker::APACHE_IMAGE),
        (
            "apache/kafka@sha256".into(),
            "76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b".into()
        )
    );
    assert_eq!(
        split_image(broker::REDPANDA_IMAGE),
        (
            "redpandadata/redpanda".into(),
            "v26.3.2@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd"
                .into()
        )
    );
    for image in [
        broker::APACHE_IMAGE,
        broker::REDPANDA_IMAGE,
        "apache/kafka:4.4.0",
        "localhost:5000/kafka:1@sha256:ab",
    ] {
        let (name, tag) = split_image(image);
        assert_eq!(format!("{name}:{tag}"), image);
    }
    assert_eq!(
        split_image("localhost:5000/kafka"),
        ("localhost:5000/kafka".into(), "latest".into())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_selected_broker_starts_and_a_record_goes_there_and_back() {
    let kafka = broker::kafka().await;
    let (flavour, image) = broker::selected();
    assert_eq!(kafka.flavour, flavour);
    assert_eq!(kafka.image, image);
    let inspected = std::process::Command::new("docker")
        .args(["inspect", "-f", "{{.Config.Image}}", kafka.container.id()])
        .output()
        .expect("docker inspect");
    let running = String::from_utf8_lossy(&inspected.stdout)
        .trim()
        .to_string();
    assert_eq!(running, image, "the container runs the selected image");
    eprintln!("kafka flavour {} image {running}", flavour.name());

    let topic = unique("round-trip");
    create_topic(&kafka.bootstrap, &topic, 1).await;
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &kafka.bootstrap)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("message.timeout.ms", "20000")
        .create()
        .unwrap();
    producer
        .send(
            FutureRecord::to(&topic)
                .key("k")
                .payload("hello")
                .timestamp(1_700_000_000_000)
                .headers(OwnedHeaders::new().insert(Header {
                    key: "type",
                    value: Some("t.Hello"),
                })),
            Duration::from_secs(20),
        )
        .await
        .map_err(|(e, _)| e)
        .unwrap();

    let bootstrap = kafka.bootstrap.clone();
    tokio::task::spawn_blocking(move || {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", unique("round-trip"))
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .create()
            .unwrap();
        consumer.subscribe(&[&topic]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        let message = loop {
            assert!(Instant::now() < deadline, "no record within 30 s");
            match consumer.poll(Duration::from_millis(200)) {
                Some(Ok(m)) => break m.detach(),
                Some(Err(e)) => eprintln!("poll: {e}"),
                None => {}
            }
        };
        assert_eq!(message.key(), Some(b"k".as_slice()));
        assert_eq!(message.payload(), Some(b"hello".as_slice()));
        assert_eq!(message.timestamp().to_millis(), Some(1_700_000_000_000));
        let headers = message.headers().expect("headers");
        assert_eq!(headers.get(0).key, "type");
        assert_eq!(headers.get(0).value, Some(b"t.Hello".as_slice()));
    })
    .await
    .unwrap();
}

#[test]
fn only_transient_create_topic_errors_are_retried() {
    use rdkafka::types::RDKafkaErrorCode::*;
    for code in [
        OperationTimedOut,
        RequestTimedOut,
        MessageTimedOut,
        NetworkException,
        NotController,
        LeaderNotAvailable,
        BrokerNotAvailable,
        CoordinatorLoadInProgress,
        BrokerTransportFailure,
        AllBrokersDown,
    ] {
        assert!(
            broker::transient_create_error(code),
            "{code:?} is transient"
        );
    }
    for code in [
        InvalidReplicationFactor,
        PolicyViolation,
        InvalidTopic,
        InvalidPartitions,
        InvalidConfig,
        TopicAuthorizationFailed,
        TopicAlreadyExists,
    ] {
        assert!(
            !broker::transient_create_error(code),
            "{code:?} is permanent"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_permanent_create_topic_error_fails_at_once_naming_the_topic_and_the_code() {
    let kafka = broker::kafka().await;
    let topic = unique("three-replicas");
    let started = Instant::now();
    // Three replicas on a one-node broker: refused, and refused again on every retry.
    let refused = broker::try_create_topics(&kafka.bootstrap, &[(&topic, 1)], 3)
        .await
        .expect_err("a one-node broker refuses three replicas");
    eprintln!("refused: {refused}");
    assert!(
        refused.contains(&topic) && refused.contains("InvalidReplicationFactor"),
        "{refused}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(30),
        "failed at once, not after the retry deadline: {:?}",
        started.elapsed()
    );
    // The same topic with one replica is created, and creating it again is accepted.
    broker::create_topics(&kafka.bootstrap, &[(&topic, 1)]).await;
    broker::create_topics(&kafka.bootstrap, &[(&topic, 1)]).await;
    // Asked again with another partition count, the existing topic is not taken as created.
    let mismatch = broker::try_create_topics(&kafka.bootstrap, &[(&topic, 3)], 1)
        .await
        .expect_err("an existing topic with 1 partition is not the 3 asked for");
    assert!(
        mismatch.contains(&topic) && mismatch.contains("1 partitions, not 3"),
        "{mismatch}"
    );
}

/// A commit from an assign-only consumer of the group (what the add-on's reset sends).
fn outside_commit(
    bootstrap: &str,
    group: &str,
    topic: &str,
    offset: i64,
) -> Result<(), KafkaError> {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, 0, Offset::Offset(offset))
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        match c.commit(&tpl, CommitMode::Sync) {
            // A fresh broker may still be loading the group coordinator.
            Err(KafkaError::ConsumerCommit(
                RDKafkaErrorCode::CoordinatorLoadInProgress
                | RDKafkaErrorCode::CoordinatorNotAvailable
                | RDKafkaErrorCode::NotCoordinator,
            )) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(200)),
            other => return other,
        }
    }
}

fn committed(bootstrap: &str, group: &str, topic: &str) -> Offset {
    let c: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .set("group.id", group)
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(topic, 0);
    c.committed_offsets(tpl, Duration::from_secs(10))
        .unwrap()
        .find_partition(topic, 0)
        .unwrap()
        .offset()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_broker_refuses_an_outside_offset_commit_while_the_group_has_a_member() {
    let kafka = broker::kafka().await;
    let topic = unique("refusal");
    create_topic(&kafka.bootstrap, &topic, 1).await;
    let bootstrap = kafka.bootstrap.clone();
    tokio::task::spawn_blocking(move || {
        let group = unique("refusal");
        let member: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &bootstrap)
            .set("group.id", &group)
            .set("enable.auto.commit", "false")
            .set("partition.assignment.strategy", "range")
            .create()
            .unwrap();
        member.subscribe(&[&topic]).unwrap();
        let deadline = Instant::now() + Duration::from_secs(30);
        while member.assignment().unwrap().count() == 0 {
            assert!(Instant::now() < deadline, "the member got no partition");
            member.poll(Duration::from_millis(100));
        }

        let refused = outside_commit(&bootstrap, &group, &topic, 5);
        eprintln!("outside commit while a member reads: {refused:?}");
        assert!(
            matches!(
                refused,
                Err(KafkaError::ConsumerCommit(
                    RDKafkaErrorCode::UnknownMemberId
                        | RDKafkaErrorCode::IllegalGeneration
                        | RDKafkaErrorCode::RebalanceInProgress
                ))
            ),
            "the broker refuses the commit while the group has a member: {refused:?}"
        );
        assert_eq!(committed(&bootstrap, &group, &topic), Offset::Invalid);

        member.unsubscribe();
        drop(member);
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match outside_commit(&bootstrap, &group, &topic, 5) {
                Ok(()) => break,
                Err(e) => {
                    // The member's leave can take a moment to reach the coordinator.
                    assert!(
                        Instant::now() < deadline,
                        "the empty group still refuses: {e}"
                    );
                    std::thread::sleep(Duration::from_millis(200));
                }
            }
        }
        assert_eq!(committed(&bootstrap, &group, &topic), Offset::Offset(5));
    })
    .await
    .unwrap();
}
