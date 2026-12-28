//! The Kafka broker the tests run against, chosen by `SNODRA_KAFKA_TEST_FLAVOUR` (`apache`, the
//! default, or `redpanda`) and `SNODRA_KAFKA_TEST_IMAGE` (default: the flavour's pinned image).
//! One node, replication factor 1, its Kafka listener advertised to the host port the tests
//! connect to. The core crate's tests use it too: `tests/support/containers.rs` includes this
//! file with `#[path]` and re-exports `kafka` and `KafkaBroker`.
#![allow(dead_code)]

use std::borrow::Cow;
use std::time::Duration;

use testcontainers::core::{ContainerPort, ContainerState, ExecCommand, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, Image, ImageExt, TestcontainersError};
use testcontainers_modules::kafka::apache::{self, Kafka};

/// The image `apache` starts: Apache Kafka 4.4.0 (the JVM image), pinned by digest. A
/// linux/amd64 image: on an arm64 host it runs emulated.
pub const APACHE_IMAGE: &str =
    "apache/kafka@sha256:76af3d0116abbb33b4cd964af410d4921c33d1f663e7a95d5453a9c35a84869b";
/// How long a broker may take to start and log that it is ready (an emulated one included).
pub const STARTUP_TIMEOUT: Duration = Duration::from_secs(180);

/// The image `redpanda` starts.
pub const REDPANDA_IMAGE: &str = "redpandadata/redpanda:v26.3.2@sha256:ba4172f2ca0b196344b96a41e0ce557ddd3fab46523b0724df313ab87886ecdd";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Flavour {
    Apache,
    Redpanda,
}

impl Flavour {
    pub fn name(self) -> &'static str {
        match self {
            Flavour::Apache => "apache",
            Flavour::Redpanda => "redpanda",
        }
    }

    pub fn default_image(self) -> &'static str {
        match self {
            Flavour::Apache => APACHE_IMAGE,
            Flavour::Redpanda => REDPANDA_IMAGE,
        }
    }
}

/// The flavour a value of `SNODRA_KAFKA_TEST_FLAVOUR` names (unset or empty: `apache`).
pub fn parse_flavour(value: Option<&str>) -> Result<Flavour, String> {
    match value.map(str::trim) {
        None | Some("") | Some("apache") => Ok(Flavour::Apache),
        Some("redpanda") => Ok(Flavour::Redpanda),
        Some(other) => Err(format!(
            "SNODRA_KAFKA_TEST_FLAVOUR={other} is not a Kafka test flavour: use apache or redpanda"
        )),
    }
}

/// The flavour and image the environment selects; panics on an unknown flavour.
pub fn selected() -> (Flavour, String) {
    let flavour = parse_flavour(std::env::var("SNODRA_KAFKA_TEST_FLAVOUR").ok().as_deref())
        .unwrap_or_else(|e| panic!("{e}"));
    let image = std::env::var("SNODRA_KAFKA_TEST_IMAGE")
        .ok()
        .filter(|i| !i.trim().is_empty())
        .unwrap_or_else(|| flavour.default_image().to_string());
    (flavour, image)
}

/// `name` and `tag` of an image reference (`name:tag`, `name@digest`, `name:tag@digest`), such
/// that testcontainers' `name:tag` is the reference again, byte for byte: a digest without a tag
/// splits at the digest's own colon (`name@sha256` and the hex).
pub fn split_image(image: &str) -> (String, String) {
    if let Some((named, digest)) = image.split_once('@') {
        let slash = named.rfind('/').map_or(0, |i| i + 1);
        return match named[slash..].rfind(':') {
            Some(i) => (
                named[..slash + i].to_string(),
                format!("{}@{digest}", &named[slash + i + 1..]),
            ),
            None => match digest.split_once(':') {
                Some((algorithm, hex)) => (format!("{named}@{algorithm}"), hex.to_string()),
                None => (image.to_string(), "latest".to_string()),
            },
        };
    }
    let slash = image.rfind('/').map_or(0, |i| i + 1);
    match image[slash..].rfind(':') {
        Some(i) => (
            image[..slash + i].to_string(),
            image[slash + i + 1..].to_string(),
        ),
        None => (image.to_string(), "latest".to_string()),
    }
}

pub enum BrokerContainer {
    Apache(ContainerAsync<Kafka>),
    Redpanda(ContainerAsync<Redpanda>),
}

impl BrokerContainer {
    pub fn id(&self) -> &str {
        match self {
            BrokerContainer::Apache(c) => c.id(),
            BrokerContainer::Redpanda(c) => c.id(),
        }
    }
}

/// A running broker, removed when dropped.
pub struct KafkaBroker {
    pub container: BrokerContainer,
    pub bootstrap: String,
    pub flavour: Flavour,
    pub image: String,
}

/// Starts the broker the environment selects.
pub async fn kafka() -> KafkaBroker {
    let (flavour, image) = selected();
    let (name, tag) = split_image(&image);
    let (container, port) = match flavour {
        Flavour::Apache => {
            let container = start_retrying_port_race("kafka", || {
                Kafka::default()
                    .with_jvm_image()
                    .with_name(name.clone())
                    .with_tag(tag.clone())
                    .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await;
            let port = container
                .get_host_port_ipv4(apache::KAFKA_PORT)
                .await
                .expect("kafka port");
            (BrokerContainer::Apache(container), port)
        }
        Flavour::Redpanda => {
            let container = start_retrying_port_race("redpanda", || {
                Redpanda {
                    name: name.clone(),
                    tag: tag.clone(),
                }
                .with_startup_timeout(STARTUP_TIMEOUT)
            })
            .await;
            let port = container
                .get_host_port_ipv4(REDPANDA_KAFKA_PORT)
                .await
                .expect("redpanda port");
            (BrokerContainer::Redpanda(container), port)
        }
    };
    KafkaBroker {
        container,
        bootstrap: format!("127.0.0.1:{port}"),
        flavour,
        image,
    }
}

/// Starts the container `request` builds. Docker can report a container's port mapping a moment
/// after the start, so the start script's `PortNotExposed` is retried (three attempts, the
/// failed container removed); any other failure, or the third, panics: a broker that never
/// starts fails the test.
async fn start_retrying_port_race<I: Image>(
    what: &str,
    request: impl Fn() -> testcontainers::ContainerRequest<I>,
) -> ContainerAsync<I> {
    let mut attempt = 0;
    loop {
        attempt += 1;
        match request().start().await {
            Ok(container) => return container,
            Err(e @ TestcontainersError::PortNotExposed { .. }) if attempt < 3 => {
                eprintln!("{what} container: {e}; starting another");
            }
            Err(e) => panic!("{what} container: {e}"),
        }
    }
}

pub const REDPANDA_KAFKA_PORT: ContainerPort = ContainerPort::Tcp(9092);
const REDPANDA_START_SCRIPT: &str = "/tmp/testcontainers_start.sh";

/// A single-node Redpanda (`redpanda start --mode dev-container`). The container waits for its
/// start script, written once the host port of the Kafka listener is known (as the Apache
/// module does), so the broker advertises the address the tests connect to.
#[derive(Clone, Debug)]
pub struct Redpanda {
    name: String,
    tag: String,
}

impl Image for Redpanda {
    fn name(&self) -> &str {
        &self.name
    }

    fn tag(&self) -> &str {
        &self.tag
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        vec![]
    }

    fn entrypoint(&self) -> Option<&str> {
        Some("bash")
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        vec![
            "-c".to_string(),
            format!(
                "while [ ! -f {REDPANDA_START_SCRIPT} ]; do sleep 0.1; done; exec bash {REDPANDA_START_SCRIPT}"
            ),
        ]
    }

    fn expose_ports(&self) -> &[ContainerPort] {
        &[REDPANDA_KAFKA_PORT]
    }

    fn exec_after_start(
        &self,
        cs: ContainerState,
    ) -> Result<Vec<ExecCommand>, TestcontainersError> {
        let port = cs.host_port_ipv4(REDPANDA_KAFKA_PORT)?;
        let script = format!(
            "exec /usr/bin/rpk redpanda start --mode dev-container --smp 1 --memory 1G --overprovisioned \
             --kafka-addr PLAINTEXT://0.0.0.0:9092 --advertise-kafka-addr PLAINTEXT://127.0.0.1:{port}"
        );
        let cmd = vec![
            "sh".to_string(),
            "-c".to_string(),
            format!(
                "echo '{script}' > {REDPANDA_START_SCRIPT}.tmp && mv {REDPANDA_START_SCRIPT}.tmp {REDPANDA_START_SCRIPT}"
            ),
        ];
        Ok(vec![ExecCommand::new(cmd).with_container_ready_conditions(
            vec![WaitFor::message_on_either_std(
                "Successfully started Redpanda!",
            )],
        )])
    }
}

/// Creates `topics` (name, partitions), replication factor 1; panics naming the topic and the
/// code on a permanent error, or once transient ones outlast the deadline.
pub async fn create_topics(bootstrap: &str, topics: &[(&str, i32)]) {
    if let Err(e) = try_create_topics(bootstrap, topics, 1).await {
        panic!("{e}");
    }
}

/// Whether a CreateTopics error code can pass on its own: a broker that has just started can
/// time out the first request or still be electing its controller or leaders (seen on both
/// flavours), and a connection can drop. Anything else (a refused replication factor, a policy
/// violation, an invalid name or configuration) is permanent.
pub fn transient_create_error(code: rdkafka::types::RDKafkaErrorCode) -> bool {
    use rdkafka::types::RDKafkaErrorCode::*;
    matches!(
        code,
        OperationTimedOut
            | RequestTimedOut
            | MessageTimedOut
            | TimedOutQueue
            | NotController
            | LeaderNotAvailable
            | BrokerNotAvailable
            | CoordinatorLoadInProgress
            | CoordinatorNotAvailable
            | NotCoordinator
            | NetworkException
            | BrokerTransportFailure
            | AllBrokersDown
            | Resolve
    )
}

/// [`create_topics`] with a replication factor, returning the failure: a topic with a permanent
/// error code fails at once (`create topic <name>: <code>`); transient codes are retried every
/// 500 ms for up to 120 s. A topic an earlier timed-out attempt created (`TopicAlreadyExists`)
/// counts as created when it has the partitions asked for.
pub async fn try_create_topics(
    bootstrap: &str,
    topics: &[(&str, i32)],
    replication: i32,
) -> Result<(), String> {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::client::DefaultClientContext;
    use rdkafka::config::ClientConfig;
    use rdkafka::types::RDKafkaErrorCode;

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", bootstrap)
        .create()
        .expect("admin client");
    let options = AdminOptions::new()
        .operation_timeout(Some(Duration::from_secs(20)))
        .request_timeout(Some(Duration::from_secs(30)));
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    let mut pending: Vec<(&str, i32)> = topics.to_vec();
    loop {
        let new: Vec<NewTopic<'_>> = pending
            .iter()
            .map(|(t, p)| NewTopic::new(t, *p, TopicReplication::Fixed(replication)))
            .collect();
        let mut retry: Vec<(String, RDKafkaErrorCode)> = Vec::new();
        match admin.create_topics(&new, &options).await {
            Ok(results) => {
                for result in results {
                    match result {
                        Ok(_) => {}
                        Err((topic, RDKafkaErrorCode::TopicAlreadyExists)) => {
                            let wanted = pending
                                .iter()
                                .find(|(t, _)| *t == topic)
                                .map_or(0, |(_, p)| *p);
                            let found = admin
                                .inner()
                                .fetch_metadata(Some(&topic), Duration::from_secs(10))
                                .map_err(|e| format!("create topic {topic}: metadata: {e}"))?
                                .topics()
                                .first()
                                .map_or(0, |t| t.partitions().len());
                            if found != wanted as usize {
                                return Err(format!(
                                    "create topic {topic}: it already exists with {found} partitions, not {wanted}"
                                ));
                            }
                        }
                        Err((topic, code)) if transient_create_error(code) => {
                            retry.push((topic, code))
                        }
                        Err((topic, code)) => {
                            return Err(format!("create topic {topic}: {code} ({code:?})"));
                        }
                    }
                }
            }
            // The request as a whole failed: a transport or timeout code is retried, anything
            // else (no code, or a permanent one) fails every pending topic at once.
            Err(e) => match e.rdkafka_error_code() {
                Some(code) if transient_create_error(code) => {
                    retry = pending.iter().map(|(t, _)| (t.to_string(), code)).collect();
                }
                _ => {
                    let names: Vec<&str> = pending.iter().map(|(t, _)| *t).collect();
                    return Err(format!("create topics {}: {e}", names.join(", ")));
                }
            },
        }
        pending.retain(|(t, _)| retry.iter().any(|(r, _)| r == t));
        if pending.is_empty() {
            return Ok(());
        }
        let failure: Vec<String> = retry
            .iter()
            .map(|(t, code)| format!("{t}: {code} ({code:?})"))
            .collect();
        if std::time::Instant::now() >= deadline {
            return Err(format!(
                "create topics, still failing after 120 s: {}",
                failure.join(", ")
            ));
        }
        eprintln!("create topics retried: {}", failure.join(", "));
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}
