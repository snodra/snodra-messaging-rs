//! The Kafka broker the tests run against, chosen by `SNODRA_KAFKA_TEST_FLAVOUR` (`apache`, the
//! default, or `redpanda`) and `SNODRA_KAFKA_TEST_IMAGE` (default: the flavour's pinned image).
//! One node, replication factor 1, its Kafka listener advertised to the host port the tests
//! connect to. Also included by the core crate's tests (`tests/support/containers.rs`).
#![allow(dead_code)]

use std::borrow::Cow;

use testcontainers::core::{ContainerPort, ContainerState, ExecCommand, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, Image, ImageExt, TestcontainersError};
use testcontainers_modules::kafka::apache::{self, Kafka};

/// The image `apache` starts: what `testcontainers_modules::kafka::apache::Kafka` pins.
pub const APACHE_IMAGE: &str = "apache/kafka-native:3.8.0";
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

/// `name` and `tag` of an image reference (`name:tag`, `name@digest`, `name:tag@digest`); the tag
/// keeps the digest, so `name:tag` is the reference again.
pub fn split_image(image: &str) -> (String, String) {
    let (named, digest) = match image.split_once('@') {
        Some((n, d)) => (n, Some(d)),
        None => (image, None),
    };
    let slash = named.rfind('/').map_or(0, |i| i + 1);
    let (name, tag) = match named[slash..].rfind(':') {
        Some(i) => (&named[..slash + i], &named[slash + i + 1..]),
        None => (named, "latest"),
    };
    let tag = match digest {
        Some(d) => format!("{tag}@{d}"),
        None => tag.to_string(),
    };
    (name.to_string(), tag)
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
            let container = if image == APACHE_IMAGE {
                Kafka::default().start().await
            } else {
                Kafka::default().with_name(name).with_tag(tag).start().await
            }
            .expect("kafka container");
            let port = container
                .get_host_port_ipv4(apache::KAFKA_PORT)
                .await
                .expect("kafka port");
            (BrokerContainer::Apache(container), port)
        }
        Flavour::Redpanda => {
            let container = Redpanda { name, tag }
                .start()
                .await
                .expect("redpanda container");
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
