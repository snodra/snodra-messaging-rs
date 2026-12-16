//! The add-on's settings ([`RabbitConfig`]), in code or from `SNODRA_RABBITMQ_*` variables.

use std::path::PathBuf;
use std::time::Duration;

use snodra_messaging::env;
use snodra_messaging::event_store::EventStoreError;
use snodra_messaging::event_store::browse::BrowseSettings;

pub use crate::subscription::StorePolicy;

/// The stream port without TLS.
pub const DEFAULT_PORT: u16 = 5552;
/// The stream port with TLS.
pub const DEFAULT_TLS_PORT: u16 = 5551;
/// The host when none is configured.
pub const DEFAULT_HOST: &str = "rabbitmq";
/// `RabbitConfig::request_timeout` when nothing sets it.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);
/// `RabbitConfig::status_refresh` when nothing sets it.
pub const DEFAULT_STATUS_REFRESH: Duration = Duration::from_secs(5);
/// `Management::timeout` when nothing sets it.
pub const DEFAULT_MANAGEMENT_TIMEOUT: Duration = Duration::from_secs(5);

/// The management HTTP API (the plugins `rabbitmq_management` and `rabbitmq_stream_management`,
/// with metrics collection on: neither `management.disable_stats` nor
/// `management_agent.disable_metrics_collector`): who reads a subscription now.
/// Its `Debug` never shows the password.
#[derive(Clone, PartialEq, Eq)]
pub struct Management {
    /// `http(s)://host:port` (the API's root, without `/api`), never with credentials in it.
    pub url: String,
    /// `None`: the stream user's.
    pub username: Option<String>,
    /// `None`: the stream user's.
    pub password: Option<String>,
    /// PEM CA certificates an `https` API is verified against (besides the platform's roots).
    pub ca_file: Option<PathBuf>,
    /// The longest one request to the API waits (`SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS`,
    /// default 5 s, positive).
    pub timeout: Duration,
}

impl std::fmt::Debug for Management {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Management")
            .field("url", &redacted(&self.url))
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<hidden>"))
            .field("ca_file", &self.ca_file)
            .field("timeout", &self.timeout)
            .finish()
    }
}

/// `url` without the credentials it may carry (`scheme://<hidden>@host`).
pub(crate) fn redacted(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_string();
    };
    let authority = rest.split('/').next().unwrap_or_default();
    match authority.rsplit_once('@') {
        Some((_, host)) => format!("{scheme}://<hidden>@{host}{}", &rest[authority.len()..]),
        None => url.to_string(),
    }
}

/// How the store reaches RabbitMQ. Its `Debug` never shows a password.
#[derive(Clone, PartialEq, Eq)]
pub struct RabbitConfig {
    /// The nodes to connect to first (`host` or `host:port`), tried in order; the store then
    /// connects to each stream's leader as the broker advertises it (or through these, with
    /// [`load_balancer`](Self::load_balancer)).
    pub hosts: Vec<String>,
    /// The port of a host given without one (`None`: 5552, or 5551 with TLS).
    pub port: Option<u16>,
    pub virtual_host: String,
    pub username: String,
    pub password: String,
    /// TLS to every node, verified against [`tls_ca_file`](Self::tls_ca_file) (required: the
    /// client verifies only against a CA file, and the store never connects unverified).
    pub tls: bool,
    /// PEM file of the CA certificates the nodes' certificates are checked against.
    pub tls_ca_file: Option<PathBuf>,
    /// The hosts are a load balancer in front of the nodes: the store connects through it until
    /// it lands on the node it needs (the broker's advertised host), instead of connecting to
    /// that node directly.
    pub load_balancer: bool,
    /// The management HTTP API; without it the store cannot tell who reads a subscription, so it
    /// does not declare `replay` (see the crate docs).
    pub management: Option<Management>,
    /// Subscription names the browser's lag view always lists (with a stored offset), besides the
    /// ones this process subscribed and the ones the management API shows reading.
    pub known_subscriptions: Vec<String>,
    /// When a subscription stores its acknowledged offset (every stored offset is an entry in
    /// the stream).
    pub offset_store: StorePolicy,
    /// The longest a publish waits for the broker's confirm; a connection that confirms nothing
    /// in time is replaced (`SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS`, default 30 s).
    pub confirm_timeout: Duration,
    /// The longest one request on a stream connection waits for its answer: one that does not
    /// answer in time is taken as gone (`SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS`, default 10 s).
    pub request_timeout: Duration,
    /// How often a subscription reads the end of each active partition, once every end is known
    /// (`SNODRA_RABBITMQ_STATUS_REFRESH_MS`, default 5 s).
    pub status_refresh: Duration,
    /// The browser's sources (the first is the default) and bounds.
    pub browse: BrowseSettings,
}

impl RabbitConfig {
    /// RabbitMQ at `host` (`host` or `host:port`), user `guest`, virtual host `/`, no TLS, no
    /// management API.
    pub fn new(host: &str) -> RabbitConfig {
        RabbitConfig {
            hosts: vec![host.to_string()],
            port: None,
            virtual_host: "/".into(),
            username: "guest".into(),
            password: "guest".into(),
            tls: false,
            tls_ca_file: None,
            load_balancer: false,
            management: None,
            known_subscriptions: Vec::new(),
            offset_store: StorePolicy::default(),
            confirm_timeout: crate::publish::SEND_TIMEOUT,
            request_timeout: DEFAULT_REQUEST_TIMEOUT,
            status_refresh: DEFAULT_STATUS_REFRESH,
            browse: BrowseSettings::default(),
        }
    }

    /// From the environment (see the crate docs for every variable); `Invalid` for a value that
    /// does not parse or a password file that cannot be read.
    pub fn from_env() -> Result<RabbitConfig, EventStoreError> {
        RabbitConfig::from_vars(std::env::vars())
    }

    /// [`from_env`](Self::from_env) over `vars` (name, value).
    pub fn from_vars(
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> Result<RabbitConfig, EventStoreError> {
        let vars: std::collections::HashMap<String, String> = vars
            .into_iter()
            .filter(|(name, _)| name.starts_with("SNODRA_RABBITMQ_"))
            .collect();
        let lookup = |name: &str| vars.get(name).cloned();
        let lookup: &dyn Fn(&str) -> Option<String> = &lookup;
        let invalid = EventStoreError::Invalid;
        let get = |name: &str| env::value(lookup, &format!("SNODRA_RABBITMQ_{name}"));
        let flag = |name: &str| {
            env::read_flag(lookup, &format!("SNODRA_RABBITMQ_{name}")).map_err(invalid)
        };
        let duration = |name: &str| {
            env::read_duration(lookup, &format!("SNODRA_RABBITMQ_{name}_MS")).map_err(invalid)
        };
        let number = |name: &str| {
            env::read_number(lookup, &format!("SNODRA_RABBITMQ_{name}")).map_err(invalid)
        };
        let list = |value: Option<String>| -> Vec<String> {
            value
                .map(|v| {
                    v.split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .collect()
                })
                .unwrap_or_default()
        };
        let mut config = RabbitConfig::new(DEFAULT_HOST);
        let hosts = list(get("HOSTS"));
        if !hosts.is_empty() {
            config.hosts = hosts;
        }
        if let Some(port) = get("PORT") {
            config.port =
                Some(port.parse().map_err(|_| {
                    invalid(format!("SNODRA_RABBITMQ_PORT is '{port}': not a port"))
                })?);
        }
        if let Some(vhost) = get("VIRTUAL_HOST") {
            config.virtual_host = vhost;
        }
        if let Some(user) = get("USERNAME") {
            config.username = user;
        }
        if let Some(password) = secret(&vars, "PASSWORD")? {
            config.password = password;
        }
        if let Some(tls) = flag("TLS")? {
            config.tls = tls;
        }
        config.tls_ca_file = get("TLS_CA_FILE").map(PathBuf::from);
        if let Some(lb) = flag("LOAD_BALANCER")? {
            config.load_balancer = lb;
        }
        if let Some(url) = get("MANAGEMENT_URL") {
            config.management = Some(Management {
                url,
                username: get("MANAGEMENT_USERNAME"),
                password: secret(&vars, "MANAGEMENT_PASSWORD")?,
                ca_file: get("MANAGEMENT_CA_FILE").map(PathBuf::from),
                timeout: duration("MANAGEMENT_TIMEOUT")?.unwrap_or(DEFAULT_MANAGEMENT_TIMEOUT),
            });
        }
        if let Some(n) = number("OFFSET_STORE_MESSAGES")? {
            config.offset_store.messages = n;
        }
        if let Some(d) = duration("CONFIRM_TIMEOUT")? {
            config.confirm_timeout = d;
        }
        if let Some(d) = duration("OFFSET_STORE_INTERVAL")? {
            config.offset_store.interval = d;
        }
        if let Some(d) = duration("REQUEST_TIMEOUT")? {
            config.request_timeout = d;
        }
        if let Some(d) = duration("STATUS_REFRESH")? {
            config.status_refresh = d;
        }
        config.known_subscriptions = list(get("KNOWN_SUBSCRIPTIONS"));
        config.check_timings()?;
        Ok(config)
    }

    /// The user and password.
    pub fn credentials(mut self, username: &str, password: &str) -> RabbitConfig {
        self.username = username.to_string();
        self.password = password.to_string();
        self
    }

    pub fn virtual_host(mut self, virtual_host: &str) -> RabbitConfig {
        self.virtual_host = virtual_host.to_string();
        self
    }

    /// The port of a host given without one.
    pub fn port(mut self, port: u16) -> RabbitConfig {
        self.port = Some(port);
        self
    }

    /// TLS, verified against the CA certificates of `ca_file` (PEM).
    pub fn tls(mut self, ca_file: impl Into<PathBuf>) -> RabbitConfig {
        self.tls = true;
        self.tls_ca_file = Some(ca_file.into());
        self
    }

    /// The hosts are a load balancer (see [`load_balancer`](Self::load_balancer)).
    pub fn load_balancer(mut self, load_balancer: bool) -> RabbitConfig {
        self.load_balancer = load_balancer;
        self
    }

    /// The management HTTP API at `url`, with the stream user's credentials (whenever they are
    /// set) unless [`management_credentials`](Self::management_credentials) says otherwise.
    pub fn management(mut self, url: &str) -> RabbitConfig {
        self.management = Some(Management {
            url: url.to_string(),
            username: None,
            password: None,
            ca_file: None,
            timeout: DEFAULT_MANAGEMENT_TIMEOUT,
        });
        self
    }

    /// The management API's own user and password (after [`management`](Self::management)).
    pub fn management_credentials(mut self, username: &str, password: &str) -> RabbitConfig {
        if let Some(m) = &mut self.management {
            m.username = Some(username.to_string());
            m.password = Some(password.to_string());
        }
        self
    }

    /// The CA certificates of an `https` management API (after [`management`](Self::management)).
    pub fn management_ca(mut self, ca_file: impl Into<PathBuf>) -> RabbitConfig {
        if let Some(m) = &mut self.management {
            m.ca_file = Some(ca_file.into());
        }
        self
    }

    /// The longest a publish waits for its confirm.
    pub fn confirm_timeout(mut self, timeout: Duration) -> RabbitConfig {
        self.confirm_timeout = timeout;
        self
    }

    /// When subscriptions store their acknowledged offsets.
    pub fn offset_store(mut self, policy: StorePolicy) -> RabbitConfig {
        self.offset_store = policy;
        self
    }

    /// The management API's user and password: its own, else the stream user's.
    pub(crate) fn management_login(&self) -> (String, String) {
        let m = self.management.as_ref();
        (
            m.and_then(|m| m.username.clone())
                .unwrap_or_else(|| self.username.clone()),
            m.and_then(|m| m.password.clone())
                .unwrap_or_else(|| self.password.clone()),
        )
    }

    /// Subscription names the browser's lag view always lists.
    pub fn known_subscriptions(mut self, names: &[&str]) -> RabbitConfig {
        self.known_subscriptions = names.iter().map(|n| n.to_string()).collect();
        self
    }

    /// The browser's sources and bounds.
    pub fn browse(mut self, settings: BrowseSettings) -> RabbitConfig {
        self.browse = settings;
        self
    }

    /// The port of a host given without one.
    pub fn effective_port(&self) -> u16 {
        self.port.unwrap_or(if self.tls {
            DEFAULT_TLS_PORT
        } else {
            DEFAULT_PORT
        })
    }

    /// The hosts as `(host, port)` (an IPv6 address with a port in brackets: `[::1]:5552`).
    pub fn addresses(&self) -> Result<Vec<(String, u16)>, EventStoreError> {
        self.hosts
            .iter()
            .map(|h| {
                let h = h.trim();
                let (host, port) = match h.rsplit_once(':') {
                    Some((host, port)) if !host.contains(':') || host.ends_with(']') => {
                        (host, Some(port))
                    }
                    _ => (h, None),
                };
                let host = host.trim_start_matches('[').trim_end_matches(']');
                if host.is_empty() {
                    return Err(EventStoreError::Invalid(format!(
                        "the RabbitMQ host {h:?} is not host or host:port"
                    )));
                }
                let port = match port {
                    None => self.effective_port(),
                    Some(p) => p.parse().map_err(|_| {
                        EventStoreError::Invalid(format!(
                            "the RabbitMQ host {h} is not host or host:port"
                        ))
                    })?,
                };
                Ok((host.to_string(), port))
            })
            .collect()
    }

    pub(crate) fn validate(&self) -> Result<(), EventStoreError> {
        if self.hosts.is_empty() {
            return Err(EventStoreError::Invalid(
                "no RabbitMQ host is configured".into(),
            ));
        }
        self.addresses()?;
        if self.tls && self.tls_ca_file.is_none() {
            return Err(EventStoreError::Invalid(
                "TLS to RabbitMQ needs a CA file (SNODRA_RABBITMQ_TLS_CA_FILE): the stream client \
                 verifies the nodes only against one, and the store never connects unverified"
                    .into(),
            ));
        }
        if let Some(m) = &self.management {
            let rest = m
                .url
                .strip_prefix("http://")
                .or_else(|| m.url.strip_prefix("https://"));
            match rest {
                None => {
                    return Err(EventStoreError::Invalid(
                        "the RabbitMQ management URL is not http(s)://host:port".into(),
                    ));
                }
                // Credentials only through their settings: a URL carrying them is refused, and
                // never shown.
                Some(rest)
                    if rest
                        .split('/')
                        .next()
                        .is_some_and(|auth| auth.contains('@')) =>
                {
                    return Err(EventStoreError::Invalid(
                        "the RabbitMQ management URL carries credentials: set \
                         SNODRA_RABBITMQ_MANAGEMENT_USERNAME and _PASSWORD instead"
                            .into(),
                    ));
                }
                Some(_) => {}
            }
        }
        self.check_timings()?;
        self.browse.validate().map_err(EventStoreError::Invalid)
    }

    /// Every timing positive and the offset store's message count at least 1, each refusal
    /// naming its variable.
    fn check_timings(&self) -> Result<(), EventStoreError> {
        let mut checks = vec![
            ("SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS", self.confirm_timeout),
            ("SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS", self.request_timeout),
            ("SNODRA_RABBITMQ_STATUS_REFRESH_MS", self.status_refresh),
            (
                "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS",
                self.offset_store.interval,
            ),
        ];
        if let Some(m) = &self.management {
            checks.push(("SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS", m.timeout));
        }
        for (name, value) in checks {
            if value.is_zero() {
                return Err(EventStoreError::Invalid(format!("{name} must be positive")));
            }
        }
        if self.offset_store.messages == 0 {
            return Err(EventStoreError::Invalid(
                "SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES must be at least 1".into(),
            ));
        }
        Ok(())
    }
}

impl std::fmt::Debug for RabbitConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RabbitConfig")
            .field("hosts", &self.hosts)
            .field("port", &self.port)
            .field("virtual_host", &self.virtual_host)
            .field("username", &self.username)
            .field("password", &"<hidden>")
            .field("tls", &self.tls)
            .field("tls_ca_file", &self.tls_ca_file)
            .field("load_balancer", &self.load_balancer)
            .field("management", &self.management)
            .field("known_subscriptions", &self.known_subscriptions)
            .field("offset_store", &self.offset_store)
            .field("confirm_timeout", &self.confirm_timeout)
            .field("request_timeout", &self.request_timeout)
            .field("status_refresh", &self.status_refresh)
            .field("browse", &self.browse)
            .finish()
    }
}

/// The content of the file `SNODRA_RABBITMQ_<name>_FILE` (surrounding whitespace removed, as the
/// core's secret files; an empty one is an error), else
/// `SNODRA_RABBITMQ_<name>`: the file wins when both are set, as the core's `_FILE` settings.
fn secret(
    vars: &std::collections::HashMap<String, String>,
    name: &str,
) -> Result<Option<String>, EventStoreError> {
    let file_var = format!("SNODRA_RABBITMQ_{name}_FILE");
    if let Some(path) = vars
        .get(&file_var)
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
    {
        let content = std::fs::read_to_string(path).map_err(|e| {
            EventStoreError::Invalid(format!("{file_var}: cannot read {path}: {e}"))
        })?;
        let secret = content.trim();
        if secret.is_empty() {
            return Err(EventStoreError::Invalid(format!(
                "{file_var}: {path} is empty"
            )));
        }
        return Ok(Some(secret.to_string()));
    }
    Ok(vars
        .get(&format!("SNODRA_RABBITMQ_{name}"))
        .filter(|v| !v.trim().is_empty())
        .cloned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn the_environment_configures_every_setting() {
        let dir = std::env::temp_dir().join(format!("snodra-rmq-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("password");
        std::fs::write(&file, "from-the-file\n").unwrap();
        let config = RabbitConfig::from_vars(vars(&[
            ("SNODRA_RABBITMQ_HOSTS", "r1, r2:5560"),
            ("SNODRA_RABBITMQ_PORT", "5553"),
            ("SNODRA_RABBITMQ_VIRTUAL_HOST", "orders"),
            ("SNODRA_RABBITMQ_USERNAME", "svc"),
            ("SNODRA_RABBITMQ_PASSWORD_FILE", file.to_str().unwrap()),
            ("SNODRA_RABBITMQ_TLS", "true"),
            ("SNODRA_RABBITMQ_TLS_CA_FILE", "/etc/ca.pem"),
            ("SNODRA_RABBITMQ_LOAD_BALANCER", "yes"),
            ("SNODRA_RABBITMQ_MANAGEMENT_URL", "http://r1:15672"),
            (
                "SNODRA_RABBITMQ_KNOWN_SUBSCRIPTIONS",
                "orders.projector, orders.audit",
            ),
            ("PATH", "/bin"),
        ]))
        .unwrap();
        assert_eq!(
            config.addresses().unwrap(),
            [("r1".to_string(), 5553), ("r2".to_string(), 5560)]
        );
        assert_eq!(config.virtual_host, "orders");
        assert_eq!(config.username, "svc");
        assert_eq!(config.password, "from-the-file");
        assert!(config.tls && config.load_balancer);
        assert_eq!(config.tls_ca_file, Some(PathBuf::from("/etc/ca.pem")));
        assert_eq!(config.management.as_ref().unwrap().url, "http://r1:15672");
        assert_eq!(
            config.management_login(),
            ("svc".to_string(), "from-the-file".to_string())
        );
        assert_eq!(
            config.known_subscriptions,
            ["orders.projector", "orders.audit"]
        );
        assert!(config.validate().is_ok());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn the_defaults_and_the_tls_port() {
        let config = RabbitConfig::from_vars(vec![]).unwrap();
        assert_eq!(
            config.addresses().unwrap(),
            [("rabbitmq".to_string(), 5552)]
        );
        assert_eq!(
            (config.username.as_str(), config.virtual_host.as_str()),
            ("guest", "/")
        );
        assert!(config.management.is_none() && !config.tls);
        let tls = RabbitConfig::new("r").tls("/ca.pem");
        assert_eq!(tls.addresses().unwrap(), [("r".to_string(), 5551)]);
    }

    #[test]
    fn bad_values_are_refused() {
        for bad in [
            vars(&[("SNODRA_RABBITMQ_PORT", "x")]),
            vars(&[("SNODRA_RABBITMQ_TLS", "maybe")]),
            vars(&[("SNODRA_RABBITMQ_PASSWORD_FILE", "/no/such/snodra/file")]),
        ] {
            assert!(
                matches!(
                    RabbitConfig::from_vars(bad.clone()),
                    Err(EventStoreError::Invalid(_))
                ),
                "{bad:?}"
            );
        }
        let mut no_ca = RabbitConfig::new("r");
        no_ca.tls = true;
        assert!(
            matches!(no_ca.validate(), Err(EventStoreError::Invalid(m)) if m.contains("CA file"))
        );
        assert!(RabbitConfig::new("r:x").validate().is_err());
        assert!(RabbitConfig::new(" ").validate().is_err());
        assert!(
            RabbitConfig::new("r")
                .management("r:15672")
                .validate()
                .is_err()
        );
    }

    #[test]
    fn debug_never_shows_a_password() {
        let config = RabbitConfig::new("r")
            .credentials("svc", "s3cr3t-value")
            .management("http://r:15672")
            .management_credentials("admin", "other-s3cr3t");
        let shown = format!("{config:?}");
        assert!(shown.contains("svc") && shown.contains("admin"), "{shown}");
        for secret in ["s3cr3t-value", "other-s3cr3t"] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }

    /// A secret file's content is trimmed of surrounding whitespace (Unicode, both ends, as the
    /// core's secret files); one empty after that is a startup error, never an empty password.
    #[test]
    fn a_secret_file_is_trimmed_and_an_empty_one_is_refused() {
        let dir = std::env::temp_dir().join(format!("snodra-rmq-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let padded = dir.join("padded");
        std::fs::write(&padded, " \t s3cr3t \r\n\n").unwrap();
        let config = RabbitConfig::from_vars(vars(&[(
            "SNODRA_RABBITMQ_PASSWORD_FILE",
            padded.to_str().unwrap(),
        )]))
        .unwrap();
        assert_eq!(config.password, "s3cr3t");
        for (name, content) in [("empty", ""), ("blank", " \n\t\r\n")] {
            let file = dir.join(name);
            std::fs::write(&file, content).unwrap();
            for var in [
                "SNODRA_RABBITMQ_PASSWORD_FILE",
                "SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE",
            ] {
                let refused = RabbitConfig::from_vars(vars(&[
                    ("SNODRA_RABBITMQ_MANAGEMENT_URL", "http://m:15672"),
                    (var, file.to_str().unwrap()),
                ]));
                assert!(
                    matches!(&refused, Err(EventStoreError::Invalid(m)) if m.contains(var) && m.contains("empty")),
                    "{var} {name}: {refused:?}"
                );
            }
        }
        std::fs::remove_dir_all(dir).unwrap();
    }

    /// As the core's `_FILE` settings: a file, when set, wins over the variable, for the stream
    /// user and the management API alike; a file that cannot be read is an error even then.
    #[test]
    fn the_file_wins_over_the_variable() {
        let dir = std::env::temp_dir().join(format!("snodra-rmq-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let stream = dir.join("password");
        std::fs::write(&stream, "stream-file\n").unwrap();
        let management = dir.join("management-password");
        std::fs::write(&management, "management-file\n").unwrap();
        let config = RabbitConfig::from_vars(vars(&[
            ("SNODRA_RABBITMQ_PASSWORD", "direct"),
            ("SNODRA_RABBITMQ_PASSWORD_FILE", stream.to_str().unwrap()),
            ("SNODRA_RABBITMQ_MANAGEMENT_URL", "http://m:15672"),
            ("SNODRA_RABBITMQ_MANAGEMENT_USERNAME", "admin"),
            ("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD", "m-pass"),
            (
                "SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE",
                management.to_str().unwrap(),
            ),
        ]))
        .unwrap();
        assert_eq!(config.password, "stream-file");
        assert_eq!(
            config.management_login(),
            ("admin".to_string(), "management-file".to_string())
        );
        let unreadable = RabbitConfig::from_vars(vars(&[
            ("SNODRA_RABBITMQ_PASSWORD", "direct"),
            ("SNODRA_RABBITMQ_PASSWORD_FILE", "/no/such/snodra/file"),
        ]));
        assert!(
            matches!(unreadable, Err(EventStoreError::Invalid(ref m)) if m.contains("SNODRA_RABBITMQ_PASSWORD_FILE")),
            "{unreadable:?}"
        );
        // Without a file, the variable.
        let config = RabbitConfig::from_vars(vars(&[
            ("SNODRA_RABBITMQ_PASSWORD", "direct"),
            ("SNODRA_RABBITMQ_MANAGEMENT_URL", "http://m:15672"),
            ("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD", "m-pass"),
        ]))
        .unwrap();
        assert_eq!(config.password, "direct");
        assert_eq!(config.management_login().1, "m-pass");
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[cfg(test)]
mod order {
    use super::*;

    /// The stream user's credentials set after the management API still reach it; its own,
    /// set explicitly, win in either order.
    #[test]
    fn credentials_set_in_any_order_reach_the_management_api() {
        let late = RabbitConfig::new("r")
            .management("http://r:15672")
            .credentials("svc", "pw");
        assert_eq!(
            late.management_login(),
            ("svc".to_string(), "pw".to_string())
        );
        let own = RabbitConfig::new("r")
            .management("http://r:15672")
            .management_credentials("admin", "m")
            .credentials("svc", "pw");
        assert_eq!(
            own.management_login(),
            ("admin".to_string(), "m".to_string())
        );
    }

    #[test]
    fn the_offset_store_policy_comes_from_the_environment() {
        let config = RabbitConfig::from_vars(vec![
            (
                "SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES".to_string(),
                "50".to_string(),
            ),
            (
                "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS".to_string(),
                "250".to_string(),
            ),
        ])
        .unwrap();
        assert_eq!(
            config.offset_store,
            StorePolicy {
                messages: 50,
                interval: Duration::from_millis(250)
            }
        );
        assert_eq!(RabbitConfig::new("r").offset_store, StorePolicy::default());
    }

    fn vars(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn refused(pairs: &[(&str, &str)]) -> String {
        match RabbitConfig::from_vars(vars(pairs)) {
            Err(EventStoreError::Invalid(m)) => m,
            other => panic!("{pairs:?}: {other:?}"),
        }
    }

    #[test]
    fn the_timings_have_their_shared_names_unit_forms_and_kotlins_defaults() {
        let c = RabbitConfig::from_vars(vec![]).unwrap();
        assert_eq!(c.request_timeout, Duration::from_secs(10));
        assert_eq!(c.status_refresh, Duration::from_secs(5));
        assert_eq!(c.confirm_timeout, Duration::from_secs(30));
        let c = RabbitConfig::from_vars(vars(&[
            ("SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS", "2500"),
            ("SNODRA_RABBITMQ_STATUS_REFRESH", "2s"),
            ("SNODRA_RABBITMQ_CONFIRM_TIMEOUT", "1m"),
            ("SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL", "3s"),
            ("SNODRA_RABBITMQ_MANAGEMENT_URL", "http://r:15672"),
            ("SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT", "7s"),
        ]))
        .unwrap();
        assert_eq!(c.request_timeout, Duration::from_millis(2500));
        assert_eq!(c.status_refresh, Duration::from_secs(2));
        assert_eq!(c.confirm_timeout, Duration::from_secs(60));
        assert_eq!(c.offset_store.interval, Duration::from_secs(3));
        assert_eq!(
            c.management.as_ref().unwrap().timeout,
            Duration::from_secs(7)
        );
        let m = refused(&[
            ("SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS", "30000"),
            ("SNODRA_RABBITMQ_CONFIRM_TIMEOUT", "30s"),
        ]);
        assert!(
            m.contains("SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS and SNODRA_RABBITMQ_CONFIRM_TIMEOUT are both set"),
            "{m}"
        );
        for (name, value) in [
            ("SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS", "0"),
            ("SNODRA_RABBITMQ_STATUS_REFRESH_MS", "0"),
            ("SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES", "0"),
            ("SNODRA_RABBITMQ_CONFIRM_TIMEOUT", "PT5S"),
        ] {
            let m = refused(&[(name, value)]);
            assert!(m.contains(name), "{name}={value}: {m}");
        }
    }

    #[test]
    fn booleans_take_every_shared_form_and_blank_is_unset() {
        for (value, on) in [("on", true), ("OFF", false), ("Yes", true), ("0", false)] {
            let c =
                RabbitConfig::from_vars(vars(&[("SNODRA_RABBITMQ_LOAD_BALANCER", value)])).unwrap();
            assert_eq!(c.load_balancer, on, "{value}");
        }
        let c = RabbitConfig::from_vars(vars(&[
            ("SNODRA_RABBITMQ_TLS", " "),
            ("SNODRA_RABBITMQ_PASSWORD", ""),
            ("SNODRA_RABBITMQ_PORT", ""),
            ("SNODRA_RABBITMQ_MANAGEMENT_URL", " "),
        ]))
        .unwrap();
        assert!(!c.tls && c.management.is_none() && c.port.is_none());
        assert_eq!(c.password, "guest");
    }
}
