//! The store's own settings; the
//! retentions and `SNODRA_STORE_INIT_SCHEMA` are the core `Config`'s.

use std::time::Duration;

use snodra_messaging::env;
use snodra_messaging::error::MessagingError;

/// `SNODRA_STORE_SQL_NOTIFY`.
pub const NOTIFY_VAR: &str = "SNODRA_STORE_SQL_NOTIFY";
/// `SNODRA_STORE_SQL_PURGE_INTERVAL_MS`.
pub const PURGE_INTERVAL_VAR: &str = "SNODRA_STORE_SQL_PURGE_INTERVAL_MS";

/// How the SQL store runs beside its tables.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SqlxSettings {
    /// Whether appends wake the relays up (PostgreSQL `NOTIFY snodra_outbox`, and the relay's
    /// `LISTEN`); off, the relays poll. No effect on MySQL. Default true.
    pub notify: bool,
    /// How often the purge deletes what the retentions let go; zero turns it off (the service
    /// purges by other means). Default one minute.
    pub purge_interval: Duration,
}

impl Default for SqlxSettings {
    fn default() -> Self {
        SqlxSettings {
            notify: true,
            purge_interval: Duration::from_secs(60),
        }
    }
}

impl SqlxSettings {
    /// The defaults, with `SNODRA_STORE_SQL_NOTIFY` (a boolean: `true`/`false`, `on`/`off`,
    /// `yes`/`no`, `1`/`0`) and `SNODRA_STORE_SQL_PURGE_INTERVAL_MS` (milliseconds, 0 = off; or
    /// its unit form `SNODRA_STORE_SQL_PURGE_INTERVAL=1m`, never both) when set; a blank variable
    /// is unset. `SNODRA_STORE_SQL_DRIVER` is refused, naming `SNODRA_STORE_SQL_DIALECT` (the
    /// pool's type is the dialect in Rust).
    pub fn from_env() -> Result<SqlxSettings, MessagingError> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    fn from_vars(var: impl Fn(&str) -> Option<String>) -> Result<SqlxSettings, MessagingError> {
        let lookup: &dyn Fn(&str) -> Option<String> = &var;
        let invalid = MessagingError::InvalidMessage;
        env::refuse_old_names(lookup, &OLD_NAMES).map_err(invalid)?;
        let mut s = SqlxSettings::default();
        if let Some(notify) = env::read_flag(lookup, NOTIFY_VAR).map_err(invalid)? {
            s.notify = notify;
        }
        if let Some(d) = env::read_duration(lookup, PURGE_INTERVAL_VAR).map_err(invalid)? {
            s.purge_interval = d;
        }
        Ok(s)
    }
}

/// The add-on's old names, refused naming their replacement.
const OLD_NAMES: [(&str, &str); 1] = [("SNODRA_STORE_SQL_DRIVER", "SNODRA_STORE_SQL_DIALECT")];

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    fn read(vars: &[(&str, &str)]) -> Result<SqlxSettings, MessagingError> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        SqlxSettings::from_vars(|name| vars.get(name).cloned())
    }

    #[test]
    fn the_defaults_notify_and_purge_every_minute() {
        assert_eq!(read(&[]).unwrap(), SqlxSettings::default());
        assert!(SqlxSettings::default().notify);
        assert_eq!(
            SqlxSettings::default().purge_interval,
            Duration::from_secs(60)
        );
    }

    #[test]
    fn the_variables_set_them() {
        let s = read(&[(NOTIFY_VAR, "false"), (PURGE_INTERVAL_VAR, "0")]).unwrap();
        assert_eq!(
            s,
            SqlxSettings {
                notify: false,
                purge_interval: Duration::ZERO
            }
        );
        assert!(read(&[(NOTIFY_VAR, "maybe")]).is_err());
        assert!(read(&[(PURGE_INTERVAL_VAR, "1m")]).is_err());
    }

    #[test]
    fn the_shared_forms_blanks_and_old_names() {
        let s = read(&[
            (NOTIFY_VAR, "OFF"),
            ("SNODRA_STORE_SQL_PURGE_INTERVAL", "2m"),
        ])
        .unwrap();
        assert!(!s.notify);
        assert_eq!(s.purge_interval, Duration::from_secs(120));
        assert_eq!(
            read(&[(NOTIFY_VAR, " "), (PURGE_INTERVAL_VAR, "")]).unwrap(),
            SqlxSettings::default()
        );
        let both = read(&[
            (PURGE_INTERVAL_VAR, "60000"),
            ("SNODRA_STORE_SQL_PURGE_INTERVAL", "1m"),
        ])
        .unwrap_err()
        .to_string();
        assert!(both.contains("SNODRA_STORE_SQL_PURGE_INTERVAL_MS and SNODRA_STORE_SQL_PURGE_INTERVAL are both set"), "{both}");
        let old = read(&[("SNODRA_STORE_SQL_DRIVER", "postgres")])
            .unwrap_err()
            .to_string();
        assert!(
            old.contains("SNODRA_STORE_SQL_DRIVER is no longer read, use SNODRA_STORE_SQL_DIALECT"),
            "{old}"
        );
    }
}
