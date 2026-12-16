//! The indexes of every collection of the store (idempotent). The names are the ones the library
//! has always given them, so a database indexed by any Snodra library is accepted.

use std::time::Duration;

use futures::TryStreamExt;
use mongodb::bson::{Bson, Document, doc};
use mongodb::options::IndexOptions;
use mongodb::{Database, IndexModel};
use snodra_messaging::Config;
use snodra_messaging::MessagingError;
use snodra_messaging::store::StoreError;
use snodra_messaging::time::duration_text;

use crate::OrStoreError;
use crate::dead_letters::DEAD_LETTERS_COLLECTION;
use crate::external::EXTERNAL_CALLS_COLLECTION;
use crate::outbox::OUTBOX_COLLECTION;
use crate::processed::PROCESSED_EVENTS_COLLECTION;
use crate::sagas::{
    DEADLINES_COLLECTION, SAGA_DISPATCH_COLLECTION, SAGA_DISPATCH_LEASES_COLLECTION,
    SAGA_FAILURES_COLLECTION, SAGAS_COLLECTION,
};

/// How long the TTL indexes keep what is done with. A document whose date is absent is never
/// expired (an unsent outbox entry, a live saga, a scheduled deadline).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MongoIndexSettings {
    /// Sent outbox entries (`sentAt`); default 7 days.
    pub outbox_retention: Duration,
    /// Processed-event markers (`processedAt`); default 30 days.
    pub idempotency_retention: Duration,
    /// External call records (`updatedAt`); default 30 days.
    pub external_calls_retention: Duration,
    /// Ended sagas (`endedAt`); default 30 days.
    pub sagas_ended_retention: Duration,
    /// Dispatched saga entries (`dispatchedAt`); default 7 days.
    pub sagas_dispatch_retention: Duration,
    /// Saga entries given up on (`failedAt`) and parked saga events (`lastFailedAt`); default 30
    /// days.
    pub sagas_failed_retention: Duration,
    /// Fired or cancelled deadlines (`finishedAt`); default 7 days.
    pub deadlines_retention: Duration,
}

const DAY: Duration = Duration::from_secs(86_400);

/// The retentions of the service's [`Config`] (`SNODRA_*_RETENTION_MS`).
impl From<&Config> for MongoIndexSettings {
    fn from(config: &Config) -> Self {
        MongoIndexSettings {
            outbox_retention: config.outbox_retention,
            idempotency_retention: config.idempotency_retention,
            external_calls_retention: config.external_calls_retention,
            sagas_ended_retention: config.sagas_ended_retention,
            sagas_dispatch_retention: config.sagas_dispatch_retention,
            sagas_failed_retention: config.sagas_failed_retention,
            deadlines_retention: config.deadlines_retention,
        }
    }
}

impl Default for MongoIndexSettings {
    fn default() -> Self {
        MongoIndexSettings {
            outbox_retention: DAY * 7,
            idempotency_retention: DAY * 30,
            external_calls_retention: DAY * 30,
            sagas_ended_retention: DAY * 30,
            sagas_dispatch_retention: DAY * 7,
            sagas_failed_retention: DAY * 30,
            deadlines_retention: DAY * 7,
        }
    }
}

/// The largest `expireAfterSeconds` MongoDB takes: a 32-bit integer.
pub const MAX_TTL_SECONDS: u64 = i32::MAX as u64;

impl MongoIndexSettings {
    /// Each retention becomes a TTL index of whole seconds (rounded down); a retention above
    /// [`MAX_TTL_SECONDS`] is refused naming its setting, its value and the bound.
    pub fn validate(&self) -> Result<(), StoreError> {
        for (variable, retention) in self.retentions() {
            if retention.as_secs() > MAX_TTL_SECONDS {
                return Err(StoreError::Failed(MessagingError::InvalidMessage(format!(
                    "{variable} must be at most {MAX_TTL_SECONDS}s (MongoDB's expireAfterSeconds is a 32-bit integer), was {}",
                    duration_text(retention)
                ))));
            }
        }
        Ok(())
    }

    fn retentions(&self) -> [(&'static str, Duration); 7] {
        [
            ("SNODRA_OUTBOX_RETENTION_MS", self.outbox_retention),
            (
                "SNODRA_IDEMPOTENCY_RETENTION_MS",
                self.idempotency_retention,
            ),
            (
                "SNODRA_EXTERNAL_CALLS_RETENTION_MS",
                self.external_calls_retention,
            ),
            (
                "SNODRA_SAGAS_ENDED_RETENTION_MS",
                self.sagas_ended_retention,
            ),
            (
                "SNODRA_SAGAS_DISPATCH_RETENTION_MS",
                self.sagas_dispatch_retention,
            ),
            (
                "SNODRA_SAGAS_FAILED_RETENTION_MS",
                self.sagas_failed_retention,
            ),
            ("SNODRA_DEADLINES_RETENTION_MS", self.deadlines_retention),
        ]
    }
}

/// One index of the store: its collection, name, keys, uniqueness, partial filter and TTL (with
/// the setting of the retention it comes from).
struct Spec {
    collection: &'static str,
    name: &'static str,
    keys: Document,
    unique: bool,
    partial: Option<Document>,
    ttl: Option<(Duration, Option<&'static str>)>,
}

fn spec(collection: &'static str, name: &'static str, keys: Document) -> Spec {
    Spec {
        collection,
        name,
        keys,
        unique: false,
        partial: None,
        ttl: None,
    }
}

impl Spec {
    fn ttl(mut self, after: Duration, retention: Option<&'static str>) -> Spec {
        self.ttl = Some((after, retention));
        self
    }

    fn partial(mut self, filter: Document) -> Spec {
        self.partial = Some(filter);
        self
    }

    fn unique(mut self) -> Spec {
        self.unique = true;
        self
    }

    fn model(&self) -> IndexModel {
        let mut options = IndexOptions::builder().name(self.name.to_string()).build();
        if self.unique {
            options.unique = Some(true);
        }
        options.partial_filter_expression = self.partial.clone();
        options.expire_after = self.ttl.map(|(after, _)| after);
        IndexModel::builder()
            .keys(self.keys.clone())
            .options(options)
            .build()
    }

    /// What differs between this index and `existing` (its `listIndexes` document).
    fn differences(&self, existing: &Document) -> Vec<String> {
        let mut out = Vec::new();
        let keys = existing.get_document("key").cloned().unwrap_or_default();
        if keys != self.keys {
            out.push(format!("keys are {keys}, not {}", self.keys));
        }
        let unique = existing.get_bool("unique").unwrap_or(false);
        if unique != self.unique {
            out.push(if self.unique {
                "it is not unique".to_string()
            } else {
                "it is unique".to_string()
            });
        }
        let partial = existing.get_document("partialFilterExpression").ok();
        if !same_filter(partial, self.partial.as_ref()) {
            out.push(format!(
                "partial filter is {}, not {}",
                partial.map_or("none".to_string(), ToString::to_string),
                self.partial
                    .as_ref()
                    .map_or("none".to_string(), ToString::to_string)
            ));
        }
        let ttl = existing.get("expireAfterSeconds").and_then(|v| match v {
            Bson::Int32(n) => Some(i64::from(*n)),
            Bson::Int64(n) => Some(*n),
            Bson::Double(n) => Some(*n as i64),
            _ => None,
        });
        let wanted = self.ttl.map(|(after, _)| after.as_secs() as i64);
        match (ttl, wanted) {
            (None, None) => {}
            (Some(t), None) => out.push(format!(
                "it is a TTL index (expireAfterSeconds {t}), not a plain one"
            )),
            (None, Some(w)) => out.push(format!(
                "it is not a TTL index (expireAfterSeconds {w})"
            )),
            (Some(t), Some(w)) if t != w => out.push(match self.ttl.and_then(|(_, r)| r) {
                Some(retention) => format!(
                    "TTL {} differs from {retention} {} (another instance's retention, or a retention that changed)",
                    duration_text(Duration::from_secs(t.max(0) as u64)),
                    duration_text(Duration::from_secs(w as u64))
                ),
                None => format!("TTL expireAfterSeconds {t}, not {w}"),
            }),
            _ => {}
        }
        out
    }
}

/// Two partial filters as documents, whatever their key order.
fn same_filter(a: Option<&Document>, b: Option<&Document>) -> bool {
    fn normal(d: &Document) -> std::collections::BTreeMap<String, Bson> {
        d.iter()
            .map(|(k, v)| {
                let v = match v {
                    Bson::Document(inner) => {
                        Bson::Document(normal(inner).into_iter().collect::<Document>())
                    }
                    other => other.clone(),
                };
                (k.clone(), v)
            })
            .collect()
    }
    match (a, b) {
        (None, None) => true,
        (Some(a), Some(b)) => normal(a) == normal(b),
        _ => false,
    }
}

/// Every index of the store for `settings`.
fn specs(settings: &MongoIndexSettings) -> Vec<Spec> {
    let live = doc! { "ended": false };
    vec![
        // What the relay's claim matches (sentAt unset) and sorts by.
        spec(
            OUTBOX_COLLECTION,
            "sentAt_1_createdAt_1_seq_1",
            doc! { "sentAt": 1, "createdAt": 1, "seq": 1 },
        ),
        spec(OUTBOX_COLLECTION, "sentAt_ttl", doc! { "sentAt": 1 }).ttl(
            settings.outbox_retention,
            Some("SNODRA_OUTBOX_RETENTION_MS"),
        ),
        spec(
            PROCESSED_EVENTS_COLLECTION,
            "processedAt_ttl",
            doc! { "processedAt": 1 },
        )
        .ttl(
            settings.idempotency_retention,
            Some("SNODRA_IDEMPOTENCY_RETENTION_MS"),
        ),
        spec(
            EXTERNAL_CALLS_COLLECTION,
            "updatedAt_ttl",
            doc! { "updatedAt": 1 },
        )
        .ttl(
            settings.external_calls_retention,
            Some("SNODRA_EXTERNAL_CALLS_RETENTION_MS"),
        ),
        // Sequencing and retry order, listing, and the TTL on `expireAt` (an expired letter
        // disappears and unblocks its key).
        spec(
            DEAD_LETTERS_COLLECTION,
            "dead_letters_processor_key_offset",
            doc! { "processor": 1, "key": 1, "offset": 1 },
        ),
        spec(
            DEAD_LETTERS_COLLECTION,
            "dead_letters_processor_parked",
            doc! { "processor": 1, "parkedAt": 1 },
        ),
        spec(
            DEAD_LETTERS_COLLECTION,
            "dead_letters_expire",
            doc! { "expireAt": 1 },
        )
        .ttl(Duration::ZERO, None),
        // The association and start-key indexes are partial on `ended: false`, so ended
        // instances neither route events nor hold a start key.
        spec(
            SAGAS_COLLECTION,
            "type_associations_live",
            doc! { "type": 1, "associations.k": 1, "associations.v": 1 },
        )
        .partial(live),
        spec(
            SAGAS_COLLECTION,
            "startKey_live_unique",
            doc! { "startKey": 1 },
        )
        .unique()
        .partial(doc! { "ended": false, "startKey": { "$exists": true } }),
        spec(SAGAS_COLLECTION, "endedAt_ttl", doc! { "endedAt": 1 }).ttl(
            settings.sagas_ended_retention,
            Some("SNODRA_SAGAS_ENDED_RETENTION_MS"),
        ),
        spec(
            SAGA_DISPATCH_COLLECTION,
            "sagaId_1_seq_1",
            doc! { "sagaId": 1, "seq": 1 },
        ),
        // What the relay's due-saga aggregation matches (dispatchedAt and failedAt unset) and
        // sorts by (sagaId, seq).
        spec(
            SAGA_DISPATCH_COLLECTION,
            "dispatchedAt_1_failedAt_1_sagaId_1_seq_1",
            doc! { "dispatchedAt": 1, "failedAt": 1, "sagaId": 1, "seq": 1 },
        ),
        spec(
            SAGA_DISPATCH_COLLECTION,
            "dispatchedAt_ttl",
            doc! { "dispatchedAt": 1 },
        )
        .ttl(
            settings.sagas_dispatch_retention,
            Some("SNODRA_SAGAS_DISPATCH_RETENTION_MS"),
        ),
        spec(
            SAGA_DISPATCH_COLLECTION,
            "failedAt_ttl",
            doc! { "failedAt": 1 },
        )
        .ttl(
            settings.sagas_failed_retention,
            Some("SNODRA_SAGAS_FAILED_RETENTION_MS"),
        ),
        spec(
            SAGA_DISPATCH_COLLECTION,
            "noticePending_noticeNextAt",
            doc! { "noticeNextAt": 1 },
        )
        .partial(doc! { "noticePending": true }),
        spec(
            SAGA_DISPATCH_LEASES_COLLECTION,
            "until_ttl",
            doc! { "until": 1 },
        )
        .ttl(Duration::ZERO, None),
        spec(
            DEADLINES_COLLECTION,
            "status_1_dueAt_1",
            doc! { "status": 1, "dueAt": 1 },
        ),
        spec(
            DEADLINES_COLLECTION,
            "sagaId_1_status_1",
            doc! { "sagaId": 1, "status": 1 },
        ),
        spec(
            DEADLINES_COLLECTION,
            "finishedAt_ttl",
            doc! { "finishedAt": 1 },
        )
        .ttl(
            settings.deadlines_retention,
            Some("SNODRA_DEADLINES_RETENTION_MS"),
        ),
        spec(
            SAGA_FAILURES_COLLECTION,
            "sagaType_1_lastFailedAt_1",
            doc! { "sagaType": 1, "lastFailedAt": 1 },
        ),
        spec(
            SAGA_FAILURES_COLLECTION,
            "lastFailedAt_ttl",
            doc! { "lastFailedAt": 1 },
        )
        .ttl(
            settings.sagas_failed_retention,
            Some("SNODRA_SAGAS_FAILED_RETENTION_MS"),
        ),
    ]
}

pub(crate) async fn ensure_indexes(
    db: &Database,
    settings: &MongoIndexSettings,
) -> Result<(), StoreError> {
    settings.validate()?;
    let specs = specs(settings);
    let mut collections: Vec<&str> = specs.iter().map(|s| s.collection).collect();
    collections.dedup();
    for collection in collections {
        let models: Vec<IndexModel> = specs
            .iter()
            .filter(|s| s.collection == collection)
            .map(Spec::model)
            .collect();
        db.collection::<Document>(collection)
            .create_indexes(models)
            .await
            .store()?;
    }
    Ok(())
}

/// With init-schema off: every index of `settings` exists with its keys, uniqueness, partial
/// filter and TTL; otherwise one error naming every difference (the collection and the index; a
/// TTL that differs names the retention's setting and both values).
pub(crate) async fn check_indexes(
    db: &Database,
    settings: &MongoIndexSettings,
) -> Result<(), StoreError> {
    settings.validate()?;
    let specs = specs(settings);
    let mut problems: Vec<String> = Vec::new();
    let mut collections: Vec<&str> = specs.iter().map(|s| s.collection).collect();
    collections.dedup();
    for collection in collections {
        let existing: Vec<Document> = match db
            .collection::<Document>(collection)
            .list_indexes()
            .await
        {
            Ok(cursor) => cursor
                .try_collect::<Vec<IndexModel>>()
                .await
                .store()?
                .into_iter()
                .map(|m| {
                    let mut d = m.options.map_or_else(Document::new, |o| {
                        mongodb::bson::to_document(&o).unwrap_or_default()
                    });
                    d.insert("key", m.keys);
                    d
                })
                .collect(),
            // A collection that does not exist has no index.
            Err(e) if matches!(&*e.kind, mongodb::error::ErrorKind::Command(c) if c.code == 26) => {
                Vec::new()
            }
            Err(e) => return Err(StoreError::Failed(MessagingError::Storage(e.to_string()))),
        };
        for spec in specs.iter().filter(|s| s.collection == collection) {
            match existing
                .iter()
                .find(|d| d.get_str("name").is_ok_and(|n| n == spec.name))
            {
                None => problems.push(format!("{collection} index {} is missing", spec.name)),
                Some(index) => problems.extend(
                    spec.differences(index)
                        .into_iter()
                        .map(|d| format!("{collection} index {}: {d}", spec.name)),
                ),
            }
        }
    }
    if problems.is_empty() {
        return Ok(());
    }
    Err(StoreError::Failed(MessagingError::InvalidMessage(format!(
        "The MongoDB message store's indexes differ from what this configuration needs (SNODRA_STORE_INIT_SCHEMA is off, so they are checked, not created): {}. Create them as the MongoDB layout says, or turn SNODRA_STORE_INIT_SCHEMA on",
        problems.join("; ")
    ))))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The TTL indexes take the service's retentions, `SNODRA_OUTBOX_RETENTION_MS` and
    /// `SNODRA_IDEMPOTENCY_RETENTION_MS` included; unset, they are the defaults.
    #[test]
    fn the_retentions_are_the_configs() {
        let mut config = Config::new("orders-service", "static://hub:7000");
        assert_eq!(
            MongoIndexSettings::from(&config),
            MongoIndexSettings::default()
        );
        config.outbox_retention = Duration::from_secs(3600);
        config.idempotency_retention = Duration::from_secs(2 * 86_400);
        let settings = MongoIndexSettings::from(&config);
        assert_eq!(settings.outbox_retention, Duration::from_secs(3600));
        assert_eq!(
            settings.idempotency_retention,
            Duration::from_secs(2 * 86_400)
        );
    }

    /// MongoDB's `expireAfterSeconds` is a 32-bit integer: a retention above 2^31-1 seconds is
    /// refused naming the setting, its value and the bound.
    #[test]
    fn a_retention_above_the_ttl_bound_is_refused_naming_the_setting() {
        let mut config = Config::new("orders-service", "static://hub:7000");
        config.outbox_retention = Duration::from_secs(2_147_483_647);
        assert!(MongoIndexSettings::from(&config).validate().is_ok());
        config.outbox_retention = Duration::from_secs(2_147_483_648);
        let refused = MongoIndexSettings::from(&config).validate().unwrap_err();
        let message = refused.into_messaging().to_string();
        assert!(
            message.contains("SNODRA_OUTBOX_RETENTION_MS") && message.contains("2147483647s"),
            "{message}"
        );
        let mut config = Config::new("orders-service", "static://hub:7000");
        config.deadlines_retention = Duration::from_secs(u64::from(u32::MAX));
        let message = MongoIndexSettings::from(&config)
            .validate()
            .unwrap_err()
            .into_messaging()
            .to_string();
        assert!(
            message.contains("SNODRA_DEADLINES_RETENTION_MS"),
            "{message}"
        );
    }
}
