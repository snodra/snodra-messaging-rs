//! service-c's named event processor and the example-only admin edge around it.
//!
//! The `audit` processor is its own subscription of the event store, `service-c.audit` (on Kafka
//! its consumer group), markers
//! `processor:audit:<eventId>`, its own dead letters. [`Audit::failing`] is example-only: while it
//! is on, every note whose text starts with `poison` fails (the others are handled), so the sandbox
//! can show a record parked as a dead letter, the later records of its key parked behind it while
//! other keys flow, and the key draining once it is off and the letters are retried. The HTTP side mirrors service-b's `AuditController` (same paths and JSON):
//!
//! - `POST /audit/notes` `{"key","text"}`: publish a [`ShoutAudit`] keyed by `key` (202).
//! - `POST /audit/failing?on=true|false`: the failure switch. `GET /audit/handled`: the notes the
//!   processor handled, in order (in memory, lost on restart).
//! - `GET /audit/dead-letters[?processor=&limit=]`, `GET /audit/dead-letters/count[?processor=]`,
//!   `POST /audit/dead-letters/{id}/retry`, `POST /audit/dead-letters/retry-all[?processor=audit]`,
//!   `DELETE /audit/dead-letters/{id}` (404 for an unknown letter): the library's `DeadLetters`.
//! - `GET /audit/resets`: the resets of the processor that replayed something, as
//!   its reset handler saw them:
//!   `[{"operationId","target","ranges":[{"partition","from","until"}]}]`.
//! - `GET /audit/notified`: the notes the processor's second handler handled, the one registered
//!   with `disallow_replay` (a replay adds nothing): `[{"key","text","at"}]`.
//!
//! The sandbox is closed; a real service puts its own authorization in front of such endpoints.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, RawQuery, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use snodra_messaging::event_store::ResetTarget;
use snodra_messaging::events::EventBus;
use snodra_messaging::processors::{
    DEFAULT_LIST_LIMIT, DeadLetters, EventOptions, ResetContext, RetryResult,
};
use snodra_messaging::store::DeadLetter;
use snodra_messaging::{MessagingError, SnodraMessagingBuilder};

use crate::messages::ShoutAudit;

/// The processor's name: `builder.event_handler_with::<ShoutAudit, _, _>(EventOptions::new().processing_group(PROCESSOR), ...)`.
pub const PROCESSOR: &str = "audit";
/// While the switch is on, a note whose text starts with this fails.
const POISON: &str = "poison";

/// What the `audit` processor handled and whether it is failing on demand; cheap to clone.
#[derive(Clone, Default)]
pub struct Audit(Arc<Inner>);

#[derive(Default)]
struct Inner {
    failing: AtomicBool,
    handled: Mutex<Vec<ShoutAudit>>,
    notified: Mutex<Vec<ShoutAudit>>,
    resets: Mutex<Vec<ResetView>>,
}

/// One reset as the processor's reset handler saw it, the JSON service-b's `/audit/resets` has.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ResetView {
    pub operation_id: String,
    /// `earliest`, `latest`, `timestamp <ms>` or `offsets {<partition>=<offset>, ...}`.
    pub target: String,
    pub ranges: Vec<RangeView>,
}

/// A range on Kafka, where a segment is a partition and a position an offset, both decimal.
#[derive(Serialize, Debug, Clone, PartialEq, Eq)]
pub struct RangeView {
    pub partition: i32,
    pub from: i64,
    pub until: i64,
}

impl From<&ResetContext> for ResetView {
    fn from(ctx: &ResetContext) -> ResetView {
        let target = match &ctx.target {
            ResetTarget::Earliest => "earliest".to_string(),
            ResetTarget::Latest => "latest".to_string(),
            ResetTarget::Timestamp(ms) => format!("timestamp {ms}"),
            ResetTarget::Positions(all) => format!(
                "offsets {{{}}}",
                all.iter()
                    .map(|(p, o)| format!("{p}={o}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        ResetView {
            operation_id: ctx.operation_id.clone(),
            target,
            ranges: ctx
                .ranges
                .iter()
                .map(|r| RangeView {
                    partition: r.segment.parse().expect("a Kafka partition"),
                    from: r.from.parse().expect("a Kafka offset"),
                    until: r.until.parse().expect("a Kafka offset"),
                })
                .collect(),
        }
    }
}

/// The `audit` processor's registrations on `builder`: its handler, a second handler there that a
/// replay never runs again, and its reset handler, all reporting to `audit`.
pub fn register(builder: SnodraMessagingBuilder, audit: &Audit) -> SnodraMessagingBuilder {
    let (handler, notifier, resets) = (audit.clone(), audit.clone(), audit.clone());
    builder
        .event_handler_with::<ShoutAudit, _, _>(
            EventOptions::new().processing_group(PROCESSOR),
            move |e, _ctx| {
                let handled = handler.handle(e);
                async move { handled }
            },
        )
        .event_handler_with::<ShoutAudit, _, _>(
            EventOptions::new()
                .processing_group(PROCESSOR)
                .disallow_replay(),
            move |e, _ctx| {
                notifier.notify(e);
                async { Ok(()) }
            },
        )
        .reset_handler(PROCESSOR, move |ctx| {
            resets.reset(&ctx);
            async { Ok(()) }
        })
}

impl Audit {
    /// The processor's handler: records the note, or fails a poison note while
    /// [`set_failing`](Self::set_failing) is on.
    pub fn handle(&self, note: ShoutAudit) -> Result<(), MessagingError> {
        if self.0.failing.load(Ordering::Relaxed) && note.text.starts_with(POISON) {
            return Err(MessagingError::RetryableExternal(format!(
                "the audit processor is failing on demand (key={} text={})",
                note.key, note.text
            )));
        }
        tracing::info!("C: audited key={} text={}", note.key, note.text);
        self.0
            .handled
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(note);
        Ok(())
    }

    pub fn set_failing(&self, on: bool) {
        self.0.failing.store(on, Ordering::Relaxed);
    }

    /// The notes handled so far, in the order they were handled.
    pub fn handled(&self) -> Vec<ShoutAudit> {
        self.0
            .handled
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The processor's second handler, registered with `disallow_replay`: a note it "notifies"
    /// (a stand-in for an e-mail) is never notified again by a replay.
    pub fn notify(&self, note: ShoutAudit) {
        tracing::info!("C: notified key={} text={}", note.key, note.text);
        self.0
            .notified
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(note);
    }

    pub fn notified(&self) -> Vec<ShoutAudit> {
        self.0
            .notified
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// The processor's reset handler: records the reset (it keeps no projection to clear).
    pub fn reset(&self, ctx: &ResetContext) {
        let view = ResetView::from(ctx);
        tracing::info!(
            "C: audit reset operation={} target={} ranges={}",
            view.operation_id,
            view.target,
            view.ranges.len()
        );
        self.0
            .resets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(view);
    }

    pub fn resets(&self) -> Vec<ResetView> {
        self.0
            .resets
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

/// One dead letter as the sandbox shows it, the JSON service-b's `LetterView` has.
#[derive(Serialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct LetterView {
    pub id: String,
    pub processor: String,
    pub key: Option<String>,
    pub event_type: Option<String>,
    pub reason: &'static str,
    pub attempts: i32,
    pub error: String,
    pub blocked_by: Option<String>,
}

impl From<DeadLetter> for LetterView {
    fn from(letter: DeadLetter) -> LetterView {
        LetterView {
            id: letter.id,
            processor: letter.processor,
            key: letter.key,
            event_type: letter.event_type,
            reason: letter.reason.as_str(),
            attempts: letter.attempts,
            error: format!("{}: {}", letter.error.type_name, letter.error.message),
            blocked_by: letter.blocked_by,
        }
    }
}

/// What a retry did: the `result` (`Retried`, `Duplicate`, `Failed`, `Blocked`, `Skipped`, `NotRetriable`,
/// `NotFound`) and its `detail` (the failure, the blocking letter).
#[derive(Serialize, Debug, PartialEq, Eq)]
pub struct RetryView {
    pub result: &'static str,
    pub detail: Option<String>,
}

impl From<RetryResult> for RetryView {
    fn from(result: RetryResult) -> RetryView {
        let (result, detail) = match result {
            RetryResult::Retried => ("Retried", None),
            RetryResult::Duplicate => ("Duplicate", None),
            RetryResult::Failed(message) => ("Failed", Some(message)),
            RetryResult::Blocked(head) => ("Blocked", Some(head)),
            RetryResult::NotRetriable => ("NotRetriable", None),
            RetryResult::NotFound => ("NotFound", None),
            RetryResult::Skipped {
                letter_version,
                consumed_version,
            } => (
                "Skipped",
                Some(format!(
                    "letter is version {letter_version}, the processor consumes version {consumed_version}"
                )),
            ),
        };
        RetryView { result, detail }
    }
}

/// The value of `name` in a raw query string (`on=true&limit=5`), when it has one.
fn param<'a>(query: &'a Option<String>, name: &str) -> Option<&'a str> {
    query
        .as_deref()?
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v)
        .filter(|v| !v.is_empty())
}

#[derive(Clone)]
pub struct AuditHttp {
    pub audit: Audit,
    pub events: EventBus,
    pub dead_letters: DeadLetters,
}

pub fn router(http: AuditHttp) -> Router {
    Router::new()
        .route("/audit/notes", post(publish))
        .route("/audit/failing", post(failing))
        .route("/audit/handled", get(handled))
        .route("/audit/notified", get(notified))
        .route("/audit/resets", get(resets))
        .route("/audit/dead-letters", get(list))
        .route("/audit/dead-letters/count", get(count))
        .route("/audit/dead-letters/retry-all", post(retry_all))
        .route("/audit/dead-letters/{id}/retry", post(retry))
        .route("/audit/dead-letters/{id}", delete(discard))
        .with_state(http)
}

fn json<T: Serialize>(status: StatusCode, body: &T) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/json")],
        serde_json::to_vec(body).unwrap_or_default(),
    )
        .into_response()
}

/// A processor this instance does not run (`InvalidMessage`) is the caller's mistake (400); any
/// other failure of the admin API, such as a mode without letters, is a conflict or a server error.
fn failure(e: MessagingError) -> Response {
    let status = match e {
        MessagingError::InvalidMessage(_) => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, e.to_string()).into_response()
}

#[derive(Deserialize)]
struct AuditRequest {
    key: String,
    text: String,
}

async fn publish(State(http): State<AuditHttp>, body: Bytes) -> Response {
    let Ok(request) = serde_json::from_slice::<AuditRequest>(&body) else {
        return (
            StatusCode::BAD_REQUEST,
            "body must be {\"key\":...,\"text\":...}",
        )
            .into_response();
    };
    if request.key.trim().is_empty() {
        return (StatusCode::BAD_REQUEST, "key must not be blank").into_response();
    }
    let note = ShoutAudit {
        key: request.key,
        text: request.text,
        at: Utc::now(),
    };
    match http.events.publish(&note, Some(&note.key)).await {
        Ok(()) => json(StatusCode::ACCEPTED, &note),
        Err(e) => failure(e),
    }
}

async fn failing(State(http): State<AuditHttp>, RawQuery(query): RawQuery) -> Response {
    let Some(on) = param(&query, "on").and_then(|v| v.parse::<bool>().ok()) else {
        return (StatusCode::BAD_REQUEST, "on=true or on=false").into_response();
    };
    http.audit.set_failing(on);
    json(StatusCode::OK, &serde_json::json!({ "failing": on }))
}

async fn handled(State(http): State<AuditHttp>) -> Response {
    json(StatusCode::OK, &http.audit.handled())
}

async fn notified(State(http): State<AuditHttp>) -> Response {
    json(StatusCode::OK, &http.audit.notified())
}

async fn resets(State(http): State<AuditHttp>) -> Response {
    json(StatusCode::OK, &http.audit.resets())
}

async fn list(State(http): State<AuditHttp>, RawQuery(query): RawQuery) -> Response {
    // A limit that is not a number is a 400, as service-b's; 0 is the library's error (400 too).
    let limit = match param(&query, "limit").map(str::parse) {
        None => DEFAULT_LIST_LIMIT,
        Some(Ok(limit)) => limit,
        Some(Err(_)) => {
            return (StatusCode::BAD_REQUEST, "limit must be a number >= 1").into_response();
        }
    };
    match http
        .dead_letters
        .list(param(&query, "processor"), limit)
        .await
    {
        Ok(letters) => json(
            StatusCode::OK,
            &letters
                .into_iter()
                .map(LetterView::from)
                .collect::<Vec<_>>(),
        ),
        Err(e) => failure(e),
    }
}

async fn count(State(http): State<AuditHttp>, RawQuery(query): RawQuery) -> Response {
    match http.dead_letters.count(param(&query, "processor")).await {
        Ok(count) => json(StatusCode::OK, &serde_json::json!({ "count": count })),
        Err(e) => failure(e),
    }
}

async fn retry(State(http): State<AuditHttp>, Path(id): Path<String>) -> Response {
    match http.dead_letters.retry(&id).await {
        Ok(result) => json(StatusCode::OK, &RetryView::from(result)),
        Err(e) => failure(e),
    }
}

async fn retry_all(State(http): State<AuditHttp>, RawQuery(query): RawQuery) -> Response {
    match http
        .dead_letters
        .retry_all(param(&query, "processor").unwrap_or(PROCESSOR))
        .await
    {
        Ok(r) => json(
            StatusCode::OK,
            &serde_json::json!({
                "retried": r.retried, "failed": r.failed, "blocked": r.blocked, "skipped": r.skipped
            }),
        ),
        Err(e) => failure(e),
    }
}

async fn discard(State(http): State<AuditHttp>, Path(id): Path<String>) -> Response {
    match http.dead_letters.discard(&id).await {
        Ok(true) => StatusCode::OK.into_response(),
        Ok(false) => (StatusCode::NOT_FOUND, format!("no dead letter {id}")).into_response(),
        Err(e) => failure(e),
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};
    use serde_json::json;
    use snodra_messaging::MessageType;
    use snodra_messaging::MessagingError;
    use snodra_messaging::processors::RetryResult;
    use snodra_messaging::store::{DeadLetter, DeadLetterError, DeadLetterReason};

    use axum::extract::{RawQuery, State};
    use axum::http::StatusCode;
    use snodra_messaging::config::DeadLetterMode;
    use snodra_messaging::events::EventBus;
    use snodra_messaging::processors::DeadLetters;

    use super::{Audit, AuditHttp, LetterView, RetryView, list, param};
    use crate::messages::ShoutAudit;

    fn note(key: &str, text: &str) -> ShoutAudit {
        ShoutAudit {
            key: key.into(),
            text: text.into(),
            at: Utc.timestamp_opt(0, 0).unwrap(),
        }
    }

    #[test]
    fn the_note_has_its_own_wire_name_and_fields() {
        assert_eq!(ShoutAudit::TYPE, "examples.ShoutAudit");
        let value = serde_json::to_value(note("k1", "hello")).unwrap();
        assert_eq!(value["key"], "k1");
        assert_eq!(value["text"], "hello");
        assert!(value["at"].is_string());
    }

    #[test]
    fn notes_are_recorded_in_the_order_they_were_handled() {
        let audit = Audit::default();
        audit.handle(note("k1", "first")).unwrap();
        audit.handle(note("k2", "other")).unwrap();
        audit.handle(note("k1", "second")).unwrap();
        let texts: Vec<_> = audit.handled().into_iter().map(|n| n.text).collect();
        assert_eq!(texts, ["first", "other", "second"]);
    }

    #[test]
    fn while_failing_a_poison_note_fails_and_is_not_recorded_then_it_works_again() {
        let audit = Audit::default();
        audit.set_failing(true);

        let error = audit.handle(note("k1", "poison-1")).unwrap_err();
        assert!(matches!(error, MessagingError::RetryableExternal(_)));
        assert_eq!(
            error.to_string(),
            "the audit processor is failing on demand (key=k1 text=poison-1)"
        );
        assert!(audit.handled().is_empty());

        audit.set_failing(false);
        audit.handle(note("k1", "poison-1")).unwrap();
        assert_eq!(audit.handled().len(), 1);
    }

    #[test]
    fn while_failing_the_other_notes_are_handled_whatever_their_key() {
        let audit = Audit::default();
        audit.set_failing(true);
        audit.handle(note("k2", "fine")).unwrap();
        audit.handle(note("k1", "not poisoned")).unwrap();
        assert_eq!(audit.handled().len(), 2);
    }

    #[test]
    fn a_clone_shares_the_switch_and_the_notes() {
        let audit = Audit::default();
        let handler = audit.clone();
        audit.set_failing(true);
        assert!(handler.handle(note("k", "poison")).is_err());
        audit.set_failing(false);
        handler.handle(note("k", "poison")).unwrap();
        assert_eq!(audit.handled().len(), 1);
    }

    #[test]
    fn a_retry_is_shown_by_result_name_with_the_failure_or_the_blocking_letter_as_detail() {
        let view = |r: RetryResult| serde_json::to_value(RetryView::from(r)).unwrap();
        assert_eq!(
            view(RetryResult::Retried),
            json!({"result": "Retried", "detail": null})
        );
        assert_eq!(
            view(RetryResult::Failed("boom".into())),
            json!({"result": "Failed", "detail": "boom"})
        );
        assert_eq!(
            view(RetryResult::Blocked("a".into())),
            json!({"result": "Blocked", "detail": "a"})
        );
        assert_eq!(view(RetryResult::NotFound)["result"], "NotFound");
        assert_eq!(view(RetryResult::Duplicate)["result"], "Duplicate");
        assert_eq!(view(RetryResult::NotRetriable)["result"], "NotRetriable");
    }

    #[test]
    fn a_letter_is_shown_the_way_service_b_shows_it() {
        let letter = DeadLetter {
            id: "audit:snodra.events:0:8".into(),
            processor: "audit".into(),
            source: "snodra.events".into(),
            segment: "0".into(),
            position: "8".into(),
            key: Some("k1".into()),
            event_id: None,
            event_type: Some("examples.ShoutAudit".into()),
            headers: Default::default(),
            payload: Vec::new(),
            reason: DeadLetterReason::Sequenced,
            error: DeadLetterError::new("Sequenced", "an earlier letter"),
            blocked_by: Some("audit:snodra.events:0:7".into()),
            attempts: 0,
            parked_at_ms: 1_793_750_400_000,
            last_attempt_at_ms: 1_793_750_400_000,
            expire_at_ms: 1_796_342_400_000,
            replay: false,
        };
        assert_eq!(
            serde_json::to_value(LetterView::from(letter)).unwrap(),
            json!({
                "id": "audit:snodra.events:0:8", "processor": "audit", "key": "k1",
                "eventType": "examples.ShoutAudit", "reason": "SEQUENCED", "attempts": 0,
                "error": "Sequenced: an earlier letter", "blockedBy": "audit:snodra.events:0:7",
            })
        );
    }

    /// A limit below 1, or one that is not a number, is the caller's mistake (service-b's 400),
    /// answered before any database work.
    #[tokio::test]
    async fn a_list_limit_below_one_or_not_a_number_is_a_bad_request() {
        // No store: the answer comes before any store work.
        let http = AuditHttp {
            audit: Audit::default(),
            events: EventBus::new(),
            dead_letters: DeadLetters::new(None, DeadLetterMode::Collection, vec![]),
        };
        for limit in ["0", "-1", "ten"] {
            let response = list(
                State(http.clone()),
                RawQuery(Some(format!("limit={limit}"))),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "limit={limit}");
        }
    }

    #[test]
    fn a_reset_is_shown_the_way_service_b_shows_it() {
        use snodra_messaging::event_store::{ReplayRange, ResetTarget};
        use snodra_messaging::processors::ResetContext;
        let audit = Audit::default();
        let ctx = |target| ResetContext {
            processor: "audit".into(),
            operation_id: "op-1".into(),
            target,
            ranges: vec![ReplayRange {
                source: "snodra.events".into(),
                segment: "1".into(),
                from: "3".into(),
                until: "9".into(),
            }],
        };
        audit.reset(&ctx(ResetTarget::Earliest));
        audit.reset(&ctx(ResetTarget::Positions(vec![
            ("0".into(), "12".into()),
            ("1".into(), "3".into()),
        ])));
        audit.reset(&ctx(ResetTarget::Timestamp(1700)));
        let views = serde_json::to_value(audit.resets()).unwrap();
        assert_eq!(
            views[0],
            json!({"operationId": "op-1", "target": "earliest", "ranges": [{"partition": 1, "from": 3, "until": 9}]})
        );
        assert_eq!(views[1]["target"], "offsets {0=12, 1=3}");
        assert_eq!(views[2]["target"], "timestamp 1700");
    }

    #[test]
    fn notified_notes_are_kept_apart_from_the_handled_ones() {
        let audit = Audit::default();
        audit.notify(note("k1", "hello"));
        assert_eq!(audit.notified().len(), 1);
        assert!(audit.handled().is_empty());
    }

    #[test]
    fn a_query_parameter_is_read_by_name() {
        let query = Some("processor=audit&limit=5&on=".to_string());
        assert_eq!(param(&query, "processor"), Some("audit"));
        assert_eq!(param(&query, "limit"), Some("5"));
        assert_eq!(param(&query, "on"), None, "an empty value is no value");
        assert_eq!(param(&query, "other"), None);
        assert_eq!(param(&None, "processor"), None);
    }
}

/// The `audit` processor in the zero-infrastructure mode (`snodra_messaging::testing`): on the
/// in-memory event store and message store, no Kafka, MongoDB or hub. What the sandbox shows with
/// containers (`examples/smoke.sh`), as a unit test.
#[cfg(test)]
mod zero_infrastructure {
    use std::time::Duration;

    use chrono::Utc;
    use snodra_messaging::SnodraMessaging;
    use snodra_messaging::processors::RetryResult;
    use snodra_messaging::store::DeadLetterReason;
    use snodra_messaging::testing::InMemoryStores;

    use super::{Audit, PROCESSOR, register};
    use crate::messages::ShoutAudit;

    const WITHIN: Duration = Duration::from_secs(10);

    fn note(key: &str, text: &str) -> ShoutAudit {
        ShoutAudit {
            key: key.into(),
            text: text.into(),
            at: Utc::now(),
        }
    }

    async fn handled(audit: &Audit, count: usize) -> Vec<String> {
        let deadline = tokio::time::Instant::now() + WITHIN;
        loop {
            let texts: Vec<String> = audit.handled().into_iter().map(|n| n.text).collect();
            if texts.len() >= count || tokio::time::Instant::now() >= deadline {
                return texts;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// A note the service publishes (as `POST /audit/notes` does) reaches the event store and its
    /// `audit` processor; a poison note while failing is parked as a dead letter, holds back the
    /// later note of its key while another key flows, and both are handled once it is retried.
    #[tokio::test]
    async fn the_audit_processor_runs_without_infrastructure() {
        let stores = InMemoryStores::new();
        let mut config = stores.config("service-c");
        config.consumer_max_attempts = 2;
        let audit = Audit::default();
        let builder = stores.install(SnodraMessaging::builder(config).await.unwrap());
        let events = builder.events();
        let app = register(builder, &audit).start().await.unwrap();

        events
            .publish(&note("k1", "hello"), Some("k1"))
            .await
            .unwrap();
        let published = stores
            .wait_published::<ShoutAudit>(1, WITHIN)
            .await
            .unwrap();
        assert_eq!(published[0].text, "hello", "the service published it");
        assert_eq!(handled(&audit, 1).await, ["hello"]);

        audit.set_failing(true);
        stores
            .publish(&note("k2", "poison-1"), Some("k2"))
            .await
            .unwrap();
        let letters = stores.wait_dead_letters(1, WITHIN).await.unwrap();
        assert_eq!(letters[0].processor, PROCESSOR);
        assert_eq!(letters[0].key.as_deref(), Some("k2"));
        assert_eq!(letters[0].reason, DeadLetterReason::HandlerFailed);
        stores
            .publish(&note("k2", "after"), Some("k2"))
            .await
            .unwrap();
        stores
            .publish(&note("k3", "other"), Some("k3"))
            .await
            .unwrap();
        assert_eq!(handled(&audit, 2).await, ["hello", "other"]);
        let letters = stores.wait_dead_letters(2, WITHIN).await.unwrap();
        assert_eq!(
            letters[1].reason,
            DeadLetterReason::Sequenced,
            "parked behind the poison note"
        );

        audit.set_failing(false);
        let dead_letters = app.dead_letters();
        for letter in letters {
            assert_eq!(
                dead_letters.retry(&letter.id).await.unwrap(),
                RetryResult::Retried
            );
        }
        assert_eq!(
            handled(&audit, 4).await,
            ["hello", "other", "poison-1", "after"]
        );
        assert!(stores.dead_letters().await.unwrap().is_empty());
        app.shutdown().await;
    }
}
