//! The contract documents of the library's own message types: the five `snodra.events.*` browser
//! queries and the saga failure notice. They are checked in under `tests/fixtures/schemas`, so a
//! change to a type that changes its document (a new version is then due) fails here.
//!
//! The `Search` and `Tail` payloads and the `Tail` response contain a hand-written description
//! (`TimeArg` is an integer or a string, `TailEvent` is one of four one-key objects), so they are
//! reported as overrides; every other document is generated.

use snodra_messaging::event_store::browse::{
    GetRequest, LagRequest, SearchRequest, SourcesRequest, TailRequest,
};
use snodra_messaging::schema::{self, Document, canonical};
use snodra_messaging::{MessagingError, SagaCommandFailed};

fn check(name: &str, document: Result<Document, MessagingError>, hand_written: bool) {
    let document = document.unwrap_or_else(|e| panic!("{name}: {e}"));
    let path = format!(
        "{}/tests/fixtures/schemas/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path}: {e}"));
    assert_eq!(
        canonical(&document.schema).unwrap(),
        canonical(expected.trim_end()).unwrap(),
        "{name} changed: {}",
        document.schema
    );
    assert_eq!(document.version, 1, "{name}");
    assert_eq!(document.schema_override, hand_written, "{name}");
    // valid and within the hub's limits, as a registration would check
    schema::check_limits(name, document.schema.as_bytes(), "The JSON Schema").unwrap();
    // generation is deterministic: the same bytes every time
    assert_eq!(
        document.schema,
        canonical(&document.schema).unwrap(),
        "{name} is canonical"
    );
}

#[test]
fn the_browser_search_documents() {
    check("search.payload", schema::payload::<SearchRequest>(), true);
    check(
        "search.response",
        schema::query_response::<SearchRequest>(),
        false,
    );
}

#[test]
fn the_browser_get_documents() {
    check("get.payload", schema::payload::<GetRequest>(), false);
    check(
        "get.response",
        schema::query_response::<GetRequest>(),
        false,
    );
}

#[test]
fn the_browser_sources_documents() {
    check(
        "sources.payload",
        schema::payload::<SourcesRequest>(),
        false,
    );
    check(
        "sources.response",
        schema::query_response::<SourcesRequest>(),
        false,
    );
}

#[test]
fn the_browser_lag_documents() {
    check("lag.payload", schema::payload::<LagRequest>(), false);
    check(
        "lag.response",
        schema::query_response::<LagRequest>(),
        false,
    );
}

#[test]
fn the_browser_tail_documents() {
    check("tail.payload", schema::payload::<TailRequest>(), true);
    check(
        "tail.response",
        schema::streaming_response::<TailRequest>(),
        true,
    );
}

#[test]
fn the_saga_failure_notice_document() {
    check(
        "saga.payload",
        schema::payload::<SagaCommandFailed>(),
        false,
    );
}

/// The documents describe what the types write: every key of a written value is a property.
#[test]
fn the_documents_match_what_serde_writes() {
    use snodra_messaging::event_store::browse::{EventFilter, TimeArg};
    let request = SearchRequest {
        source: Some("s".into()),
        filters: EventFilter {
            from: Some(TimeArg::Millis(1)),
            to: Some(TimeArg::Text("2026-11-05T10:00:00Z".into())),
            type_name: Some("t".into()),
            key: Some("k".into()),
            source: Some("s".into()),
            correlation_id: Some("c".into()),
            user_id: Some("u".into()),
            event_id: Some("e".into()),
            q: Some("q".into()),
        },
        limit: Some(1),
        cursor: Some("c".into()),
        max_scanned: Some(1),
        timeout_ms: Some(1),
    };
    let doc: serde_json::Value =
        serde_json::from_str(&schema::payload::<SearchRequest>().unwrap().schema).unwrap();
    let written = serde_json::to_value(&request).unwrap();
    let keys = |v: &serde_json::Value| -> std::collections::BTreeSet<String> {
        v.as_object().unwrap().keys().cloned().collect()
    };
    assert_eq!(keys(&written), keys(&doc["properties"]));
    assert_eq!(
        keys(&written["filters"]),
        keys(&doc["properties"]["filters"]["properties"])
    );
    let failed = SagaCommandFailed {
        saga_id: "s".into(),
        command_type: "c".into(),
        idempotency_key: "k".into(),
        reason: snodra_messaging::FailureReason::UnknownOutcome,
        message: "m".into(),
    };
    let doc: serde_json::Value =
        serde_json::from_str(&schema::payload::<SagaCommandFailed>().unwrap().schema).unwrap();
    let written = serde_json::to_value(&failed).unwrap();
    assert_eq!(keys(&written), keys(&doc["properties"]));
    assert!(
        doc["properties"]["reason"]["enum"]
            .as_array()
            .unwrap()
            .contains(&written["reason"])
    );
}
