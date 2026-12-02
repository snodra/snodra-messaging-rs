//! Errors seen by callers, mirroring `MessagingExceptions.kt` and the hub `ErrorCode`s.

use crate::proto::ErrorCode;

/// What a hub's `NO_HANDLER` message contains when the type is served at other versions.
const LIVE_VERSIONS: &str = "; live: ";

#[derive(Debug, thiserror::Error)]
pub enum MessagingError {
    /// Nobody handles the type. `detail` is the hub's own message when it says more than the type
    /// is unserved: with the schema catalogue on, a contract nobody serves at these versions names
    /// the versions that are live (`no handler for orders.Place (payload 1, response 1); live:
    /// (payload 2, response 2)`), which is what tells a caller its versions are the problem.
    #[error("No handler registered for '{type_name}'{}", detail.as_deref().map(|d| format!(": {d}")).unwrap_or_default())]
    NoHandler {
        type_name: String,
        detail: Option<String>,
    },
    #[error("Timed out waiting for reply to '{0}'")]
    Timeout(String),
    #[error("Handler for '{0}' disconnected")]
    HandlerDisconnected(String),
    /// Hub code RESOURCE_EXHAUSTED: the hub's queue or session buffer for the target instance is
    /// full (flow control). The handler never saw the request; a retry after a backoff is safe.
    /// `reason` is the hub's own for a subscription (a subscriber buffer overflow, an instance's
    /// subscription limit); `None` reads "its hub queue or session buffer is full".
    #[error("Handler for '{type_name}' is busy: {}", reason.as_deref().unwrap_or("its hub queue or session buffer is full"))]
    HandlerBusy {
        type_name: String,
        reason: Option<String>,
    },
    #[error("{message}")]
    RemoteHandler {
        type_name: String,
        message: String,
        details: Vec<u8>,
    },
    #[error("{0}")]
    Unauthenticated(String),
    #[error("{0}")]
    AccessDenied(String),
    #[error("{0}")]
    InvalidMessage(String),
    /// The request was never written to a live hub stream (no hub took it within the call's
    /// deadline, or the hub is turned off): the hub never saw it, a retry is safe.
    #[error("{0}")]
    HubUnavailable(String),
    /// The request was written to a hub stream that broke before the answer arrived: the outcome
    /// is unknown (the handler may have run).
    #[error("{0}")]
    HubConnectionLost(String),
    #[error("{0}")]
    HubRegistrationRejected(String),
    /// A message type's contract cannot be built: a version below 1, or a JSON Schema the library
    /// cannot generate, or an override outside the hub's limits. Found before the library
    /// connects; the text names the type.
    #[error("{0}")]
    InvalidContract(String),
    /// Hub code CANCELLED: the hub ended a streaming query (it outlived
    /// `SNODRA_SERVER_MAX_STREAM_DURATION`). Not retried.
    #[error("{0}")]
    Cancelled(String),
    #[error("serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("storage error: {0}")]
    Storage(String),
    #[error("transport error: {0}")]
    Transport(String),
    /// An adapter's external call failed in a way a later attempt may cure (a timeout, a 503, a
    /// rate limit). Adapters never retry internally; the
    /// saga relay owns the backoff. It crosses the hub as `HANDLER_ERROR` with the
    /// [`RETRYABLE_MARKER`](crate::saga::RETRYABLE_MARKER) in `details`, and an
    /// idempotent handler resets its call record for it, so the next attempt runs the body.
    #[error("{0}")]
    RetryableExternal(String),
    /// Whether the external system acted is unknown (a connection broke after the request went
    /// out, or an earlier call of the key crashed mid-way). It crosses the hub as
    /// `HANDLER_ERROR` with the
    /// [`UNKNOWN_OUTCOME_MARKER`](crate::saga::UNKNOWN_OUTCOME_MARKER) in `details`; the relay
    /// reports it as `SagaCommandFailed(UNKNOWN_OUTCOME)`, and an idempotent handler never calls
    /// the key's body again.
    #[error("{0}")]
    UnknownOutcome(String),
}

impl MessagingError {
    /// Nobody handles `type_name`.
    pub fn no_handler(type_name: impl Into<String>) -> Self {
        Self::NoHandler {
            type_name: type_name.into(),
            detail: None,
        }
    }

    /// A handler's refusal with a plain message (`Err(MessagingError::handler_failed("the order
    /// is already shipped"))`): the caller reads `HANDLER_ERROR` with exactly `message`, no type
    /// or variant prefix, and details `[]` (an empty JSON list), and gets a
    /// [`RemoteHandler`](Self::RemoteHandler) that says `message` as it is.
    pub fn handler_failed(message: impl Into<String>) -> MessagingError {
        Self::RemoteHandler {
            type_name: String::new(),
            message: message.into(),
            details: b"[]".to_vec(),
        }
    }

    /// The `NO_HANDLER` of a hub: its message is kept when it names the live versions of the
    /// contract (it contains `"; live: "`), else the error is the plain one.
    fn no_handler_with(type_name: &str, message: &str) -> Self {
        Self::NoHandler {
            type_name: type_name.to_string(),
            detail: message.contains(LIVE_VERSIONS).then(|| message.to_string()),
        }
    }

    /// Maps a hub `Error` to the exception a caller gets, as the reference library does.
    pub fn from_hub(type_name: &str, code: i32, message: &str, details: &[u8]) -> Self {
        Self::from_wire(type_name, code, message, details, false)
    }

    /// [`from_hub`](Self::from_hub) for the answers of a subscription, whose
    /// `RESOURCE_EXHAUSTED` says why (a subscriber buffer overflow, an instance's subscription
    /// limit): that reason is kept.
    pub fn from_hub_subscription(
        type_name: &str,
        code: i32,
        message: &str,
        details: &[u8],
    ) -> Self {
        Self::from_wire(type_name, code, message, details, true)
    }

    fn from_wire(
        type_name: &str,
        code: i32,
        message: &str,
        details: &[u8],
        subscription: bool,
    ) -> Self {
        match ErrorCode::try_from(code).unwrap_or(ErrorCode::Unspecified) {
            ErrorCode::NoHandler => Self::no_handler_with(type_name, message),
            ErrorCode::Timeout => Self::Timeout(type_name.to_string()),
            ErrorCode::HandlerDisconnected => Self::HandlerDisconnected(type_name.to_string()),
            ErrorCode::Unauthenticated => Self::Unauthenticated(message.to_string()),
            ErrorCode::InvalidRequest => Self::InvalidMessage(message.to_string()),
            ErrorCode::PermissionDenied => Self::AccessDenied(message.to_string()),
            ErrorCode::ResourceExhausted => Self::HandlerBusy {
                type_name: type_name.to_string(),
                reason: Some(message.to_string()).filter(|m| subscription && !m.is_empty()),
            },
            // The hub ended a streaming query: its message as it is.
            ErrorCode::Cancelled => Self::Cancelled(if message.is_empty() {
                "cancelled by the hub".to_string()
            } else {
                message.to_string()
            }),
            ErrorCode::HandlerError | ErrorCode::Unspecified => Self::RemoteHandler {
                type_name: type_name.to_string(),
                message: message.to_string(),
                details: details.to_vec(),
            },
        }
    }

    /// The `details` a handler's error carries inside a `Reply`: an adapter's failure kind
    ///, or what a remote handler sent.
    pub fn reply_details(&self) -> Vec<u8> {
        match self {
            Self::RemoteHandler { details, .. } => details.clone(),
            Self::RetryableExternal(_) => crate::saga::RETRYABLE_MARKER.to_vec(),
            Self::UnknownOutcome(_) => crate::saga::UNKNOWN_OUTCOME_MARKER.to_vec(),
            _ => Vec::new(),
        }
    }

    /// The variant's name (`"Storage"`, `"RemoteHandler"`, ...): a dead letter's `error.type`.
    pub fn variant_name(&self) -> &'static str {
        match self {
            Self::NoHandler { .. } => "NoHandler",
            Self::Timeout(_) => "Timeout",
            Self::HandlerDisconnected(_) => "HandlerDisconnected",
            Self::HandlerBusy { .. } => "HandlerBusy",
            Self::RemoteHandler { .. } => "RemoteHandler",
            Self::Unauthenticated(_) => "Unauthenticated",
            Self::AccessDenied(_) => "AccessDenied",
            Self::InvalidMessage(_) => "InvalidMessage",
            Self::HubUnavailable(_) => "HubUnavailable",
            Self::HubConnectionLost(_) => "HubConnectionLost",
            Self::HubRegistrationRejected(_) => "HubRegistrationRejected",
            Self::InvalidContract(_) => "InvalidContract",
            Self::Cancelled(_) => "Cancelled",
            Self::Serialization(_) => "Serialization",
            Self::Storage(_) => "Storage",
            Self::Transport(_) => "Transport",
            Self::RetryableExternal(_) => "RetryableExternal",
            Self::UnknownOutcome(_) => "UnknownOutcome",
        }
    }

    /// The code a handler's error becomes inside a `Reply`.
    pub fn to_reply_code(&self) -> ErrorCode {
        match self {
            Self::NoHandler { .. } => ErrorCode::NoHandler,
            Self::Unauthenticated(_) => ErrorCode::Unauthenticated,
            Self::AccessDenied(_) => ErrorCode::PermissionDenied,
            Self::InvalidMessage(_) => ErrorCode::InvalidRequest,
            _ => ErrorCode::HandlerError,
        }
    }
}

impl From<tonic::Status> for MessagingError {
    fn from(status: tonic::Status) -> Self {
        Self::Transport(status.to_string())
    }
}

impl From<crate::event_store::EventStoreError> for MessagingError {
    fn from(e: crate::event_store::EventStoreError) -> Self {
        Self::Transport(e.to_string())
    }
}

#[cfg(test)]
mod tests {
    const LIVE: &str =
        "no handler for orders.Place (payload 1, response 1); live: (payload 2, response 2)";

    #[test]
    fn a_no_handler_that_names_the_live_versions_keeps_the_hubs_message() {
        let e = MessagingError::from_hub("orders.Place", ErrorCode::NoHandler as i32, LIVE, &[]);
        assert!(
            matches!(&e, MessagingError::NoHandler { type_name, detail: Some(d) }
            if type_name == "orders.Place" && d == LIVE),
            "{e:?}"
        );
        assert_eq!(
            e.to_string(),
            format!("No handler registered for 'orders.Place': {LIVE}")
        );
        assert_eq!(e.variant_name(), "NoHandler");
        assert_eq!(e.to_reply_code(), ErrorCode::NoHandler);
        // The subscription mapping keeps it too.
        let e = MessagingError::from_hub_subscription(
            "orders.Place",
            ErrorCode::NoHandler as i32,
            LIVE,
            &[],
        );
        assert!(e.to_string().ends_with("(payload 2, response 2)"), "{e}");
    }

    #[test]
    fn a_plain_no_handler_is_what_it_was() {
        for message in ["no handler", "", "no handler for orders.Place"] {
            let e =
                MessagingError::from_hub("orders.Place", ErrorCode::NoHandler as i32, message, &[]);
            assert!(
                matches!(&e, MessagingError::NoHandler { detail: None, .. }),
                "{e:?}"
            );
            assert_eq!(e.to_string(), "No handler registered for 'orders.Place'");
        }
        assert_eq!(
            MessagingError::no_handler("t.X").to_string(),
            "No handler registered for 't.X'"
        );
    }

    #[test]
    fn the_variant_name_is_the_dead_letter_error_type() {
        assert_eq!(
            MessagingError::Storage("x".into()).variant_name(),
            "Storage"
        );
        assert_eq!(
            MessagingError::InvalidMessage("x".into()).variant_name(),
            "InvalidMessage"
        );
        assert_eq!(
            MessagingError::RemoteHandler {
                type_name: "t".into(),
                message: "m".into(),
                details: vec![],
            }
            .variant_name(),
            "RemoteHandler"
        );
        let json = serde_json::from_str::<serde_json::Value>("{").unwrap_err();
        assert_eq!(MessagingError::from(json).variant_name(), "Serialization");
        assert_eq!(
            MessagingError::RetryableExternal("x".into()).variant_name(),
            "RetryableExternal"
        );
    }

    use super::*;

    #[test]
    fn resource_exhausted_is_handler_busy() {
        let e = MessagingError::from_hub(
            "t.X",
            ErrorCode::ResourceExhausted as i32,
            "queue full",
            b"",
        );
        assert!(
            matches!(e, MessagingError::HandlerBusy { ref type_name, reason: None } if type_name == "t.X"),
            "{e:?}"
        );
        assert_eq!(
            e.to_string(),
            "Handler for 't.X' is busy: its hub queue or session buffer is full"
        );
        // A handler that returns it itself answers HANDLER_ERROR like any other failure.
        assert_eq!(e.to_reply_code(), ErrorCode::HandlerError);
    }

    #[test]
    fn a_subscriptions_resource_exhausted_keeps_the_hubs_reason() {
        let e = MessagingError::from_hub_subscription(
            "t.X",
            ErrorCode::ResourceExhausted as i32,
            "subscription limit (2) reached",
            b"",
        );
        assert_eq!(
            e.to_string(),
            "Handler for 't.X' is busy: subscription limit (2) reached"
        );
        let bare = MessagingError::from_hub_subscription(
            "t.X",
            ErrorCode::ResourceExhausted as i32,
            "",
            b"",
        );
        assert_eq!(
            bare.to_string(),
            "Handler for 't.X' is busy: its hub queue or session buffer is full"
        );
    }

    #[test]
    fn cancelled_is_its_own_error_and_never_retried() {
        let e = MessagingError::from_hub(
            "t.X",
            ErrorCode::Cancelled as i32,
            "max stream duration (10m) exceeded",
            b"",
        );
        assert!(matches!(e, MessagingError::Cancelled(_)), "{e:?}");
        // The hub's message as it is, with no type prefix; a bare cancel says who cancelled.
        assert_eq!(e.to_string(), "max stream duration (10m) exceeded");
        assert_eq!(
            MessagingError::from_hub("t.X", ErrorCode::Cancelled as i32, "", b"").to_string(),
            "cancelled by the hub"
        );
        assert!(!crate::retry::is_retryable(
            crate::proto::RequestKind::Query,
            &e
        ));
        assert_eq!(e.to_reply_code(), ErrorCode::HandlerError);
    }
}
