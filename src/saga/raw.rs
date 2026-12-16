//! Raw command sending for the saga relay: a command
//! known only by its wire type name and JSON bytes, delivered to this instance's own handler
//! directly (no hub: spec decision 5) or through the hub, and answered with a classified
//! [`RawOutcome`] instead of a decoded reply. Kept apart from the public command API.

use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;

use super::failed::FailureReason;
use crate::context::{CURRENT, MessageContext, hub_headers};
use crate::error::MessagingError;
use crate::hub::sender::reject_reserved_headers;
use crate::hub::{AbortOnDrop, HandlerRegistry, SendOptions, Sender, invocation_error};
use crate::identity::Guard;
use crate::versions::RequestVersions;

/// What an adapter's error carries in `details` when the external call failed for a reason a
/// later attempt may cure: the relay reads it to tell a transient failure from an ordinary
/// handler failure, whether the adapter ran in this service or in another (the marker
/// the specification fixes, byte for byte).
pub const RETRYABLE_MARKER: &[u8] = br#"{"snodra":"retryable"}"#;
/// What an adapter's error carries in `details` when the call's outcome is unknown.
pub const UNKNOWN_OUTCOME_MARKER: &[u8] = br#"{"snodra":"unknown-outcome"}"#;

/// Added to the longest a call through the hub can take ([`Sender::raw_call_bound`], which
/// already counts the wait for a hub and the client's own guard): room for scheduling, so the
/// relay's bound always falls after the call's own end.
pub const HUB_CALL_GUARD: Duration = Duration::from_secs(10);

/// What a raw send reports, classified for the relay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RawOutcome {
    /// The handler ran (or the idempotent adapter replayed its stored reply).
    Success,
    /// A failure a later attempt may cure: the relay backs off and retries.
    Transient(String),
    /// A failure no retry cures: it becomes a `SagaCommandFailed` with this reason at once.
    Permanent(FailureReason, String),
}

fn has_marker(details: &[u8], marker: &[u8]) -> bool {
    String::from_utf8_lossy(details).trim().as_bytes() == marker
}

/// The retry taxonomy (the relay does not share the buses' retry
/// classification): a send that may not have reached the handler, or whose outcome the
/// idempotency key makes safe to repeat, is transient; the handler's own answers are permanent.
/// Anything that is not a messaging failure (the sender's or the store's own) is transient and
/// bounded by the relay's attempt limit.
pub fn classify_failure(error: &MessagingError) -> RawOutcome {
    let message = error.to_string();
    match error {
        MessagingError::HubUnavailable(_)
        | MessagingError::Timeout(_)
        | MessagingError::HandlerDisconnected(_)
        | MessagingError::HubConnectionLost(_)
        | MessagingError::HandlerBusy { .. }
        | MessagingError::Transport(_)
        | MessagingError::Storage(_) => RawOutcome::Transient(message),
        MessagingError::NoHandler { .. } => {
            RawOutcome::Permanent(FailureReason::NoHandler, message)
        }
        MessagingError::Unauthenticated(_) | MessagingError::AccessDenied(_) => {
            RawOutcome::Permanent(FailureReason::Denied, message)
        }
        MessagingError::InvalidMessage(_) | MessagingError::Serialization(_) => {
            RawOutcome::Permanent(FailureReason::Invalid, message)
        }
        MessagingError::RetryableExternal(_) => RawOutcome::Transient(message),
        MessagingError::UnknownOutcome(_) => {
            RawOutcome::Permanent(FailureReason::UnknownOutcome, message)
        }
        MessagingError::RemoteHandler { details, .. } => {
            if has_marker(details, RETRYABLE_MARKER) {
                RawOutcome::Transient(message)
            } else if has_marker(details, UNKNOWN_OUTCOME_MARKER) {
                RawOutcome::Permanent(FailureReason::UnknownOutcome, message)
            } else {
                RawOutcome::Permanent(FailureReason::Failed, message)
            }
        }
        // Any other messaging failure is a handler error.
        MessagingError::HubRegistrationRejected(_)
        | MessagingError::InvalidContract(_)
        | MessagingError::Cancelled(_) => RawOutcome::Permanent(FailureReason::Failed, message),
    }
}

/// Sends a command it knows only by wire type name and JSON bytes: the relay has no Rust type for
/// a stored command, and a saga never reads a command's reply. A send carries no caller (no
/// token, no identity), so a handler registered with a [`Guard`](crate::Guard) refuses it
/// (`DENIED`). The relay sends with `options.retry` set to `RetryPolicy::NONE`: it owns the
/// backoff.
pub trait RawCommandSender: Send + Sync {
    /// `options.headers` reach the handler's `MessageContext.headers`; `options.routing_key` is
    /// the hub's routing key. The correlation id is the current handler context's, else a fresh
    /// one. `versions` are the two schema version headers the saga recorded with the command
    /// (see [`crate::versions`]): they go on the request unchanged, on the in-process path too,
    /// and are never given through `options.headers`, whose version names are reserved.
    fn send_raw<'a>(
        &'a self,
        type_name: &'a str,
        payload: Vec<u8>,
        options: SendOptions,
        versions: RequestVersions,
    ) -> BoxFuture<'a, RawOutcome>;

    /// How long the relay waits for [`send_raw`](Self::send_raw) of `type_name` before it
    /// cancels the call and sends it again later with the same idempotency key, given its
    /// [`RelaySettings::send_timeout`](super::RelaySettings::send_timeout). A local handler has no
    /// other bound: `send_timeout`. A sender through the hub returns never less than the longest
    /// the call can take plus [`HUB_CALL_GUARD`], so the relay never sends a command again while
    /// the hub may still be running the first call.
    fn send_timeout_for(&self, _type_name: &str, send_timeout: Duration) -> Duration {
        send_timeout
    }
}

/// Delivers to this service's own command handlers only: what a service with no hub does (an
/// unknown type is a permanent `NO_HANDLER`), and the local half of
/// [`LocalFirstSender`]. The handler runs on a task of its own (a panic is its failure), outside
/// the dispatcher's concurrency permits.
pub struct LocalRawCommandSender {
    registry: Arc<HandlerRegistry>,
}

impl LocalRawCommandSender {
    pub fn new(registry: Arc<HandlerRegistry>) -> LocalRawCommandSender {
        LocalRawCommandSender { registry }
    }

    /// Whether this service handles the command type.
    pub fn handles(&self, type_name: &str) -> bool {
        self.registry.command_handler_for(type_name).is_some()
    }

    async fn deliver(
        &self,
        type_name: &str,
        payload: Vec<u8>,
        options: SendOptions,
        versions: RequestVersions,
    ) -> RawOutcome {
        if let Err(e) = reject_reserved_headers(&options.headers) {
            return classify_failure(&e);
        }
        let Some(handler) = self.registry.command_handler_for(type_name).cloned() else {
            return classify_failure(&MessagingError::no_handler(type_name));
        };
        let current = MessageContext::current();
        let correlation_id = current
            .as_ref()
            .map(|c| c.correlation_id.clone())
            .filter(|c| !c.trim().is_empty())
            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let mut headers = options.headers;
        versions.set(&mut headers);
        headers.insert(
            hub_headers::CORRELATION_ID.to_string(),
            correlation_id.clone(),
        );
        if let Some(traceparent) = current.as_ref().and_then(MessageContext::traceparent) {
            headers.insert(
                hub_headers::TRACEPARENT.to_string(),
                traceparent.to_string(),
            );
        }
        // No identity and no token on purpose, whoever's handler this runs in.
        let ctx = MessageContext {
            message_id: uuid::Uuid::new_v4().to_string(),
            type_name: type_name.to_string(),
            correlation_id,
            identity: None,
            authorization: None,
            headers,
        };
        let guard = self.registry.guard(type_name).cloned();
        if guard.is_some() {
            // Before decoding, as the dispatcher does: an anonymous caller cannot probe payloads.
            if let Err(e) = Guard::check_caller(None) {
                return classify_failure(&e);
            }
        }
        let mut task = AbortOnDrop(tokio::spawn(CURRENT.scope(ctx.clone(), async move {
            handler(payload, ctx, guard).await
        })));
        let failure = |message: &str| {
            RawOutcome::Permanent(FailureReason::Failed, format!("{type_name}: {message}"))
        };
        match (&mut task.0).await {
            Ok(Ok(_reply)) => RawOutcome::Success,
            Ok(Err(invocation)) => classify_failure(&invocation_error(type_name, invocation)),
            Err(join) if join.is_panic() => failure("handler panicked"),
            Err(join) => failure(&format!("handler task failed: {join}")),
        }
    }
}

impl RawCommandSender for LocalRawCommandSender {
    fn send_raw<'a>(
        &'a self,
        type_name: &'a str,
        payload: Vec<u8>,
        options: SendOptions,
        versions: RequestVersions,
    ) -> BoxFuture<'a, RawOutcome> {
        Box::pin(self.deliver(type_name, payload, options, versions))
    }
}

/// What the saga relay sends with: a command type this instance handles is delivered to
/// its own handler directly, with no hub (the adapter lives in the service that owns the saga);
/// every other type goes through the hub ([`Sender::send_raw`]), where `NO_HANDLER` is transient.
/// With [`always_through_hub`](Self::always_through_hub)
/// ([`Config::hub_always_route_through_hub`](crate::Config::hub_always_route_through_hub), which
/// the application refuses with the hub turned off) every command goes through the hub. While the
/// hub is turned off ([`Config::hub_enabled`](crate::Config::hub_enabled) false) every command is
/// this service's own: one none of its handlers takes is a permanent `NO_HANDLER`.
pub struct LocalFirstSender {
    local: LocalRawCommandSender,
    hub: Arc<Sender>,
    through_hub: bool,
}

impl LocalFirstSender {
    pub fn new(registry: Arc<HandlerRegistry>, hub: Arc<Sender>) -> LocalFirstSender {
        LocalFirstSender {
            local: LocalRawCommandSender::new(registry),
            hub,
            through_hub: false,
        }
    }

    /// `true`: every command goes through the hub, also one this instance handles.
    pub fn always_through_hub(mut self, on: bool) -> LocalFirstSender {
        self.through_hub = on;
        self
    }
}

impl RawCommandSender for LocalFirstSender {
    fn send_raw<'a>(
        &'a self,
        type_name: &'a str,
        payload: Vec<u8>,
        options: SendOptions,
        versions: RequestVersions,
    ) -> BoxFuture<'a, RawOutcome> {
        if self.handled_here(type_name) {
            Box::pin(self.local.deliver(type_name, payload, options, versions))
        } else {
            Box::pin(self.hub.send_raw(type_name, payload, options, versions))
        }
    }

    /// `send_timeout` for a command this instance answers itself; through the hub at least the
    /// longest the call can take ([`Sender::raw_call_bound`]) plus [`HUB_CALL_GUARD`].
    fn send_timeout_for(&self, type_name: &str, send_timeout: Duration) -> Duration {
        if self.handled_here(type_name) {
            return send_timeout;
        }
        send_timeout.max(self.hub.raw_call_bound(type_name) + HUB_CALL_GUARD)
    }
}

impl LocalFirstSender {
    /// Delivered to this instance's own handler unless every command goes through the hub: one
    /// it handles, or any while the hub is turned off.
    fn handled_here(&self, type_name: &str) -> bool {
        !self.through_hub && (self.hub.hub_turned_off() || self.local.handles(type_name))
    }
}
