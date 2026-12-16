//! Outgoing commands and queries: one `Request` per call, correlated reply, timeout, error mapping.
//!
//! Failure split: a request that was never accepted by a handshaken stream fails with
//! `HubUnavailable` (the hub never saw it, a retry is always safe). While no hub can take it, a
//! call waits for one until its deadline: its timeout (the per-call one, else the configured
//! default), else [`DEFAULT_REQUEST_TIMEOUT`], from the moment the call began. One whose stream
//! broke while it still waited in that stream's outbound buffer was never written either: it goes
//! to the next hub with the same id (waiting for one, within the deadline, when none is live).
//! One the transport had taken from the buffer fails with `HubConnectionLost` when its stream
//! breaks (outcome unknown, the handler may have run).
//!
//! With several hubs ([`HubPool`]) a request goes to one of them (round-robin, or rendezvous by
//! routing key); one that could not be written to that hub's stream is written to the next hub
//! with the same id (it was never sent), so `HubUnavailable` means no hub took it.
//!
//! Scatter-gather ([`QueryBus::scatter_gather`]): one `Request` with
//! `mode = SCATTER_GATHER` to one hub (unkeyed round-robin), answered by `ReplyPart`s in arrival
//! order and one `ReplyEnd`. Its pending entry collects the parts until the end; the local guard covers the whole gather. If its stream breaks before
//! the end, the gather fails with `HubConnectionLost` (parts already received are not kept).
//!
//! Streaming queries ([`QueryBus::stream`]): one `Request`
//! with `mode = STREAMING` and the initial credit to one hub, answered by one handler's
//! `ReplyPart`s and one `ReplyEnd`. The pending entry lives until the end; the caller's stream
//! refills credit as it consumes (`Flow`), and dropping it before the end sends `Cancel`. The
//! local guard is an idle guard (reset by every part), like the hub's idle timeout, with twice
//! the bound for the first part (the hub bounds a queue wait by the timeout, then restarts the
//! idle clock at the forward); when it fires the stream is cancelled at the hub, best effort.
//!
//! Subscription queries ([`QueryBus::subscribe`]): the same machinery with
//! `mode = SUBSCRIPTION` to one hub. The first part is the initial
//! result (bounded by the timeout like a unary request, local guard: the hub's bound plus the
//! margin); every later part is an update, with no idle timeout and no guard at all (a quiet
//! subscription is not a broken one). The initial part takes one credit, so it counts toward the
//! refill like a part the consumer pulled.

use std::collections::HashMap;
use std::future::Future;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use futures::Stream;
use futures::stream::{BoxStream, StreamExt};
use serde::de::DeserializeOwned;
use tokio::sync::{mpsc, oneshot};

use crate::codec;
use crate::context::{MessageContext, hub_headers};
use crate::error::MessagingError;
use crate::metrics::{DECODE_FAILED, Metrics, request_outcome};
use crate::proto::{
    self, ClientMessage, ErrorCode, RegisterAck, RequestKind, RequestMode, client_message, reply,
};
use crate::retry::{self, RetryPolicy};
use crate::saga::{RawOutcome, classify_failure};
use crate::time::duration_text;
use crate::types::{Command, Query, StreamingQuery, SubscriptionQuery};
use crate::versions::{RequestVersions, is_reserved_version_header};

use super::connection::{HubConnection, Inbound, StreamId};
use super::dispatcher::Dispatcher;
use super::pool::{Consumers, HubPool, weak_probe};

/// The budget of a call that chose no timeout while no hub has acknowledged this instance yet (the
/// hub's default request timeout, which only its ack announces), and how long a call that chose
/// none waits for a hub to take it.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(5);
/// Added to the hub's own deadline for the local guard, which only catches a hub that never answers.
pub const LOCAL_GUARD_MARGIN: Duration = Duration::from_secs(1);
/// Used for the guard when an ack carries no maximum (the hub always sends one; defensive).
const FALLBACK_MAX_TIMEOUT_MS: u32 = 60_000;
/// The least of a call's budget a retry must have left once its wait is over (or the policy's
/// `initial_backoff`, when larger); with less the call ends with the last error at once.
pub const RETRY_MIN_REMAINING: Duration = Duration::from_millis(250);
/// The smallest `timeout_ms` sent for a timeout that was chosen (0 would mean "the hub decides").
const MIN_TIMEOUT: Duration = Duration::from_millis(1);
/// The credit window of a streaming query when the caller chose none (what the hub reads 0 as).
pub const DEFAULT_CREDIT: u32 = 64;
/// How long the `Cancel` of a dropped stream may wait for room in the hub stream's buffer.
const CANCEL_WRITE_TIMEOUT: Duration = Duration::from_secs(1);

/// `Request.timeout_ms` and the local guard for a request of `type_name` on a stream whose hub
/// sent `ack`, when the caller chose `chosen` (per call, or the configured default): send the
/// chosen timeout or 0 (the hub then applies its per-type override or its default); guard with the
/// hub's upper bound for the request, i.e. `min(chosen, override or max)` or, when 0 was sent,
/// `override or max`, plus [`LOCAL_GUARD_MARGIN`].
///
/// A zero `chosen` counts as none; a chosen timeout under a millisecond is sent as 1 ms, never as 0.
pub fn request_timing(
    ack: &RegisterAck,
    type_name: &str,
    chosen: Option<Duration>,
) -> (u32, Duration) {
    let ms = |d: Duration| d.as_millis().min(u32::MAX as u128) as u32;
    let sent = chosen
        .filter(|d| !d.is_zero())
        .map(|d| ms(d.max(MIN_TIMEOUT)))
        .unwrap_or(0);
    let max = if ack.max_timeout_ms == 0 {
        FALLBACK_MAX_TIMEOUT_MS
    } else {
        ack.max_timeout_ms
    };
    // A zero override is meaningless (the hub rejects it); fall back to the maximum.
    let limit = ack
        .type_timeouts_ms
        .get(type_name)
        .copied()
        .filter(|&ms| ms > 0)
        .unwrap_or(max);
    let bound = if sent > 0 { sent.min(limit) } else { limit };
    (
        sent,
        Duration::from_millis(bound.into()) + LOCAL_GUARD_MARGIN,
    )
}

/// The local guard of a streaming query's first part, from its idle guard (the hub's bound plus
/// [`LOCAL_GUARD_MARGIN`]): twice the bound plus the margin. The hub bounds a queue wait by the
/// request's timeout and restarts the idle clock at the forward, so the first
/// part may legitimately take up to twice the timeout.
fn first_part_guard(idle_guard: Duration) -> Duration {
    idle_guard + idle_guard.saturating_sub(LOCAL_GUARD_MARGIN)
}

/// The timeout the caller chose: the per-call one, else the configured default. A zero duration
/// counts as not chosen (it would mean an instant local guard).
pub(crate) fn chosen_timeout(
    per_call: Option<Duration>,
    default: Option<Duration>,
) -> Option<Duration> {
    let set = |d: Option<Duration>| d.filter(|d| !d.is_zero());
    set(per_call).or(set(default))
}

/// The request headers the library sets itself: [`SendOptions::headers`] may not carry them.
/// Not listed here: the two schema version headers ([`crate::versions`]), reserved too, which
/// [`reject_reserved_headers`] checks apart with their own matcher.
const RESERVED_HEADERS: [&str; 5] = [
    "authorization",
    "traceparent",
    "tracestate",
    "correlation-id",
    "correlationid",
];

/// Refuses a header the library sets itself (compared ignoring case) with `InvalidMessage`: the
/// schema version headers `snodra-schema-version` and `snodra-response-schema-version` included,
/// which are never silently overwritten.
pub(crate) fn reject_reserved_headers(
    headers: &HashMap<String, String>,
) -> Result<(), MessagingError> {
    match headers.keys().find(|k| {
        RESERVED_HEADERS.contains(&k.to_lowercase().as_str()) || is_reserved_version_header(k)
    }) {
        Some(name) => Err(MessagingError::InvalidMessage(format!(
            "Header '{name}' is set by the library and cannot be given in SendOptions.headers"
        ))),
        None => Ok(()),
    }
}

#[derive(Clone, Debug, Default)]
pub struct SendOptions {
    /// Same key, same owning instance (consistent hashing on the hub); typically the aggregate id.
    pub routing_key: Option<String>,
    /// The request timeout for this call; sent to the hub as `timeout_ms`. Without one (and
    /// without `Config.request_timeout`) the hub applies its per-type override or its
    /// default.
    pub timeout: Option<Duration>,
    /// Full header value (`Bearer <jwt>`) to send instead of the one forwarded from the current handler context.
    pub authorization: Option<String>,
    /// `Request.priority` for this call (higher is served first while the target's queue at the
    /// hub is not empty). Without one, `Config.hub_priorities` for the type, else 0.
    pub priority: Option<i32>,
    /// Retry policy for this call, in force as written (`Some(RetryPolicy::NONE)` switches a
    /// configured policy off). Without one, `Config.retry` applies (no retry unless set). A
    /// policy with `max_attempts == 0` fails the call with `InvalidMessage` before anything is sent.
    pub retry: Option<RetryPolicy>,
    /// Extra request headers, delivered to the handler's `MessageContext.headers` (sent in
    /// `Request.headers`). The library's own headers (`authorization`, `traceparent`,
    /// `tracestate`, `correlation-id`, `correlationId`, and the schema version headers
    /// `snodra-schema-version` and `snodra-response-schema-version`; compared ignoring case) cannot
    /// be given here: the send fails with `InvalidMessage` before anything is sent, and nothing is
    /// overwritten silently. The library puts the two version headers on every request itself.
    /// The saga relay uses it for `idempotency-key` and `saga-id`.
    pub headers: HashMap<String, String>,
}

/// What a [`Sender`] applies to every call unless [`SendOptions`] says otherwise.
#[derive(Clone, Debug)]
pub struct SenderSettings {
    /// `Config.request_timeout`.
    pub default_timeout: Option<Duration>,
    /// Forward the current handler's bearer token.
    pub forward_jwt: bool,
    /// Default priority per type (`Config.hub_priorities`).
    pub priorities: HashMap<String, i32>,
    /// Default retry policy (`Config.retry`); `None` (the default): no retry.
    pub retry: Option<RetryPolicy>,
    /// What every command and query call is timed on (`snodra.hub.client.request.duration`);
    /// [`Metrics::global`] by default.
    pub metrics: Metrics,
}

impl Default for SenderSettings {
    fn default() -> Self {
        SenderSettings {
            default_timeout: None,
            forward_jwt: true,
            priorities: HashMap::new(),
            retry: None,
            metrics: Metrics::global(),
        }
    }
}

/// Options of one scatter-gather ([`QueryBus::scatter_gather`]).
#[derive(Clone, Debug, Default)]
pub struct ScatterOptions {
    /// The deadline of the whole gather, sent as `timeout_ms` (the rules of
    /// [`SendOptions::timeout`]: without one, `Config.request_timeout`, else the hub's per-type
    /// override or default). Targets that have not answered by then count as `timed_out`.
    pub timeout: Option<Duration>,
    /// End the gather after this many successful parts; 0 waits for every target.
    pub max_results: u32,
    /// `Request.priority` of every target's request. Without one, `Config.hub_priorities` for the
    /// type, else 0.
    pub priority: Option<i32>,
    /// Retry policy for the whole gather, as [`SendOptions::retry`]: in force as written
    /// (`Some(RetryPolicy::NONE)` switches a configured policy off); without one,
    /// `Config.retry`.
    pub retry: Option<RetryPolicy>,
}

/// Options of one streaming query ([`QueryBus::stream`]).
#[derive(Clone, Debug)]
pub struct StreamOptions {
    /// The idle timeout: the longest the hub waits for the next part (from the forward, reset by
    /// every part), sent as `timeout_ms` under the rules of [`SendOptions::timeout`] (without
    /// one, `Config.request_timeout`, else the hub's per-type override or default). The
    /// local guard (the hub's bound plus [`LOCAL_GUARD_MARGIN`]) is an idle guard too; the
    /// first part gets twice the bound plus the margin (a queue wait, then the idle clock).
    pub timeout: Option<Duration>,
    /// End the stream after this many parts (the hub cancels the handler); 0 is no limit.
    pub max_results: u32,
    /// `Request.priority` of the handler's request. Without one, `Config.hub_priorities` for
    /// the type, else 0.
    pub priority: Option<i32>,
    /// The credit window: parts the handler may send before the first refill (`initial_credit`);
    /// the stream refills half of it every time half was consumed. 0 reads as
    /// [`DEFAULT_CREDIT`] (64), the default.
    pub initial_credit: u32,
    /// Retry policy, as [`SendOptions::retry`] (without one, `Config.retry`); a stream is
    /// retried only until its first part.
    pub retry: Option<RetryPolicy>,
}

impl Default for StreamOptions {
    fn default() -> Self {
        StreamOptions {
            timeout: None,
            max_results: 0,
            priority: None,
            initial_credit: DEFAULT_CREDIT,
            retry: None,
        }
    }
}

/// Options of one subscription query ([`QueryBus::subscribe`]).
#[derive(Clone, Debug)]
pub struct SubscriptionOptions {
    /// The timeout of the initial result, sent as `timeout_ms` under the rules of
    /// [`SendOptions::timeout`] (without one, `Config.request_timeout`, else the hub's
    /// per-type override or default): it bounds the queue wait plus the handler of the initial
    /// request, like a unary request. The updates have no timeout.
    pub timeout: Option<Duration>,
    /// End the subscription after this many updates (the initial result does not count; the hub
    /// cancels the owners); 0 is no limit.
    pub max_results: u32,
    /// `Request.priority` of the initial request. Without one, `Config.hub_priorities` for the
    /// type, else 0.
    pub priority: Option<i32>,
    /// The credit window: parts (the initial one included) the hub may relay before the first
    /// refill (`initial_credit`); the subscription refills half of it every time half was
    /// consumed. 0 reads as [`DEFAULT_CREDIT`] (64), the default.
    pub initial_credit: u32,
    /// Retry policy, as [`SendOptions::retry`] (without one, `Config.retry`); a subscription
    /// is retried only until its initial result.
    pub retry: Option<RetryPolicy>,
}

impl Default for SubscriptionOptions {
    fn default() -> Self {
        SubscriptionOptions {
            timeout: None,
            max_results: 0,
            priority: None,
            initial_credit: DEFAULT_CREDIT,
            retry: None,
        }
    }
}

/// An open subscription query ([`QueryBus::subscribe`]): the initial result and the updates that
/// follow it until the owners complete, the hub ends it or this is cancelled.
pub struct Subscription<Q: SubscriptionQuery> {
    /// The initial result, answered by one owner instance.
    pub initial: Q::Initial,
    /// The updates of every owner instance in the hub's arrival order, hot (fed by the hub
    /// from the open on, whether or not it is polled; the hub buffers up to its limit beyond
    /// the credit) and ending when the last owner completed. An `Err` item (`HandlerBusy` the
    /// hub's buffer overflowed, `HandlerDisconnected` the last owner left, `Cancelled` the
    /// hub's max duration, `RemoteHandler` an owner failed, `InvalidMessage` an update was
    /// lost, `HubConnectionLost`, ...) is the last item. Dropping it cancels the subscription.
    pub updates: BoxStream<'static, Result<Q::Update, MessagingError>>,
}

impl<Q: SubscriptionQuery> Subscription<Q> {
    /// Cancels the subscription at the hub (every owner instance is told), best effort. Dropping
    /// the subscription, or just its `updates`, does the same.
    pub fn cancel(self) {
        drop(self);
    }
}

/// One target's answer to a scatter-gather.
#[derive(Debug)]
pub struct ScatterPart<R> {
    /// The service and instance that answered.
    pub service: String,
    pub instance: String,
    /// The decoded reply, or the target's failure (its handler's error, or a hub-side failure of
    /// that target such as `HANDLER_DISCONNECTED` or `RESOURCE_EXHAUSTED`).
    pub outcome: Result<R, RemoteError>,
}

/// Everything a scatter-gather got by its end.
#[derive(Debug)]
pub struct ScatterResult<R> {
    /// One per answer, in arrival order (failed ones included).
    pub parts: Vec<ScatterPart<R>>,
    /// Parts whose outcome is an error.
    pub failed: u32,
    /// Targets that had not answered by the deadline (no part for them).
    pub timed_out: u32,
}

/// The failure of one scatter-gather target, as the hub relayed it (or a reply this client could
/// not decode, with code `UNSPECIFIED`).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message} ({code:?})")]
pub struct RemoteError {
    pub code: ErrorCode,
    pub message: String,
    pub details: Vec<u8>,
}

impl RemoteError {
    /// The error a unary query of `type_name` would have failed with.
    pub fn into_error(self, type_name: &str) -> MessagingError {
        MessagingError::from_hub(type_name, self.code as i32, &self.message, &self.details)
    }
}

/// A `ReplyPart` as the caller sees it: the payload decoded with the unary reply codec.
fn decode_part<R: DeserializeOwned + crate::schema::MessageSchema + 'static>(
    part: proto::ReplyPart,
) -> ScatterPart<R> {
    let outcome = match part.error {
        Some(e) => Err(RemoteError {
            code: ErrorCode::try_from(e.code).unwrap_or(ErrorCode::Unspecified),
            message: e.message,
            details: e.details,
        }),
        None => codec::decode_reply::<R>(&part.payload).map_err(|e| RemoteError {
            code: ErrorCode::Unspecified,
            message: format!(
                "cannot decode the answer of {}/{}: {e}",
                part.responder_service, part.responder_instance
            ),
            details: vec![],
        }),
    };
    ScatterPart {
        service: part.responder_service,
        instance: part.responder_instance,
        outcome,
    }
}

/// The result of a gather from its parts (in arrival order) and its end.
fn assemble<R: DeserializeOwned + crate::schema::MessageSchema + 'static>(
    parts: Vec<proto::ReplyPart>,
    end: Option<&proto::ReplyEnd>,
) -> ScatterResult<R> {
    let parts: Vec<ScatterPart<R>> = parts.into_iter().map(decode_part).collect();
    let failed = parts.iter().filter(|p| p.outcome.is_err()).count() as u32;
    ScatterResult {
        parts,
        failed,
        timed_out: end.map_or(0, |e| e.timed_out),
    }
}

/// The time all attempts of one call share: the caller's chosen timeout; else the hub's bound for
/// the type from its `ack` (the per-type override, else its default); else (not connected yet)
/// [`DEFAULT_REQUEST_TIMEOUT`].
pub fn retry_budget(
    ack: Option<&RegisterAck>,
    type_name: &str,
    chosen: Option<Duration>,
) -> Duration {
    if let Some(chosen) = chosen.filter(|d| !d.is_zero()) {
        return chosen;
    }
    ack.and_then(|ack| {
        ack.type_timeouts_ms
            .get(type_name)
            .copied()
            .filter(|&ms| ms > 0)
            .or(Some(ack.default_timeout_ms).filter(|&ms| ms > 0))
    })
    .map(|ms| Duration::from_millis(ms.into()))
    .unwrap_or(DEFAULT_REQUEST_TIMEOUT)
}

/// The parts of a call that stay the same across its attempts.
struct Attempt<'a> {
    kind: RequestKind,
    type_name: &'a str,
    routing_key: &'a str,
    headers: &'a HashMap<String, String>,
    priority: i32,
}

/// How a pending request ended.
enum Outcome {
    Done(Result<Vec<u8>, MessagingError>),
    /// Its stream was lost while the request was still in the outbound buffer: never written, it
    /// may go to another hub with the same id.
    NotWritten,
}

/// Who waits for a pending request.
enum Waiter {
    /// A unary request: its one outcome.
    Unary(oneshot::Sender<Outcome>),
    /// A scatter-gather: its parts, then its end (or how it failed).
    Scatter(mpsc::UnboundedSender<GatherEvent>),
    /// A streaming query: its parts, then its end (or how it failed).
    Stream(mpsc::UnboundedSender<GatherEvent>),
}

impl Waiter {
    /// Ends the wait with `outcome`.
    fn finish(self, outcome: Outcome) {
        match self {
            Waiter::Unary(tx) => {
                let _ = tx.send(outcome);
            }
            Waiter::Scatter(tx) | Waiter::Stream(tx) => {
                let _ = tx.send(GatherEvent::Ended(outcome));
            }
        }
    }

    /// The channel of a multi-part request (parts and end).
    fn parts(&self) -> Option<&mpsc::UnboundedSender<GatherEvent>> {
        match self {
            Waiter::Unary(_) => None,
            Waiter::Scatter(tx) | Waiter::Stream(tx) => Some(tx),
        }
    }
}

enum GatherEvent {
    Part(proto::ReplyPart),
    End(proto::ReplyEnd),
    /// Failed as a whole (an `Error`, the stream lost), or not written ([`Outcome::NotWritten`]).
    Ended(Outcome),
}

/// How often one attempt moves to another hub because its stream was lost before the request was
/// written; past that it fails with `HubUnavailable` (nothing was written).
const MAX_UNWRITTEN_MOVES: usize = 8;

/// The deadline of a call that began at `started` with the timeout `chosen` (else
/// [`DEFAULT_REQUEST_TIMEOUT`]), and that wait: until then the call waits for a hub to take it,
/// and no new hop starts after it.
fn call_deadline(
    started: tokio::time::Instant,
    chosen: Option<Duration>,
) -> (tokio::time::Instant, Duration) {
    let wait = chosen.unwrap_or(DEFAULT_REQUEST_TIMEOUT);
    (started + wait, wait)
}

/// A request not written yet moves to another hub only while the caller's timeout (else
/// [`DEFAULT_REQUEST_TIMEOUT`]) since the call's first hop has not passed: no new hop starts after
/// it, so a call ends within about twice its timeout plus [`LOCAL_GUARD_MARGIN`]. Each hop sends
/// the full chosen timeout. `HubUnavailable` (never sent) once it has passed.
fn next_hop(
    type_name: &str,
    started: tokio::time::Instant,
    chosen: Option<Duration>,
) -> Result<(), MessagingError> {
    let (deadline, wait) = call_deadline(started, chosen);
    if tokio::time::Instant::now() >= deadline {
        return Err(MessagingError::HubUnavailable(format!(
            "'{type_name}' not written: no hub took it within {}",
            duration_text(wait)
        )));
    }
    Ok(())
}

/// Removes a request's pending entry when the call ends, however it ends: a reply, an error, the
/// local guard, or the caller dropping the future (while the write is blocked or while it awaits
/// the answer). Removing an entry that was already taken is a no-op.
struct ForgetOnDrop<'a> {
    pending: &'a Mutex<HashMap<String, Entry>>,
    id: &'a str,
}

/// What stays the same across the hubs and attempts of one scatter-gather.
struct ScatterCall {
    type_name: &'static str,
    payload: Vec<u8>,
    headers: HashMap<String, String>,
    priority: i32,
    max_results: u32,
}

/// One scatter-gather written (or being written) to a hub: its parts as they arrive, then the
/// end. Dropping it forgets the request, from before the write on (later parts are ignored).
struct Gathering {
    sender: Arc<Sender>,
    call: Arc<ScatterCall>,
    chosen: Option<Duration>,
    id: String,
    events: mpsc::UnboundedReceiver<GatherEvent>,
    /// The local guard: the hub's bound for the gather plus [`LOCAL_GUARD_MARGIN`].
    deadline: tokio::time::Instant,
    /// When the first hop started ([`next_hop`]).
    started: tokio::time::Instant,
    moves: usize,
    end: Option<proto::ReplyEnd>,
    done: bool,
}

impl Drop for Gathering {
    fn drop(&mut self) {
        self.sender.take(&self.id);
    }
}

impl Gathering {
    /// The next part; `None` once the end arrived. An error ends the gather.
    async fn next(&mut self) -> Option<Result<proto::ReplyPart, MessagingError>> {
        if self.done {
            return None;
        }
        loop {
            let event = match tokio::time::timeout_at(self.deadline, self.events.recv()).await {
                Ok(Some(event)) => event,
                Ok(None) => GatherEvent::Ended(Outcome::Done(Err(MessagingError::HubUnavailable(
                    "sender closed".into(),
                )))),
                // The hub ends a gather at its deadline itself; the guard covers a hub that never does.
                Err(_) => GatherEvent::Ended(Outcome::Done(Err(MessagingError::Timeout(
                    self.call.type_name.to_string(),
                )))),
            };
            match event {
                GatherEvent::Part(part) => return Some(Ok(part)),
                // A gather's end carries no error from a conforming hub; one that does ends the
                // gather with it, mapped as a unary error.
                GatherEvent::End(proto::ReplyEnd { error: Some(e), .. }) => {
                    return self.fail(MessagingError::from_hub(
                        self.call.type_name,
                        e.code,
                        &e.message,
                        &e.details,
                    ));
                }
                GatherEvent::End(end) => {
                    self.done = true;
                    self.end = Some(end);
                    return None;
                }
                GatherEvent::Ended(Outcome::NotWritten) => {
                    self.moves += 1;
                    if self.moves > MAX_UNWRITTEN_MOVES {
                        return self.fail(MessagingError::HubUnavailable(format!(
                            "'{}' not written: {} hub streams lost before it was",
                            self.call.type_name, self.moves
                        )));
                    }
                    if let Err(e) = next_hop(self.call.type_name, self.started, self.chosen) {
                        return self.fail(e);
                    }
                    tracing::debug!(r#type = self.call.type_name, request = %self.id, "stream lost before the scatter-gather was written; trying the next hub");
                    match self
                        .sender
                        .write_gather(&self.id, &self.call, self.chosen, self.started)
                        .await
                    {
                        Ok((events, guard)) => {
                            self.events = events;
                            self.deadline = tokio::time::Instant::now() + guard;
                        }
                        Err(e) => return self.fail(e),
                    }
                }
                GatherEvent::Ended(Outcome::Done(Err(e))) => return self.fail(e),
                GatherEvent::Ended(Outcome::Done(Ok(_))) => {
                    unreachable!("a scatter-gather never ends with a reply")
                }
            }
        }
    }

    fn fail(&mut self, e: MessagingError) -> Option<Result<proto::ReplyPart, MessagingError>> {
        self.done = true;
        Some(Err(e))
    }
}

/// What stays the same across the hubs and attempts of one streaming query.
struct StreamCall {
    type_name: &'static str,
    payload: Vec<u8>,
    headers: HashMap<String, String>,
    priority: i32,
    max_results: u32,
    /// The credit window (`initial_credit`, never 0).
    window: u32,
    /// A subscription query (`mode = SUBSCRIPTION`) rather than a streaming one.
    subscription: bool,
}

impl StreamCall {
    /// The request mode and the word the errors use.
    fn mode(&self) -> (RequestMode, &'static str) {
        if self.subscription {
            (RequestMode::Subscription, "subscription")
        } else {
            (RequestMode::Streaming, "stream")
        }
    }

    /// The credit given back every time this many parts were consumed: half the window, at
    /// least one.
    fn refill(&self) -> u32 {
        (self.window / 2).max(1)
    }
}

/// One streaming query written (or being written) to a hub: its parts as they arrive, then the
/// end. Dropping it before the end cancels the stream at the hub (once written) and forgets the
/// request, from before the write on.
struct Streaming {
    sender: Arc<Sender>,
    call: Arc<StreamCall>,
    chosen: Option<Duration>,
    id: String,
    /// The hub stream the request was written to: `Flow` and `Cancel` go there.
    stream: StreamId,
    events: mpsc::UnboundedReceiver<GatherEvent>,
    /// The idle guard: the hub's bound for the request plus [`LOCAL_GUARD_MARGIN`]; the first
    /// part gets [`first_part_guard`] of it.
    guard: Duration,
    /// No part arrived yet.
    first: bool,
    /// When the first hop started ([`next_hop`]).
    started: tokio::time::Instant,
    moves: usize,
    written: bool,
    done: bool,
    /// Parts consumed since the last refill.
    consumed: u32,
    /// Parts received so far: the next one must carry `seq = received + 1`.
    received: u64,
}

impl Drop for Streaming {
    fn drop(&mut self) {
        if self.written && !self.done {
            self.sender
                .cancel_later(self.stream, &self.id, "dropped by the sender");
        }
        self.sender.take(&self.id);
    }
}

impl Streaming {
    /// The next part; `None` once the end arrived. An error ends the stream (the hub's
    /// `ReplyEnd{error}` as the unary error of its code).
    async fn next(&mut self) -> Option<Result<proto::ReplyPart, MessagingError>> {
        if self.done {
            return None;
        }
        loop {
            // A stream has an idle guard (twice the bound for the first part); a subscription
            // only the initial request's bound, then nothing: a quiet one is not a broken one.
            let guard = if self.call.subscription {
                self.first.then_some(self.guard)
            } else if self.first {
                Some(first_part_guard(self.guard))
            } else {
                Some(self.guard)
            };
            let received = match guard {
                Some(guard) => tokio::time::timeout(guard, self.events.recv()).await.ok(),
                None => Some(self.events.recv().await),
            };
            let event = match received {
                Some(Some(event)) => event,
                Some(None) => GatherEvent::Ended(Outcome::Done(Err(
                    MessagingError::HubUnavailable("sender closed".into()),
                ))),
                // The hub ends an idle stream itself; the guard covers a hub that never does
                // (told to cancel, best effort, so a handler stops holding its permit).
                None => {
                    self.cancel("local guard timeout").await;
                    return Some(Err(MessagingError::Timeout(
                        self.call.type_name.to_string(),
                    )));
                }
            };
            match event {
                // The hub drops a part it cannot buffer in time (and nobody else notices):
                // `seq` is 1, 2, 3, ... in arrival order, so a gap is that many lost parts.
                // The handler still streams: cancelled, like an undecodable part.
                GatherEvent::Part(part) => {
                    let expected = self.received + 1;
                    if part.seq != expected {
                        let (reason, e) = if part.seq > expected {
                            ("lost parts", self.lost(part.seq - expected))
                        } else {
                            (
                                "part out of order",
                                MessagingError::InvalidMessage(format!(
                                    "{} {} part {} out of order (expected {expected})",
                                    self.call.mode().1,
                                    self.call.type_name,
                                    part.seq
                                )),
                            )
                        };
                        tracing::debug!(request = %self.id, seq = part.seq, expected, "{e}");
                        self.cancel(reason).await;
                        return Some(Err(e));
                    }
                    self.received = expected;
                    self.first = false;
                    return Some(Ok(part));
                }
                // `ReplyEnd.parts` is the hub's count of what it sent: a clean end with more
                // than arrived lost its last parts (an error end is that error, whatever the count).
                GatherEvent::End(end) => {
                    self.done = true;
                    return match end.error {
                        Some(e) => {
                            tracing::debug!(request = %self.id, code = e.code, "{} ended by the hub: {}", self.call.mode().1, e.message);
                            let map = if self.call.subscription {
                                MessagingError::from_hub_subscription
                            } else {
                                MessagingError::from_hub
                            };
                            Some(Err(map(
                                self.call.type_name,
                                e.code,
                                &e.message,
                                &e.details,
                            )))
                        }
                        // The hub never ends a subscription before its initial part.
                        None if self.call.subscription && self.received == 0 => {
                            Some(Err(MessagingError::InvalidMessage(format!(
                                "subscription {} ended without an initial result",
                                self.call.type_name
                            ))))
                        }
                        None if u64::from(end.parts) > self.received => {
                            let e = self.lost(u64::from(end.parts) - self.received);
                            tracing::debug!(request = %self.id, parts = end.parts, received = self.received, "{e}");
                            Some(Err(e))
                        }
                        None => None,
                    };
                }
                GatherEvent::Ended(Outcome::NotWritten) => {
                    self.moves += 1;
                    if self.moves > MAX_UNWRITTEN_MOVES {
                        return self.fail(MessagingError::HubUnavailable(format!(
                            "'{}' not written: {} hub streams lost before it was",
                            self.call.type_name, self.moves
                        )));
                    }
                    if let Err(e) = next_hop(self.call.type_name, self.started, self.chosen) {
                        return self.fail(e);
                    }
                    self.written = false;
                    tracing::debug!(r#type = self.call.type_name, request = %self.id, "stream lost before the streaming query was written; trying the next hub");
                    match self
                        .sender
                        .write_stream(&self.id, &self.call, self.chosen, self.started)
                        .await
                    {
                        Ok((events, guard, stream)) => {
                            self.events = events;
                            self.guard = guard;
                            self.stream = stream;
                            self.written = true;
                        }
                        Err(e) => return self.fail(e),
                    }
                }
                GatherEvent::Ended(Outcome::Done(Err(e))) => return self.fail(e),
                GatherEvent::Ended(Outcome::Done(Ok(_))) => {
                    unreachable!("a streaming query never ends with a reply")
                }
            }
        }
    }

    /// Decodes `part` for the caller and counts it as consumed: once half the window was, the
    /// hub gets a `Flow` for that much. A part that does not decode ends the stream (the handler
    /// is cancelled).
    async fn item<R: DeserializeOwned + crate::schema::MessageSchema + 'static>(
        &mut self,
        part: proto::ReplyPart,
    ) -> Result<R, MessagingError> {
        match codec::decode_reply::<R>(&part.payload) {
            Ok(item) => {
                self.consumed += 1;
                let refill = self.call.refill();
                if self.consumed >= refill {
                    self.consumed -= refill;
                    let flow = ClientMessage {
                        message: Some(client_message::Message::Flow(proto::Flow {
                            request_id: self.id.clone(),
                            credits: refill,
                        })),
                    };
                    if let Err(e) = self.sender.hubs.send_on(self.stream, flow).await {
                        tracing::debug!(request = %self.id, "flow not written: {e}");
                    }
                }
                Ok(item)
            }
            Err(e) => {
                tracing::debug!(request = %self.id, seq = part.seq, "part of '{}' from {}/{} cannot be decoded: {e}", self.call.type_name, part.responder_service, part.responder_instance);
                self.cancel("undecodable part").await;
                Err(e)
            }
        }
    }

    /// Ends the stream here and cancels it at the hub (the handler is told).
    async fn cancel(&mut self, reason: &str) {
        self.done = true;
        self.sender.take(&self.id);
        let cancel = ClientMessage {
            message: Some(client_message::Message::Cancel(proto::Cancel {
                request_id: self.id.clone(),
                reason: reason.to_string(),
            })),
        };
        if let Err(e) = self.sender.hubs.send_on(self.stream, cancel).await {
            tracing::debug!(request = %self.id, "cancel not written: {e}");
        }
    }

    fn fail(&mut self, e: MessagingError) -> Option<Result<proto::ReplyPart, MessagingError>> {
        self.done = true;
        Some(Err(e))
    }

    /// The error of `n` parts the hub sent (or counted) that never arrived.
    fn lost(&self, n: u64) -> MessagingError {
        MessagingError::InvalidMessage(format!(
            "{} {} lost {n} part(s)",
            self.call.mode().1,
            self.call.type_name
        ))
    }
}

/// Where a [`QueryBus::scatter_gather_stream`] is.
enum StreamState {
    Start(Result<Arc<ScatterCall>, MessagingError>),
    Open(Gathering),
    Done,
}

impl Drop for ForgetOnDrop<'_> {
    fn drop(&mut self) {
        if let Ok(mut pending) = self.pending.lock() {
            pending.remove(self.id);
        }
    }
}

struct Entry {
    type_name: String,
    /// The stream the request was written to.
    stream: StreamId,
    waiter: Waiter,
    /// A subscription: its `RESOURCE_EXHAUSTED` keeps the hub's reason.
    subscription: bool,
}

/// Sends commands and queries through the hub. Replies arrive through [`Sender::on_inbound`].
///
/// Local dispatch: a command, or a unary query of a type not registered as shared (a shared one
/// too while the hub is turned off: no hub spreads it), that this instance handles itself is
/// answered in-process by its handler, without the hub, unless
/// [`Config::hub_always_route_through_hub`](crate::Config::hub_always_route_through_hub) is set
/// (refused at startup with the hub turned off). While the hub is turned off, a command or unary
/// query of a type nobody here handles fails at once with `NoHandler`, never retried; a
/// scatter-gather, a stream or a subscription fails at once with `HubUnavailable` (they need a
/// hub).
/// The handler answers it exactly as it would answer the request through the hub: the payload and
/// the reply go through the codec, the request carries the same headers (the correlation id, the
/// trace parent, the bearer token the hub path would send, [`SendOptions::headers`]), the identity
/// is that token's (verified as for a forwarded request), the guard applies, and a failure is the
/// error the hub path would give (`RemoteHandler` for the handler's own error or panic,
/// `Unauthenticated`, `AccessDenied`, `InvalidMessage`). The routing key and the priority are
/// ignored; the timeout does not bound the handler, there is no retry, the call is not timed in
/// `snodra.hub.client.request.duration`, and it takes no handler permit. It also works while the
/// hub is turned off or unreachable. Scatter-gather, streaming and subscription queries always go
/// through the hub. The builder's sender answers so from the first registration on, also before
/// the application started ([`crate::SnodraMessagingBuilder::start`]): every type registered so
/// far, with its guard. Before `start()`, an idempotent command type of this service is not
/// answered in-process: it goes through the hub like another service's command (its call records
/// are bound by `start()`), so with no hub yet it fails as never sent with `HubUnavailable` and its
/// handler does not run: at its deadline while a hub is awaited, at once with the hub turned off
/// (unless a retry policy retries it until its budget). A sender made without the application sends everything
/// through the hub.
pub struct Sender {
    hubs: Arc<HubPool>,
    /// This instance's own handlers, set by the application's builder (on every registration,
    /// then by the start) unless every request is to go through the hub.
    local: RwLock<Option<Arc<Dispatcher>>>,
    pending: Mutex<HashMap<String, Entry>>,
    default_timeout: Option<Duration>,
    forward_jwt: bool,
    priorities: HashMap<String, i32>,
    retry: Option<RetryPolicy>,
    metrics: Metrics,
}

impl Sender {
    pub fn new(
        conn: Arc<HubConnection>,
        default_timeout: Option<Duration>,
        forward_jwt: bool,
    ) -> Arc<Sender> {
        Self::with_settings(
            conn,
            SenderSettings {
                default_timeout,
                forward_jwt,
                ..SenderSettings::default()
            },
        )
    }

    /// A sender over one connection the caller owns.
    pub fn with_settings(conn: Arc<HubConnection>, settings: SenderSettings) -> Arc<Sender> {
        Self::with_pool(HubPool::of(conn), settings)
    }

    /// A sender over every hub of `hubs`.
    pub fn with_pool(hubs: Arc<HubPool>, settings: SenderSettings) -> Arc<Sender> {
        let sender = Arc::new(Sender {
            hubs: Arc::clone(&hubs),
            local: RwLock::new(None),
            pending: Mutex::new(HashMap::new()),
            default_timeout: settings.default_timeout,
            forward_jwt: settings.forward_jwt,
            priorities: settings.priorities,
            retry: settings.retry,
            metrics: settings.metrics,
        });
        hubs.add_pending_probe(weak_probe(Arc::downgrade(&sender), Sender::pending_on));
        sender
    }

    /// True while a request written to `stream` is unanswered; with [`Consumers::Ignore`] the
    /// streaming queries and subscriptions this instance consumes are not counted (they end when
    /// their owners decide, and a roll or a drain cuts them anyway).
    fn pending_on(&self, stream: StreamId, consumers: Consumers) -> bool {
        self.pending.lock().unwrap().values().any(|e| {
            e.stream == stream
                && (consumers == Consumers::Count || !matches!(e.waiter, Waiter::Stream(_)))
        })
    }

    /// Answers the requests this instance handles itself with `dispatcher` from now on (see the
    /// type's docs), replacing the one set before; `None` sends everything through the hub.
    pub(crate) fn answer_locally(&self, dispatcher: Option<Arc<Dispatcher>>) {
        *self.local.write().unwrap_or_else(|e| e.into_inner()) = dispatcher;
    }

    /// The dispatcher that answers a unary request of `kind` for `type_name` in-process, if any.
    fn local_for(&self, kind: RequestKind, type_name: &str) -> Option<Arc<Dispatcher>> {
        self.local
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
            .filter(|local| local.answers_locally(kind, type_name, self.hub_turned_off()))
            .cloned()
    }

    /// What a command or unary query of `type_name` that no handler here answers fails with while
    /// the hub is turned off: `NoHandler` at once, never retried (no hub will bring an owner).
    /// `None` with a hub, for a sender made without the application (no own handlers), and before
    /// the start for an idempotent command type of this service (handled once started: it fails
    /// as never sent, `HubUnavailable`).
    fn no_handler_without_hub(&self, type_name: &str) -> Option<MessagingError> {
        if !self.hub_turned_off() {
            return None;
        }
        let local = self.local.read().unwrap_or_else(|e| e.into_inner());
        local
            .as_ref()
            .filter(|local| !local.handles_after_start(type_name))
            .map(|_| MessagingError::no_handler(type_name))
    }

    /// One unary request to this instance's own handler, in-process (see the type's docs): the
    /// reply's payload, or the error the hub path would give.
    async fn local_request(
        &self,
        local: &Dispatcher,
        kind: RequestKind,
        type_name: &str,
        payload: Vec<u8>,
        opts: SendOptions,
        versions: RequestVersions,
    ) -> Result<Vec<u8>, MessagingError> {
        reject_reserved_headers(&opts.headers)?;
        let mut headers = self.headers(opts.authorization);
        headers.extend(opts.headers);
        versions.set(&mut headers);
        let request = proto::Request {
            id: uuid::Uuid::new_v4().to_string(),
            kind: kind as i32,
            r#type: type_name.to_string(),
            payload,
            headers,
            mode: RequestMode::Unary as i32,
            ..Default::default()
        };
        match local.handle_local(request).await.result {
            Some(reply::Result::Payload(p)) => Ok(p),
            Some(reply::Result::Error(e)) => Err(MessagingError::from_hub(
                type_name, e.code, &e.message, &e.details,
            )),
            None => Ok(b"{}".to_vec()),
        }
    }

    /// Sends a command: answered in-process when this instance handles its type (see the type's
    /// docs), else through the hub.
    pub(crate) async fn send_command<C: Command>(
        &self,
        command: &C,
        opts: SendOptions,
    ) -> Result<C::Reply, MessagingError> {
        let versions = RequestVersions::of::<C, C::Reply>()?;
        if let Some(local) = self.local_for(RequestKind::Command, C::TYPE) {
            let payload = codec::encode(command)?;
            let reply = self
                .local_request(
                    &local,
                    RequestKind::Command,
                    C::TYPE,
                    payload,
                    opts,
                    versions,
                )
                .await?;
            return codec::decode_reply(&reply);
        }
        if let Some(e) = self.no_handler_without_hub(C::TYPE) {
            return Err(e);
        }
        let started = Instant::now();
        let reply = match codec::encode(command) {
            Ok(payload) => {
                self.request(RequestKind::Command, C::TYPE, payload, opts, versions)
                    .await
            }
            Err(e) => Err(e),
        };
        self.decoded(RequestKind::Command, C::TYPE, started, reply)
    }

    /// Sends a unary query: answered in-process when this instance handles its type and did not
    /// register it as shared, or the hub is turned off (see the type's docs), else through the hub.
    pub(crate) async fn send_query<Q: Query>(
        &self,
        query: &Q,
        opts: SendOptions,
    ) -> Result<Q::Reply, MessagingError> {
        let versions = RequestVersions::of::<Q, Q::Reply>()?;
        if let Some(local) = self.local_for(RequestKind::Query, Q::TYPE) {
            let payload = codec::encode(query)?;
            let reply = self
                .local_request(&local, RequestKind::Query, Q::TYPE, payload, opts, versions)
                .await?;
            return codec::decode_reply(&reply);
        }
        if let Some(e) = self.no_handler_without_hub(Q::TYPE) {
            return Err(e);
        }
        let started = Instant::now();
        let reply = match codec::encode(query) {
            Ok(payload) => {
                self.request(RequestKind::Query, Q::TYPE, payload, opts, versions)
                    .await
            }
            Err(e) => Err(e),
        };
        self.decoded(RequestKind::Query, Q::TYPE, started, reply)
    }

    /// Decodes the reply of a call started at `started` and times the call with its final outcome
    /// (`snodra.hub.client.request.duration`; a reply that does not decode is
    /// [`DECODE_FAILED`]). A call its caller dropped records nothing.
    fn decoded<R: DeserializeOwned + crate::schema::MessageSchema + 'static>(
        &self,
        kind: RequestKind,
        type_name: &str,
        started: Instant,
        reply: Result<Vec<u8>, MessagingError>,
    ) -> Result<R, MessagingError> {
        let (result, outcome) = match reply {
            Ok(bytes) => match codec::decode_reply(&bytes) {
                Ok(r) => (Ok(r), request_outcome(Ok(()))),
                Err(e) => (Err(e), DECODE_FAILED),
            },
            Err(e) => {
                let outcome = request_outcome(Err(&e));
                (Err(e), outcome)
            }
        };
        self.metrics
            .hub_request(kind, type_name, outcome, started.elapsed());
        result
    }

    /// Completes the pending request a `Reply`/`Error` refers to; a `Disconnected` fails the requests
    /// written to that stream with `HubConnectionLost`.
    pub fn on_inbound(&self, msg: Inbound) {
        match msg {
            Inbound::Reply(r) => {
                // A scatter-gather is answered by parts and an end, never by a reply.
                let unary = self.take_if(&r.request_id, |w| matches!(w, Waiter::Unary(_)));
                if let Some(Entry {
                    type_name, waiter, ..
                }) = unary
                {
                    let result = match r.result {
                        Some(reply::Result::Payload(p)) => Ok(p),
                        Some(reply::Result::Error(e)) => Err(MessagingError::from_hub(
                            &type_name, e.code, &e.message, &e.details,
                        )),
                        None => Ok(b"{}".to_vec()),
                    };
                    waiter.finish(Outcome::Done(result));
                }
            }
            Inbound::Error(e) => {
                if let Some(Entry {
                    type_name,
                    waiter,
                    subscription,
                    ..
                }) = self.take(&e.request_id)
                {
                    let map = if subscription {
                        MessagingError::from_hub_subscription
                    } else {
                        MessagingError::from_hub
                    };
                    waiter.finish(Outcome::Done(Err(map(
                        &type_name, e.code, &e.message, &e.details,
                    ))));
                }
            }
            // Parts and ends of an unknown request (or of a unary one) are ignored.
            Inbound::Part(p) => {
                let pending = self.pending.lock().unwrap();
                if let Some(tx) = pending.get(&p.request_id).and_then(|e| e.waiter.parts()) {
                    let _ = tx.send(GatherEvent::Part(p));
                }
            }
            Inbound::End(end) => {
                let multi = self.take_if(&end.request_id, |w| w.parts().is_some());
                if let Some(tx) = multi.as_ref().and_then(|e| e.waiter.parts()) {
                    let _ = tx.send(GatherEvent::End(end));
                }
            }
            Inbound::Disconnected { stream, unsent } => {
                let lost: Vec<(String, Entry)> = {
                    let mut pending = self.pending.lock().unwrap();
                    let ids: Vec<String> = pending
                        .iter()
                        .filter(|(_, e)| e.stream == stream)
                        .map(|(id, _)| id.clone())
                        .collect();
                    ids.into_iter()
                        .filter_map(|id| pending.remove(&id).map(|e| (id, e)))
                        .collect()
                };
                for (id, e) in lost {
                    let outcome = if unsent.contains(&id) {
                        Outcome::NotWritten
                    } else {
                        Outcome::Done(Err(MessagingError::HubConnectionLost(format!(
                            "hub stream closed before the reply to '{}'; the outcome is unknown",
                            e.type_name
                        ))))
                    };
                    e.waiter.finish(outcome);
                }
            }
            // The dispatcher's business.
            Inbound::Request { .. }
            | Inbound::Flow(_)
            | Inbound::Cancel(_)
            | Inbound::Control { .. } => {}
        }
    }

    /// One logical call: the first attempt, plus retries the policy and the classification allow,
    /// each with a fresh request id, all within one time budget ([`retry_budget`]). A retry starts
    /// only if, once its wait is over, at least `max(initial_backoff, RETRY_MIN_REMAINING)` of the
    /// budget is left; otherwise the last error is returned at once, without waiting. Each attempt
    /// sends what is left of the budget at its start (at least 1 ms) as `timeout_ms`.
    async fn request(
        &self,
        kind: RequestKind,
        type_name: &str,
        payload: Vec<u8>,
        opts: SendOptions,
        versions: RequestVersions,
    ) -> Result<Vec<u8>, MessagingError> {
        reject_reserved_headers(&opts.headers)?;
        let mut headers = self.headers(opts.authorization.clone());
        headers.extend(opts.headers.clone());
        versions.set(&mut headers);
        self.request_with(kind, type_name, payload, opts, headers)
            .await
    }

    /// [`request`](Self::request) with the headers already built.
    async fn request_with(
        &self,
        kind: RequestKind,
        type_name: &str,
        payload: Vec<u8>,
        opts: SendOptions,
        headers: HashMap<String, String>,
    ) -> Result<Vec<u8>, MessagingError> {
        let policy = opts.retry.or_else(|| self.retry.clone());
        let priority = self.priority(type_name, opts.priority);
        let chosen = chosen_timeout(opts.timeout, self.default_timeout);
        let routing_key = opts.routing_key.unwrap_or_default();
        let call = Attempt {
            kind,
            type_name,
            routing_key: &routing_key,
            headers: &headers,
            priority,
        };
        self.retrying(kind, type_name, policy, chosen, &routing_key, |timeout| {
            self.attempt(&call, &payload, timeout)
        })
        .await
    }

    /// Sends a command known only by its wire type name and JSON bytes, through the hub, for the
    /// saga relay: the reply is not decoded and a failure is returned
    /// classified ([`classify_failure`]), except that the hub's `NO_HANDLER` is transient here (a
    /// rolling redeploy of the target service looks the same as a mistake).
    ///
    /// The send carries **no caller**: no bearer token, whoever's handler it runs in (a saga's
    /// triggering event is not a caller); the correlation id and trace parent of the
    /// current handler context do travel. `options.headers` are sent; `options.authorization` is
    /// ignored. `options.retry` applies as for a typed send (without one, `Config.retry`); the
    /// saga relay passes `RetryPolicy::NONE`, since it owns the backoff and the attempt limit and a
    /// retry here would multiply them.
    ///
    /// `versions` are the two schema version headers the saga recorded with the command: they go
    /// on the request unchanged and are never given through `options.headers` (reserved).
    pub async fn send_raw(
        &self,
        type_name: &str,
        payload: Vec<u8>,
        options: SendOptions,
        versions: RequestVersions,
    ) -> RawOutcome {
        if let Err(e) = reject_reserved_headers(&options.headers) {
            return classify_failure(&e);
        }
        let mut headers = self.headers_with(None, false);
        headers.extend(options.headers.clone());
        versions.set(&mut headers);
        let options = SendOptions {
            authorization: None,
            ..options
        };
        let started = Instant::now();
        let result = self
            .request_with(RequestKind::Command, type_name, payload, options, headers)
            .await;
        self.metrics.hub_request(
            RequestKind::Command,
            type_name,
            request_outcome(result.as_ref().map(|_| ())),
            started.elapsed(),
        );
        match result {
            Ok(_) => RawOutcome::Success,
            Err(e @ MessagingError::NoHandler { .. }) => RawOutcome::Transient(e.to_string()),
            Err(e) => classify_failure(&e),
        }
    }

    /// Whether the hub is turned off ([`HubPool::turn_off`]): nothing is sent to other services.
    pub fn hub_turned_off(&self) -> bool {
        self.hubs.is_turned_off()
    }

    /// The longest one [`send_raw`](Self::send_raw) of `type_name` can take: the wait for a hub to
    /// take it (the configured timeout, else [`DEFAULT_REQUEST_TIMEOUT`]; no new hop starts after
    /// it), then the local guard of the hop it starts just before, the hub's deadline bound for
    /// the request plus [`LOCAL_GUARD_MARGIN`], the longest any live hub gives (a hub's defaults
    /// while none is live).
    pub fn raw_call_bound(&self, type_name: &str) -> Duration {
        let chosen = chosen_timeout(None, self.default_timeout);
        let (_, wait) = call_deadline(tokio::time::Instant::now(), chosen);
        let guard = |ack: &RegisterAck| request_timing(ack, type_name, chosen).1;
        let longest = self
            .hubs
            .live_acks()
            .iter()
            .map(guard)
            .max()
            .unwrap_or_else(|| guard(&RegisterAck::default()));
        wait + longest
    }

    /// `priority` for this call, else `Config.hub_priorities` for the type, else 0.
    fn priority(&self, type_name: &str, priority: Option<i32>) -> i32 {
        priority
            .or_else(|| self.priorities.get(type_name).copied())
            .unwrap_or(0)
    }

    /// Runs `attempt` under `policy` (see [`request`](Self::request)): without a policy (or with
    /// one attempt) once with the `chosen` timeout; otherwise each attempt gets what is left of the
    /// budget.
    async fn retrying<T, F, Fut>(
        &self,
        kind: RequestKind,
        type_name: &str,
        policy: Option<RetryPolicy>,
        chosen: Option<Duration>,
        routing_key: &str,
        mut attempt: F,
    ) -> Result<T, MessagingError>
    where
        F: FnMut(Option<Duration>) -> Fut,
        Fut: Future<Output = Result<T, MessagingError>>,
    {
        if policy.as_ref().is_some_and(|p| p.max_attempts == 0) {
            return Err(MessagingError::InvalidMessage(format!(
                "retry policy for '{type_name}' has max_attempts 0; it must be at least 1 (1 = no retry)"
            )));
        }
        let policy = match policy {
            Some(p) if p.max_attempts > 1 => p,
            _ => return attempt(chosen).await,
        };
        let attempts = policy.max_attempts;

        let budget = retry_budget(
            self.hubs.handshake_for(routing_key).as_ref(),
            type_name,
            chosen,
        );
        let started = tokio::time::Instant::now();
        let min_remaining = policy.initial_backoff.max(RETRY_MIN_REMAINING);
        // The first attempt is never gated and gets the whole budget.
        let mut remaining = budget.saturating_sub(started.elapsed());
        let mut n = 1;
        loop {
            let timeout = remaining.max(MIN_TIMEOUT);
            let error = match attempt(Some(timeout)).await {
                Ok(value) => return Ok(value),
                Err(e) => e,
            };
            if n >= attempts || !retry::is_retryable(kind, &error) {
                return Err(error);
            }
            let wait = policy.jittered_backoff(n);
            // What the next attempt would have, from the moment its wait is over.
            remaining = match budget.checked_sub(started.elapsed() + wait) {
                Some(left) if left >= min_remaining => left,
                _ => {
                    tracing::debug!(
                        r#type = type_name,
                        attempt = n,
                        "no room left in the budget for a retry: {error}"
                    );
                    return Err(error);
                }
            };
            tracing::debug!(r#type = type_name, attempt = n, retry_in = %duration_text(wait), "retrying: {error}");
            tokio::time::sleep(wait).await;
            n += 1;
        }
    }

    /// Asks every live instance of every owner of `Q` and collects their answers until
    /// the hub's `ReplyEnd`: one [`ScatterPart`] per answer in arrival order, with the counts of
    /// failed parts and of targets that timed out. Partial answers are answers: a gather where
    /// some targets failed or timed out still succeeds.
    ///
    /// Sent to one hub (unkeyed round-robin). Before any target: no live target is `NoHandler`, a
    /// command type `InvalidMessage`. A hub stream lost before the end fails the
    /// call with `HubConnectionLost` (the parts received are dropped), the local guard (the hub's
    /// bound plus [`LOCAL_GUARD_MARGIN`]) with `Timeout`.
    ///
    /// [`ScatterOptions::retry`] (else `Config.retry`) applies to the whole gather, for the
    /// same errors as a unary query: a retry sends a new gather with a fresh id and starts
    /// collecting from scratch.
    pub(crate) async fn scatter_gather<Q: Query>(
        self: &Arc<Self>,
        query: &Q,
        options: ScatterOptions,
    ) -> Result<ScatterResult<Q::Reply>, MessagingError> {
        let versions = RequestVersions::of::<Q, Q::Reply>()?;
        let call = Arc::new(self.scatter_call(Q::TYPE, codec::encode(query)?, &options, versions));
        let chosen = chosen_timeout(options.timeout, self.default_timeout);
        let policy = options.retry.clone().or_else(|| self.retry.clone());
        let call = &call;
        self.retrying(
            RequestKind::Query,
            Q::TYPE,
            policy,
            chosen,
            "",
            |timeout| async move {
                let mut gathering = self.open_gather(call, timeout).await?;
                let mut parts = Vec::new();
                while let Some(part) = gathering.next().await {
                    parts.push(part?);
                }
                Ok(assemble::<Q::Reply>(parts, gathering.end.as_ref()))
            },
        )
        .await
    }

    /// [`scatter_gather`](Self::scatter_gather) as a stream: each part as it arrives, completing
    /// on the hub's `ReplyEnd`. An error is the last item. [`ScatterOptions::retry`] (else
    /// `Config.retry`) applies until the first part arrives (a retry then starts a new gather); once a part was yielded, a failure
    /// ends the stream with that error. Dropping the stream abandons the gather (later parts are
    /// ignored).
    pub(crate) fn scatter_gather_stream<Q: Query>(
        self: &Arc<Self>,
        query: &Q,
        options: ScatterOptions,
    ) -> impl Stream<Item = Result<ScatterPart<Q::Reply>, MessagingError>> + Send + use<Q> {
        let me = Arc::clone(self);
        let call = RequestVersions::of::<Q, Q::Reply>().and_then(|versions| {
            codec::encode(query)
                .map(|payload| Arc::new(self.scatter_call(Q::TYPE, payload, &options, versions)))
        });
        let chosen = chosen_timeout(options.timeout, self.default_timeout);
        let policy = options.retry.clone().or_else(|| self.retry.clone());
        futures::stream::unfold(StreamState::Start(call), move |state| {
            let policy = policy.clone();
            let me = Arc::clone(&me);
            async move {
                match state {
                    StreamState::Start(Err(e)) => Some((Err(e), StreamState::Done)),
                    StreamState::Start(Ok(call)) => {
                        // Retried (whole new gathers) until the first part, the end or a final error.
                        let opened = me
                            .retrying(RequestKind::Query, Q::TYPE, policy, chosen, "", |timeout| {
                                let call = Arc::clone(&call);
                                let me = Arc::clone(&me);
                                async move {
                                    let mut gathering = me.open_gather(&call, timeout).await?;
                                    match gathering.next().await {
                                        Some(Ok(part)) => Ok(Some((gathering, part))),
                                        Some(Err(e)) => Err(e),
                                        None => Ok(None),
                                    }
                                }
                            })
                            .await;
                        match opened {
                            Ok(Some((gathering, part))) => {
                                Some((Ok(decode_part(part)), StreamState::Open(gathering)))
                            }
                            Ok(None) => None,
                            Err(e) => Some((Err(e), StreamState::Done)),
                        }
                    }
                    StreamState::Open(mut gathering) => match gathering.next().await {
                        Some(Ok(part)) => {
                            Some((Ok(decode_part(part)), StreamState::Open(gathering)))
                        }
                        Some(Err(e)) => Some((Err(e), StreamState::Done)),
                        None => None,
                    },
                    StreamState::Done => None,
                }
            }
        })
    }

    /// Streams the result of `Q` from one instance of an owner: one `Request` with
    /// `mode = STREAMING` to one hub (unkeyed round-robin), answered by the handler's parts under
    /// this caller's credits and one end.
    ///
    /// Opening waits for the first part (or the end, or a failure), so the errors before any part
    /// are the call's: `NoHandler` without an owner, `InvalidMessage` for a command type, `Timeout`
    /// when the first part is not in time, the handler's error when it fails at once,
    /// `HubUnavailable` / `HubConnectionLost` as for a unary query. [`StreamOptions::retry`]
    /// (else `Config.retry`) applies until then, for the same errors as a unary query (a retry
    /// is a new stream with a fresh id); after the first part nothing is retried.
    ///
    /// The returned stream yields the items in the handler's order and ends on the hub's
    /// `ReplyEnd`; a `ReplyEnd{error}` (the idle timeout, the handler's error or its leaving, the
    /// hub's limits: `Timeout`, `RemoteHandler`, `HandlerDisconnected`, `Cancelled`, ...), a lost
    /// hub stream (`HubConnectionLost`), a part that does not decode (`Serialization`; the
    /// handler is cancelled) or a lost part (`InvalidMessage` `stream <type> lost N part(s)`:
    /// `seq` must run 1, 2, 3, ... in arrival order, and a clean `ReplyEnd` must count the parts
    /// that arrived; the handler is cancelled at a gap) is its last item. It refills credit as it is consumed: half the
    /// window ([`StreamOptions::initial_credit`]) every time half of it was pulled, so a handler
    /// never runs more than a window (plus the one item it may hold) ahead of the consumer.
    /// Dropping it before the end cancels
    /// the stream at the hub (the handler is told) and forgets the request.
    ///
    /// A client certificate rollover (mTLS) cuts it: the roll does not wait for the streams and
    /// subscriptions this instance consumes, so the last item is `HubConnectionLost`.
    ///
    /// The stream holds a clone of this `Arc<Sender>`, so it can be returned (an HTTP streaming
    /// body) or moved into a spawned task.
    pub(crate) async fn stream_owned<Q: StreamingQuery>(
        self: &Arc<Self>,
        query: &Q,
        options: StreamOptions,
    ) -> Result<BoxStream<'static, Result<Q::Item, MessagingError>>, MessagingError> {
        Self::stream_with(Arc::clone(self), query, options).await
    }

    /// The implementation of [`stream_owned`](Self::stream_owned): the returned stream owns
    /// `sender`.
    async fn stream_with<Q: StreamingQuery>(
        sender: Arc<Sender>,
        query: &Q,
        options: StreamOptions,
    ) -> Result<BoxStream<'static, Result<Q::Item, MessagingError>>, MessagingError> {
        let mut headers = sender.headers(None);
        RequestVersions::of::<Q, Q::Item>()?.set(&mut headers);
        let call = Arc::new(StreamCall {
            type_name: Q::TYPE,
            payload: codec::encode(query)?,
            headers,
            priority: sender.priority(Q::TYPE, options.priority),
            max_results: options.max_results,
            window: if options.initial_credit == 0 {
                DEFAULT_CREDIT
            } else {
                options.initial_credit
            },
            subscription: false,
        });
        let chosen = chosen_timeout(options.timeout, sender.default_timeout);
        // Retried (new streams, fresh ids) until the first part, the end or a final error. The
        // idle timeout sent is the chosen one on every attempt; the budget bounds the retries.
        let opened = sender
            .retrying(
                RequestKind::Query,
                Q::TYPE,
                options.retry.clone().or_else(|| sender.retry.clone()),
                chosen,
                "",
                |_| {
                    let call = Arc::clone(&call);
                    let sender = sender.clone();
                    async move {
                        let mut streaming = Self::open_stream(sender, &call, chosen).await?;
                        match streaming.next().await {
                            Some(Ok(part)) => Ok(Some((streaming, part))),
                            Some(Err(e)) => Err(e),
                            None => Ok(None),
                        }
                    }
                },
            )
            .await?;
        let Some((streaming, first)) = opened else {
            return Ok(futures::stream::empty().boxed());
        };
        let items = futures::stream::unfold(Some((streaming, Some(first))), |state| async move {
            let (mut streaming, first) = state?;
            let part = match first {
                Some(part) => part,
                None => match streaming.next().await {
                    Some(Ok(part)) => part,
                    Some(Err(e)) => return Some((Err(e), None)),
                    None => return None,
                },
            };
            match streaming.item::<Q::Item>(part).await {
                Ok(item) => Some((Ok(item), Some((streaming, None)))),
                Err(e) => Some((Err(e), None)),
            }
        });
        Ok(items.boxed())
    }

    /// Subscribes to `Q`: one `Request` with `mode = SUBSCRIPTION` to one hub
    /// (unkeyed round-robin). The hub asks one owner instance for the initial result and
    /// subscribes every instance of every owner to the updates, as they are at this moment: an instance registering later is not added and one
    /// that leaves is not replaced (updates are delivered at most once; the hub never
    /// resubscribes, and neither does this library).
    ///
    /// Returns once the initial result arrived, so the errors before it are the call's:
    /// `NoHandler` without an owner, `InvalidMessage` for a command type or a handler that serves another
    /// mode, `Timeout` when the initial result is not in time, the handler's error when it fails
    /// (`RemoteHandler`), `HandlerBusy` when the hub or an owner instance refused it for
    /// capacity, `HubUnavailable` / `HubConnectionLost` as for a unary query.
    /// [`SubscriptionOptions::retry`] (else `Config.retry`) applies until then, for the same
    /// errors as a unary query (a retry is a new subscription with a fresh id, sending what is left of the call's budget as
    /// `timeout_ms`); once the initial result is in nothing is retried.
    ///
    /// The updates are hot: they are fed by the hub from the open on, up to the credit window
    /// ([`SubscriptionOptions::initial_credit`]; the initial result takes one credit), and the
    /// hub buffers up to its own limit (256) beyond it, ending the subscription with
    /// `HandlerBusy` when the consumer falls further behind. Pulling them refills credit: half
    /// the window every time half of it was consumed (the initial result counts as consumed).
    /// The stream checks that parts arrive as `seq` 1, 2, 3, ... and that a clean end counts
    /// what arrived; otherwise its last item is `InvalidMessage` "subscription `<type>` lost N
    /// part(s)" (the subscription is cancelled at the hub). It ends on a clean `ReplyEnd` (every
    /// owner completed, or `max_results` updates were relayed); a `ReplyEnd{error}` is its last
    /// item, mapped like a unary error of that code.
    ///
    /// The subscription is owned (`'static`): it holds a clone of this `Arc<Sender>` and can be
    /// moved into a task or returned. Dropping it, or its `updates`, before the end cancels it
    /// at the hub (every owner instance is told) and forgets the request.
    ///
    /// A client certificate rollover (mTLS) cuts the subscription: the roll does not wait for the
    /// streams and subscriptions this instance consumes (they end when their owners decide), so
    /// its last item is `HubConnectionLost` and the consumer resubscribes.
    pub(crate) async fn subscribe<Q: SubscriptionQuery>(
        self: &Arc<Self>,
        query: &Q,
        options: SubscriptionOptions,
    ) -> Result<Subscription<Q>, MessagingError> {
        let sender = Arc::clone(self);
        let mut headers = self.headers(None);
        RequestVersions::of::<Q, Q::Initial>()?.set(&mut headers);
        let call = Arc::new(StreamCall {
            type_name: Q::TYPE,
            payload: codec::encode(query)?,
            headers,
            priority: self.priority(Q::TYPE, options.priority),
            max_results: options.max_results,
            window: if options.initial_credit == 0 {
                DEFAULT_CREDIT
            } else {
                options.initial_credit
            },
            subscription: true,
        });
        let chosen = chosen_timeout(options.timeout, self.default_timeout);
        // Retried (new subscriptions, fresh ids) until the initial part or a final error. The
        // timeout bounds the initial request like a unary request's, so a retry sends what is
        // left of the budget.
        let (mut streaming, initial) = self
            .retrying(
                RequestKind::Query,
                Q::TYPE,
                options.retry.clone().or_else(|| self.retry.clone()),
                chosen,
                "",
                |timeout| {
                    let call = Arc::clone(&call);
                    let sender = sender.clone();
                    async move {
                        let mut streaming = Self::open_stream(sender, &call, timeout).await?;
                        match streaming.next().await {
                            Some(Ok(part)) => Ok((streaming, part)),
                            Some(Err(e)) => Err(e),
                            None => Err(MessagingError::InvalidMessage(format!(
                                "subscription {} ended without an initial result",
                                Q::TYPE
                            ))),
                        }
                    }
                },
            )
            .await?;
        // The initial part took one credit: it counts as consumed.
        let initial = streaming.item::<Q::Initial>(initial).await?;
        let updates = futures::stream::unfold(Some(streaming), |state| async move {
            let mut streaming = state?;
            match streaming.next().await {
                Some(Ok(part)) => match streaming.item::<Q::Update>(part).await {
                    Ok(update) => Some((Ok(update), Some(streaming))),
                    Err(e) => Some((Err(e), None)),
                },
                Some(Err(e)) => Some((Err(e), None)),
                None => None,
            }
        });
        Ok(Subscription {
            initial,
            updates: updates.boxed(),
        })
    }

    /// Writes a new streaming query of `call` (fresh id) to a hub.
    async fn open_stream(
        sender: Arc<Sender>,
        call: &Arc<StreamCall>,
        chosen: Option<Duration>,
    ) -> Result<Streaming, MessagingError> {
        // The streaming exists before the write: its drop forgets the pending entry (recorded by
        // the build, before the write) when the caller drops the future while the write still
        // waits for room in the stream's outbound buffer; nothing was written, so no cancel.
        let (_, events) = mpsc::unbounded_channel();
        let mut streaming = Streaming {
            sender,
            call: Arc::clone(call),
            chosen,
            id: uuid::Uuid::new_v4().to_string(),
            stream: 0,
            events,
            guard: Duration::ZERO,
            first: true,
            started: tokio::time::Instant::now(),
            moves: 0,
            written: false,
            done: false,
            consumed: 0,
            received: 0,
        };
        let (events, guard, stream) = streaming
            .sender
            .write_stream(&streaming.id, call, chosen, streaming.started)
            .await?;
        streaming.events = events;
        streaming.guard = guard;
        streaming.stream = stream;
        streaming.written = true;
        Ok(streaming)
    }

    /// Writes streaming query `id` of a call that began at `started` to a hub, its pending entry
    /// recorded while the stream is current. Returns its events, the idle guard and the stream.
    async fn write_stream(
        &self,
        id: &str,
        call: &StreamCall,
        chosen: Option<Duration>,
        started: tokio::time::Instant,
    ) -> Result<(mpsc::UnboundedReceiver<GatherEvent>, Duration, StreamId), MessagingError> {
        let mut events = None;
        let (mode, _) = call.mode();
        let (deadline, wait) = call_deadline(started, chosen);
        let sent = self
            .hubs
            .send_where(call.type_name, "", deadline, wait, |stream, ack| {
                let (timeout_ms, guard) = request_timing(ack, call.type_name, chosen);
                let (tx, rx) = mpsc::unbounded_channel();
                events = Some(rx);
                self.pending.lock().unwrap().insert(
                    id.to_string(),
                    Entry {
                        type_name: call.type_name.to_string(),
                        stream,
                        waiter: Waiter::Stream(tx),
                        subscription: call.subscription,
                    },
                );
                let request = proto::Request {
                    id: id.to_string(),
                    kind: RequestKind::Query as i32,
                    r#type: call.type_name.to_string(),
                    payload: call.payload.clone(),
                    headers: call.headers.clone(),
                    timeout_ms,
                    priority: call.priority,
                    mode: mode as i32,
                    initial_credit: call.window,
                    max_results: call.max_results,
                    ..proto::Request::default()
                };
                let msg = ClientMessage {
                    message: Some(client_message::Message::Request(request)),
                };
                Ok((msg, guard))
            })
            .await;
        match (sent, events) {
            (Ok((stream, guard)), Some(events)) => Ok((events, guard, stream)),
            (Err(e), _) => {
                self.take(id);
                Err(e)
            }
            (Ok(_), None) => unreachable!("a written request was built"),
        }
    }

    /// Writes `Cancel{id, reason}` to hub stream `stream` from a drop (no await possible):
    /// spawned on the current runtime, best effort, bounded by [`CANCEL_WRITE_TIMEOUT`].
    fn cancel_later(&self, stream: StreamId, id: &str, reason: &str) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let hubs = Arc::clone(&self.hubs);
        let cancel = ClientMessage {
            message: Some(client_message::Message::Cancel(proto::Cancel {
                request_id: id.to_string(),
                reason: reason.to_string(),
            })),
        };
        let id = id.to_string();
        runtime.spawn(async move {
            match tokio::time::timeout(CANCEL_WRITE_TIMEOUT, hubs.send_on(stream, cancel)).await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => tracing::debug!(request = %id, "cancel not written: {e}"),
                Err(_) => tracing::debug!(request = %id, "cancel not written in time"),
            }
        });
    }

    fn scatter_call(
        &self,
        type_name: &'static str,
        payload: Vec<u8>,
        options: &ScatterOptions,
        versions: RequestVersions,
    ) -> ScatterCall {
        let mut headers = self.headers(None);
        versions.set(&mut headers);
        ScatterCall {
            type_name,
            payload,
            headers,
            priority: self.priority(type_name, options.priority),
            max_results: options.max_results,
        }
    }

    /// Writes a new scatter-gather of `call` (fresh id) to a hub.
    async fn open_gather(
        self: &Arc<Self>,
        call: &Arc<ScatterCall>,
        chosen: Option<Duration>,
    ) -> Result<Gathering, MessagingError> {
        // The gathering exists before the write: its drop forgets the pending entry (recorded by
        // the build, before the write) when the caller drops the future while the write still
        // waits for room in the stream's outbound buffer, as the unary path's guard does.
        let (_, events) = mpsc::unbounded_channel();
        let mut gathering = Gathering {
            sender: Arc::clone(self),
            call: Arc::clone(call),
            chosen,
            id: uuid::Uuid::new_v4().to_string(),
            events,
            deadline: tokio::time::Instant::now(),
            started: tokio::time::Instant::now(),
            moves: 0,
            end: None,
            done: false,
        };
        let (events, guard) = self
            .write_gather(&gathering.id, call, chosen, gathering.started)
            .await?;
        gathering.events = events;
        gathering.deadline = tokio::time::Instant::now() + guard;
        Ok(gathering)
    }

    /// Writes scatter-gather `id` of a call that began at `started` to a hub, its pending entry
    /// recorded while the stream is current. Returns its events and the local guard.
    async fn write_gather(
        &self,
        id: &str,
        call: &ScatterCall,
        chosen: Option<Duration>,
        started: tokio::time::Instant,
    ) -> Result<(mpsc::UnboundedReceiver<GatherEvent>, Duration), MessagingError> {
        let mut events = None;
        let (deadline, wait) = call_deadline(started, chosen);
        let sent = self
            .hubs
            .send_where(call.type_name, "", deadline, wait, |stream, ack| {
                let (timeout_ms, guard) = request_timing(ack, call.type_name, chosen);
                let (tx, rx) = mpsc::unbounded_channel();
                events = Some(rx);
                self.pending.lock().unwrap().insert(
                    id.to_string(),
                    Entry {
                        type_name: call.type_name.to_string(),
                        stream,
                        waiter: Waiter::Scatter(tx),
                        subscription: false,
                    },
                );
                let request = proto::Request {
                    id: id.to_string(),
                    kind: RequestKind::Query as i32,
                    r#type: call.type_name.to_string(),
                    payload: call.payload.clone(),
                    headers: call.headers.clone(),
                    timeout_ms,
                    priority: call.priority,
                    mode: RequestMode::ScatterGather as i32,
                    max_results: call.max_results,
                    ..proto::Request::default()
                };
                let msg = ClientMessage {
                    message: Some(client_message::Message::Request(request)),
                };
                Ok((msg, guard))
            })
            .await;
        match (sent, events) {
            (Ok((_, guard)), Some(events)) => Ok((events, guard)),
            (Err(e), _) => {
                self.take(id);
                Err(e)
            }
            (Ok(_), None) => unreachable!("a written request was built"),
        }
    }

    /// Correlation id, forwarded bearer token and trace parent, shared by every attempt.
    fn headers(&self, authorization: Option<String>) -> HashMap<String, String> {
        self.headers_with(authorization, self.forward_jwt)
    }

    /// [`headers`](Self::headers) with the forwarding of the current handler's bearer token chosen
    /// by the caller: the saga relay sends no token, whoever's handler it happens to run in.
    fn headers_with(
        &self,
        authorization: Option<String>,
        forward_jwt: bool,
    ) -> HashMap<String, String> {
        let current = MessageContext::current();
        let mut headers = HashMap::new();
        headers.insert(
            hub_headers::CORRELATION_ID.to_string(),
            current
                .as_ref()
                .map(|c| c.correlation_id.clone())
                .filter(|c| !c.trim().is_empty())
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
        );
        let authorization = authorization.or_else(|| {
            if forward_jwt {
                current.as_ref().and_then(|c| c.authorization.clone())
            } else {
                None
            }
        });
        if let Some(auth) = authorization {
            headers.insert(hub_headers::AUTHORIZATION.to_string(), auth);
        }
        if let Some(tp) = current.as_ref().and_then(MessageContext::traceparent) {
            headers.insert(hub_headers::TRACEPARENT.to_string(), tp.to_string());
        }
        headers
    }

    /// One `Request` with a fresh id: written, then awaited until the reply, the hub's error or
    /// the local guard. A hub whose stream does not take the write is skipped for the next one
    /// (same id: nothing was written); so is one whose stream is lost while the request still
    /// waits in its outbound buffer ([`Inbound::Disconnected`]'s `unsent`).
    async fn attempt(
        &self,
        call: &Attempt<'_>,
        payload: &[u8],
        chosen: Option<Duration>,
    ) -> Result<Vec<u8>, MessagingError> {
        let id = uuid::Uuid::new_v4().to_string();
        let type_name = call.type_name;
        let _forget = ForgetOnDrop {
            pending: &self.pending,
            id: &id,
        };
        // The entry is recorded while the stream is still current, tagged with it, so that stream's
        // Disconnected always finds it. A failed write leaves it to the next hub's build, which
        // replaces it (new stream, new channel: a late Disconnected of the failed stream finds
        // nothing of it); when no hub takes the write it is removed (never written).
        let mut moves = 0;
        // Hubs that answered `NO_HANDLER` (the request was never delivered there): the other live
        // hubs get the request in turn, each at most once, until the call's deadline. When every
        // live hub declined, the last `NO_HANDLER` is the answer; once the deadline has passed with
        // a hub untried, no new hop starts and the call fails as never sent.
        let started = tokio::time::Instant::now();
        // Every hop carries `chosen` whole, never what is left of it; the deadline bounds the walk.
        let (deadline, wait) = call_deadline(started, chosen);
        let mut declined: Vec<String> = Vec::new();
        // The last hub's `NO_HANDLER`, kept whole: its message names the live versions.
        let mut last_no_handler: Option<MessagingError> = None;
        loop {
            let mut answer = None;
            let sent = self
                .hubs
                .send_excluding(
                    type_name,
                    call.routing_key,
                    &declined,
                    deadline,
                    wait,
                    |stream, ack| {
                        let (timeout_ms, guard) = request_timing(ack, type_name, chosen);
                        let (tx, rx) = oneshot::channel();
                        answer = Some(rx);
                        self.pending.lock().unwrap().insert(
                            id.clone(),
                            Entry {
                                type_name: type_name.to_string(),
                                stream,
                                waiter: Waiter::Unary(tx),
                                subscription: false,
                            },
                        );
                        let request = proto::Request {
                            id: id.clone(),
                            kind: call.kind as i32,
                            r#type: type_name.to_string(),
                            routing_key: call.routing_key.to_string(),
                            payload: payload.to_vec(),
                            headers: call.headers.clone(),
                            timeout_ms,
                            priority: call.priority,
                            ..proto::Request::default()
                        };
                        let msg = ClientMessage {
                            message: Some(client_message::Message::Request(request)),
                        };
                        Ok((msg, guard))
                    },
                )
                .await;
            let (guard, rx, hub) = match (sent, answer) {
                (Ok(Some((_, guard, hub))), Some(rx)) => (guard, rx, hub),
                (Ok(None), _) => {
                    self.take(&id);
                    // Every live hub declined: the last `NO_HANDLER` is the answer, with what the
                    // hub said (the versions that are live, when the contract is not served).
                    return Err(
                        last_no_handler.unwrap_or_else(|| MessagingError::no_handler(type_name))
                    );
                }
                (Err(e), _) => {
                    self.take(&id);
                    return Err(e);
                }
                (Ok(Some(_)), None) => unreachable!("a written request was built"),
            };
            // The hub emits TIMEOUT itself; the guard covers a hub that never answers at all.
            match tokio::time::timeout(guard, rx).await {
                Ok(Ok(Outcome::Done(Err(no_handler @ MessagingError::NoHandler { .. })))) => {
                    tracing::debug!(r#type = type_name, hub = %hub, "no handler on this hub; trying the others");
                    last_no_handler = Some(no_handler);
                    declined.push(hub);
                }
                Ok(Ok(Outcome::Done(result))) => return result,
                Ok(Ok(Outcome::NotWritten)) => {
                    moves += 1;
                    if moves > MAX_UNWRITTEN_MOVES {
                        return Err(MessagingError::HubUnavailable(format!(
                            "'{type_name}' not written: {moves} hub streams lost before it was"
                        )));
                    }
                    next_hop(type_name, started, chosen)?;
                    tracing::debug!(r#type = type_name, request = %id, "stream lost before the request was written; trying the next hub");
                }
                Ok(Err(_)) => return Err(MessagingError::HubUnavailable("sender closed".into())),
                Err(_) => {
                    self.take(&id);
                    return Err(MessagingError::Timeout(type_name.to_string()));
                }
            }
        }
    }

    /// Fails every pending request with `HubConnectionLost` (used on shutdown, after the stream is
    /// closed: every pending request was written to a stream that is now gone).
    pub fn fail_all_lost(&self, reason: &str) {
        let lost: Vec<Entry> = self
            .pending
            .lock()
            .unwrap()
            .drain()
            .map(|(_, e)| e)
            .collect();
        for e in lost {
            let error = MessagingError::HubConnectionLost(format!(
                "{reason} before the reply to '{}'; the outcome is unknown",
                e.type_name
            ));
            e.waiter.finish(Outcome::Done(Err(error)));
        }
    }

    /// Requests sent and not yet answered, failed or abandoned.
    pub fn in_flight(&self) -> usize {
        self.pending.lock().unwrap().len()
    }

    fn take(&self, request_id: &str) -> Option<Entry> {
        self.pending.lock().unwrap().remove(request_id)
    }

    /// Takes the entry of `request_id` if its waiter is the right kind.
    fn take_if(&self, request_id: &str, kind: impl Fn(&Waiter) -> bool) -> Option<Entry> {
        let mut pending = self.pending.lock().unwrap();
        if pending.get(request_id).is_some_and(|e| kind(&e.waiter)) {
            pending.remove(request_id)
        } else {
            None
        }
    }
}

/// The command bus: [`send`](Self::send) a command to the one service that handles its type
/// (`app.commands()`, the builder's `commands()`, or [`Sender::commands`]). Cheap to clone: it
/// shares the application's [`Sender`]. How a send is routed, answered in-process, timed and
/// retried: see [`Sender`].
#[derive(Clone)]
pub struct CommandBus {
    sender: Arc<Sender>,
}

impl CommandBus {
    /// The command bus over `sender`.
    pub fn new(sender: Arc<Sender>) -> CommandBus {
        CommandBus { sender }
    }

    /// Sends a command: answered in-process when this instance handles its type (see
    /// [`Sender`]), else through the hub.
    pub async fn send<C: Command>(
        &self,
        command: &C,
        options: SendOptions,
    ) -> Result<C::Reply, MessagingError> {
        self.sender.send_command(command, options).await
    }
}

/// The query bus: a point query ([`send`](Self::send)), a scatter-gather to every owner
/// ([`scatter_gather`](Self::scatter_gather), [`scatter_gather_stream`](Self::scatter_gather_stream)),
/// a streaming query ([`stream`](Self::stream)) and a subscription query
/// ([`subscribe`](Self::subscribe)) (`app.queries()`, the builder's `queries()`, or
/// [`Sender::queries`]). Cheap to clone: it shares the application's [`Sender`].
#[derive(Clone)]
pub struct QueryBus {
    sender: Arc<Sender>,
}

impl QueryBus {
    /// The query bus over `sender`.
    pub fn new(sender: Arc<Sender>) -> QueryBus {
        QueryBus { sender }
    }

    /// Sends a unary query: answered in-process when this instance handles its type and did not
    /// register it as shared, or the hub is turned off (see [`Sender`]), else through the hub.
    pub async fn send<Q: Query>(
        &self,
        query: &Q,
        options: SendOptions,
    ) -> Result<Q::Reply, MessagingError> {
        self.sender.send_query(query, options).await
    }

    /// Asks every live instance of every owner of `Q` and collects their answers until the hub's
    /// `ReplyEnd`: one [`ScatterPart`] per answer in arrival order, with the counts of failed
    /// parts and of targets that timed out. Partial answers are answers: a gather where some
    /// targets failed or timed out still succeeds.
    ///
    /// Sent to one hub (unkeyed round-robin). Before any target: no live target is `NoHandler`, a
    /// command type `InvalidMessage`. A hub stream lost before the end fails the call with
    /// `HubConnectionLost` (the parts received are dropped), the local guard (the hub's bound
    /// plus [`LOCAL_GUARD_MARGIN`]) with `Timeout`. [`ScatterOptions::retry`] (else
    /// `Config.retry`) applies to the whole gather, for the same errors as a unary query: a
    /// retry sends a new gather with a fresh id and starts collecting from scratch.
    pub async fn scatter_gather<Q: Query>(
        &self,
        query: &Q,
        options: ScatterOptions,
    ) -> Result<ScatterResult<Q::Reply>, MessagingError> {
        self.sender.scatter_gather(query, options).await
    }

    /// [`scatter_gather`](Self::scatter_gather) as a stream: each part as it arrives, completing
    /// on the hub's `ReplyEnd`. An error is the last item. [`ScatterOptions::retry`] (else
    /// `Config.retry`) applies until the first part arrives (a retry then starts a new gather);
    /// once a part was yielded, a failure ends the stream with that error. Dropping the stream
    /// abandons the gather (later parts are ignored). It is `'static`: it shares the [`Sender`].
    pub fn scatter_gather_stream<Q: Query>(
        &self,
        query: &Q,
        options: ScatterOptions,
    ) -> impl Stream<Item = Result<ScatterPart<Q::Reply>, MessagingError>> + Send + use<Q> {
        self.sender.scatter_gather_stream(query, options)
    }

    /// Streams the result of `Q` from one instance of an owner (`mode = STREAMING`), under this
    /// caller's credits. Opening waits for the first part (or the end, or a failure), so the
    /// errors before any part are the call's: `NoHandler` without an owner, `InvalidMessage` for
    /// a command type, `Timeout` when the first part is not in time, the handler's error when it
    /// fails at once, `HubUnavailable` / `HubConnectionLost` as for a unary query.
    /// [`StreamOptions::retry`] (else `Config.retry`) applies until then; after the first part
    /// nothing is retried.
    ///
    /// The stream yields the items in the handler's order and ends on the hub's `ReplyEnd`; a
    /// `ReplyEnd{error}`, a lost hub stream, a part that does not decode or a lost part is its
    /// last item. It refills credit as it is consumed (half the window every time half of it was
    /// pulled). It is `'static` (it shares the [`Sender`]), so it can be returned as an HTTP
    /// streaming body or moved into a task. Dropping it before the end cancels the stream at the
    /// hub (the handler is told) and forgets the request.
    pub async fn stream<Q: StreamingQuery>(
        &self,
        query: &Q,
        options: StreamOptions,
    ) -> Result<BoxStream<'static, Result<Q::Item, MessagingError>>, MessagingError> {
        self.sender.stream_owned(query, options).await
    }

    /// Opens a subscription query (`mode = SUBSCRIPTION`): the initial result of one owner
    /// instance, then the updates every owner instance pushes ([`Subscription`]). Errors before
    /// the initial result are the call's; [`SubscriptionOptions::retry`] (else `Config.retry`)
    /// applies until then. Dropping the subscription, or its `updates`, before the end cancels it
    /// at the hub.
    pub async fn subscribe<Q: SubscriptionQuery>(
        &self,
        query: &Q,
        options: SubscriptionOptions,
    ) -> Result<Subscription<Q>, MessagingError> {
        self.sender.subscribe(query, options).await
    }
}

impl Sender {
    /// The command bus over this sender.
    pub fn commands(self: &Arc<Self>) -> CommandBus {
        CommandBus::new(Arc::clone(self))
    }

    /// The query bus over this sender.
    pub fn queries(self: &Arc<Self>) -> QueryBus {
        QueryBus::new(Arc::clone(self))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::RegisterAck;

    fn ack(overrides: &[(&str, u32)]) -> RegisterAck {
        RegisterAck {
            hub_id: "h".into(),
            heartbeat_interval_ms: 3_000,
            heartbeat_timeout_ms: 10_000,
            default_timeout_ms: 5_000,
            max_timeout_ms: 60_000,
            context: "default".into(),
            type_timeouts_ms: overrides
                .iter()
                .map(|(t, ms)| (t.to_string(), *ms))
                .collect(),
        }
    }

    const S: fn(u64) -> Duration = Duration::from_secs;
    const MS: fn(u64) -> Duration = Duration::from_millis;

    #[test]
    fn sends_zero_unless_chosen_and_guards_with_the_hub_bound() {
        let h = ack(&[("t.Slow", 120_000), ("t.Quick", 1_500)]);
        // Nothing chosen: 0 on the wire, guard = override or max, plus the margin.
        assert_eq!(request_timing(&h, "t.Other", None), (0, S(61)));
        assert_eq!(request_timing(&h, "t.Slow", None), (0, S(121)));
        assert_eq!(request_timing(&h, "t.Quick", None), (0, MS(2_500)));
        // Chosen: sent as is, guard = min(chosen, override or max) plus the margin.
        assert_eq!(request_timing(&h, "t.Other", Some(S(2))), (2_000, S(3)));
        assert_eq!(request_timing(&h, "t.Other", Some(S(90))), (90_000, S(61)));
        assert_eq!(request_timing(&h, "t.Slow", Some(S(90))), (90_000, S(91)));
        assert_eq!(
            request_timing(&h, "t.Quick", Some(S(4))),
            (4_000, MS(2_500))
        );
    }

    #[test]
    fn zero_chosen_timeout_means_unset() {
        assert_eq!(chosen_timeout(Some(MS(0)), Some(S(3))), Some(S(3)));
        assert_eq!(chosen_timeout(Some(MS(0)), Some(MS(0))), None);
        assert_eq!(chosen_timeout(None, Some(MS(0))), None);
        assert_eq!(chosen_timeout(Some(S(2)), Some(S(3))), Some(S(2)));
        // Defensive: a zero reaching the timing is treated as unset too.
        assert_eq!(request_timing(&ack(&[]), "t.X", Some(MS(0))), (0, S(61)));
    }

    #[test]
    fn a_sub_millisecond_timeout_is_sent_as_one_millisecond() {
        let us = Duration::from_micros;
        assert_eq!(
            request_timing(&ack(&[]), "t.X", Some(us(400))),
            (1, MS(1) + LOCAL_GUARD_MARGIN)
        );
    }

    #[test]
    fn zero_override_in_the_ack_is_ignored() {
        let h = ack(&[("t.Zero", 0)]);
        assert_eq!(request_timing(&h, "t.Zero", None), (0, S(61)));
        assert_eq!(request_timing(&h, "t.Zero", Some(S(2))), (2_000, S(3)));
    }

    #[test]
    fn retry_budget_is_the_chosen_timeout_else_the_hubs_bound() {
        let h = ack(&[("t.Slow", 120_000), ("t.Zero", 0)]);
        assert_eq!(retry_budget(Some(&h), "t.X", Some(S(2))), S(2));
        assert_eq!(retry_budget(Some(&h), "t.Slow", None), S(120));
        assert_eq!(
            retry_budget(Some(&h), "t.Zero", None),
            S(5),
            "a zero override is ignored"
        );
        assert_eq!(
            retry_budget(Some(&h), "t.X", None),
            S(5),
            "the ack's default"
        );
        assert_eq!(
            retry_budget(None, "t.X", None),
            DEFAULT_REQUEST_TIMEOUT,
            "not connected yet"
        );
        assert_eq!(
            retry_budget(Some(&h), "t.X", Some(MS(0))),
            S(5),
            "zero is unset"
        );
    }

    fn part(service: &str, payload: &[u8], error: Option<ErrorCode>) -> proto::ReplyPart {
        proto::ReplyPart {
            request_id: "g".into(),
            payload: payload.to_vec(),
            error: error.map(|code| proto::Error {
                request_id: "g".into(),
                code: code as i32,
                message: "boom".into(),
                details: vec![],
            }),
            responder_service: service.into(),
            responder_instance: format!("{service}-1"),
            seq: 0,
        }
    }

    #[test]
    fn a_gather_assembles_its_parts_in_arrival_order_and_counts_the_failures() {
        let parts = vec![
            part("b", br#"{"n":2}"#, None),
            part("a", b"", Some(ErrorCode::HandlerDisconnected)),
            part("c", b"not json", None),
            part("d", br#"{"n":4}"#, None),
        ];
        let end = proto::ReplyEnd {
            request_id: "g".into(),
            parts: 4,
            failed: 1,
            timed_out: 2,
            ..Default::default()
        };
        let r: ScatterResult<serde_json::Value> = assemble(parts, Some(&end));
        let who: Vec<_> = r.parts.iter().map(|p| p.service.as_str()).collect();
        assert_eq!(who, ["b", "a", "c", "d"]);
        assert_eq!(r.parts[0].instance, "b-1");
        assert_eq!(r.parts[0].outcome.as_ref().unwrap()["n"], 2);
        let e = r.parts[1].outcome.as_ref().unwrap_err();
        assert_eq!(
            (e.code, e.message.as_str()),
            (ErrorCode::HandlerDisconnected, "boom")
        );
        assert!(matches!(
            e.clone().into_error("t.X"),
            MessagingError::HandlerDisconnected(t) if t == "t.X"
        ));
        let undecodable = r.parts[2].outcome.as_ref().unwrap_err();
        assert_eq!(undecodable.code, ErrorCode::Unspecified);
        assert!(undecodable.message.contains("c/c-1"), "{undecodable}");
        // The handler's failure plus the reply this client could not decode.
        assert_eq!((r.failed, r.timed_out), (2, 2));
        // A unit reply accepts the empty object, like a unary reply.
        let unit: ScatterResult<()> = assemble(vec![part("a", b"{}", None)], None);
        assert!(unit.parts[0].outcome.is_ok());
    }

    fn idle_sender() -> Arc<Sender> {
        let (tx, _rx) = mpsc::channel(1);
        let conn = HubConnection::new(
            super::super::HubSettings::default(),
            "svc".into(),
            "i".into(),
            tx,
        )
        .expect("valid hub settings");
        Sender::with_settings(conn, SenderSettings::default())
    }

    fn pending(sender: &Sender, id: &str, waiter: Waiter) {
        sender.pending.lock().unwrap().insert(
            id.into(),
            Entry {
                type_name: "t.X".into(),
                stream: 7,
                waiter,
                subscription: false,
            },
        );
    }

    #[tokio::test]
    async fn parts_and_ends_reach_their_gather_only_and_the_end_completes_it() {
        let sender = idle_sender();
        let (tx, mut gather) = mpsc::unbounded_channel();
        pending(&sender, "g", Waiter::Scatter(tx));
        let (unary_tx, mut unary) = oneshot::channel();
        pending(&sender, "u", Waiter::Unary(unary_tx));

        for id in ["nobody", "u"] {
            sender.on_inbound(Inbound::Part(proto::ReplyPart {
                request_id: id.into(),
                ..Default::default()
            }));
            sender.on_inbound(Inbound::End(proto::ReplyEnd {
                request_id: id.into(),
                ..Default::default()
            }));
        }
        assert!(
            unary.try_recv().is_err(),
            "a unary request ignores parts and ends"
        );
        assert!(gather.try_recv().is_err());
        // A reply never answers a gather.
        sender.on_inbound(Inbound::Reply(proto::Reply {
            request_id: "g".into(),
            result: None,
        }));
        assert!(gather.try_recv().is_err());
        assert_eq!(sender.in_flight(), 2);

        sender.on_inbound(Inbound::Part(proto::ReplyPart {
            request_id: "g".into(),
            seq: 0,
            ..Default::default()
        }));
        sender.on_inbound(Inbound::End(proto::ReplyEnd {
            request_id: "g".into(),
            parts: 1,
            ..Default::default()
        }));
        assert!(matches!(gather.try_recv(), Ok(GatherEvent::Part(p)) if p.seq == 0));
        assert!(matches!(gather.try_recv(), Ok(GatherEvent::End(e)) if e.parts == 1));
        assert_eq!(sender.in_flight(), 1, "the end takes the gather's entry");
        // Parts after the end are ignored.
        sender.on_inbound(Inbound::Part(proto::ReplyPart {
            request_id: "g".into(),
            ..Default::default()
        }));
        assert!(gather.try_recv().is_err());
    }

    #[tokio::test]
    async fn parts_and_ends_reach_their_stream_and_a_reply_never_answers_one() {
        let sender = idle_sender();
        let (tx, mut stream) = mpsc::unbounded_channel();
        pending(&sender, "s", Waiter::Stream(tx));
        sender.on_inbound(Inbound::Reply(proto::Reply {
            request_id: "s".into(),
            result: None,
        }));
        assert!(stream.try_recv().is_err());
        assert_eq!(sender.in_flight(), 1);
        sender.on_inbound(Inbound::Part(proto::ReplyPart {
            request_id: "s".into(),
            seq: 1,
            ..Default::default()
        }));
        sender.on_inbound(Inbound::End(proto::ReplyEnd {
            request_id: "s".into(),
            parts: 1,
            ..Default::default()
        }));
        assert!(matches!(stream.try_recv(), Ok(GatherEvent::Part(p)) if p.seq == 1));
        assert!(matches!(stream.try_recv(), Ok(GatherEvent::End(e)) if e.parts == 1));
        assert_eq!(sender.in_flight(), 0, "the end takes the stream's entry");
        // Flow and Cancel are the dispatcher's: ignored here.
        sender.on_inbound(Inbound::Flow(proto::Flow::default()));
        sender.on_inbound(Inbound::Cancel(proto::Cancel::default()));
    }

    #[test]
    fn the_first_part_guard_is_twice_the_hub_bound_plus_the_margin() {
        // The idle guard is the hub's bound plus the margin; the first part may take a queue
        // wait of the bound and then the bound again from the forward.
        assert_eq!(first_part_guard(S(6)), S(11));
        assert_eq!(first_part_guard(MS(1_300)), MS(1_600));
        assert_eq!(
            first_part_guard(LOCAL_GUARD_MARGIN),
            LOCAL_GUARD_MARGIN,
            "a zero bound stays the margin"
        );
    }

    #[test]
    fn stream_options_default_to_a_window_of_64_and_refill_half_of_it() {
        let options = StreamOptions::default();
        assert_eq!(options.initial_credit, DEFAULT_CREDIT);
        assert_eq!(
            (options.timeout, options.max_results, options.priority),
            (None, 0, None)
        );
        let call = |window| StreamCall {
            type_name: "t.X",
            payload: vec![],
            headers: HashMap::new(),
            priority: 0,
            max_results: 0,
            window,
            subscription: false,
        };
        assert_eq!(call(64).refill(), 32);
        assert_eq!(call(3).refill(), 1);
        assert_eq!(call(1).refill(), 1, "never 0: the stream would stall");
    }

    #[tokio::test]
    async fn a_lost_stream_or_an_error_ends_a_gather() {
        let sender = idle_sender();
        let (tx, mut lost) = mpsc::unbounded_channel();
        pending(&sender, "g1", Waiter::Scatter(tx));
        let (tx, mut unwritten) = mpsc::unbounded_channel();
        pending(&sender, "g2", Waiter::Scatter(tx));
        let (tx, mut rejected) = mpsc::unbounded_channel();
        pending(&sender, "g3", Waiter::Scatter(tx));
        sender.on_inbound(Inbound::Error(proto::Error {
            request_id: "g3".into(),
            code: ErrorCode::NoHandler as i32,
            message: "no handler".into(),
            details: vec![],
        }));
        sender.on_inbound(Inbound::Disconnected {
            stream: 7,
            unsent: vec!["g2".into()],
        });
        assert!(matches!(
            lost.try_recv(),
            Ok(GatherEvent::Ended(Outcome::Done(Err(
                MessagingError::HubConnectionLost(_)
            ))))
        ));
        assert!(matches!(
            unwritten.try_recv(),
            Ok(GatherEvent::Ended(Outcome::NotWritten))
        ));
        assert!(matches!(
            rejected.try_recv(),
            Ok(GatherEvent::Ended(Outcome::Done(Err(
                MessagingError::NoHandler { .. }
            ))))
        ));
        assert_eq!(sender.in_flight(), 0);
    }
}
