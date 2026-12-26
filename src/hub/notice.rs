//! Hub notices (`ServerMessage.notice`): a hub with the snodra-catalog add-on tells the instance
//! something about a contract it uses (deprecated, incompatible with its type's compatibility
//! policy). Informational: the instance logs it, counts it and keeps working.
//!
//! The connection logs each one at `warn` once per (kind, type, payload version, response
//! version, event) per stream session (the hub sends one at most once per contract per session per
//! hour), before its `RegisterAck` as after it, and hands it to [`Notices`]: counted in
//! `snodra.hub.client.notices{kind,type}`, then queued for the callbacks
//! ([`SnodraMessagingBuilder::on_notice`](crate::SnodraMessagingBuilder::on_notice)). The
//! callbacks run on one task of their own, one notice at a time in arrival order over every hub,
//! never on a stream's read loop; a callback that panics is logged and the next notice is
//! delivered as usual. The pool's shutdown waits at most [`NOTICE_DRAIN_TIMEOUT`] for the queued
//! notices; past it, no callback starts any more (one already running is not interrupted) and the
//! notices left are dropped (logged at `debug` with their count).

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::metrics::Metrics;
use crate::proto;

/// How long the pool's shutdown waits for the callbacks of the notices still queued.
pub const NOTICE_DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

/// What a hub notice is about (`Notice.kind`). Non-exhaustive: a later release may name a kind a
/// later hub adds (until then it is [`Unknown`](Self::Unknown)), so a `match` keeps a `_` arm.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum NoticeKind {
    /// A contract this instance sends, serves or consumes is deprecated.
    Deprecated,
    /// A contract this instance registered breaks its type's compatibility policy.
    Incompatible,
    /// A kind this library does not know (a later hub), or none.
    Unknown,
}

impl NoticeKind {
    /// The kind of the raw `Notice.kind`: a value this library does not know, `UNSPECIFIED`
    /// included, is [`Unknown`](Self::Unknown).
    pub fn of(value: i32) -> NoticeKind {
        match proto::NoticeKind::try_from(value) {
            Ok(proto::NoticeKind::Deprecated) => NoticeKind::Deprecated,
            Ok(proto::NoticeKind::Incompatible) => NoticeKind::Incompatible,
            _ => NoticeKind::Unknown,
        }
    }

    /// The `kind` label: `deprecated`, `incompatible` or `unknown`.
    pub fn as_str(self) -> &'static str {
        match self {
            NoticeKind::Deprecated => "deprecated",
            NoticeKind::Incompatible => "incompatible",
            NoticeKind::Unknown => "unknown",
        }
    }
}

impl std::fmt::Display for NoticeKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// The hub told this instance something about a contract it uses. `response_version` is 0 for an
/// event contract (`event`); `retire_at` is `None` without a retirement date (a `retire_at_ms` of 0
/// or less, or past 9999-12-31T23:59:59.999Z, [`MAX_RETIRE_AT_MS`]). `hub_id` is the hub
/// that sent it (its target as `host:port` before the stream's `RegisterAck`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Notice {
    pub kind: NoticeKind,
    /// The contract's message type.
    pub type_name: String,
    pub payload_version: u32,
    pub response_version: u32,
    pub event: bool,
    /// The hub's human-readable text.
    pub message: String,
    pub retire_at: Option<SystemTime>,
    pub hub_id: String,
}

/// 9999-12-31T23:59:59.999Z in epoch milliseconds: a later `retire_at_ms` is no retirement date,
/// as in every library (and the log line always writes the date in RFC 3339, never a raw number).
pub const MAX_RETIRE_AT_MS: i64 = 253_402_300_799_999;

/// The retirement date of a raw `retire_at_ms`: `None` for 0 or less, past [`MAX_RETIRE_AT_MS`],
/// or when this platform's `SystemTime` cannot hold it.
fn retire_at(ms: i64) -> Option<SystemTime> {
    if !(1..=MAX_RETIRE_AT_MS).contains(&ms) {
        return None;
    }
    UNIX_EPOCH.checked_add(Duration::from_millis(ms.unsigned_abs()))
}

impl Notice {
    pub(crate) fn of(notice: proto::Notice, hub_id: String) -> Notice {
        Notice {
            kind: NoticeKind::of(notice.kind),
            type_name: notice.r#type,
            payload_version: notice.payload_version,
            response_version: notice.response_version,
            event: notice.event,
            message: notice.message,
            retire_at: retire_at(notice.retire_at_ms),
            hub_id,
        }
    }

    /// The contract as the log line names it: `event <type> v<n>`, or `<type> v<n> (response
    /// v<m>)`.
    pub(crate) fn contract(&self) -> String {
        if self.event {
            format!("event {} v{}", self.type_name, self.payload_version)
        } else {
            format!(
                "{} v{} (response v{})",
                self.type_name, self.payload_version, self.response_version
            )
        }
    }

    /// What a stream logs a notice once per.
    pub(crate) fn key(&self) -> NoticeKey {
        (
            self.kind,
            self.type_name.clone(),
            self.payload_version,
            self.response_version,
            self.event,
        )
    }
}

/// (kind, type, payload version, response version, event).
pub(crate) type NoticeKey = (NoticeKind, String, u32, u32, bool);

/// A notice callback ([`SnodraMessagingBuilder::on_notice`](crate::SnodraMessagingBuilder::on_notice)).
pub(crate) type NoticeCallback = Arc<dyn Fn(&Notice) + Send + Sync>;

/// Where every connection of a pool hands its notices: counted, then delivered to the callbacks
/// from one lane (see the module docs).
pub(crate) struct Notices {
    callbacks: Arc<RwLock<Vec<NoticeCallback>>>,
    metrics: OnceLock<Metrics>,
    /// The lane's queue; taken by [`close`](Self::close).
    tx: Mutex<Option<mpsc::UnboundedSender<Notice>>>,
    /// The lane's end of the queue until the first notice starts the lane.
    rx: Mutex<Option<mpsc::UnboundedReceiver<Notice>>>,
    /// The lane, once started; awaited (bounded) by [`close`](Self::close).
    lane: Mutex<Option<JoinHandle<()>>>,
    /// Set when [`close`](Self::close) gave up waiting: the lane starts no callback any more.
    stopped: Arc<AtomicBool>,
}

impl Notices {
    pub(crate) fn new() -> Notices {
        let (tx, rx) = mpsc::unbounded_channel();
        Notices {
            callbacks: Arc::default(),
            metrics: OnceLock::new(),
            tx: Mutex::new(Some(tx)),
            rx: Mutex::new(Some(rx)),
            lane: Mutex::new(None),
            stopped: Arc::new(AtomicBool::new(false)),
        }
    }

    /// One more callback for every later notice.
    pub(crate) fn add(&self, callback: NoticeCallback) {
        self.callbacks.write().unwrap().push(callback);
    }

    /// Where the notices are counted (the first call wins).
    pub(crate) fn count_on(&self, metrics: &Metrics) {
        let _ = self.metrics.set(metrics.clone());
    }

    /// On a stream's read loop: counts `notice` and queues it for the callbacks. Never blocks;
    /// the first notice starts the callbacks' lane (inside the runtime of the read loop).
    pub(crate) fn received(&self, notice: Notice) {
        if let Some(metrics) = self.metrics.get() {
            metrics.hub_notice(notice.kind.as_str(), &notice.type_name);
        }
        {
            // The lane is spawned and recorded under this lock, which `close` takes too.
            let mut rx = self.rx.lock().unwrap();
            if let Some(rx) = rx.take() {
                let lane = tokio::spawn(deliver(
                    rx,
                    Arc::clone(&self.callbacks),
                    Arc::clone(&self.stopped),
                ));
                *self.lane.lock().unwrap() = Some(lane);
            }
        }
        if let Some(tx) = self.tx.lock().unwrap().as_ref() {
            let _ = tx.send(notice);
        }
    }

    /// No notice is queued after this, and the queued ones get at most `within` to be delivered:
    /// past it, the lane starts no callback any more (one already running is not interrupted)
    /// and drops the rest. Once this returns, no callback starts.
    pub(crate) async fn close(&self, within: Duration) {
        self.tx.lock().unwrap().take();
        // After any lane spawned by a concurrent `received` was recorded.
        drop(self.rx.lock().unwrap());
        let lane = self.lane.lock().unwrap().take();
        let Some(mut lane) = lane else {
            return;
        };
        if tokio::time::timeout(within, &mut lane).await.is_err() {
            self.stopped.store(true, Ordering::SeqCst);
            tracing::debug!(
                "hub notice callbacks still running after {}; no more are started",
                crate::time::duration_text(within)
            );
        }
    }
}

/// The callbacks' lane: one notice at a time, in arrival order. The callbacks of a notice run on a
/// blocking thread (a callback is synchronous code that may block), each one caught: a panic is
/// logged here, and the next callback and the next notice go on as usual.
async fn deliver(
    mut rx: mpsc::UnboundedReceiver<Notice>,
    callbacks: Arc<RwLock<Vec<NoticeCallback>>>,
    stopped: Arc<AtomicBool>,
) {
    while let Some(notice) = rx.recv().await {
        if stopped.load(Ordering::SeqCst) {
            dropped(1, &mut rx);
            return;
        }
        let current = callbacks.read().unwrap().clone();
        if current.is_empty() {
            continue;
        }
        let kind = notice.kind;
        let type_name = notice.type_name.clone();
        let stop = Arc::clone(&stopped);
        let failures = tokio::task::spawn_blocking(move || {
            current
                .iter()
                .enumerate()
                .take_while(|_| !stop.load(Ordering::SeqCst))
                .filter_map(|(i, callback)| {
                    catch_unwind(AssertUnwindSafe(|| callback(&notice)))
                        .err()
                        .map(|panic| (i + 1, panic_message(&*panic)))
                })
                .collect::<Vec<_>>()
        })
        .await;
        match failures {
            Ok(failures) => {
                for (position, message) in failures {
                    tracing::warn!(callback = position, kind = kind.as_str(), r#type = %type_name, "hub notice callback {position} panicked on the {kind} notice for {type_name}: {message}");
                }
            }
            // The runtime is shutting down.
            Err(e) => {
                tracing::debug!("hub notice callbacks not run: {e}");
                dropped(1, &mut rx);
                return;
            }
        }
    }
}

/// Drops what is still queued, `already` notices besides, and logs the count at `debug`.
fn dropped(already: usize, rx: &mut mpsc::UnboundedReceiver<Notice>) {
    rx.close();
    let mut count = already;
    while rx.try_recv().is_ok() {
        count += 1;
    }
    tracing::debug!(
        dropped = count,
        "hub notices dropped at shutdown, their callbacks not run"
    );
}

/// The text of a caught panic.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    panic
        .downcast_ref::<&str>()
        .map(|m| m.to_string())
        .or_else(|| panic.downcast_ref::<String>().cloned())
        .unwrap_or_else(|| "no message".into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_kind_this_library_does_not_know_is_unknown() {
        assert_eq!(NoticeKind::of(1), NoticeKind::Deprecated);
        assert_eq!(NoticeKind::of(2), NoticeKind::Incompatible);
        assert_eq!(NoticeKind::of(0), NoticeKind::Unknown);
        assert_eq!(NoticeKind::of(7), NoticeKind::Unknown);
        assert_eq!(NoticeKind::of(-1), NoticeKind::Unknown);
    }

    fn notice(type_name: &str) -> Notice {
        Notice::of(
            proto::Notice {
                r#type: type_name.into(),
                ..Default::default()
            },
            "h".into(),
        )
    }

    /// A slow callback: once the shutdown has returned, a queued notice's callback has either
    /// completed or never starts.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn after_close_a_queued_notice_has_completed_or_never_runs() {
        use std::sync::atomic::AtomicUsize;
        let (started, finished) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let notices = Notices::new();
        let (s, f) = (Arc::clone(&started), Arc::clone(&finished));
        notices.add(Arc::new(move |_| {
            s.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(Duration::from_millis(150));
            f.fetch_add(1, Ordering::SeqCst);
        }));
        for i in 0..10 {
            notices.received(notice(&format!("t.N{i}")));
        }
        notices.close(Duration::from_millis(400)).await;
        let started_at_return = started.load(Ordering::SeqCst);
        assert!((1..10).contains(&started_at_return), "{started_at_return}");
        tokio::time::sleep(Duration::from_millis(800)).await;
        assert_eq!(
            started.load(Ordering::SeqCst),
            started_at_return,
            "no callback starts after close"
        );
        assert_eq!(
            finished.load(Ordering::SeqCst),
            started_at_return,
            "one already running completes"
        );
        // Nothing is queued after close.
        notices.received(notice("t.Late"));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(started.load(Ordering::SeqCst), started_at_return);
    }

    #[tokio::test]
    async fn close_waits_for_the_queued_notices_within_the_bound() {
        use std::sync::atomic::AtomicUsize;
        let finished = Arc::new(AtomicUsize::new(0));
        let notices = Notices::new();
        let f = Arc::clone(&finished);
        notices.add(Arc::new(move |_| {
            std::thread::sleep(Duration::from_millis(20));
            f.fetch_add(1, Ordering::SeqCst);
        }));
        for i in 0..5 {
            notices.received(notice(&format!("t.N{i}")));
        }
        notices.close(NOTICE_DRAIN_TIMEOUT).await;
        assert_eq!(finished.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn close_without_a_notice_returns_at_once() {
        Notices::new().close(NOTICE_DRAIN_TIMEOUT).await;
    }

    #[test]
    fn no_retirement_date_is_none() {
        let n = Notice::of(
            proto::Notice {
                retire_at_ms: -5,
                ..Default::default()
            },
            "h".into(),
        );
        assert_eq!(n.retire_at, None);
    }

    #[test]
    fn a_retirement_date_past_year_9999_is_none() {
        let at = |ms: i64| {
            Notice::of(
                proto::Notice {
                    retire_at_ms: ms,
                    ..Default::default()
                },
                "h".into(),
            )
            .retire_at
        };
        assert_eq!(at(253_402_300_800_000), None);
        assert_eq!(at(i64::MAX), None);
        let last = at(253_402_300_799_999).expect("a date");
        assert_eq!(crate::time::epoch_ms(last), MAX_RETIRE_AT_MS);
        assert_eq!(
            crate::time::rfc3339(crate::time::epoch_ms(last)),
            "9999-12-31T23:59:59.999Z"
        );
    }
}
