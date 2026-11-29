//! Tells an operator, without flooding the log, that records are skipped because they name another
//! version of their event type than the one this instance consumes (a newer publisher; a replay or a
//! reset that reads records of an older version).
//!
//! Each skipped record is logged at debug by the caller. [`SkippedVersions::log_once`] reports the
//! first skip of each (scope, type, version) at info and never again; [`SkippedVersions::log_every`]
//! reports at most once per interval for each (scope, type, version) (the webhook ingress, whose
//! calls are not replays of a log). At most [`MAX_SKIPPED_KEYS`] keys are held per instance: a
//! publisher can name any version, so the distinct ones are not bounded by this service. When the
//! table is full the instance logs one line saying so and stops adding; a further first skip is
//! not reported, and the keys it holds go on working.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

/// The most (scope, type, version) keys one instance holds.
pub const MAX_SKIPPED_KEYS: usize = 1024;

/// How often [`SkippedVersions::log_every`] reports one key.
pub const SKIP_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// What to log for one skipped record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkipLog {
    /// Nothing more than the debug line: already reported, or the table is full and said so.
    Quiet,
    /// The first skip of this version (or the first one in the interval): log it at info.
    First,
    /// The table just filled: log the one line that says so.
    Full,
}

type Key = (String, String, u32);

#[derive(Default)]
struct Table {
    seen: HashMap<Key, Option<Instant>>,
    announced_full: bool,
}

/// The bounded set of skipped (scope, type, version) keys of one instance: one table, shared by
/// the dispatcher of every processor, the partner sources, the webhook ingress and the dead-letter
/// retries (`LocalEventDispatcher::with_skipped`), so the bound of 1,024 keys is the instance's, not
/// each processor's.
#[derive(Default)]
pub struct SkippedVersions {
    table: Mutex<Table>,
}

impl SkippedVersions {
    pub fn new() -> SkippedVersions {
        SkippedVersions::default()
    }

    /// Records a skip of (`scope`, `event_type`, `version`) and says what to log: [`SkipLog::First`]
    /// the first time only.
    pub fn log_once(&self, scope: &str, event_type: &str, version: u32) -> SkipLog {
        self.note(scope, event_type, version, |known| known.is_none())
    }

    /// As [`log_once`](Self::log_once), but a known key is reported again when `interval` passed
    /// since it was.
    pub fn log_every(
        &self,
        scope: &str,
        event_type: &str,
        version: u32,
        interval: Duration,
    ) -> SkipLog {
        self.note(scope, event_type, version, |known| match known {
            None => true,
            Some(at) => at.is_none_or(|at| at.elapsed() >= interval),
        })
    }

    fn note(
        &self,
        scope: &str,
        event_type: &str,
        version: u32,
        due: impl Fn(Option<&Option<Instant>>) -> bool,
    ) -> SkipLog {
        let key = (scope.to_string(), event_type.to_string(), version);
        let mut table = self.table.lock().unwrap();
        let known = table.seen.get(&key);
        if known.is_none() && table.seen.len() >= MAX_SKIPPED_KEYS {
            return if std::mem::replace(&mut table.announced_full, true) {
                SkipLog::Quiet
            } else {
                SkipLog::Full
            };
        }
        if due(known) {
            table.seen.insert(key, Some(Instant::now()));
            SkipLog::First
        } else {
            SkipLog::Quiet
        }
    }

    /// The number of keys held.
    pub fn len(&self) -> usize {
        self.table.lock().unwrap().seen.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Logs a skipped record's first report for `skip`, at info.
pub(crate) fn report(skip: SkipLog, once: impl FnOnce()) {
    match skip {
        SkipLog::First => once(),
        SkipLog::Full => tracing::info!(
            "too many distinct skipped event versions; further first skips are not reported"
        ),
        SkipLog::Quiet => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_skip_of_a_version_is_reported_once() {
        let s = SkippedVersions::new();
        assert_eq!(s.log_once("default", "t.E", 2), SkipLog::First);
        assert_eq!(s.log_once("default", "t.E", 2), SkipLog::Quiet);
        assert_eq!(s.log_once("default", "t.E", 3), SkipLog::First);
        assert_eq!(s.log_once("audit", "t.E", 2), SkipLog::First);
        assert_eq!(s.log_once("default", "t.F", 2), SkipLog::First);
    }

    #[test]
    fn the_table_is_bounded_and_says_so_once() {
        let s = SkippedVersions::new();
        for v in 1..=MAX_SKIPPED_KEYS as u32 {
            assert_eq!(s.log_once("p", "t.E", v), SkipLog::First);
        }
        assert_eq!(s.len(), MAX_SKIPPED_KEYS);
        assert_eq!(s.log_once("p", "t.E", 5000), SkipLog::Full);
        assert_eq!(s.log_once("p", "t.E", 5001), SkipLog::Quiet);
        assert_eq!(s.log_once("p", "t.E", 5000), SkipLog::Quiet);
        assert_eq!(s.len(), MAX_SKIPPED_KEYS, "nothing more is added");
        // The keys it holds go on working: known, so quiet.
        assert_eq!(s.log_once("p", "t.E", 1), SkipLog::Quiet);
    }

    #[test]
    fn a_key_is_reported_again_after_the_interval() {
        let s = SkippedVersions::new();
        let every = Duration::from_millis(30);
        assert_eq!(s.log_every("hook", "t.E", 2, every), SkipLog::First);
        assert_eq!(s.log_every("hook", "t.E", 2, every), SkipLog::Quiet);
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(s.log_every("hook", "t.E", 2, every), SkipLog::First);
        assert_eq!(s.log_every("hook", "t.E", 3, every), SkipLog::First);
    }

    #[test]
    fn a_full_table_bounds_the_rate_limited_log_too() {
        let s = SkippedVersions::new();
        for v in 1..=MAX_SKIPPED_KEYS as u32 {
            s.log_every("hook", "t.E", v, SKIP_LOG_INTERVAL);
        }
        assert_eq!(
            s.log_every("hook", "t.E", 9999, SKIP_LOG_INTERVAL),
            SkipLog::Full
        );
        assert_eq!(
            s.log_every("hook", "t.E", 9998, SKIP_LOG_INTERVAL),
            SkipLog::Quiet
        );
    }
}
