//! Times as the stores keep them: epoch milliseconds. One home for the conversions the core,
//! the store add-ons and the tests share.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// `at` as epoch milliseconds (before 1970: negative).
pub fn epoch_ms(at: SystemTime) -> i64 {
    match at.duration_since(UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_millis()).unwrap_or(i64::MAX),
    }
}

/// The system clock as epoch milliseconds: where no injected [`Clock`](crate::saga::Clock)
/// applies.
pub fn now_ms() -> i64 {
    epoch_ms(SystemTime::now())
}

/// `at_ms` plus `by`, saturating.
pub fn after(at_ms: i64, by: Duration) -> i64 {
    at_ms.saturating_add(i64::try_from(by.as_millis()).unwrap_or(i64::MAX))
}

/// `at_ms` as an RFC 3339 UTC instant at millisecond precision (`2026-01-01T00:00:00.000Z`).
pub fn rfc3339(at_ms: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp_millis(at_ms)
        .map(|t| t.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
        .unwrap_or_else(|| at_ms.to_string())
}

/// `d` as an integer and the largest unit among `ms`, `s`, `m`, `h` and `d` that holds it
/// exactly, with no space (`300ms`, `5s`, `2m`, `90s`, `1d`): how every error and log text writes
/// a duration. Below a millisecond it is truncated (`0ms`).
pub fn duration_text(d: Duration) -> String {
    let ms = d.as_millis();
    for (unit, size) in [
        ("d", 86_400_000u128),
        ("h", 3_600_000),
        ("m", 60_000),
        ("s", 1_000),
    ] {
        if ms != 0 && ms.is_multiple_of(size) {
            return format!("{}{unit}", ms / size);
        }
    }
    format!("{ms}ms")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations_in_texts_use_the_largest_exact_unit() {
        for (d, text) in [
            (Duration::ZERO, "0ms"),
            (Duration::from_micros(400), "0ms"),
            (Duration::from_millis(300), "300ms"),
            (Duration::from_millis(1500), "1500ms"),
            (Duration::from_secs(5), "5s"),
            (Duration::from_secs(90), "90s"),
            (Duration::from_secs(120), "2m"),
            (Duration::from_secs(3600), "1h"),
            (Duration::from_secs(86_400), "1d"),
            (Duration::from_secs(10 * 60), "10m"),
        ] {
            assert_eq!(duration_text(d), text, "{d:?}");
        }
    }

    #[test]
    fn conversions() {
        let at = UNIX_EPOCH + Duration::from_millis(1_793_700_000_250);
        assert_eq!(epoch_ms(at), 1_793_700_000_250);
        assert_eq!(epoch_ms(UNIX_EPOCH - Duration::from_millis(5)), -5);
        assert_eq!(after(1_000, Duration::from_secs(2)), 3_000);
        assert_eq!(after(i64::MAX, Duration::from_secs(1)), i64::MAX);
        assert_eq!(rfc3339(1_793_700_000_250), "2026-11-03T10:00:00.250Z");
    }
}
