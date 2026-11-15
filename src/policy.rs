use std::time::Duration;

/// The shared export retry policy (`sdk/README.md`, "Export retry policy").
///
/// | Outcome of a POST | Policy |
/// |---|---|
/// | transport error | retried |
/// | HTTP 408, 425, 429, 500, 502, 503, 504 | retried |
/// | any other status, or 2xx with `rejected_spans > 0` | final: the slot is FAILED |
/// | duplicate Event id refusal | never retried; the slot stays FAILED |
///
/// The step before attempt `n + 1` is `base * 2^(n-1)`, at most `cap`; the wait is a random
/// value in 50-100% of the step. `Retry-After` on 429 and 503 raises the wait, never past `cap`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Attempts per batch, the first included.
    pub max_attempts: u32,
    /// Step before the second attempt.
    pub base: Duration,
    /// Upper bound of every wait.
    pub cap: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            base: Duration::from_millis(100),
            cap: Duration::from_secs(5),
        }
    }
}

/// Whether an HTTP status is retried: 408, 425, 429, 500, 502, 503 and 504.
#[must_use]
pub fn is_retryable_status(status: u16) -> bool {
    matches!(status, 408 | 425 | 429 | 500 | 502 | 503 | 504)
}

impl RetryPolicy {
    /// The wait after failed attempt `attempt` (1-based), before attempt `attempt + 1`.
    ///
    /// `jitter` is in `[0, 1]` and selects the position in the 50-100% window.
    /// `retry_after` is honored only when the caller passes it, which the exporter does for
    /// 429 and 503 alone; the result never exceeds `cap`.
    #[must_use]
    pub fn backoff(&self, attempt: u32, retry_after: Option<Duration>, jitter: f64) -> Duration {
        let shift = attempt.saturating_sub(1).min(31);
        let step = self
            .base
            .checked_mul(1_u32 << shift)
            .map_or(self.cap, |d| d.min(self.cap));
        let jitter = if jitter.is_finite() {
            jitter.clamp(0.0, 1.0)
        } else {
            1.0
        };
        let wait = step.mul_f64(0.5 + 0.5 * jitter);
        retry_after
            .map_or(wait, |after| wait.max(after))
            .min(self.cap)
    }
}

/// Parses `Retry-After`: delta-seconds or an IMF-fixdate HTTP-date, relative to `now_unix`.
pub(crate) fn parse_retry_after(value: &str, now_unix: u64) -> Option<Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let when = parse_http_date(value)?;
    Some(Duration::from_secs(when.saturating_sub(now_unix)))
}

/// `Sun, 06 Nov 1994 08:49:37 GMT` as Unix seconds.
fn parse_http_date(value: &str) -> Option<u64> {
    let (_, rest) = value.split_once(", ")?;
    let mut parts = rest.split(' ');
    let day: u64 = parts.next()?.parse().ok()?;
    let month = match parts.next()? {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return None,
    };
    let year: i64 = parts.next()?.parse().ok()?;
    let mut clock = parts.next()?.split(':');
    let hour: u64 = clock.next()?.parse().ok()?;
    let minute: u64 = clock.next()?.parse().ok()?;
    let second: u64 = clock.next()?.parse().ok()?;
    if parts.next()? != "GMT" || !(1..=31).contains(&day) || hour > 23 || minute > 59 || second > 60
    {
        return None;
    }
    // Days from civil (Howard Hinnant).
    let y = if month <= 2 { year - 1 } else { year };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = (i64::from(month) + 9) % 12;
    let doy = (153 * mp + 2) / 5 + i64::try_from(day).ok()? - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let seconds = u64::try_from(days).ok()? * 86_400 + hour * 3600 + minute * 60 + second;
    Some(seconds)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retryable_status_table() {
        for status in [408, 425, 429, 500, 502, 503, 504] {
            assert!(is_retryable_status(status), "{status}");
        }
        for status in [200, 400, 401, 403, 404, 409, 410, 413, 422, 501, 505, 507] {
            assert!(!is_retryable_status(status), "{status}");
        }
    }

    #[test]
    fn backoff_table_defaults() {
        let p = RetryPolicy::default();
        // (attempt, jitter, expected ms): step 100,200,400,800,... capped at 5000.
        for (attempt, jitter, ms) in [
            (1, 1.0, 100),
            (1, 0.0, 50),
            (2, 1.0, 200),
            (3, 1.0, 400),
            (4, 0.0, 400),
            (6, 1.0, 3200),
            (7, 1.0, 5000),
            (40, 1.0, 5000),
            (40, 0.0, 2500),
        ] {
            assert_eq!(
                p.backoff(attempt, None, jitter),
                Duration::from_millis(ms),
                "attempt {attempt} jitter {jitter}"
            );
        }
    }

    #[test]
    fn retry_after_raises_but_never_passes_the_cap() {
        let p = RetryPolicy::default();
        let secs = Duration::from_secs;
        assert_eq!(p.backoff(1, Some(secs(2)), 1.0), secs(2));
        assert_eq!(
            p.backoff(1, Some(Duration::ZERO), 1.0),
            Duration::from_millis(100)
        );
        assert_eq!(p.backoff(1, Some(secs(3600)), 0.0), secs(5));
    }

    #[test]
    fn retry_after_parses_seconds_and_http_dates() {
        assert_eq!(parse_retry_after(" 7 ", 0), Some(Duration::from_secs(7)));
        // 1994-11-06T08:49:37Z is 784111777.
        assert_eq!(
            parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", 784_111_767),
            Some(Duration::from_secs(10))
        );
        assert_eq!(
            parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", 784_111_800),
            Some(Duration::ZERO)
        );
        assert_eq!(parse_retry_after("soon", 0), None);
        assert_eq!(parse_retry_after("-3", 0), None);
    }
}
