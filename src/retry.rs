//! Retry classification, exponential backoff with jitter, and `Retry-After` parsing

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::StatusCode;
use rand::Rng;
use tokio::sync::Notify;

use crate::sigv4::days_from_civil;
use crate::types::parse_decimal;

/// The longest `Retry-After` honored
pub const RETRY_AFTER_CAP: Duration = Duration::from_secs(30);

/// One failed attempt, classified so the caller knows whether to try again
#[derive(Debug)]
pub enum AttemptError {
    /// Worth retrying (transport resets, stalls, `408`, `429`, `5xx`, short bodies)
    Transient {
        /// Why, with any URL already redacted
        reason: String,
        /// The server's `Retry-After`, capped
        retry_after: Option<Duration>,
    },
    /// Not worth retrying
    Fatal(eyre::Report),
}

impl AttemptError {
    /// A transient failure with no `Retry-After`
    pub fn transient(reason: impl Into<String>) -> Self {
        Self::Transient {
            reason: reason.into(),
            retry_after: None,
        }
    }

    /// A failure retrying cannot fix
    pub fn fatal(report: impl Into<eyre::Report>) -> Self {
        Self::Fatal(report.into())
    }

    /// The error as a final report once retries run out after `attempts` attempts
    pub fn into_report(self, attempts: u32) -> eyre::Report {
        match self {
            Self::Transient { reason, .. } => {
                eyre::eyre!("{reason} (gave up after {attempts} attempts)")
            }
            Self::Fatal(report) => report,
        }
    }
}

impl From<std::io::Error> for AttemptError {
    fn from(err: std::io::Error) -> Self {
        Self::Fatal(err.into())
    }
}

/// Why [`retry`] stopped without a value
#[derive(Debug)]
pub enum GaveUp {
    /// An attempt failed in a way retrying cannot fix
    Fatal(eyre::Report),
    /// Every attempt failed transiently; the last one's reason, with the attempt count
    Exhausted(eyre::Report),
}

impl GaveUp {
    /// The error, whichever way the retries ended
    pub fn into_report(self) -> eyre::Report {
        match self {
            Self::Fatal(report) | Self::Exhausted(report) => report,
        }
    }
}

impl From<GaveUp> for eyre::Report {
    fn from(gave_up: GaveUp) -> Self {
        gave_up.into_report()
    }
}

/// A retry about to happen, for the caller's events and counters
#[derive(Debug)]
pub struct RetryNotice {
    /// The retry number, 1-based
    pub attempt: u32,
    /// The wait before it
    pub delay: Duration,
    /// Why the last attempt failed
    pub reason: String,
}

/// Runs `attempt` (given its 0-based index) until it succeeds, fails fatally, or fails
/// transiently `policy.max_retries + 1` times, calling `notify` before each backoff
///
/// The index lets an attempt tell a first try from a retry, which a write needs: a retried
/// conditional write that meets its own earlier, unacknowledged result is ambiguous, not a
/// conflict
///
/// ```no_run
/// use blob_beam::retry::{AttemptError, RetryPolicy, retry};
/// use blob_beam::transport::{WriteBody, WriteMethod, WriteRequest};
/// # async fn example(
/// #     transport: &blob_beam::Transport,
/// #     url: &blob_beam::RedactedUrl,
/// #     auth: &blob_beam::source::Auth,
/// # ) -> eyre::Result<()> {
/// retry(&RetryPolicy::default(), |_| {}, |_| async {
///     let request = WriteRequest::new(WriteMethod::Delete, url, auth, WriteBody::empty());
///     let response = transport.send_write(request).await?;
///     if response.status.is_success() {
///         Ok(())
///     } else {
///         Err(response.into_error("DeleteObject"))
///     }
/// })
/// .await?;
/// # Ok(())
/// # }
/// ```
pub async fn retry<T, F, Fut>(
    policy: &RetryPolicy,
    mut notify: impl FnMut(RetryNotice),
    mut attempt: F,
) -> Result<T, GaveUp>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<T, AttemptError>>,
{
    let mut retries = 0u32;
    loop {
        match attempt(retries).await {
            Ok(value) => return Ok(value),
            Err(AttemptError::Fatal(report)) => return Err(GaveUp::Fatal(report)),
            Err(err @ AttemptError::Transient { .. }) if retries >= policy.max_retries => {
                return Err(GaveUp::Exhausted(err.into_report(retries + 1)));
            }
            Err(AttemptError::Transient {
                reason,
                retry_after,
            }) => {
                retries += 1;
                let delay = policy.delay(retries, retry_after);
                notify(RetryNotice {
                    attempt: retries,
                    delay,
                    reason,
                });
                tokio::time::sleep(delay).await;
            }
        }
    }
}

/// Like [`retry`], but cancels before starting any attempt or during backoff sleep if `stop`
/// is triggered, returning `Ok(None)`
pub(crate) async fn retry_until<T, F, Fut>(
    policy: &RetryPolicy,
    stop: (&AtomicBool, &Notify),
    mut notify: impl FnMut(RetryNotice),
    mut attempt: F,
) -> Result<Option<T>, GaveUp>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<Option<T>, AttemptError>>,
{
    let (stopped, stop_notify) = stop;
    let mut retries = 0u32;
    loop {
        if stopped.load(Ordering::Acquire) {
            return Ok(None);
        }
        match attempt(retries).await {
            Ok(Some(value)) => return Ok(Some(value)),
            Ok(None) => return Ok(None),
            Err(AttemptError::Fatal(report)) => return Err(GaveUp::Fatal(report)),
            Err(err @ AttemptError::Transient { .. }) if retries >= policy.max_retries => {
                return Err(GaveUp::Exhausted(err.into_report(retries + 1)));
            }
            Err(AttemptError::Transient {
                reason,
                retry_after,
            }) => {
                if stopped.load(Ordering::Acquire) {
                    return Ok(None);
                }
                retries += 1;
                let delay = policy.delay(retries, retry_after);
                notify(RetryNotice {
                    attempt: retries,
                    delay,
                    reason,
                });
                let wait_stop = async {
                    loop {
                        let n = stop_notify.notified();
                        tokio::pin!(n);
                        n.as_mut().enable();
                        if stopped.load(Ordering::Acquire) {
                            return;
                        }
                        n.await;
                    }
                };
                tokio::pin!(wait_stop);
                tokio::select! {
                    biased;
                    () = &mut wait_stop => return Ok(None),
                    () = tokio::time::sleep(delay) => {}
                }
            }
        }
    }
}

/// Whether a status is worth retrying
pub fn is_retryable_status(status: StatusCode) -> bool {
    status == StatusCode::REQUEST_TIMEOUT
        || status == StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

/// Backoff settings
#[derive(Clone, Copy, Debug)]
pub struct RetryPolicy {
    /// Retries per chunk (counted since its last progress) or per request
    pub max_retries: u32,
    /// The first backoff step
    pub base_delay: Duration,
    /// The largest computed backoff
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 8,
            base_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(10),
        }
    }
}

impl RetryPolicy {
    /// The wait before retry number `attempt` (1-based): `Retry-After` when given (capped at 30s),
    /// else `base * 2^(attempt-1)` capped at `max_delay` with jitter over its upper half
    pub fn delay(&self, attempt: u32, retry_after: Option<Duration>) -> Duration {
        if let Some(wait) = retry_after {
            return wait.min(RETRY_AFTER_CAP);
        }
        let exp = self
            .base_delay
            .saturating_mul(1u32 << attempt.saturating_sub(1).min(16))
            .min(self.max_delay);
        let half = exp / 2;
        half + rand::rng().random_range(Duration::ZERO..=half)
    }
}

/// Parses `Retry-After` as delay-seconds or an IMF-fixdate (`Sun, 06 Nov 1994 08:49:37 GMT`)
pub fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    let value = value.trim();
    if let Some(secs) = parse_decimal(value) {
        return Some(Duration::from_secs(secs).min(RETRY_AFTER_CAP));
    }
    let at = parse_imf_fixdate(value)?;
    let now = now.duration_since(UNIX_EPOCH).ok()?.as_secs();
    Some(Duration::from_secs(at.saturating_sub(now)).min(RETRY_AFTER_CAP))
}

fn parse_imf_fixdate(value: &str) -> Option<u64> {
    let (_, rest) = value.split_once(", ")?;
    let parts: Vec<&str> = rest.split(' ').collect();
    let [day, month, year, time, "GMT"] = parts.as_slice() else {
        return None;
    };
    let month = match *month {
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
    let fields: Vec<u64> = time.split(':').map(parse_decimal).collect::<Option<_>>()?;
    let [hour, minute, second] = fields.as_slice() else {
        return None;
    };
    let days = days_from_civil(
        i64::try_from(parse_decimal(year)?).ok()?,
        month,
        u32::try_from(parse_decimal(day)?).ok()?,
    );
    u64::try_from(days)
        .ok()
        .map(|days| days * 86_400 + hour * 3600 + minute * 60 + second)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_forms() {
        let now = UNIX_EPOCH + Duration::from_secs(784_111_767);
        assert_eq!(parse_retry_after("3", now), Some(Duration::from_secs(3)));
        assert_eq!(parse_retry_after("3600", now), Some(RETRY_AFTER_CAP));
        assert_eq!(
            parse_retry_after("Sun, 06 Nov 1994 08:49:37 GMT", now),
            Some(Duration::from_secs(10))
        );
        assert_eq!(parse_retry_after("soon", now), None);
    }

    #[test]
    fn backoff_grows_and_caps() {
        let policy = RetryPolicy::default();
        for attempt in 1..20 {
            let delay = policy.delay(attempt, None);
            assert!(delay <= policy.max_delay, "{attempt}: {delay:?}");
        }
        let first = policy.delay(1, None);
        assert!(first >= Duration::from_millis(125) && first <= Duration::from_millis(250));
        assert_eq!(
            policy.delay(3, Some(Duration::from_secs(99))),
            RETRY_AFTER_CAP
        );
        assert!(is_retryable_status(StatusCode::SERVICE_UNAVAILABLE));
        assert!(!is_retryable_status(StatusCode::FORBIDDEN));
    }
}
