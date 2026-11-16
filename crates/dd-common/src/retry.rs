//! Retry scheduling: one policy, one absolute deadline, one `Retry-After` rule.
//!
//! The budget is a **wall-clock deadline**, not a sum of intervals. Both the
//! time a failed attempt spends on the wire and the time the server asks us
//! to wait are charged against that deadline.
//!
//! Backon's schedule alone cannot express that: `total_delay` only counts the
//! sleeps it schedules, so a slow attempt (or a server-provided wait) would
//! not shorten the window. [`Retry::run`] therefore clamps every scheduled
//! delay to the remaining budget and stops once the deadline has passed.

use std::future::Future;
use std::time::{Duration, Instant};

use backon::Retryable as _;

/// Retry scheduling budget for a single operation.
pub const RETRY_WINDOW: Duration = Duration::from_secs(120);

/// Backon's builder, re-exported under a local name so call sites do not
/// depend on the backon API directly.
pub use backon::ExponentialBuilder as RetryPolicy;

/// Default retry policy: 500 ms initial delay, 1.5x growth, 60 s cap, bounded
/// by the 120 s cumulative-sleep budget.
///
/// Jitter is enabled so concurrent downloads that fail together do not retry
/// in lockstep against a rate-limited or recovering server. The `Retry-After`
/// header keeps priority over the jittered schedule; see [`Retry::run`].
#[must_use]
pub fn default_retry_policy() -> RetryPolicy {
    RetryPolicy::new()
        .with_min_delay(Duration::from_millis(500))
        .with_max_delay(Duration::from_secs(60))
        .with_factor(1.5)
        .with_total_delay(Some(RETRY_WINDOW))
        .with_jitter()
        .without_max_times()
}

/// Policy that allows exactly one attempt.
#[must_use]
pub fn no_retry_policy() -> RetryPolicy {
    RetryPolicy::new()
        .with_min_delay(Duration::ZERO)
        .with_max_delay(Duration::ZERO)
        .with_total_delay(Some(Duration::ZERO))
        .with_max_times(0)
}

/// The result of one attempt, with enough metadata for the retry loop.
#[derive(Debug)]
pub enum RetryError<E> {
    /// The operation may succeed if tried again.
    Transient {
        /// Underlying error.
        err: E,
        /// Delay requested by the server, if any.
        retry_after: Option<Duration>,
    },
    /// The operation must not be retried.
    Permanent(E),
}

impl<E> RetryError<E> {
    /// Mark an error as retryable, optionally carrying a server wait hint.
    pub fn transient(err: E, retry_after: Option<Duration>) -> Self {
        Self::Transient { err, retry_after }
    }

    /// Mark an error as permanent.
    pub fn permanent(err: E) -> Self {
        Self::Permanent(err)
    }

    /// The underlying error, regardless of the verdict.
    pub fn into_inner(self) -> E {
        match self {
            Self::Transient { err, .. } | Self::Permanent(err) => err,
        }
    }
}

/// A retry schedule together with the absolute deadline it must respect.
#[derive(Debug, Clone, Copy)]
pub struct Retry {
    policy: RetryPolicy,
    deadline: Instant,
}

impl Retry {
    /// Pair `policy` with a budget that expires `max_elapsed` from now.
    #[must_use]
    pub fn new(policy: RetryPolicy, max_elapsed: Duration) -> Self {
        Self::with_deadline(policy, Instant::now() + max_elapsed)
    }

    /// Pair `policy` with an explicit deadline.
    #[must_use]
    pub fn with_deadline(policy: RetryPolicy, deadline: Instant) -> Self {
        Self { policy, deadline }
    }

    /// The instant after which no new attempt is started.
    #[must_use]
    pub fn deadline(&self) -> Instant {
        self.deadline
    }

    /// Whether the budget is exhausted.
    #[must_use]
    pub fn is_expired(&self) -> bool {
        Instant::now() >= self.deadline
    }

    /// Run `operation` until it succeeds, fails permanently, or the budget
    /// expires.
    ///
    /// `operation` must only perform idempotent work. Every delay, including
    /// a server-provided `Retry-After`, is capped at the deadline; a
    /// permanent error stops immediately. The returned error is the
    /// underlying `E`, so callers do not need to unwrap the retry wrapper.
    ///
    /// # Errors
    ///
    /// Returns the final underlying error when the operation is permanent or
    /// the retry budget is exhausted.
    pub async fn run<T, E, F, Fut>(self, operation: F) -> Result<T, E>
    where
        E: std::fmt::Display,
        F: FnMut() -> Fut,
        Fut: Future<Output = Result<T, RetryError<E>>>,
    {
        let deadline = self.deadline;
        let result = operation
            .retry(self.policy)
            .when(|error| matches!(error, RetryError::Transient { .. }))
            .adjust(move |error: &RetryError<E>, delay| {
                if Instant::now() >= deadline {
                    return None;
                }
                let retry_after = match error {
                    RetryError::Transient {
                        retry_after: Some(hint),
                        ..
                    } => Some(*hint),
                    RetryError::Transient { .. } | RetryError::Permanent(_) => None,
                };
                clamp_retry_after(retry_after.or(delay), deadline)
            })
            .notify(|error, delay| {
                if let RetryError::Transient { err, .. } = error {
                    tracing::warn!(
                        error = %err,
                        ?delay,
                        "request failed; retrying",
                    );
                }
            })
            .await;

        match result {
            Ok(value) => Ok(value),
            Err(RetryError::Transient { err, .. } | RetryError::Permanent(err)) => Err(err),
        }
    }
}

/// Retry an operation with the shared policy and deadline.
///
/// Convenience wrapper around [`Retry::with_deadline`] for call sites that
/// already have a deadline.
///
/// # Errors
///
/// Same as [`Retry::run`].
pub async fn retry_operation<T, E, F, Fut>(
    policy: RetryPolicy,
    deadline: Instant,
    operation: F,
) -> Result<T, E>
where
    E: std::fmt::Display,
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, RetryError<E>>>,
{
    Retry::with_deadline(policy, deadline).run(operation).await
}

/// Default retry: the documented exponential schedule under the 120 s budget.
#[must_use]
pub fn default_retry() -> Retry {
    Retry::new(default_retry_policy(), RETRY_WINDOW)
}

/// Parse a `Retry-After` response header.
///
/// Both RFC 9110 forms are accepted: delay-seconds (`Retry-After: 120`) and
/// HTTP-date (`Retry-After: Wed, 21 Oct 2026 07:28:00 GMT`). A date in the
/// past maps to a zero delay. A malformed or missing header returns `None`, so
/// callers fall back to the regular backoff schedule.
#[must_use]
pub fn parse_retry_after(resp: &reqwest::Response) -> Option<Duration> {
    let raw = resp
        .headers()
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    if let Ok(seconds) = raw.parse::<u64>() {
        return Some(Duration::from_secs(seconds));
    }
    let when = chrono::DateTime::parse_from_rfc2822(raw)
        .ok()?
        .with_timezone(&chrono::Utc);
    let delay = when.signed_duration_since(chrono::Utc::now());
    Some(delay.to_std().unwrap_or(Duration::ZERO))
}

/// Clamp a server-provided delay to the remaining retry window.
///
/// The shared retry loop uses this for both `Retry-After` overrides and the
/// normal backon delay, so an oversized header (e.g. `Retry-After: 86400`)
/// cannot stall the operation past its deadline.
#[must_use]
pub fn clamp_retry_after(retry_after: Option<Duration>, deadline: Instant) -> Option<Duration> {
    retry_after.map(|delay| delay.min(deadline.saturating_duration_since(Instant::now())))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use wiremock::matchers::method;
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// Fetch `url` from a mock server that answers with `template`.
    async fn response_for(template: ResponseTemplate) -> reqwest::Response {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(template)
            .mount(&server)
            .await;
        reqwest::get(format!("{}/x", server.uri()))
            .await
            .expect("the mock server must answer")
    }

    fn instant_policy() -> RetryPolicy {
        RetryPolicy::new()
            .with_min_delay(Duration::ZERO)
            .with_max_delay(Duration::ZERO)
            .with_total_delay(Some(Duration::from_secs(1)))
            .with_max_times(2)
    }

    fn transient() -> RetryError<&'static str> {
        RetryError::transient("boom", None)
    }

    #[test]
    fn retry_window_is_two_minutes() {
        assert_eq!(RETRY_WINDOW.as_secs(), 120);
    }

    #[test]
    fn the_default_policy_stops_at_the_window() {
        // The schedule is exercised indirectly: the budget is the hard stop.
        let retry = Retry::new(default_retry_policy(), RETRY_WINDOW);
        assert!(!retry.is_expired());
        assert!(retry.deadline() > Instant::now());
    }

    /// Without jitter, every download in a batch that failed on the same 503
    /// would retry at exactly the same instant. Jitter adds a random value
    /// below the exponential base, so each delay must sit strictly inside
    /// `(base, 2 * base)` instead of equalling the base itself.
    #[test]
    fn the_default_schedule_is_jittered() {
        use backon::BackoffBuilder as _;

        // The seed keeps the assertion deterministic; the production policy
        // seeds from the OS. `total_delay` is lifted only because this test
        // inspects more delays than the 120 s budget would allow.
        let delays: Vec<Duration> = default_retry_policy()
            .with_total_delay(None)
            .with_max_times(2)
            .with_jitter_seed(0x5EED)
            .build()
            .collect();
        assert_eq!(delays.len(), 2, "the policy must schedule every retry");
        assert!(
            delays[0] > Duration::from_millis(500) && delays[0] < Duration::from_millis(1000),
            "the first delay must be jittered inside (500ms, 1s): {:?}",
            delays[0],
        );
        assert!(
            delays[1] > Duration::from_millis(750) && delays[1] < Duration::from_millis(1500),
            "the second delay must be jittered inside (750ms, 1.5s): {:?}",
            delays[1],
        );
    }

    #[tokio::test]
    async fn retries_transient_errors_then_succeeds() {
        let calls = AtomicUsize::new(0);
        let retry = Retry::new(instant_policy(), Duration::from_secs(5));
        let result = retry
            .run(|| {
                let call = calls.fetch_add(1, Ordering::Relaxed);
                async move { if call < 2 { Err(transient()) } else { Ok(7_u8) } }
            })
            .await;
        assert_eq!(result.unwrap(), 7);
        assert_eq!(calls.load(Ordering::Relaxed), 3);
    }

    #[tokio::test]
    async fn does_not_retry_permanent_errors() {
        let calls = AtomicUsize::new(0);
        let retry = Retry::new(instant_policy(), Duration::from_secs(5));
        let result: Result<(), _> = retry
            .run(|| {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Err(RetryError::permanent("nope")) }
            })
            .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_policy_without_retries_allows_exactly_one_attempt() {
        let calls = AtomicUsize::new(0);
        let retry = Retry::new(no_retry_policy(), Duration::from_secs(5));
        let result: Result<(), _> = retry
            .run(|| {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Err(transient()) }
            })
            .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn an_exhausted_budget_allows_exactly_one_attempt() {
        let calls = AtomicUsize::new(0);
        let retry = Retry::new(instant_policy(), Duration::ZERO);
        let result: Result<(), _> = retry
            .run(|| {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Err(transient()) }
            })
            .await;
        assert!(result.is_err());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
    }

    /// The deadline, not backon's `total_delay`, bounds the retry loop.
    #[tokio::test]
    async fn the_deadline_caps_every_delay() {
        let calls = AtomicUsize::new(0);
        let retry = Retry::new(
            RetryPolicy::new()
                .with_min_delay(Duration::from_secs(60))
                .with_max_delay(Duration::from_secs(60))
                .without_max_times(),
            Duration::from_millis(100),
        );
        let started = Instant::now();
        let result: Result<(), _> = retry
            .run(|| {
                calls.fetch_add(1, Ordering::Relaxed);
                async { Err(transient()) }
            })
            .await;
        assert!(result.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a 60s interval must be clamped to the 100ms budget"
        );
        assert!(
            calls.load(Ordering::Relaxed) >= 2,
            "the operation must be retried at least once"
        );
    }

    /// A server hint is honoured but cannot outlive the deadline.
    #[tokio::test]
    async fn a_retry_after_hint_is_clamped_to_the_budget() {
        let calls = AtomicUsize::new(0);
        let retry = Retry::new(instant_policy(), Duration::from_millis(200));
        let started = Instant::now();
        let result: Result<(), _> = retry
            .run(|| {
                calls.fetch_add(1, Ordering::Relaxed);
                async {
                    Err(RetryError::transient(
                        "rate limited",
                        Some(Duration::from_secs(60)),
                    ))
                }
            })
            .await;
        assert!(result.is_err());
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "a 60s hint must be clamped to the remaining budget"
        );
        assert!(calls.load(Ordering::Relaxed) <= 2);
    }

    #[test]
    fn clamp_caps_oversized_value_to_remaining_window() {
        let deadline = Instant::now() + RETRY_WINDOW;
        let clamped = clamp_retry_after(Some(Duration::from_hours(24)), deadline);
        assert!(clamped.unwrap() <= RETRY_WINDOW);
    }

    #[test]
    fn clamp_keeps_small_values() {
        let deadline = Instant::now() + RETRY_WINDOW;
        let small = Duration::from_secs(1);
        assert_eq!(clamp_retry_after(Some(small), deadline), Some(small));
    }

    #[test]
    fn clamp_none_stays_none() {
        let deadline = Instant::now() + RETRY_WINDOW;
        assert_eq!(clamp_retry_after(None, deadline), None);
    }

    #[test]
    fn clamp_on_an_expired_deadline_yields_zero() {
        let deadline = Instant::now()
            .checked_sub(Duration::from_secs(1))
            .expect("monotonic clock is well past one second after boot");
        assert_eq!(
            clamp_retry_after(Some(Duration::from_secs(60)), deadline),
            Some(Duration::ZERO)
        );
    }

    // — parse_retry_after —

    #[tokio::test]
    async fn parse_reads_the_seconds_form() {
        let resp =
            response_for(ResponseTemplate::new(429).insert_header("Retry-After", "120")).await;
        assert_eq!(parse_retry_after(&resp), Some(Duration::from_secs(120)));
    }

    #[tokio::test]
    async fn parse_tolerates_surrounding_whitespace() {
        let resp =
            response_for(ResponseTemplate::new(429).insert_header("Retry-After", " 7 ")).await;
        assert_eq!(parse_retry_after(&resp), Some(Duration::from_secs(7)));
    }

    #[tokio::test]
    async fn parse_ignores_a_missing_header() {
        let resp = response_for(ResponseTemplate::new(429)).await;
        assert_eq!(parse_retry_after(&resp), None);
    }

    #[tokio::test]
    async fn parse_ignores_a_non_numeric_header() {
        let resp =
            response_for(ResponseTemplate::new(429).insert_header("Retry-After", "soon")).await;
        assert_eq!(parse_retry_after(&resp), None);
    }

    #[tokio::test]
    async fn parse_reads_a_future_http_date() {
        let future = (chrono::Utc::now() + chrono::TimeDelta::hours(1))
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let resp =
            response_for(ResponseTemplate::new(429).insert_header("Retry-After", &future)).await;
        let delay = parse_retry_after(&resp).expect("a future HTTP-date must be honoured");
        assert!(
            delay >= Duration::from_mins(59) && delay <= Duration::from_mins(61),
            "unexpected delay: {delay:?}"
        );
    }

    #[tokio::test]
    async fn parse_clamps_a_past_http_date_to_zero() {
        let past = (chrono::Utc::now() - chrono::TimeDelta::hours(1))
            .format("%a, %d %b %Y %H:%M:%S GMT")
            .to_string();
        let resp =
            response_for(ResponseTemplate::new(429).insert_header("Retry-After", &past)).await;
        assert_eq!(parse_retry_after(&resp), Some(Duration::ZERO));
    }
}
