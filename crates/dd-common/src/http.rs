//! HTTP client construction and status classification.

use std::time::Duration;

/// Timeouts applied to one client.
///
/// `read` bounds a single read, `request` bounds the whole request (including
/// a server that dribbles a byte just inside the read timeout), and
/// `connect` bounds the TCP/TLS handshake. The retry budget is separate; see
/// [`crate::retry`].
#[derive(Debug, Clone, Copy)]
pub struct HttpTimeouts {
    /// TCP/TLS connect budget for a single request.
    pub connect: Duration,
    /// Per-read budget, or `None` to leave a read unbounded.
    pub read: Option<Duration>,
    /// Whole-request budget, including body download.
    pub request: Duration,
    /// Idle-connection lifetime in the pool.
    pub pool_idle: Duration,
    /// Maximum idle connections kept per host.
    pub pool_max_idle_per_host: usize,
}

impl Default for HttpTimeouts {
    /// Values tuned for an archive download: a 10 s handshake, a 60 s read,
    /// a 300 s whole request and a wide connection pool.
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(10),
            read: Some(Duration::from_secs(60)),
            request: Duration::from_secs(300),
            pool_idle: Duration::from_secs(30),
            pool_max_idle_per_host: 256,
        }
    }
}

/// Build an HTTP client with the given user agent and timeouts.
///
/// The client honours the platform proxy environment (`HTTPS_PROXY`,
/// `ALL_PROXY`, `NO_PROXY`) because the workspace enables reqwest's
/// `system-proxy` feature.
///
/// # Errors
///
/// Returns the builder error when the platform TLS backend cannot be
/// initialised.
pub fn build_client(
    user_agent: &str,
    timeouts: HttpTimeouts,
) -> Result<reqwest::Client, reqwest::Error> {
    let mut builder = reqwest::Client::builder()
        .user_agent(user_agent)
        .connect_timeout(timeouts.connect)
        .timeout(timeouts.request)
        .pool_max_idle_per_host(timeouts.pool_max_idle_per_host)
        .pool_idle_timeout(timeouts.pool_idle);
    if let Some(read) = timeouts.read {
        builder = builder.read_timeout(read);
    }
    builder.build()
}

/// Whether an HTTP status is worth retrying for an idempotent GET.
///
/// `408` and `429` are explicitly transient in addition to `5xx`: both feeds
/// use them for temporary back-pressure. Other 4xx responses are permanent
/// (a 403, for example, will not become a 200 by waiting).
#[must_use]
pub fn is_transient_status(status: reqwest::StatusCode) -> bool {
    status == reqwest::StatusCode::REQUEST_TIMEOUT
        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status.is_server_error()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_client_builds() {
        assert!(build_client("test/0", HttpTimeouts::default()).is_ok());
    }

    #[test]
    fn transient_statuses_cover_back_pressure_and_server_errors() {
        for status in [
            reqwest::StatusCode::REQUEST_TIMEOUT,
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            reqwest::StatusCode::INTERNAL_SERVER_ERROR,
            reqwest::StatusCode::BAD_GATEWAY,
            reqwest::StatusCode::SERVICE_UNAVAILABLE,
            reqwest::StatusCode::GATEWAY_TIMEOUT,
        ] {
            assert!(is_transient_status(status), "{status} should be transient");
        }
        for status in [
            reqwest::StatusCode::OK,
            reqwest::StatusCode::NOT_MODIFIED,
            reqwest::StatusCode::BAD_REQUEST,
            reqwest::StatusCode::FORBIDDEN,
            reqwest::StatusCode::NOT_FOUND,
        ] {
            assert!(!is_transient_status(status), "{status} should be permanent");
        }
    }
}
