//! Streaming download of a single `.bi5` payload.
//!
//! The response body is written straight to a `{dest}.{pid}.tmp` sibling,
//! synced to stable storage, validated, and only then atomically renamed into
//! place. The payload is therefore never visible under its final name while
//! incomplete, a retry never appends to stale bytes, and a crash cannot leave a
//! truncated file that the cache would mistake for complete.

use std::time::Duration;

use dd_common::retry::{Retry, RetryError, default_retry, parse_retry_after};
use dd_common::transfer::{TempFile, TransferError};

use crate::app::download::DownloadTask;

/// Length of the LZMA-alone header every `.bi5` container starts with.
const LZMA_HEADER_LEN: usize = 13;

/// Upper bound on chunks read while hunting for the LZMA header.
///
/// Guards against a server that dribbles empty chunks: without it a stream of
/// zero-length frames would spin forever inside the retry window.
const MAX_HEAD_CHUNKS: u32 = 8;

/// Download a bi5 file with retry, streaming directly to disk.
///
/// Writes to a `{dest}.{pid}.tmp` file, fsyncs it, then atomically renames to
/// `.bi5`.
///
/// # Errors
///
/// Returns [`crate::AppError::NotFound`] on HTTP 404 (not retried), and any
/// other [`crate::AppError`] once the retry budget is exhausted. A 200 body
/// that is empty, shorter than the 13-byte LZMA header, or carries an invalid
/// property byte is rejected without retrying; committing it would poison the
/// cache.
///
/// # Examples
///
/// ```no_run
/// # use std::path::PathBuf;
/// # use dukascopy_core::config::{BucketKey, Symbol, Timeframe};
/// # use dukascopy_core::DownloadTask;
/// # async fn example() -> Result<(), dukascopy_core::AppError> {
/// let client = reqwest::Client::new();
/// let bucket = BucketKey::new(
///     Timeframe::D1,
///     chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap(),
/// );
/// let task = DownloadTask::new(
///     "https://datafeed.dukascopy.com/datafeed/EURUSD/2025/BID_candles_day_1.bi5"
///         .to_string(),
///     PathBuf::from("/tmp/dukascopy/EURUSD/2025/BID_candles_day_1.bi5"),
///     Symbol::new("EURUSD")?,
///     bucket,
/// );
///
/// dukascopy_core::app::download::stream::download_to_file(&client, &task).await
/// # }
/// ```
pub async fn download_to_file(
    client: &reqwest::Client,
    task: &DownloadTask,
) -> Result<(), crate::AppError> {
    download_to_file_with_backoff(client, task, default_retry()).await
}

/// The verdict on one HTTP response.
struct StatusVerdict {
    /// The underlying error.
    error: crate::AppError,
    /// Whether repeating the attempt can plausibly succeed.
    transient: bool,
    /// How long the server asked us to wait before trying again.
    wait_hint: Option<Duration>,
}

/// Classify an HTTP response: `None` means success.
///
/// Only a full `200 OK` is a complete `.bi5` container. Accepting every 2xx
/// would let an unexpected `206 Partial Content` land a truncated payload, and
/// a `204 No Content` land an empty file the cache would treat as complete.
///
/// `retry_after` is the server-supplied wait hint (from `Retry-After`). It is
/// carried in [`RetryError::Transient`], where the shared retry loop clamps it
/// to the remaining budget before sleeping.
fn classify_status(
    status: reqwest::StatusCode,
    retry_after: Option<Duration>,
    url: &str,
) -> Option<StatusVerdict> {
    if status == reqwest::StatusCode::OK {
        return None;
    }
    let reason = format!("HTTP {status}");
    if status == reqwest::StatusCode::NOT_FOUND {
        Some(StatusVerdict {
            error: crate::AppError::NotFound {
                url: url.to_string(),
            },
            transient: false,
            wait_hint: None,
        })
    } else if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        Some(StatusVerdict {
            error: crate::AppError::DownloadFailed {
                url: url.to_string(),
                reason,
            },
            transient: true,
            wait_hint: retry_after,
        })
    } else {
        Some(StatusVerdict {
            error: crate::AppError::DownloadFailed {
                url: url.to_string(),
                reason,
            },
            transient: false,
            wait_hint: None,
        })
    }
}

/// Attach the path an I/O error happened on.
fn io_error(error: TransferError) -> crate::AppError {
    let (path, source) = error.into_parts();
    crate::AppError::FileIo { path, source }
}

/// Require the body length to match `Content-Length` when the server sent one.
///
/// A shorter body is a truncated download; a longer one means the connection
/// carried bytes the server did not declare. Both are retried: the next
/// attempt starts from a fresh response.
fn check_content_length(
    written: u64,
    expected: Option<u64>,
    url: &str,
) -> Result<(), crate::AppError> {
    if let Some(expected) = expected
        && written != expected
    {
        return Err(crate::AppError::DownloadFailed {
            url: url.to_string(),
            reason: format!("incomplete download: {written}/{expected} bytes"),
        });
    }
    Ok(())
}

/// Whether `size` is a dictionary size an LZMA encoder actually emits.
///
/// The LZMA-alone header stores the dictionary size as a `u32`. Encoders use a
/// power of two or `2^n + 2^(n-1)` (the 3 MiB / 6 MiB / 12 MiB family);
/// `0xFFFF_FFFF` is the documented "unknown" marker. Anything else means the
/// bytes are not an LZMA header — an HTML error page served with `200`, for
/// example, starts with `<` (0x3C), which is a *plausible property byte* and
/// would otherwise be mistaken for a valid `.bi5`.
fn is_plausible_dict_size(size: u32) -> bool {
    if size == u32::MAX {
        return true;
    }
    // Smallest size an encoder produces; the decoder clamps smaller values.
    if size < 4096 {
        return false;
    }
    let top = 1u32 << size.ilog2();
    size == top || size == top + top / 2
}

fn validate_lzma_header(header: &[u8], url: &str) -> Result<(), crate::AppError> {
    let Some(&props) = header.first() else {
        return Err(crate::AppError::DownloadFailed {
            url: url.to_string(),
            reason: "empty response body (HTTP 200 with no payload)".to_string(),
        });
    };
    if header.len() < LZMA_HEADER_LEN {
        return Err(crate::AppError::DownloadFailed {
            url: url.to_string(),
            reason: format!(
                "truncated LZMA header: {} of {LZMA_HEADER_LEN} bytes",
                header.len()
            ),
        });
    }
    // lc + 9 * (lp + 5 * pb) with lc <= 8, lp <= 4, pb <= 4: every valid
    // combination is below 9 * 5 * 5.
    if props >= 9 * 5 * 5 {
        return Err(crate::AppError::DownloadFailed {
            url: url.to_string(),
            reason: format!("not an LZMA container: property byte {props} is invalid"),
        });
    }
    let dict_size = u32::from_le_bytes([header[1], header[2], header[3], header[4]]);
    if !is_plausible_dict_size(dict_size) {
        return Err(crate::AppError::DownloadFailed {
            url: url.to_string(),
            reason: format!(
                "not an LZMA container: dictionary size {dict_size} is not an encoder size"
            ),
        });
    }
    Ok(())
}

/// Read the leading bytes and require a structurally valid LZMA-alone header.
///
/// Returns the bytes read (at least [`LZMA_HEADER_LEN`]), so the caller can
/// write them to disk without re-reading. The header is accumulated across
/// chunks rather than read from the first one: with chunked transfer encoding
/// the 13 bytes can straddle frame boundaries.
async fn read_lzma_head(
    resp: &mut reqwest::Response,
    url: &str,
) -> Result<Vec<u8>, crate::AppError> {
    let mut head = Vec::with_capacity(LZMA_HEADER_LEN);
    let mut chunks_read = 0u32;
    while head.len() < LZMA_HEADER_LEN {
        if chunks_read >= MAX_HEAD_CHUNKS {
            return validate_lzma_header(&head, url).map(|()| head);
        }
        chunks_read += 1;
        match resp.chunk().await {
            Ok(Some(chunk)) => head.extend_from_slice(&chunk),
            Ok(None) => return validate_lzma_header(&head, url).map(|()| head),
            Err(e) => return Err(crate::AppError::from(e)),
        }
    }
    validate_lzma_header(&head, url)?;
    Ok(head)
}

/// Write the already-read head plus the rest of the body and commit it.
async fn write_body_to_file(
    resp: &mut reqwest::Response,
    head: &[u8],
    expected_len: Option<u64>,
    dest: &std::path::Path,
    url: &str,
) -> Result<(), RetryError<crate::AppError>> {
    let mut temp = TempFile::create(dest)
        .await
        .map_err(|e| RetryError::permanent(io_error(e)))?;
    temp.write(head)
        .await
        .map_err(|e| RetryError::permanent(io_error(e)))?;

    loop {
        let chunk = match resp.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(e) => return Err(RetryError::transient(crate::AppError::from(e), None)),
        };
        temp.write(&chunk)
            .await
            .map_err(|e| RetryError::permanent(io_error(e)))?;
    }

    // A short body must not land: the cache would treat the file as complete.
    check_content_length(temp.written(), expected_len, url)
        .map_err(|e| RetryError::transient(e, None))?;

    temp.commit()
        .await
        .map_err(|e| RetryError::permanent(io_error(e)))
}

async fn download_to_file_with_backoff(
    client: &reqwest::Client,
    task: &DownloadTask,
    retry: Retry,
) -> Result<(), crate::AppError> {
    let op = || {
        let c = client.clone();
        let u = task.url().to_string();
        let dest = task.dest().to_path_buf();
        async move {
            let mut resp = match c.get(&u).send().await {
                Ok(r) => r,
                Err(e) => return Err(RetryError::transient(crate::AppError::from(e), None)),
            };
            if let Some(verdict) = classify_status(resp.status(), parse_retry_after(&resp), &u) {
                return if verdict.transient {
                    Err(RetryError::transient(verdict.error, verdict.wait_hint))
                } else {
                    Err(RetryError::permanent(verdict.error))
                };
            }

            let expected_len = resp.content_length();
            // A 200 whose payload is not a `.bi5` is a property of the URL, not
            // of the connection: the server did answer, it just did not answer
            // with data. Retrying would only burn the budget.
            let head = read_lzma_head(&mut resp, &u)
                .await
                .map_err(RetryError::permanent)?;
            write_body_to_file(&mut resp, &head, expected_len, &dest, &u).await
        }
    };

    retry.run(op).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::AppError;
    use crate::config::{BucketKey, Symbol, Timeframe};
    use dd_common::retry::{RetryPolicy, default_retry_policy};
    use dd_common::transfer::temp_path_for;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tempfile::TempDir;
    use wiremock::Request;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// A structurally valid `.bi5` body: 13-byte LZMA-alone header plus data.
    fn lzma_body() -> Vec<u8> {
        let mut body = vec![0x5d, 0x00, 0x00, 0x80, 0x00];
        body.extend_from_slice(&[0u8; 8]);
        body.extend_from_slice(b"payload");
        body
    }

    /// Retry whose budget is already exhausted: it never retries.
    fn no_retry() -> Retry {
        Retry::new(default_retry_policy(), Duration::ZERO)
    }

    /// Retry that retries for a bounded window with tiny intervals.
    fn fast_retry(max_elapsed: Duration) -> Retry {
        retry_with_delay(Duration::from_millis(1), max_elapsed)
    }

    /// Retry with a fixed interval, bounded by `max_elapsed`.
    fn retry_with_delay(interval: Duration, max_elapsed: Duration) -> Retry {
        Retry::new(
            RetryPolicy::new()
                .with_min_delay(interval)
                .with_max_delay(interval)
                .with_factor(1.0)
                .with_total_delay(Some(max_elapsed))
                .without_max_times(),
            max_elapsed,
        )
    }

    const URL_PATH: &str = "/datafeed/EURUSD/2025/BID_candles_day_1.bi5";

    fn task(server: &MockServer, dest: &std::path::Path) -> DownloadTask {
        DownloadTask::new(
            format!("{}{URL_PATH}", server.uri()),
            dest.to_path_buf(),
            Symbol::new("EURUSD").unwrap(),
            BucketKey::new(
                Timeframe::D1,
                chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap(),
            ),
        )
    }

    async fn server_returning(resp: ResponseTemplate) -> MockServer {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(resp)
            .mount(&server)
            .await;
        server
    }

    fn client() -> reqwest::Client {
        reqwest::Client::new()
    }

    // — status classification —

    #[test]
    fn classify_only_200_is_success() {
        assert!(classify_status(reqwest::StatusCode::OK, None, "u").is_none());
        // A 2xx is not automatically a complete payload: 206 would land a
        // truncated file and 204 an empty one.
        for code in [201u16, 202, 204, 206] {
            let status = reqwest::StatusCode::from_u16(code).unwrap();
            let verdict = classify_status(status, None, "u")
                .unwrap_or_else(|| panic!("HTTP {code} must not be accepted as a complete .bi5"));
            assert!(!verdict.transient, "HTTP {code} must be permanent");
            match verdict.error {
                crate::AppError::DownloadFailed { reason, .. } => {
                    assert!(reason.contains(&code.to_string()), "{reason}");
                }
                other => panic!("unexpected: {other:?}"),
            }
        }
    }

    #[test]
    fn classify_404_is_permanent_not_found() {
        let verdict =
            classify_status(reqwest::StatusCode::NOT_FOUND, None, "http://x/a.bi5").unwrap();
        assert!(!verdict.transient);
        match verdict.error {
            crate::AppError::NotFound { url } => assert_eq!(url, "http://x/a.bi5"),
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn classify_5xx_and_429_are_transient() {
        for code in [429u16, 500, 502, 503, 504] {
            let status = reqwest::StatusCode::from_u16(code).unwrap();
            let verdict = classify_status(status, None, "u").expect("should be an error");
            assert!(verdict.transient, "{code} should be transient");
            assert!(matches!(
                verdict.error,
                crate::AppError::DownloadFailed { .. }
            ));
        }
    }

    /// A 429 must carry the server's wait hint through to the retry policy.
    #[test]
    fn classify_429_forwards_retry_after() {
        let verdict = classify_status(
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            Some(Duration::from_secs(7)),
            "u",
        )
        .unwrap();
        assert!(verdict.transient);
        assert_eq!(verdict.wait_hint, Some(Duration::from_secs(7)));
    }

    #[test]
    fn classify_other_4xx_is_permanent() {
        for code in [400u16, 401, 403, 410, 451] {
            let status = reqwest::StatusCode::from_u16(code).unwrap();
            let verdict = classify_status(status, None, "u").expect("should be an error");
            assert!(!verdict.transient, "{code} should be permanent");
            match verdict.error {
                crate::AppError::DownloadFailed { reason, .. } => {
                    assert!(reason.starts_with("HTTP "), "{reason}");
                }
                other => panic!("{code} should be a download failure, got {other:?}"),
            }
        }
    }

    // — scratch path —

    #[test]
    fn the_scratch_path_is_scoped_to_this_pid() {
        assert_eq!(
            temp_path_for(std::path::Path::new("/d/BID_candles_day_1.bi5")),
            PathBuf::from(format!(
                "/d/BID_candles_day_1.bi5.{}.tmp",
                std::process::id()
            ))
        );
    }

    #[test]
    fn the_scratch_path_survives_dots_in_the_stem() {
        assert_eq!(
            temp_path_for(std::path::Path::new("/d/EUR.USD/x.bi5")),
            PathBuf::from(format!("/d/EUR.USD/x.bi5.{}.tmp", std::process::id()))
        );
    }

    // — LZMA header and content length —

    #[test]
    fn a_valid_lzma_header_is_accepted() {
        assert!(validate_lzma_header(&lzma_body(), "u").is_ok());
    }

    #[test]
    fn an_invalid_property_byte_is_rejected() {
        let mut body = lzma_body();
        body[0] = 9 * 5 * 5;
        let err = validate_lzma_header(&body, "u").unwrap_err();
        assert!(err.to_string().contains("not an LZMA container"), "{err}");
    }

    #[test]
    fn a_short_header_is_rejected() {
        let err = validate_lzma_header(b"bi5", "u").unwrap_err();
        assert!(err.to_string().contains("truncated LZMA header"), "{err}");
    }

    #[test]
    fn html_is_not_mistaken_for_a_bi5() {
        // `<` is a valid property byte, so only the dictionary size gives the
        // text away.
        let err = validate_lzma_header(b"<html>error</html>", "u").unwrap_err();
        assert!(err.to_string().contains("dictionary size"), "{err}");
    }

    #[test]
    fn encoder_dictionary_sizes_are_accepted() {
        for size in [4096, 1 << 20, 6 << 20, 12 << 20, u32::MAX] {
            assert!(is_plausible_dict_size(size), "{size} should be accepted");
        }
    }

    #[test]
    fn other_dictionary_sizes_are_rejected() {
        for size in [0, 4095, 5 << 20, 0x3E6C_6D74] {
            assert!(!is_plausible_dict_size(size), "{size} should be rejected");
        }
    }

    #[test]
    fn an_empty_head_is_rejected() {
        let err = validate_lzma_header(b"", "u").unwrap_err();
        assert!(err.to_string().contains("empty response body"), "{err}");
    }

    #[test]
    fn a_content_length_mismatch_is_rejected() {
        assert!(check_content_length(3, Some(9), "u").is_err());
        assert!(check_content_length(9, Some(9), "u").is_ok());
        assert!(check_content_length(9, None, "u").is_ok());
    }

    // — end-to-end against a mock server —

    #[tokio::test]
    async fn success_writes_payload_to_dest() {
        let server = server_returning(ResponseTemplate::new(200).set_body_bytes(lzma_body())).await;
        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("nested/EURUSD/BID_candles_day_1.bi5");

        download_to_file_with_backoff(&client(), &task(&server, &dest), no_retry())
            .await
            .unwrap();

        assert_eq!(std::fs::read(&dest).unwrap(), lzma_body());
        assert!(
            !temp_path_for(&dest).exists(),
            "the scratch file must be renamed away"
        );
    }

    #[tokio::test]
    async fn overwrites_a_stale_scratch_file() {
        let server = server_returning(ResponseTemplate::new(200).set_body_bytes(lzma_body())).await;
        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");
        std::fs::write(temp_path_for(&dest), b"stale-stale-stale").unwrap();

        download_to_file_with_backoff(&client(), &task(&server, &dest), no_retry())
            .await
            .unwrap();

        assert_eq!(std::fs::read(&dest).unwrap(), lzma_body());
    }

    /// An HTTP 200 with no payload is not a valid `.bi5`. Committing it would
    /// poison the cache: the scanner treats any `.bi5` name as a complete
    /// download, so the empty file would never be fetched again.
    #[tokio::test]
    async fn empty_body_is_not_committed() {
        let server = server_returning(ResponseTemplate::new(200)).await;
        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        let err = download_to_file_with_backoff(&client(), &task(&server, &dest), no_retry())
            .await
            .unwrap_err();

        match err {
            AppError::DownloadFailed { reason, .. } => {
                assert!(reason.contains("empty response body"), "{reason}");
            }
            other => panic!("unexpected: {other:?}"),
        }
        assert!(!dest.exists(), "an empty payload must not be committed");
        assert!(
            !temp_path_for(&dest).exists(),
            "the scratch file must be removed"
        );
    }

    #[tokio::test]
    async fn large_body_is_written_intact() {
        let mut payload = lzma_body();
        payload.resize(512 * 1024, 0x5d);
        let server =
            server_returning(ResponseTemplate::new(200).set_body_bytes(payload.clone())).await;
        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        download_to_file_with_backoff(&client(), &task(&server, &dest), no_retry())
            .await
            .unwrap();

        assert_eq!(std::fs::read(&dest).unwrap().len(), payload.len());
    }

    #[tokio::test]
    async fn not_found_is_reported_and_writes_nothing() {
        let server = server_returning(ResponseTemplate::new(404)).await;
        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        let err = download_to_file_with_backoff(&client(), &task(&server, &dest), no_retry())
            .await
            .unwrap_err();

        assert!(matches!(err, AppError::NotFound { .. }), "{err:?}");
        assert!(!dest.exists(), "404 must not create the destination file");
    }

    #[tokio::test]
    async fn server_error_fails_after_retries() {
        let server = server_returning(ResponseTemplate::new(500)).await;
        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        let err = download_to_file_with_backoff(
            &client(),
            &task(&server, &dest),
            fast_retry(Duration::from_millis(50)),
        )
        .await
        .unwrap_err();

        match err {
            AppError::DownloadFailed { reason, .. } => assert!(reason.contains("500"), "{reason}"),
            other => panic!("unexpected: {other:?}"),
        }
        assert!(!dest.exists());
    }

    #[tokio::test]
    async fn retries_a_transient_5xx_then_succeeds() {
        let server = MockServer::start().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        Mock::given(method("GET"))
            .and(path(URL_PATH))
            .respond_with(move |_: &Request| {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(503).set_body_bytes(b"boom")
                } else {
                    ResponseTemplate::new(200).set_body_bytes(lzma_body())
                }
            })
            .mount(&server)
            .await;

        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        download_to_file_with_backoff(
            &client(),
            &task(&server, &dest),
            fast_retry(Duration::from_secs(5)),
        )
        .await
        .expect("retry should recover from a transient 503");

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(std::fs::read(&dest).unwrap(), lzma_body());
    }

    #[tokio::test]
    async fn does_not_retry_a_404() {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = hits.clone();
        Mock::given(method("GET"))
            .and(path(URL_PATH))
            .respond_with(move |_: &Request| {
                counter.fetch_add(1, Ordering::SeqCst);
                ResponseTemplate::new(404)
            })
            .mount(&server)
            .await;

        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        let err = download_to_file_with_backoff(
            &client(),
            &task(&server, &dest),
            fast_retry(Duration::from_secs(5)),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, AppError::NotFound { .. }), "{err:?}");
        assert_eq!(
            hits.load(Ordering::SeqCst),
            1,
            "404 must be attempted exactly once"
        );
    }

    // — retry budget —

    /// A server that answers every retry with `Retry-After` must not be able
    /// to keep a file retrying forever.
    ///
    /// A hint handed to backon's `adjust` hook would replace the policy's own
    /// interval, and with it the only deadline check, so the retry loop would
    /// never stop. The hint is therefore spent by the operation itself and
    /// charged to the budget.
    #[tokio::test]
    async fn a_retry_after_hint_cannot_outlive_the_budget() {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = hits.clone();
        Mock::given(method("GET"))
            .and(path(URL_PATH))
            .respond_with(move |_: &Request| {
                counter.fetch_add(1, Ordering::SeqCst);
                ResponseTemplate::new(429).insert_header("Retry-After", "60")
            })
            .mount(&server)
            .await;

        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        let started = std::time::Instant::now();
        let err = download_to_file_with_backoff(
            &client(),
            &task(&server, &dest),
            Retry::new(default_retry_policy(), Duration::from_millis(200)),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, AppError::DownloadFailed { .. }), "{err:?}");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "a 60s hint must be clamped to the remaining budget"
        );
        assert!(
            hits.load(Ordering::SeqCst) <= 2,
            "the budget must stop the retry loop, got {} attempts",
            hits.load(Ordering::SeqCst)
        );
        assert!(!dest.exists());
    }

    /// The hint must still be honoured: a rate limiter that says "wait one
    /// second" is not hammered.
    #[tokio::test]
    async fn a_retry_after_hint_is_actually_waited_out() {
        let server = MockServer::start().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = calls.clone();
        Mock::given(method("GET"))
            .and(path(URL_PATH))
            .respond_with(move |_: &Request| {
                if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                    ResponseTemplate::new(429).insert_header("Retry-After", "1")
                } else {
                    ResponseTemplate::new(200).set_body_bytes(lzma_body())
                }
            })
            .mount(&server)
            .await;

        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        let started = std::time::Instant::now();
        download_to_file_with_backoff(
            &client(),
            &task(&server, &dest),
            fast_retry(Duration::from_secs(10)),
        )
        .await
        .expect("retry should recover from the 429");

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(
            started.elapsed() >= Duration::from_secs(1),
            "the one-second hint was not honoured"
        );
        assert_eq!(std::fs::read(&dest).unwrap(), lzma_body());
    }

    /// The budget bounds the whole attempt sequence, not just the intervals.
    #[tokio::test]
    async fn the_budget_bounds_a_failing_file() {
        let server = MockServer::start().await;
        let hits = Arc::new(AtomicUsize::new(0));
        let counter = hits.clone();
        Mock::given(method("GET"))
            .and(path(URL_PATH))
            .respond_with(move |_: &Request| {
                counter.fetch_add(1, Ordering::SeqCst);
                ResponseTemplate::new(500)
            })
            .mount(&server)
            .await;

        let dir = TempDir::new().unwrap();
        let dest = dir.path().join("BID_candles_day_1.bi5");

        let started = std::time::Instant::now();
        let err = download_to_file_with_backoff(
            &client(),
            &task(&server, &dest),
            retry_with_delay(Duration::from_millis(10), Duration::from_millis(200)),
        )
        .await
        .unwrap_err();

        assert!(matches!(err, AppError::DownloadFailed { .. }), "{err:?}");
        assert!(
            started.elapsed() < Duration::from_secs(5),
            "the budget must stop the retry loop"
        );
        assert!(hits.load(Ordering::SeqCst) >= 1);
        assert!(!dest.exists());
    }

    /// An I/O failure must name the path it happened on: a batch summary
    /// collects up to 20 of them and bare I/O errors are indistinguishable.
    #[tokio::test]
    async fn an_io_failure_names_the_path() {
        let server = server_returning(ResponseTemplate::new(200).set_body_bytes(lzma_body())).await;
        let dir = TempDir::new().unwrap();
        // A plain file where a directory is expected: `create_dir_all` cannot
        // succeed below it.
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let dest = blocker.join("nested/BID_candles_day_1.bi5");

        let err = download_to_file_with_backoff(&client(), &task(&server, &dest), no_retry())
            .await
            .unwrap_err();

        match err {
            AppError::FileIo { path, .. } => {
                assert!(
                    path.to_string_lossy().contains("nested"),
                    "the failing path must be reported: {path:?}"
                );
            }
            other => panic!("unexpected: {other:?}"),
        }
    }
}
