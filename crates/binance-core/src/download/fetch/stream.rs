//! Single-file download: retry policy, content validation, resume and atomic
//! landing.

use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use dd_common::http::is_transient_status;
use dd_common::retry::{
    RETRY_WINDOW, Retry, RetryError, RetryPolicy, default_retry_policy, parse_retry_after,
};
use dd_common::transfer::{TempFile, TransferError};

use super::DownloadChecks;
use super::checksum::{self, Checksum, Hasher};
use super::validate;
use crate::cancel::CancelToken;
use crate::download::DownloadError;
use crate::download::tasks::DownloadTask;
use crate::limits::has_disk_room;

/// A body that was interrupted and can be continued with a `Range` request.
///
/// Kept across retry attempts so a flaky connection does not discard a
/// multi-gigabyte download. Dropping it removes the scratch file, so a
/// permanent failure or a cancellation still leaves nothing behind.
struct PartialDownload {
    /// Scratch file holding the bytes received so far.
    temp: TempFile,
    /// Total representation size, from `Content-Length` or `Content-Range`.
    total: Option<u64>,
    /// Sidecar digest the finished body must match.
    expected: Option<Checksum>,
    /// Digest state for the bytes already in `temp`.
    hasher: Option<Hasher>,
}

impl PartialDownload {
    /// Bytes already received and hashed.
    fn offset(&self) -> u64 {
        self.temp.written()
    }
}

/// Download a zip file with retry, streaming directly to disk.
///
/// Writes to a `{dest}.{pid}.tmp` file, then atomically renames to `dest`.
/// A failed or cancelled attempt removes its temp file immediately; a process
/// killed mid-download can still leave one behind, which the next
/// [`dd_common::scan::scan_local_files`] pass reclaims after the liveness
/// window.
///
/// A body interrupted mid-stream is not discarded: the next attempt asks for
/// the remaining bytes with `Range` and appends them after validating the
/// response's `Content-Range`. A server that ignores the range (`200`) or
/// answers `416` makes the attempt restart from zero, so a resumed file is
/// never silently assembled from mismatched responses.
///
/// When `checks.sha256` is set, the `.CHECKSUM` sidecar is fetched once and
/// the body's SHA-256 is computed while it streams, including across resumed
/// attempts; a mismatch is retried from zero and never lands. When `checks.zip`
/// is set, the finished file is additionally opened as a zip archive and checked
/// to hold at least one entry; a corrupt archive is retried like any other
/// transient failure.
///
/// Returns [`DownloadError::Cancelled`] as soon as `cancel` fires, which
/// abandons the in-flight request and removes the partial file.
///
/// # Errors
///
/// Returns [`DownloadError::NotFound`] for a 404 (permanent, not retried),
/// [`DownloadError::Failed`] for HTTP or content-validation failures, and
/// [`DownloadError::Io`] / [`DownloadError::Http`] for local I/O and transport
/// errors.
#[tracing::instrument(skip(client, task, cancel), fields(url = %task.url))]
pub(crate) async fn download_to_file(
    client: &reqwest::Client,
    task: &DownloadTask,
    cancel: &CancelToken,
    checks: DownloadChecks,
) -> Result<(), DownloadError> {
    download_to_file_with_backoff(
        client,
        task,
        default_retry_policy(),
        RETRY_WINDOW,
        cancel,
        checks,
    )
    .await
}

/// A local I/O failure, without the retry verdict.
fn io_error(error: TransferError) -> DownloadError {
    DownloadError::Io(error.into_parts().1)
}

/// Retried download with an injectable total retry `window` (production
/// passes [`RETRY_WINDOW`]; tests use a short window to exercise exhaustion).
async fn download_to_file_with_backoff(
    client: &reqwest::Client,
    task: &DownloadTask,
    policy: RetryPolicy,
    window: std::time::Duration,
    cancel: &CancelToken,
    checks: DownloadChecks,
) -> Result<(), DownloadError> {
    let deadline = Instant::now() + window;
    // The partial body survives attempts; `take` and the attempt's return
    // value keep the scratch file owned by exactly one attempt at a time.
    let state: Arc<Mutex<Option<PartialDownload>>> = Arc::new(Mutex::new(None));
    let op = || {
        let state = Arc::clone(&state);
        let c = client.clone();
        let t = task.clone();
        async move {
            let partial = state.lock().unwrap_or_else(PoisonError::into_inner).take();
            let (result, keep) = attempt(&c, &t, checks, partial, deadline).await;
            if let Some(partial) = keep {
                *state.lock().unwrap_or_else(PoisonError::into_inner) = Some(partial);
            }
            result
        }
    };

    // `biased` gives cancellation priority when both arms are ready, so a
    // Ctrl-C during the last attempt is not swallowed by a success. Dropping
    // the retry future abandons the in-flight request and removes the partial
    // file, whether it was held by the attempt or parked in `state`.
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(DownloadError::Cancelled),
        res = Retry::with_deadline(policy, deadline).run(op) => res,
    }
}

/// One download attempt.
///
/// Returns the outcome and, when the attempt failed transiently, the partial
/// body to keep. `None` means the scratch file (if any) must be discarded.
async fn attempt(
    client: &reqwest::Client,
    task: &DownloadTask,
    checks: DownloadChecks,
    mut partial: Option<PartialDownload>,
    deadline: Instant,
) -> (
    Result<(), RetryError<DownloadError>>,
    Option<PartialDownload>,
) {
    let url = task.url.clone();
    // Do not start another attempt after the retry window. The shared retry
    // loop caps every backon/Retry-After delay at the same deadline; this
    // check also covers a retry that became ready just at the cutoff. An
    // already in-flight body is bounded by the read timeout, not by a fixed
    // whole-request budget: a large archive may legitimately take minutes.
    if Instant::now() >= deadline {
        return (
            Err(RetryError::Permanent(DownloadError::Failed {
                url,
                reason: "retry window elapsed".into(),
            })),
            None,
        );
    }

    let mut offset = partial.as_ref().map_or(0, PartialDownload::offset);

    // The sidecar is fetched once per file, before the first body request. A
    // resumed attempt already carries the parsed digest, so it is not
    // refetched on every retry.
    let mut expected = partial.as_ref().and_then(|p| p.expected.clone());
    if partial.is_none() && checks.sha256 {
        let Some(file) = task.dest.file_name().and_then(std::ffi::OsStr::to_str) else {
            return (
                Err(RetryError::Permanent(DownloadError::Failed {
                    url,
                    reason: "destination has no file name".into(),
                })),
                None,
            );
        };
        match checksum::fetch(client, &url, file).await {
            Ok(found) => expected = Some(found),
            Err(error) => return (Err(error), None),
        }
    }

    let mut request = client.get(&url);
    if offset > 0 {
        request = request.header(reqwest::header::RANGE, format!("bytes={offset}-"));
    }
    let mut resp = match request.send().await {
        Ok(resp) => resp,
        Err(error) => {
            return (
                Err(RetryError::Transient {
                    err: DownloadError::from(error),
                    retry_after: None,
                }),
                partial,
            );
        }
    };
    let status = resp.status();

    // A `200` to a Range request means the server ignored the header.
    // Appending a full body to a partial file would corrupt the archive, so
    // this attempt starts over from zero instead.
    if offset > 0 && status == reqwest::StatusCode::OK {
        tracing::debug!(url = %url, "server ignored the range request; restarting from zero");
        partial = None;
        offset = 0;
    }

    let resuming = partial.is_some();
    if resuming {
        // Only `206` with a matching, complete `Content-Range` proves the body
        // continues this file. Anything else either restarts or fails.
        match status {
            reqwest::StatusCode::PARTIAL_CONTENT => {
                let header = resp
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|value| value.to_str().ok());
                match validate::parse_content_range(header) {
                    Ok(range) if range.start == offset => {
                        let Some(total) = range.total else {
                            return (
                                Err(fail_transient(
                                    &url,
                                    "206 response without a complete Content-Range",
                                )),
                                None,
                            );
                        };
                        if let Some(known) = partial.as_ref().and_then(|p| p.total)
                            && known != total
                        {
                            return (
                                Err(fail_transient(
                                    &url,
                                    format!(
                                        "the archive changed size while resuming: \
                                         {known} -> {total} bytes"
                                    ),
                                )),
                                None,
                            );
                        }
                        if let Some(partial) = partial.as_mut() {
                            partial.total = Some(total);
                        }
                    }
                    Ok(range) => {
                        return (
                            Err(fail_transient(
                                &url,
                                format!(
                                    "server resumed at byte {} instead of {offset}",
                                    range.start
                                ),
                            )),
                            None,
                        );
                    }
                    Err(reason) => return (Err(fail_transient(&url, reason)), None),
                }
            }
            reqwest::StatusCode::RANGE_NOT_SATISFIABLE => {
                // The object shrank, or the partial predates a changed
                // object: start over from zero.
                return (
                    Err(fail_transient(
                        &url,
                        "range not satisfiable; restarting from zero",
                    )),
                    None,
                );
            }
            reqwest::StatusCode::NOT_FOUND => {
                return (
                    Err(RetryError::Permanent(DownloadError::NotFound { url })),
                    None,
                );
            }
            other if is_transient_status(other) => {
                return (
                    Err(RetryError::Transient {
                        err: DownloadError::Failed {
                            url,
                            reason: format!("HTTP {other}"),
                        },
                        retry_after: parse_retry_after(&resp),
                    }),
                    partial,
                );
            }
            other => {
                return (
                    Err(RetryError::Permanent(DownloadError::Failed {
                        url,
                        reason: format!("HTTP {other}"),
                    })),
                    None,
                );
            }
        }
    } else if status != reqwest::StatusCode::OK {
        return (
            Err(classify_status(status, &url, parse_retry_after(&resp))),
            None,
        );
    }

    // For a fresh body the declared total is the body length; for a resumed
    // one it came from `Content-Range`.
    let expected_len = if resuming {
        partial.as_ref().and_then(|p| p.total)
    } else {
        resp.content_length()
    };

    // A known-length body must fit next to the files already on disk. The
    // check runs before the first byte is written, so a nearly full volume
    // fails one file with a clear reason instead of filling up mid-batch.
    // Unknown lengths (chunked responses) are left to the filesystem.
    if let Some(total) = expected_len {
        let needed = total.saturating_sub(offset);
        if let Err(shortfall) = ensure_disk_room(&task.dest, needed) {
            return (
                Err(RetryError::Permanent(DownloadError::InsufficientSpace {
                    url,
                    needed: shortfall.needed,
                    available: shortfall.available,
                })),
                None,
            );
        }
    }

    let mut partial = if let Some(partial) = partial.take() {
        partial
    } else {
        // Read the leading bytes before touching the filesystem: the body
        // must start with the zip magic, which rejects HTML error pages
        // served with a 200 status without writing anything to disk.
        let head = match validate::read_zip_head(&mut resp, &url).await {
            Ok(head) => head,
            Err(error) => {
                return (
                    Err(RetryError::Transient {
                        err: error,
                        retry_after: None,
                    }),
                    None,
                );
            }
        };
        let temp = match TempFile::create(&task.dest).await {
            Ok(temp) => temp,
            Err(error) => return (Err(RetryError::Permanent(io_error(error))), None),
        };
        let mut partial = PartialDownload {
            temp,
            total: expected_len,
            hasher: expected.as_ref().map(|_| Hasher::new()),
            expected,
        };
        if let Err(error) = partial.temp.write(&head).await {
            return (Err(RetryError::Permanent(io_error(error))), None);
        }
        if let Some(hasher) = &mut partial.hasher {
            hasher.update(&head);
        }
        partial
    };

    loop {
        let chunk = match resp.chunk().await {
            Ok(Some(chunk)) => chunk,
            Ok(None) => break,
            Err(error) => {
                return (
                    Err(RetryError::Transient {
                        err: DownloadError::from(error),
                        retry_after: None,
                    }),
                    Some(partial),
                );
            }
        };
        if let Err(error) = partial.temp.write(&chunk).await {
            return (Err(RetryError::Permanent(io_error(error))), None);
        }
        if let Some(hasher) = &mut partial.hasher {
            hasher.update(&chunk);
        }
    }

    // The body must match Content-Length / Content-Range when the server
    // provided one. A short body is continued; an over-long one is discarded.
    if let Err(error) = validate::check_content_length(partial.temp.written(), expected_len, &url) {
        let keep = expected_len.is_some_and(|total| partial.temp.written() < total);
        return (
            Err(RetryError::Transient {
                err: error,
                retry_after: None,
            }),
            keep.then_some(partial),
        );
    }

    // The digest is the strongest check: it covers every byte, not just the
    // header and the length. A mismatch restarts from zero because a resumed
    // file could still carry a stale prefix.
    if let (Some(hasher), Some(expected)) = (partial.hasher.take(), partial.expected.as_ref())
        && let Err(error) = hasher.verify(expected, &url)
    {
        return (
            Err(RetryError::Transient {
                err: error,
                retry_after: None,
            }),
            None,
        );
    }

    // Optional structural check of the finished file. A corrupt archive is
    // worth a fresh attempt, but resuming it would keep the corrupt prefix.
    if let Err(error) = validate::check_archive(partial.temp.path(), &url, checks.zip).await {
        return (
            Err(RetryError::Transient {
                err: error,
                retry_after: None,
            }),
            None,
        );
    }

    if let Err(error) = partial.temp.commit().await {
        return (Err(RetryError::Permanent(io_error(error))), None);
    }
    (Ok(()), None)
}

/// Classify a non-success response.
///
/// A 404 is a permanent "not published"; 408, 429 and 5xx are transient;
/// every other status is a permanent failure for an idempotent GET.
fn classify_status(
    status: reqwest::StatusCode,
    url: &str,
    retry_after: Option<std::time::Duration>,
) -> RetryError<DownloadError> {
    if status == reqwest::StatusCode::NOT_FOUND {
        RetryError::Permanent(DownloadError::NotFound {
            url: url.to_owned(),
        })
    } else if is_transient_status(status) {
        RetryError::Transient {
            err: DownloadError::Failed {
                url: url.to_owned(),
                reason: format!("HTTP {status}"),
            },
            retry_after,
        }
    } else {
        RetryError::Permanent(DownloadError::Failed {
            url: url.to_owned(),
            reason: format!("HTTP {status}"),
        })
    }
}

/// A transient content failure with no server hint.
fn fail_transient(url: &str, reason: impl Into<String>) -> RetryError<DownloadError> {
    RetryError::Transient {
        err: DownloadError::Failed {
            url: url.to_owned(),
            reason: reason.into(),
        },
        retry_after: None,
    }
}

/// A body that does not fit next to what is already on disk.
struct DiskShortfall {
    /// Bytes the body still needs.
    needed: u64,
    /// Bytes the filesystem reports as available.
    available: u64,
}

/// Check the destination filesystem before a known-length body is written.
///
/// A filesystem that cannot report free space is treated as unknown, not as
/// full: failing a download because the probe failed would turn an
/// observation into a hard error, and the write itself surfaces `ENOSPC`.
fn ensure_disk_room(dest: &Path, needed: u64) -> Result<(), DiskShortfall> {
    let probe = dest
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let available = match dd_common::disk::available_bytes(probe) {
        Ok(available) => available,
        Err(error) => {
            tracing::debug!(
                path = %probe.display(),
                %error,
                "could not read free disk space; skipping the check",
            );
            return Ok(());
        }
    };
    if has_disk_room(needed, available) {
        Ok(())
    } else {
        Err(DiskShortfall { needed, available })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    /// Minimal body accepted by the zip-magic check.
    const ZIP_BODY: &[u8] = b"PK\x03\x04fake-zip-body";

    /// Neither optional content check.
    const NO_CHECKS: DownloadChecks = DownloadChecks {
        zip: false,
        sha256: false,
    };
    /// Structural zip check only.
    const ZIP_ONLY: DownloadChecks = DownloadChecks {
        zip: true,
        sha256: false,
    };
    /// `.CHECKSUM` sha256 verification only.
    const CHECKSUM_ONLY: DownloadChecks = DownloadChecks {
        zip: false,
        sha256: true,
    };

    /// Policy that never retries (one attempt).
    fn no_retry() -> RetryPolicy {
        dd_common::retry::no_retry_policy()
    }

    fn m1_job() -> crate::dataset::DownloadJob {
        use crate::dataset::{DatasetKind, Interval, Period};

        crate::dataset::DownloadJob {
            kind: DatasetKind::Klines,
            interval: Some(Interval::M1),
            period: Period::Daily,
        }
    }

    fn make_task(server: &MockServer, dir: &std::path::Path) -> DownloadTask {
        DownloadTask {
            url: format!(
                "{}/data/binance/data/um/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2024-01-01.zip",
                server.uri()
            ),
            dest: dir.join("BTCUSDT-1m-2024-01-01.zip"),
            pair: "BTCUSDT".into(),
            job: m1_job(),
        }
    }

    #[tokio::test]
    async fn download_success() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(
                "/data/binance/data/um/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2024-01-01.zip",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(ZIP_BODY))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(std::fs::read(&task.dest).unwrap(), ZIP_BODY);
        assert!(!dd_common::transfer::temp_path_for(&task.dest).exists());
    }

    #[tokio::test]
    async fn download_html_200_rejected() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"<html>error</html>"))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(matches!(result, Err(DownloadError::Failed { .. })));
        assert!(!task.dest.exists());
        assert!(!dd_common::transfer::temp_path_for(&task.dest).exists());
    }

    #[tokio::test]
    async fn download_404_returns_not_found() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(matches!(result, Err(DownloadError::NotFound { .. })));
    }

    #[tokio::test]
    async fn download_206_partial_content_is_rejected() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(206).set_body_bytes(ZIP_BODY))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        match result {
            Err(DownloadError::Failed { reason, .. }) => assert!(reason.contains("206")),
            other => panic!("expected DownloadFailed, got {other:?}"),
        }
        assert!(!task.dest.exists());
        assert!(!dd_common::transfer::temp_path_for(&task.dest).exists());
    }

    #[tokio::test]
    async fn download_408_retries_then_succeeds() {
        /// Answers 408 on the first call, then a zip body.
        struct First408Then200 {
            calls: std::sync::atomic::AtomicUsize,
        }
        impl wiremock::Respond for First408Then200 {
            fn respond(&self, _request: &wiremock::Request) -> ResponseTemplate {
                if self
                    .calls
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    == 0
                {
                    ResponseTemplate::new(408).insert_header("Retry-After", "0")
                } else {
                    ResponseTemplate::new(200).set_body_bytes(ZIP_BODY)
                }
            }
        }

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(First408Then200 {
                calls: std::sync::atomic::AtomicUsize::new(0),
            })
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            default_retry_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(std::fs::read(&task.dest).unwrap(), ZIP_BODY);
    }

    #[tokio::test]
    async fn download_429_with_retry_after_retries_then_succeeds() {
        /// Answers 429 (+ `Retry-After`) on the first call, then a zip body.
        struct First429Then200 {
            calls: std::sync::atomic::AtomicUsize,
        }
        impl wiremock::Respond for First429Then200 {
            fn respond(&self, _request: &wiremock::Request) -> ResponseTemplate {
                if self
                    .calls
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    == 0
                {
                    ResponseTemplate::new(429).insert_header("Retry-After", "0")
                } else {
                    ResponseTemplate::new(200).set_body_bytes(ZIP_BODY)
                }
            }
        }

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(First429Then200 {
                calls: std::sync::atomic::AtomicUsize::new(0),
            })
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            default_retry_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(std::fs::read(&task.dest).unwrap(), ZIP_BODY);
    }

    #[tokio::test]
    async fn download_oversized_retry_after_is_clamped_to_the_window() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(429).insert_header("Retry-After", "999999"))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        // With the clamp, the retry sleeps at most the (short) window and the
        // next attempt short-circuits on the deadline check. Without it, this
        // would sleep for the full `Retry-After` value and hit the timeout.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            download_to_file_with_backoff(
                &client,
                &task,
                default_retry_policy(),
                std::time::Duration::from_millis(100),
                &cancel,
                NO_CHECKS,
            ),
        )
        .await;
        let result = result.expect("download did not respect the retry window");
        assert!(matches!(result, Err(DownloadError::Failed { .. })));
    }

    #[tokio::test]
    async fn download_500_returns_download_failed() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(matches!(result, Err(DownloadError::Failed { .. })));
    }

    #[tokio::test]
    async fn download_500_retries_then_succeeds() {
        /// Answers 500 on the first call, then a zip body.
        struct First500Then200 {
            calls: std::sync::atomic::AtomicUsize,
        }
        impl wiremock::Respond for First500Then200 {
            fn respond(&self, _request: &wiremock::Request) -> ResponseTemplate {
                if self
                    .calls
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                    == 0
                {
                    ResponseTemplate::new(500)
                } else {
                    ResponseTemplate::new(200).set_body_bytes(ZIP_BODY)
                }
            }
        }

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(First500Then200 {
                calls: std::sync::atomic::AtomicUsize::new(0),
            })
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            default_retry_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(result.is_ok());
        assert_eq!(std::fs::read(&task.dest).unwrap(), ZIP_BODY);
    }

    #[tokio::test]
    async fn download_400_is_permanent_and_writes_nothing() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(400))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        // 4xx (other than 404/429) is permanent: one attempt, no retry, and no
        // filesystem side effects at all.
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        match result {
            Err(DownloadError::Failed { reason, .. }) => assert!(reason.contains("400")),
            other => panic!("expected DownloadFailed, got {other:?}"),
        }
        assert!(!task.dest.exists());
        assert!(!dd_common::transfer::temp_path_for(&task.dest).exists());
    }

    #[tokio::test]
    async fn download_creates_missing_parent_directories() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(ZIP_BODY))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("a/b/c/BTCUSDT-1m-2024-01-01.zip");
        assert!(!dest.parent().unwrap().exists());
        let task = DownloadTask {
            url: format!("{}/whatever.zip", server.uri()),
            dest: dest.clone(),
            pair: "BTCUSDT".into(),
            job: m1_job(),
        };
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        download_to_file_with_backoff(&client, &task, no_retry(), RETRY_WINDOW, &cancel, NO_CHECKS)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&dest).unwrap(), ZIP_BODY);
    }

    #[tokio::test]
    async fn tmp_path_is_scoped_to_this_pid() {
        let dest = std::path::Path::new("/tmp/x/BTCUSDT-1m-2024-01-01.zip");
        let tmp = dd_common::transfer::temp_path_for(dest);
        assert!(
            tmp.to_string_lossy()
                .ends_with(&format!(".{}.tmp", std::process::id()))
        );
        // The pid suffix makes the owner visible to the scan pass.
        assert_eq!(tmp.extension().unwrap(), "tmp");
    }

    #[tokio::test]
    async fn retry_window_exhaustion_is_reported_as_download_failed() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        // The first backoff delay is clamped to the short window; the next
        // attempt then short-circuits on the deadline check.
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            download_to_file_with_backoff(
                &client,
                &task,
                default_retry_policy(),
                std::time::Duration::from_millis(100),
                &cancel,
                NO_CHECKS,
            ),
        )
        .await
        .expect("the retry loop must stop at the window");
        match result {
            Err(DownloadError::Failed { reason, .. }) => {
                assert!(reason.contains("retry window elapsed"), "{reason}");
            }
            other => panic!("expected a download failure, got {other:?}"),
        }
        assert!(!task.dest.exists());
        assert!(!dd_common::transfer::temp_path_for(&task.dest).exists());
    }

    // — cancellation —

    #[tokio::test]
    async fn already_cancelled_download_returns_immediately() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(ZIP_BODY))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        cancel.cancel();
        let task = make_task(&server, dir.path());

        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(matches!(result, Err(DownloadError::Cancelled)));
        assert!(!task.dest.exists());
    }

    #[tokio::test]
    async fn cancelling_mid_download_abandons_the_attempt() {
        // The server always errors, so the retry loop is guaranteed to be
        // running when the token fires.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());

        let canceller = cancel.clone();
        let handle = tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            canceller.cancel();
        });

        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            download_to_file_with_backoff(
                &client,
                &task,
                default_retry_policy(),
                RETRY_WINDOW,
                &cancel,
                NO_CHECKS,
            ),
        )
        .await
        .expect("cancellation must interrupt the retry loop promptly");
        handle.await.unwrap();

        assert!(matches!(result, Err(DownloadError::Cancelled)));
        assert!(
            !task.dest.exists(),
            "an aborted download must not land a file"
        );
        assert!(
            !dd_common::transfer::temp_path_for(&task.dest).exists(),
            "the temp-file guard must clean up on cancellation"
        );
    }

    #[tokio::test]
    async fn non_cancelled_download_is_unaffected_by_the_token() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(ZIP_BODY))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        download_to_file_with_backoff(&client, &task, no_retry(), RETRY_WINDOW, &cancel, NO_CHECKS)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&task.dest).unwrap(), ZIP_BODY);
    }

    // — zip verification —

    /// A minimal but valid zip archive holding one stored entry.
    fn valid_zip() -> Vec<u8> {
        let mut buf = std::io::Cursor::new(Vec::new());
        {
            let mut writer = zip::ZipWriter::new(&mut buf);
            writer
                .start_file("BTCUSDT-1d.csv", zip::write::SimpleFileOptions::default())
                .unwrap();
            std::io::Write::write_all(&mut writer, b"open_time,open\n").unwrap();
            writer.finish().unwrap();
        }
        buf.into_inner()
    }

    /// A body with a valid zip magic but a broken central directory.
    fn corrupt_zip() -> Vec<u8> {
        let mut bytes = valid_zip();
        // Wreck the central directory, which lives at the end of the file.
        let len = bytes.len();
        bytes[len - 6] = 0xff;
        bytes
    }

    #[tokio::test]
    async fn verify_accepts_a_valid_archive() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(valid_zip()))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        download_to_file_with_backoff(&client, &task, no_retry(), RETRY_WINDOW, &cancel, ZIP_ONLY)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&task.dest).unwrap(), valid_zip());
    }

    #[tokio::test]
    async fn verify_rejects_a_corrupt_archive() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(corrupt_zip()))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            ZIP_ONLY,
        )
        .await;
        match result {
            Err(DownloadError::Failed { reason, .. }) => {
                assert!(reason.contains("zip verification failed"), "got: {reason}");
            }
            other => panic!("expected DownloadFailed, got {other:?}"),
        }
        // The broken archive must not land.
        assert!(!task.dest.exists());
    }

    #[tokio::test]
    async fn verification_is_opt_in() {
        // The same corrupt body is accepted when the check is off: the magic
        // bytes and the content length are still fine.
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(corrupt_zip()))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        download_to_file_with_backoff(&client, &task, no_retry(), RETRY_WINDOW, &cancel, NO_CHECKS)
            .await
            .unwrap();
        assert!(task.dest.exists());
    }

    // — checksum sidecar —

    use sha2::{Digest as _, Sha256};

    const ZIP_PATH: &str =
        "/data/binance/data/um/daily/klines/BTCUSDT/1m/BTCUSDT-1m-2024-01-01.zip";
    const ZIP_NAME: &str = "BTCUSDT-1m-2024-01-01.zip";

    fn sidecar(body: &[u8], file: &str) -> String {
        format!("{}  {file}\n", checksum::format_hex(&Sha256::digest(body)))
    }

    async fn mount_sidecar(server: &MockServer, body: String) {
        Mock::given(method("GET"))
            .and(path(format!("{ZIP_PATH}.CHECKSUM")))
            .respond_with(ResponseTemplate::new(200).set_body_string(body))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn checksum_verification_accepts_a_matching_sidecar() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(ZIP_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(ZIP_BODY))
            .mount(&server)
            .await;
        mount_sidecar(&server, sidecar(ZIP_BODY, ZIP_NAME)).await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            CHECKSUM_ONLY,
        )
        .await
        .unwrap();
        assert_eq!(std::fs::read(&task.dest).unwrap(), ZIP_BODY);
    }

    #[tokio::test]
    async fn checksum_verification_rejects_a_mismatch() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(ZIP_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(ZIP_BODY))
            .mount(&server)
            .await;
        mount_sidecar(&server, sidecar(b"a different archive", ZIP_NAME)).await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            CHECKSUM_ONLY,
        )
        .await;
        match result {
            Err(DownloadError::Failed { reason, .. }) => {
                assert!(reason.contains("sha256 mismatch"), "got: {reason}");
            }
            other => panic!("expected DownloadFailed, got {other:?}"),
        }
        assert!(!task.dest.exists(), "a mismatching body must not land");
        assert!(!dd_common::transfer::temp_path_for(&task.dest).exists());
    }

    #[tokio::test]
    async fn a_missing_sidecar_skips_the_archive_without_downloading_it() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path(ZIP_PATH))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(ZIP_BODY))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            CHECKSUM_ONLY,
        )
        .await;
        assert!(matches!(result, Err(DownloadError::NotFound { .. })));
        assert!(!task.dest.exists());
        // The sidecar is fetched first, so the archive body was never
        // requested: no bandwidth is spent on a file that cannot be verified.
        let requests = server.received_requests().await.unwrap();
        assert!(
            requests.iter().all(|r| r.url.path().ends_with(".CHECKSUM")),
            "only the sidecar should have been requested"
        );
    }

    // — zip magic —

    /// Serve one chunked HTTP/1.1 response, emitting each element of `parts` as
    /// its own chunk, and return the server's base URL.
    ///
    /// Needed because `wiremock` cannot emit a split `Transfer-Encoding:
    /// chunked` body, and splitting the magic is exactly what is under test.
    async fn serve_chunked(parts: Vec<Vec<u8>>) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            // Drain the request head; the test does not assert on it.
            let mut req = [0u8; 1024];
            let _ = sock.read(&mut req).await;

            let mut body = String::from(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nContent-Type: application/zip\r\n\r\n",
            );
            for p in parts {
                use std::fmt::Write as _;
                let _ = write!(body, "{:x}\r\n", p.len());
                body.push_str(&String::from_utf8_lossy(&p));
                body.push_str("\r\n");
            }
            body.push_str("0\r\n\r\n");
            sock.write_all(body.as_bytes()).await.unwrap();
            sock.flush().await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn zip_magic_split_across_chunks_is_still_accepted() {
        // The four magic bytes arrive across three 2-byte chunks. A check on the
        // first chunk alone would reject a perfectly valid archive.
        let base = serve_chunked(ZIP_BODY.chunks(2).map(<[u8]>::to_vec).collect()).await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = DownloadTask {
            url: format!("{base}/split.zip"),
            dest: dir.path().join("split.zip"),
            pair: "BTCUSDT".into(),
            job: m1_job(),
        };
        download_to_file_with_backoff(&client, &task, no_retry(), RETRY_WINDOW, &cancel, NO_CHECKS)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&task.dest).unwrap(), ZIP_BODY);
    }

    #[tokio::test]
    async fn byte_at_a_time_chunking_is_accepted() {
        let base = serve_chunked(ZIP_BODY.chunks(1).map(<[u8]>::to_vec).collect()).await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = DownloadTask {
            url: format!("{base}/drip.zip"),
            dest: dir.path().join("drip.zip"),
            pair: "BTCUSDT".into(),
            job: m1_job(),
        };
        download_to_file_with_backoff(&client, &task, no_retry(), RETRY_WINDOW, &cancel, NO_CHECKS)
            .await
            .unwrap();
        assert_eq!(std::fs::read(&task.dest).unwrap(), ZIP_BODY);
    }

    #[tokio::test]
    async fn chunked_body_without_the_zip_magic_is_rejected() {
        let base = serve_chunked(vec![b"<html>".to_vec(), b"nope</html>".to_vec()]).await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = DownloadTask {
            url: format!("{base}/html.zip"),
            dest: dir.path().join("html.zip"),
            pair: "BTCUSDT".into(),
            job: m1_job(),
        };
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        match result {
            Err(DownloadError::Failed { reason, .. }) => {
                assert!(reason.contains("not a zip"), "unexpected: {reason}");
            }
            other => panic!("expected DownloadFailed, got {other:?}"),
        }
        assert!(!task.dest.exists());
    }

    #[tokio::test]
    async fn a_body_shorter_than_the_magic_is_rejected() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_bytes(b"PK"))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = make_task(&server, dir.path());
        let result = download_to_file_with_backoff(
            &client,
            &task,
            no_retry(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(matches!(result, Err(DownloadError::Failed { .. })));
    }

    // — resume —

    use std::sync::{Arc, Mutex};

    /// What the scripted server should do for one archive request.
    #[derive(Debug, Clone, Copy)]
    enum Action {
        /// `200` with the full body, closed after `cut` bytes.
        Truncate(usize),
        /// Honest `206` for the requested range.
        Resume,
        /// `206` whose `Content-Range` claims the range starts at zero.
        WrongStart,
        /// `200` with the full body, ignoring the `Range` header.
        IgnoreRange,
        /// `500`.
        ServerError,
        /// `416`.
        RangeNotSatisfiable,
        /// `404`.
        NotFound,
    }

    /// One request the scripted server saw.
    #[derive(Debug, Clone)]
    struct Seen {
        path: String,
        range: Option<String>,
    }

    /// A body long enough that a cut leaves a meaningful remainder.
    fn resumable_body() -> Vec<u8> {
        let mut body = ZIP_BODY.to_vec();
        body.extend((0..1024u32).map(|i| (i % 251) as u8));
        body
    }

    /// Retry immediately: resume tests care about the request sequence, not
    /// the backoff schedule.
    fn fast_policy() -> RetryPolicy {
        RetryPolicy::new()
            .with_min_delay(std::time::Duration::ZERO)
            .with_max_delay(std::time::Duration::ZERO)
            .with_total_delay(Some(std::time::Duration::from_secs(5)))
            .without_max_times()
    }

    /// A task pointing at the raw test server.
    fn task_at(base: &str, dir: &std::path::Path) -> DownloadTask {
        DownloadTask {
            url: format!("{base}/{ZIP_NAME}"),
            dest: dir.join(ZIP_NAME),
            pair: "BTCUSDT".into(),
            job: m1_job(),
        }
    }

    async fn respond(sock: &mut tokio::net::TcpStream, status: &str, headers: &str, body: &[u8]) {
        use tokio::io::AsyncWriteExt as _;

        let head = format!("HTTP/1.1 {status}\r\n{headers}Connection: close\r\n\r\n");
        sock.write_all(head.as_bytes()).await.unwrap();
        sock.write_all(body).await.unwrap();
        sock.flush().await.unwrap();
    }

    /// Serve `body` one scripted `Action` per archive request, recording the
    /// path and `Range` header of every request.
    ///
    /// A `*.CHECKSUM` request is answered from `sidecar` and does not consume
    /// an action, mirroring the real sidecar-then-archive order.
    async fn serve_resume(
        body: Vec<u8>,
        actions: Vec<Action>,
        sidecar: Option<String>,
    ) -> (String, Arc<Mutex<Vec<Seen>>>) {
        use tokio::io::AsyncReadExt as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            let mut actions = actions.into_iter();
            let mut remaining = actions.len();
            loop {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                let mut chunk = [0u8; 2048];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    let n = sock.read(&mut chunk).await.unwrap();
                    if n == 0 {
                        break;
                    }
                    buf.extend_from_slice(&chunk[..n]);
                }
                let head = String::from_utf8_lossy(&buf);
                let path = head
                    .lines()
                    .next()
                    .and_then(|line| line.split_whitespace().nth(1))
                    .unwrap_or_default()
                    .to_owned();
                let lower = head.to_ascii_lowercase();
                let range = lower
                    .lines()
                    .find_map(|line| line.strip_prefix("range:"))
                    .map(|value| value.trim().to_owned());
                log.lock().unwrap().push(Seen {
                    path: path.clone(),
                    range: range.clone(),
                });

                if path.ends_with(".CHECKSUM") {
                    let text = sidecar.clone().unwrap_or_default();
                    let headers = format!("Content-Length: {}\r\n", text.len());
                    respond(&mut sock, "200 OK", &headers, text.as_bytes()).await;
                    continue;
                }

                let action = actions.next().expect("the loop checked the length");
                remaining -= 1;
                let total = body.len();
                match action {
                    Action::Truncate(cut) => {
                        let headers = format!("Content-Length: {total}\r\n");
                        respond(&mut sock, "200 OK", &headers, &body[..cut]).await;
                    }
                    Action::IgnoreRange => {
                        let headers = format!("Content-Length: {total}\r\n");
                        respond(&mut sock, "200 OK", &headers, &body).await;
                    }
                    Action::ServerError => {
                        respond(&mut sock, "500 Internal Server Error", "", b"").await;
                    }
                    Action::RangeNotSatisfiable => {
                        respond(&mut sock, "416 Range Not Satisfiable", "", b"").await;
                    }
                    Action::NotFound => {
                        respond(&mut sock, "404 Not Found", "", b"").await;
                    }
                    Action::Resume | Action::WrongStart => {
                        let start = range
                            .as_deref()
                            .and_then(|value| value.strip_prefix("bytes="))
                            .and_then(|value| value.strip_suffix('-'))
                            .and_then(|value| value.parse::<usize>().ok())
                            .expect("the resume action must receive a Range header");
                        assert!(start < total, "the server cannot resume at the end");
                        let reported = if matches!(action, Action::WrongStart) {
                            0
                        } else {
                            start
                        };
                        let headers = format!(
                            "Content-Range: bytes {reported}-{}/{total}\r\nContent-Length: {}\r\n",
                            total - 1,
                            total - start,
                        );
                        respond(&mut sock, "206 Partial Content", &headers, &body[start..]).await;
                    }
                }
                if remaining == 0 {
                    break;
                }
            }
        });
        (format!("http://{addr}"), seen)
    }

    #[tokio::test]
    async fn an_interrupted_body_resumes_with_a_range_request() {
        let body = resumable_body();
        let (base, seen) = serve_resume(
            body.clone(),
            vec![Action::Truncate(64), Action::Resume],
            None,
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = task_at(&base, dir.path());

        download_to_file_with_backoff(
            &client,
            &task,
            fast_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await
        .unwrap();

        assert_eq!(std::fs::read(&task.dest).unwrap(), body);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 2);
        assert_eq!(seen[0].range, None);
        assert_eq!(
            seen[1].range.as_deref(),
            Some("bytes=64-"),
            "the second attempt must ask for the remaining bytes",
        );
        assert!(!dd_common::transfer::temp_path_for(&task.dest).exists());
    }

    #[tokio::test]
    async fn a_server_that_ignores_the_range_restarts_from_zero() {
        let body = resumable_body();
        let (base, seen) = serve_resume(
            body.clone(),
            vec![Action::Truncate(64), Action::IgnoreRange],
            None,
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = task_at(&base, dir.path());

        download_to_file_with_backoff(
            &client,
            &task,
            fast_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await
        .unwrap();

        assert_eq!(
            std::fs::read(&task.dest).unwrap(),
            body,
            "a full 200 must replace the partial file, not append to it",
        );
        assert_eq!(seen.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_mismatched_content_range_restarts_from_zero() {
        let body = resumable_body();
        let (base, seen) = serve_resume(
            body.clone(),
            vec![
                Action::Truncate(64),
                Action::WrongStart,
                Action::IgnoreRange,
            ],
            None,
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = task_at(&base, dir.path());

        download_to_file_with_backoff(
            &client,
            &task,
            fast_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await
        .unwrap();

        assert_eq!(std::fs::read(&task.dest).unwrap(), body);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert_eq!(
            seen[2].range, None,
            "a misaligned range must be discarded and refetched from zero",
        );
    }

    #[tokio::test]
    async fn an_unsatisfiable_range_restarts_from_zero() {
        let body = resumable_body();
        let (base, seen) = serve_resume(
            body.clone(),
            vec![
                Action::Truncate(64),
                Action::RangeNotSatisfiable,
                Action::IgnoreRange,
            ],
            None,
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = task_at(&base, dir.path());

        download_to_file_with_backoff(
            &client,
            &task,
            fast_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await
        .unwrap();

        assert_eq!(std::fs::read(&task.dest).unwrap(), body);
        assert_eq!(seen.lock().unwrap()[2].range, None);
    }

    #[tokio::test]
    async fn a_transient_error_during_resume_keeps_the_partial() {
        let body = resumable_body();
        let (base, seen) = serve_resume(
            body.clone(),
            vec![Action::Truncate(64), Action::ServerError, Action::Resume],
            None,
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = task_at(&base, dir.path());

        download_to_file_with_backoff(
            &client,
            &task,
            fast_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await
        .unwrap();

        assert_eq!(std::fs::read(&task.dest).unwrap(), body);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3);
        assert_eq!(seen[1].range.as_deref(), Some("bytes=64-"));
        assert_eq!(
            seen[2].range.as_deref(),
            Some("bytes=64-"),
            "a 5xx is not a reason to throw the partial body away",
        );
    }

    #[tokio::test]
    async fn a_404_during_resume_is_not_found_and_cleans_up() {
        let body = resumable_body();
        let (base, _seen) =
            serve_resume(body, vec![Action::Truncate(64), Action::NotFound], None).await;
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = task_at(&base, dir.path());

        let result = download_to_file_with_backoff(
            &client,
            &task,
            fast_policy(),
            RETRY_WINDOW,
            &cancel,
            NO_CHECKS,
        )
        .await;
        assert!(matches!(result, Err(DownloadError::NotFound { .. })));
        assert!(!task.dest.exists());
        assert!(!dd_common::transfer::temp_path_for(&task.dest).exists());
    }

    #[tokio::test]
    async fn a_resumed_body_still_matches_the_sidecar_digest() {
        // The sidecar is fetched once; the hasher must carry the digest of
        // the bytes received before the interruption, not just the remainder.
        let body = resumable_body();
        let (base, seen) = serve_resume(
            body.clone(),
            vec![Action::Truncate(64), Action::Resume],
            Some(sidecar(&body, ZIP_NAME)),
        )
        .await;
        let dir = tempfile::tempdir().unwrap();
        let client = reqwest::Client::new();
        let cancel = CancelToken::new();
        let task = task_at(&base, dir.path());

        download_to_file_with_backoff(
            &client,
            &task,
            fast_policy(),
            RETRY_WINDOW,
            &cancel,
            CHECKSUM_ONLY,
        )
        .await
        .unwrap();

        assert_eq!(std::fs::read(&task.dest).unwrap(), body);
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 3, "sidecar, truncated body, resumed body");
        assert!(seen[0].path.ends_with(".CHECKSUM"));
        assert_eq!(seen[2].range.as_deref(), Some("bytes=64-"));
    }
}
