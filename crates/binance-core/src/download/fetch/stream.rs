//! Single-file download: retry policy, content validation and atomic landing.

use dd_common::http::is_transient_status;
use dd_common::retry::{
    RETRY_WINDOW, Retry, RetryError, RetryPolicy, default_retry_policy, parse_retry_after,
};
use dd_common::transfer::{TempFile, TransferError};

use super::DownloadChecks;
use super::checksum;
use super::validate;
use crate::cancel::CancelToken;
use crate::download::DownloadError;
use crate::download::tasks::DownloadTask;

/// Download a zip file with retry, streaming directly to disk.
///
/// Writes to a `{dest}.{pid}.tmp` file, then atomically renames to `dest`.
/// A failed or cancelled attempt removes its temp file immediately; a process
/// killed mid-download can still leave one behind, which the next
/// [`dd_common::scan::scan_local_files`] pass reclaims after the liveness
/// window.
///
/// When `checks.sha256` is set, the `.CHECKSUM` sidecar is fetched first and
/// the body's SHA-256 is computed while it streams; a mismatch is retried and
/// never lands. When `checks.zip` is set, the finished file is additionally
/// opened as a zip archive and checked to hold at least one entry; a corrupt
/// archive is retried like any other transient failure.
///
/// Returns [`DownloadError::Cancelled`] as soon as `cancel` fires, which
/// abandons the in-flight request without landing a partial destination file.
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
    let deadline = std::time::Instant::now() + window;
    let op = || {
        let c = client.clone();
        let u = task.url.clone();
        let dest = task.dest.clone();
        async move {
            // Do not start another attempt after the retry window. The shared
            // retry loop caps every backon/Retry-After delay at the same
            // deadline; this check also covers a retry that became ready just
            // at the cutoff. An already in-flight request is bounded by the
            // client's 300-second whole-request timeout instead.
            if std::time::Instant::now() >= deadline {
                return Err(RetryError::Permanent(DownloadError::Failed {
                    url: u,
                    reason: "retry window elapsed".into(),
                }));
            }

            // Fetch the sidecar before the archive: a checksum failure means
            // there is nothing worth downloading, and the body can then be
            // hashed as it streams instead of being read a second time.
            let expected = if checks.sha256 {
                let Some(file) = dest.file_name().and_then(|name| name.to_str()) else {
                    return Err(RetryError::Permanent(DownloadError::Failed {
                        url: u,
                        reason: "destination has no file name".into(),
                    }));
                };
                Some(checksum::fetch(&c, &u, file).await?)
            } else {
                None
            };
            let mut hasher = expected.as_ref().map(|_| checksum::Hasher::new());

            let mut resp = match c.get(&u).send().await {
                Ok(r) => r,
                Err(e) => {
                    return Err(RetryError::Transient {
                        err: DownloadError::from(e),
                        retry_after: None,
                    });
                }
            };
            let status = resp.status();
            if status != reqwest::StatusCode::OK {
                // Only a full `200 OK` is a complete archive. In particular,
                // accepting every 2xx would let an unexpected `206 Partial
                // Content` land a truncated file with a valid zip magic.
                return if status == reqwest::StatusCode::NOT_FOUND {
                    Err(RetryError::Permanent(DownloadError::NotFound { url: u }))
                } else if is_transient_status(status) {
                    Err(RetryError::Transient {
                        err: DownloadError::Failed {
                            url: u,
                            reason: format!("HTTP {status}"),
                        },
                        retry_after: parse_retry_after(&resp),
                    })
                } else {
                    Err(RetryError::Permanent(DownloadError::Failed {
                        url: u,
                        reason: format!("HTTP {status}"),
                    }))
                };
            }

            // Fetch the leading bytes before touching the filesystem: the body
            // must start with the zip magic, which rejects HTML error pages
            // served with a 200 status without writing anything to disk.
            let expected_len = resp.content_length();
            let head = match validate::read_zip_head(&mut resp, &u).await {
                Ok(head) => head,
                Err(e) => {
                    return Err(RetryError::Transient {
                        err: e,
                        retry_after: None,
                    });
                }
            };

            let mut temp = TempFile::create(&dest)
                .await
                .map_err(|e| RetryError::Permanent(io_error(e)))?;
            temp.write(&head)
                .await
                .map_err(|e| RetryError::Permanent(io_error(e)))?;
            if let Some(hasher) = &mut hasher {
                hasher.update(&head);
            }

            loop {
                let chunk = match resp.chunk().await {
                    Ok(Some(chunk)) => chunk,
                    Ok(None) => break,
                    Err(e) => {
                        return Err(RetryError::Transient {
                            err: DownloadError::from(e),
                            retry_after: None,
                        });
                    }
                };
                temp.write(&chunk)
                    .await
                    .map_err(|e| RetryError::Permanent(io_error(e)))?;
                if let Some(hasher) = &mut hasher {
                    hasher.update(&chunk);
                }
            }

            // The body must match Content-Length when the server provided it.
            if let Err(e) = validate::check_content_length(temp.written(), expected_len, &u) {
                return Err(RetryError::Transient {
                    err: e,
                    retry_after: None,
                });
            }

            // The digest is the strongest check: it covers every byte, not
            // just the header and the length. A mismatch is retried because a
            // CDN can serve a stale object while a fresh one propagates.
            if let (Some(hasher), Some(expected)) = (hasher, expected.as_ref())
                && let Err(e) = hasher.verify(expected, &u)
            {
                return Err(RetryError::Transient {
                    err: e,
                    retry_after: None,
                });
            }

            // Optional structural check of the finished file. A corrupt
            // archive is worth another attempt, so it is transient.
            if let Err(e) = validate::check_archive(temp.path(), &u, checks.zip).await {
                return Err(RetryError::Transient {
                    err: e,
                    retry_after: None,
                });
            }

            temp.commit()
                .await
                .map_err(|e| RetryError::Permanent(io_error(e)))?;

            Ok(())
        }
    };

    // `biased` gives cancellation priority when both arms are ready, so a
    // Ctrl-C during the last attempt is not swallowed by a success. Dropping
    // the retry future abandons the in-flight request; the attempt's
    // `TempFile` then removes its partial file as it drops.
    tokio::select! {
        biased;
        () = cancel.cancelled() => Err(DownloadError::Cancelled),
        res = Retry::with_deadline(policy, deadline).run(op) => res,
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
        format!("{:x}  {file}\n", Sha256::digest(body))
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
}
