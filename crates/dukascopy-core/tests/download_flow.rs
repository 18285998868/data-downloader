//! End-to-end download flow against a mock server, through the public API.
//!
//! Scope: only the paths that terminate promptly. A 5xx answer is *not*
//! covered here — the public `download_to_file` retries under the production
//! backoff budget (120s), which would stall the suite. The 5xx path is
//! covered by the unit tests in `src/app/download/`, where the backoff
//! policy can be injected.

use std::path::PathBuf;

use dukascopy_core::config::{BucketKey, Symbol, Timeframe};
use dukascopy_core::{DownloadGate, DownloadTask};
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const URL_PATH: &str = "/datafeed/EURUSD/2025/05/BID_candles_hour_1.bi5";

#[expect(
    clippy::unwrap_used,
    reason = "test fixture: the symbol and date are fixed valid values"
)]
fn task(server: &MockServer, dest: PathBuf) -> DownloadTask {
    DownloadTask::new(
        format!("{}{URL_PATH}", server.uri()),
        dest,
        Symbol::new("EURUSD").unwrap(),
        BucketKey::new(
            Timeframe::H1,
            chrono::NaiveDate::from_ymd_opt(2025, 6, 15).unwrap(),
        ),
    )
}

/// A structurally valid `.bi5` body: 13-byte LZMA-alone header plus data.
fn lzma_body() -> Vec<u8> {
    let mut body = vec![0x5d, 0x00, 0x00, 0x80, 0x00];
    body.extend_from_slice(&[0u8; 8]);
    body.extend_from_slice(b"payload");
    body
}

/// The scratch file a download writes before its atomic rename.
fn tmp_path(dest: &std::path::Path) -> PathBuf {
    dd_common::transfer::temp_path_for(dest)
}

async fn server_returning(resp: ResponseTemplate) -> MockServer {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .respond_with(resp)
        .mount(&server)
        .await;
    server
}

#[tokio::test]
async fn a_successful_download_lands_at_its_destination() {
    let server = server_returning(ResponseTemplate::new(200).set_body_bytes(lzma_body())).await;
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("EURUSD/2025/05/BID_candles_hour_1.bi5");

    dukascopy_core::app::download::stream::download_to_file(
        &reqwest::Client::new(),
        &task(&server, dest.clone()),
    )
    .await
    .unwrap();

    assert_eq!(std::fs::read(&dest).unwrap(), lzma_body());
    assert!(
        !tmp_path(&dest).exists(),
        "the scratch file must be renamed away"
    );
}

#[tokio::test]
async fn a_missing_file_is_reported_and_leaves_no_trace() {
    let server = server_returning(ResponseTemplate::new(404)).await;
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("EURUSD/2025/05/BID_candles_hour_1.bi5");

    let err = dukascopy_core::app::download::stream::download_to_file(
        &reqwest::Client::new(),
        &task(&server, dest.clone()),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, dukascopy_core::AppError::NotFound { .. }),
        "{err:?}"
    );
    assert!(!dest.exists(), "a 404 must not create the destination file");
    assert!(
        !tmp_path(&dest).exists(),
        "a 404 must not leave a scratch file behind"
    );
}

/// A batch that downloaded nothing is an unavailable range, not a success:
/// a single-file batch is too small for the ratio check, but "nothing at
/// all" is unambiguous.
#[tokio::test]
async fn a_batch_of_only_404s_is_an_unavailable_range() {
    let server = server_returning(ResponseTemplate::new(404)).await;
    let dir = tempfile::tempdir().unwrap();
    let tasks = vec![task(&server, dir.path().join("a/BID_candles_hour_1.bi5"))];

    let gate = DownloadGate::new(std::num::NonZeroUsize::new(4).unwrap());
    let err = dukascopy_core::app::download::run_downloads(&reqwest::Client::new(), tasks, &gate)
        .await
        .unwrap_err();

    assert!(
        matches!(err, dukascopy_core::AppError::RangeUnavailable { .. }),
        "{err:?}"
    );
}

/// A 200 with an empty body must not be committed to the cache.
#[tokio::test]
async fn an_empty_200_body_is_not_committed() {
    let server = server_returning(ResponseTemplate::new(200)).await;
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("EURUSD/2025/05/BID_candles_hour_1.bi5");

    let err = dukascopy_core::app::download::stream::download_to_file(
        &reqwest::Client::new(),
        &task(&server, dest.clone()),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, dukascopy_core::AppError::DownloadFailed { .. }),
        "{err:?}"
    );
    assert!(!dest.exists(), "an empty payload must not be committed");
    assert!(!tmp_path(&dest).exists(), "no scratch file may be left");
}

/// A 200 that is not an LZMA container must not be committed, and retrying
/// the same URL cannot help.
#[tokio::test]
async fn a_non_lzma_200_is_not_committed() {
    let server =
        server_returning(ResponseTemplate::new(200).set_body_bytes(b"<html>error</html>")).await;
    let dir = tempfile::tempdir().unwrap();
    let dest = dir.path().join("EURUSD/2025/05/BID_candles_hour_1.bi5");

    let err = dukascopy_core::app::download::stream::download_to_file(
        &reqwest::Client::new(),
        &task(&server, dest.clone()),
    )
    .await
    .unwrap_err();

    assert!(
        matches!(err, dukascopy_core::AppError::DownloadFailed { .. }),
        "{err:?}"
    );
    assert!(!dest.exists());
    assert!(!tmp_path(&dest).exists(), "no scratch file may be left");
}

#[tokio::test]
async fn a_batch_mixes_success_and_not_found() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/ok.bi5"))
        .respond_with(ResponseTemplate::new(200).set_body_bytes(lzma_body()))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/missing.bi5"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;

    let dir = tempfile::tempdir().unwrap();
    let make = |name: &str| {
        DownloadTask::new(
            format!("{}/{name}", server.uri()),
            dir.path().join(name),
            Symbol::new("EURUSD").unwrap(),
            BucketKey::new(
                Timeframe::H1,
                chrono::NaiveDate::from_ymd_opt(2025, 6, 15).unwrap(),
            ),
        )
    };
    let tasks = vec![make("ok.bi5"), make("missing.bi5")];

    let gate = DownloadGate::new(std::num::NonZeroUsize::new(4).unwrap());
    let stats = dukascopy_core::app::download::run_downloads(&reqwest::Client::new(), tasks, &gate)
        .await
        .unwrap();

    assert_eq!(stats.ok(), 1);
    assert_eq!(stats.not_found(), 1);
    assert_eq!(stats.failed(), 0);
    assert_eq!(
        std::fs::read(dir.path().join("ok.bi5")).unwrap(),
        lzma_body()
    );
}
