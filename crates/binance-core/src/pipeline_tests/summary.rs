//! The machine-readable run summary written to `{source_root}/.cache`.
//!
//! These tests drive the whole pipeline so the document reflects what a real
//! run would write: success, failure and cancellation each get their own
//! status and counters.

use std::path::Path;

use wiremock::ResponseTemplate;

use crate::AppError;
use crate::app::run_with_endpoints;
use crate::cancel::CancelToken;

use super::harness::{KLINE, ZIP, config_for, mock_archive, mock_exchange, mock_fapi};

/// Parse `{dir}/out/binance/.cache/last-run.json`.
fn read_summary(dir: &Path) -> serde_json::Value {
    let path = dir
        .join("out")
        .join("binance")
        .join(".cache")
        .join("last-run.json");
    let bytes = std::fs::read(&path).unwrap_or_else(|error| {
        panic!("could not read {}: {error}", path.display());
    });
    serde_json::from_slice(&bytes).unwrap_or_else(|error| {
        panic!("{} is not valid JSON: {error}", path.display());
    })
}

#[tokio::test]
async fn a_successful_run_writes_a_summary() {
    let (endpoints, server) = mock_exchange().await;
    mock_fapi(
        &server,
        "BTCUSDT",
        ResponseTemplate::new(200).set_body_string(KLINE),
    )
    .await;
    mock_archive(&server, ResponseTemplate::new(200).set_body_bytes(ZIP)).await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = config_for(dir.path(), true);
    run_with_endpoints(&cfg, endpoints, CancelToken::new())
        .await
        .unwrap();

    let summary = read_summary(dir.path());
    assert_eq!(summary["version"], 1);
    assert_eq!(summary["source"], "binance");
    assert_eq!(summary["status"], "ok");
    assert_eq!(summary["cancelled"], false);
    assert_eq!(summary["market"], "futures/um");
    assert_eq!(summary["symbols"], 1);
    assert_eq!(summary["jobs"], 1);
    assert_eq!(summary["totals"]["total"], 1);
    assert_eq!(summary["totals"]["ok"], 1);
    assert_eq!(summary["totals"]["failed"], 0);
    assert_eq!(summary["failed_pairs"], 0);
    assert_eq!(summary["start_date_failures"], 0);
    assert!(
        summary["elapsed_secs"]
            .as_f64()
            .is_some_and(|value| value >= 0.0),
        "elapsed_secs must be a non-negative number: {summary}"
    );
    assert_eq!(summary["errors"].as_array().unwrap().len(), 0);
}

#[tokio::test]
async fn a_failed_run_writes_a_failed_summary() {
    let (endpoints, server) = mock_exchange().await;
    mock_fapi(
        &server,
        "BTCUSDT",
        ResponseTemplate::new(200).set_body_string(KLINE),
    )
    .await;
    // 403 is permanent for an idempotent GET, so the pair fails without
    // burning the retry window.
    mock_archive(&server, ResponseTemplate::new(403)).await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = config_for(dir.path(), true);
    let result = run_with_endpoints(&cfg, endpoints, CancelToken::new()).await;
    assert!(matches!(result, Err(AppError::Data(_))), "got {result:?}");

    let summary = read_summary(dir.path());
    assert_eq!(summary["status"], "failed");
    assert_eq!(summary["cancelled"], false);
    assert_eq!(summary["totals"]["failed"], 1);
    assert_eq!(summary["failed_pairs"], 1);
    assert!(
        !summary["errors"].as_array().unwrap().is_empty(),
        "a failed run must name at least one error: {summary}"
    );
}

#[tokio::test]
async fn a_cancelled_run_writes_a_cancelled_summary() {
    let (endpoints, server) = mock_exchange().await;
    mock_fapi(
        &server,
        "BTCUSDT",
        ResponseTemplate::new(200).set_body_string(KLINE),
    )
    .await;
    mock_archive(
        &server,
        ResponseTemplate::new(200)
            .set_body_bytes(ZIP)
            .set_delay(std::time::Duration::from_secs(30)),
    )
    .await;

    let dir = tempfile::tempdir().unwrap();
    let cfg = config_for(dir.path(), true);
    let cancel = CancelToken::new();
    let signaller = cancel.clone();
    let handle = tokio::spawn(async move { run_with_endpoints(&cfg, endpoints, signaller).await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    cancel.cancel();

    let result = tokio::time::timeout(std::time::Duration::from_secs(10), handle)
        .await
        .expect("cancellation must not wait for the delayed response")
        .unwrap();
    assert!(matches!(result, Err(AppError::Cancelled)), "got {result:?}");

    let summary = read_summary(dir.path());
    assert_eq!(summary["status"], "cancelled");
    assert_eq!(summary["cancelled"], true);
}
