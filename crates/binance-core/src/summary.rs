//! Machine-readable run summary: `{source_root}/.cache/last-run.json`.
//!
//! The tracing output is for humans; this document is for cron, monitoring and
//! alerting, where parsing a log line is brittle. One summary is written per
//! run, after the batch and its failure report are final, and doubles as the
//! run's manifest: what was requested, what happened, and why it failed.
//!
//! The document is replaced atomically through `dd_common::transfer::TempFile`
//! (scratch file, `fsync`, `rename`), so a reader never sees a half-written
//! JSON file. It is written only after `prepare` acquires the source-directory
//! lock: a second run that fails on the lock must not overwrite the summary of
//! the run that holds it.

use std::path::PathBuf;
use std::time::{Duration, Instant};

use chrono::{DateTime, Utc};
use serde::Serialize;

use crate::config::Config;
use crate::download::PairBatchSummary;
use crate::prepare::PreparedRun;
use crate::start_dates::StartDateResolution;

/// On-disk schema version. Bumped when a field changes meaning or disappears.
const SUMMARY_VERSION: u32 = 1;

/// File name below `{source_root}/.cache`.
const SUMMARY_FILE: &str = "last-run.json";

/// The run's outcome, in the same terms as the exit code.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunStatus {
    /// Every requested pair finished without a failure.
    Ok,
    /// At least one symbol or pair failed, or the 404 rules failed the run.
    Failed,
    /// The run was interrupted by SIGINT/SIGTERM before it finished.
    Cancelled,
}

/// Download totals, mirroring [`crate::download::DownloadStats`].
#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct RunTotals {
    /// Tasks planned across the pairs that ran.
    pub(crate) total: usize,
    /// Files that landed on disk.
    pub(crate) ok: usize,
    /// Files the server did not have (404); tolerated by design.
    pub(crate) not_found: usize,
    /// Files that failed with an error.
    pub(crate) failed: usize,
    /// Files abandoned because the run was cancelled.
    pub(crate) cancelled: usize,
}

/// The JSON document written to `{source_root}/.cache/last-run.json`.
#[derive(Debug, Serialize)]
pub(crate) struct RunSummary {
    /// Schema version of this document.
    pub(crate) version: u32,
    /// Downloader that wrote it (`binance` today).
    pub(crate) source: &'static str,
    /// Outcome, matching the process exit code.
    pub(crate) status: RunStatus,
    /// Whether the cancellation token fired, even if the run also failed.
    pub(crate) cancelled: bool,
    /// Wall-clock start of the pipeline (config load included).
    pub(crate) started_at: DateTime<Utc>,
    /// Wall-clock end of the pipeline.
    pub(crate) finished_at: DateTime<Utc>,
    /// Total pipeline duration in seconds.
    pub(crate) elapsed_secs: f64,
    /// Archive market (`spot`, `futures/um`, `futures/cm`).
    pub(crate) market: String,
    /// Configured shared data root.
    pub(crate) output_dir: String,
    /// Directory this downloader owns (`{output_dir}/binance`).
    pub(crate) source_root: String,
    /// Number of symbols in the batch.
    pub(crate) symbols: usize,
    /// Number of dataset jobs per symbol.
    pub(crate) jobs: usize,
    /// Download totals.
    pub(crate) totals: RunTotals,
    /// Share of completed files the server did not have, in percent.
    pub(crate) not_found_pct: f64,
    /// Pairs that ended in failure.
    pub(crate) failed_pairs: usize,
    /// Symbols whose start date could not be resolved.
    pub(crate) start_date_failures: usize,
    /// `(symbol, job)` pairs that fell back to `config.start`.
    pub(crate) degraded: Vec<String>,
    /// Whether the consecutive-pair breaker stopped the batch.
    pub(crate) aborted_early: bool,
    /// Whether `errors` omits some failures (both sources cap their details).
    pub(crate) errors_truncated: bool,
    /// Failure details, already capped by the producers.
    pub(crate) errors: Vec<String>,
}

/// Wall-clock and monotonic start of a run.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RunTiming {
    started_at: DateTime<Utc>,
    started: Instant,
}

impl RunTiming {
    /// Capture the start of the pipeline.
    pub(crate) fn start() -> Self {
        Self {
            started_at: Utc::now(),
            started: Instant::now(),
        }
    }

    /// Time since [`Self::start`].
    pub(crate) fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }
}

impl RunSummary {
    /// Build the document from the batch's final state.
    pub(crate) fn new(
        prepared: &PreparedRun,
        cfg: &Config,
        resolution: &StartDateResolution,
        batch: &PairBatchSummary,
        status: RunStatus,
        timing: RunTiming,
    ) -> Self {
        let totals = batch.totals;
        let elapsed = timing.elapsed();
        let mut errors = resolution.errors.clone();
        errors.extend(batch.errors.iter().cloned());
        let failures = resolution.failed.len().saturating_add(batch.failed_pairs);

        Self {
            version: SUMMARY_VERSION,
            source: "binance",
            status,
            cancelled: prepared.cancel.is_cancelled(),
            started_at: timing.started_at,
            finished_at: timing.started_at
                + chrono::Duration::from_std(elapsed).unwrap_or(chrono::Duration::zero()),
            elapsed_secs: elapsed.as_secs_f64(),
            market: cfg.market().to_string(),
            output_dir: cfg.output_dir().display().to_string(),
            source_root: cfg.source_root().display().to_string(),
            symbols: prepared.symbols.len(),
            jobs: prepared.jobs.len(),
            totals: RunTotals {
                total: totals.total,
                ok: totals.ok,
                not_found: totals.not_found,
                failed: totals.failed,
                cancelled: totals.cancelled,
            },
            not_found_pct: totals.not_found_pct(),
            failed_pairs: batch.failed_pairs,
            start_date_failures: resolution.failed.len(),
            degraded: degraded_pairs(resolution),
            aborted_early: batch.aborted_early,
            errors_truncated: failures > errors.len(),
            errors,
        }
    }
}

/// `(symbol, job)` pairs that fell back to `config.start`, sorted.
pub(crate) fn degraded_pairs(resolution: &StartDateResolution) -> Vec<String> {
    resolution
        .degraded()
        .iter()
        .map(|(symbol, job, start)| format!("{symbol}/{job}@{start}"))
        .collect()
}

/// Write the summary below `{source_root}/.cache`.
///
/// Returns the path written. The caller decides whether a failed write is
/// worth surfacing: it never changes the run's exit code, because the
/// download itself already succeeded or failed on its own terms.
///
/// # Errors
///
/// Returns a rendered error when the document cannot be serialized or the
/// atomic transfer fails (directory creation, scratch write, fsync, rename).
pub(crate) async fn write(cfg: &Config, summary: &RunSummary) -> Result<PathBuf, String> {
    let dest = cfg.source_root().join(".cache").join(SUMMARY_FILE);
    let document = serde_json::to_vec_pretty(summary)
        .map_err(|error| format!("cannot serialize the run summary: {error}"))?;
    let mut temp = dd_common::transfer::TempFile::create(&dest)
        .await
        .map_err(|error| error.to_string())?;
    temp.write(&document)
        .await
        .map_err(|error| error.to_string())?;
    temp.commit().await.map_err(|error| error.to_string())?;
    Ok(dest)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_names_are_snake_case() {
        assert_eq!(serde_json::to_string(&RunStatus::Ok).unwrap(), "\"ok\"");
        assert_eq!(
            serde_json::to_string(&RunStatus::Failed).unwrap(),
            "\"failed\""
        );
        assert_eq!(
            serde_json::to_string(&RunStatus::Cancelled).unwrap(),
            "\"cancelled\""
        );
    }
}
