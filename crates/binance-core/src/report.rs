//! Step 5: decide the run's outcome, build the failure report and the summary.
//!
//! Cancellation is a distinct outcome, not a data failure: the run did not
//! deliver the requested window, so it exits non-zero (the same rule the
//! Dukascopy downloader uses), but the files that did land stay valid and a
//! re-run resumes from them.

use crate::AppError;
use crate::config::Config;
use crate::download::{MAX_CONSECUTIVE_PAIR_FAILURES, PairBatchSummary};
use crate::error::FailureReport;
use crate::prepare::PreparedRun;
use crate::start_dates::StartDateResolution;
use crate::summary::{RunStatus, RunSummary, RunTiming, degraded_pairs};

/// A finished run: the document to write and the result to return.
pub(crate) struct RunReport {
    /// Machine-readable summary of the run.
    pub(crate) summary: RunSummary,
    /// What the pipeline returns to its caller.
    pub(crate) result: Result<(), AppError>,
}

/// Turn the collected statistics into an exit status and a summary.
///
/// A configured not-found threshold does turn excessive 404s into a failure,
/// unless the run was cancelled before the sample was complete. A run that
/// downloaded nothing because every requested file was missing fails
/// regardless of the threshold: reporting success would claim coverage the run
/// does not have. A cancelled run that has no other failure returns
/// [`AppError::Cancelled`]: the caller asked for the window and did not get
/// all of it, so an automation that only looks at the exit code must not treat
/// the run as complete.
///
/// # Errors
///
/// The returned [`RunReport::result`] is [`AppError::Data`] when start-date
/// resolution or one or more pairs failed, when every requested file was
/// missing, or when the not-found share reached the configured threshold. It
/// is [`AppError::Cancelled`] when the only reason the run is incomplete is
/// SIGINT/SIGTERM.
pub(crate) fn finish(
    prepared: &PreparedRun,
    cfg: &Config,
    resolution: &StartDateResolution,
    batch: &PairBatchSummary,
    timing: RunTiming,
) -> RunReport {
    let totals = batch.totals;
    let failed_pairs = batch.failed_pairs;
    let mut errors = resolution.errors.clone();
    errors.extend(batch.errors.iter().cloned());

    if totals.not_found > 0 {
        // 404s are tolerated by design and never change the exit code; they are
        // surfaced here so an unexpectedly high ratio is still visible.
        tracing::warn!(
            not_found = totals.not_found,
            total = totals.total,
            done = totals.done(),
            pct = totals.not_found_pct(),
            "files not found on the server (404, expected for edge dates; investigate if unexpected)",
        );
    }

    // A degraded (symbol, job) is NOT a failure: the run continued from
    // `config.start`. It is called out explicitly so partial coverage is never
    // mistaken for a clean result.
    let degraded = degraded_pairs(resolution);
    if !degraded.is_empty() {
        tracing::warn!(
            count = degraded.len(),
            detail = degraded.join(", "),
            "start-date lookup failed for these symbol/job pairs; fell back to config \
             start — their earliest days may be missing",
        );
    }

    let cancelled = prepared.cancel.is_cancelled();
    let total_failures = resolution.failed.len() + failed_pairs;
    // A configured not-found threshold turns "too many files were missing"
    // into a failure, so a partially-covered archive cannot pass unnoticed.
    // A pair cancelled midway has only a partial sample: applying the threshold
    // to it would turn Ctrl-C into a data failure just because some early dates
    // were 404. Completed pairs still use their full sample.
    let partial_cancelled = cancelled && totals.done() < totals.total;
    // "Every requested file was missing" is unambiguous at any sample size:
    // the run did not deliver the window, so it must not exit successfully.
    // A partial sample from a cancelled run is exempt for the same reason the
    // threshold is: Ctrl-C is not a coverage verdict.
    let all_not_found = !partial_cancelled
        && totals.done() > 0
        && totals.failed == 0
        && totals.not_found == totals.done();
    let not_found_pct = totals.not_found_pct();
    let too_many_not_found = !partial_cancelled
        && !all_not_found
        && cfg
            .not_found_pct_threshold()
            .is_some_and(|threshold| not_found_pct >= threshold);

    if total_failures == 0 && !too_many_not_found && !all_not_found {
        let result = if cancelled {
            tracing::info!(
                ok = totals.ok,
                not_found = totals.not_found,
                failed = totals.failed,
                cancelled = totals.cancelled,
                "batch download stopped",
            );
            tracing::warn!("run cancelled by user; rerun to resume where it stopped");
            Err(AppError::Cancelled)
        } else {
            tracing::info!(
                ok = totals.ok,
                not_found = totals.not_found,
                failed = totals.failed,
                cancelled = totals.cancelled,
                "batch download complete",
            );
            Ok(())
        };
        let status = if cancelled {
            RunStatus::Cancelled
        } else {
            RunStatus::Ok
        };
        return RunReport {
            summary: RunSummary::new(prepared, cfg, resolution, batch, status, timing),
            result,
        };
    }

    if all_not_found {
        tracing::error!(
            not_found = totals.not_found,
            total = totals.total,
            "every requested file was missing from the server",
        );
    }
    tracing::error!(
        symbols = resolution.failed.len(),
        pairs = failed_pairs,
        "batch download completed with errors",
    );
    let mut causes = Vec::new();
    if !resolution.failed.is_empty() {
        causes.push(format!(
            "{} symbol(s) failed start-date resolution",
            resolution.failed.len()
        ));
    }
    if failed_pairs > 0 {
        causes.push(format!("{failed_pairs} pair(s) failed"));
    }
    if all_not_found {
        causes.push(format!(
            "every requested file was missing ({} not found, 0 downloaded)",
            totals.not_found
        ));
    }
    if too_many_not_found {
        causes.push(format!(
            "not-found share {not_found_pct:.1}% reached the configured threshold of {:.1}%",
            cfg.not_found_pct_threshold().unwrap_or_default()
        ));
    }
    let listed_errors = errors.len();
    let mut report = FailureReport::new(causes.join("; ")).with_details(errors);
    if listed_errors < total_failures {
        report = report.with_note("(additional failures not listed)");
    }
    if batch.aborted_early {
        report = report.with_note(format!(
            "(aborted early after {MAX_CONSECUTIVE_PAIR_FAILURES} consecutive pair failures; rerun later to resume)"
        ));
    }
    RunReport {
        summary: RunSummary::new(prepared, cfg, resolution, batch, RunStatus::Failed, timing),
        result: Err(AppError::Data(report)),
    }
}
