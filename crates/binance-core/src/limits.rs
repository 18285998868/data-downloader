//! Limits that shape a batch failure report.
//!
//! Process-wide concurrency limits live in [`dd_common::limits`], shared with
//! the Dukascopy downloader; what remains here is Binance-specific reporting.

/// Maximum number of per-item error details kept in a batch report.
///
/// One systemic outage can fail thousands of pairs or symbols; the first few
/// messages carry the diagnosis, the rest would only bloat the report (and
/// the terminal). Both the pair loop and start-date resolution use the same
/// bound so a failure report never becomes the reason a run is hard to read.
pub(crate) const MAX_BATCH_ERRORS: usize = 20;
