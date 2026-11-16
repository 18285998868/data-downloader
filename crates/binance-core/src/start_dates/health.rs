//! Per-run health of one start-date source.
//!
//! A dead source is not a per-symbol problem. When the market API or the
//! bucket listing is unreachable, every symbol burns its own retry window and
//! a large symbol list spends hours learning the same fact. After a couple of
//! consecutive exhausted lookups, later lookups fail immediately instead of
//! touching the network. Any success closes the circuit again, so a partial
//! outage or a rate limit only suspends the source while it is actually
//! failing.
//!
//! Only source-level failures count ([`StartDateError::counts_towards_circuit`]):
//! an unknown symbol or an unparseable body is a property of one lookup and
//! must not close the source for every other symbol.

use std::sync::atomic::{AtomicU32, Ordering};

use super::StartDateError;

/// Consecutive exhausted lookups that declare a source unavailable.
const FAILURE_THRESHOLD: u32 = 2;

/// Health of one start-date source, shared by every concurrent lookup.
#[derive(Debug)]
pub(crate) struct SourceHealth {
    source: &'static str,
    consecutive_failures: AtomicU32,
}

impl SourceHealth {
    /// A closed circuit for `source` (a human-readable name).
    pub(crate) const fn new(source: &'static str) -> Self {
        Self {
            source,
            consecutive_failures: AtomicU32::new(0),
        }
    }

    /// Whether the source is unavailable for this run.
    pub(crate) fn is_open(&self) -> bool {
        self.consecutive_failures.load(Ordering::Relaxed) >= FAILURE_THRESHOLD
    }

    /// The error a lookup returns without touching the network.
    pub(crate) fn unavailable(&self) -> StartDateError {
        StartDateError::Unavailable { name: self.source }
    }

    /// Record a successful lookup; closes the circuit.
    pub(crate) fn record_success(&self) {
        let previous = self.consecutive_failures.swap(0, Ordering::Relaxed);
        if previous >= FAILURE_THRESHOLD {
            tracing::info!(
                source = self.source,
                "start-date source answered again; circuit closed",
            );
        }
    }

    /// Record a source-level failure; opens the circuit at the threshold.
    ///
    /// Concurrent lookups may overshoot the threshold (they are already in
    /// flight), but the transition is logged once and every later lookup
    /// fails fast.
    pub(crate) fn record_failure(&self) {
        let previous = self.consecutive_failures.fetch_add(1, Ordering::Relaxed);
        if previous + 1 == FAILURE_THRESHOLD {
            tracing::warn!(
                source = self.source,
                failures = previous + 1,
                "start-date source unavailable; skipping further lookups for this run",
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn health() -> SourceHealth {
        SourceHealth::new("test source")
    }

    #[test]
    fn a_fresh_source_is_closed() {
        assert!(!health().is_open());
    }

    #[test]
    fn one_failure_is_not_enough_to_open() {
        let health = health();
        health.record_failure();
        assert!(!health.is_open());
    }

    #[test]
    fn the_threshold_opens_the_circuit() {
        let health = health();
        health.record_failure();
        health.record_failure();
        assert!(health.is_open());
    }

    #[test]
    fn a_success_closes_the_circuit_and_resets_the_counter() {
        let health = health();
        health.record_failure();
        health.record_failure();
        assert!(health.is_open());
        health.record_success();
        assert!(!health.is_open());
        // One later failure must not re-open immediately.
        health.record_failure();
        assert!(!health.is_open());
    }

    #[test]
    fn the_fast_fail_error_names_the_source() {
        let err = health().unavailable();
        assert!(matches!(
            err,
            StartDateError::Unavailable { name } if name == "test source"
        ));
        assert!(err.to_string().contains("test source"), "{err}");
    }
}
