//! Limits that shape a batch failure report and guard the output filesystem.
//!
//! Process-wide concurrency limits live in [`dd_common::limits`], shared with
//! the Dukascopy downloader; what remains here is Binance-specific reporting
//! and disk-space policy.

/// Maximum number of per-item error details kept in a batch report.
///
/// One systemic outage can fail thousands of pairs or symbols; the first few
/// messages carry the diagnosis, the rest would only bloat the report (and
/// the terminal). Both the pair loop and start-date resolution use the same
/// bound so a failure report never becomes the reason a run is hard to read.
pub(crate) const MAX_BATCH_ERRORS: usize = 20;

/// Headroom a fresh body must leave on the destination filesystem.
///
/// `Content-Length` is a lower bound on what the filesystem will ultimately
/// hold (block rounding, the scratch file during the atomic rename), and an
/// exactly-full volume has no room left for the rename or the next file. The
/// reserve is deliberately small: it must protect the volume without
/// rejecting a legitimate file on a small filesystem.
pub(crate) const DISK_RESERVE_BYTES: u64 = 8 * 1024 * 1024;

/// Free space below which a run warns before it starts downloading.
///
/// A warning, not a failure: only the per-file check knows whether the next
/// body fits, and a batch of tiny files may still complete on a small volume.
pub(crate) const MIN_FREE_BYTES: u64 = 256 * 1024 * 1024;

/// Whether `available` leaves room for `needed` plus [`DISK_RESERVE_BYTES`].
///
/// Pure so the boundary can be tested without a full filesystem.
#[must_use]
pub(crate) const fn has_disk_room(needed: u64, available: u64) -> bool {
    available >= needed.saturating_add(DISK_RESERVE_BYTES)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_reserve_is_required_on_top_of_the_body() {
        assert!(!has_disk_room(10, 10));
        assert!(!has_disk_room(10, DISK_RESERVE_BYTES));
        assert!(has_disk_room(10, DISK_RESERVE_BYTES + 10));
    }

    #[test]
    fn an_overflowing_request_is_not_satisfied_by_a_smaller_filesystem() {
        // `needed + reserve` saturates instead of wrapping, so a huge length
        // can never masquerade as a satisfied requirement.
        assert!(!has_disk_room(u64::MAX, u64::MAX - 1));
    }
}
