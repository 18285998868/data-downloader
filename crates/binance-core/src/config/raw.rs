//! Raw TOML schema and defaults.
//!
//! These types only describe the file. Semantic checks, normalization and the
//! expansion into concrete jobs live in [`super::validate`]; business code only
//! ever sees [`super::Config`].

use std::path::PathBuf;

use serde::Deserialize;

use crate::dataset::{DatasetKind, Interval, Market, Period};

/// One `[[dataset]]` entry.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawDataset {
    /// Dataset family, e.g. `klines` or `fundingRate`.
    #[serde(rename = "type")]
    pub(crate) kind: DatasetKind,
    /// Archive cadences to download.
    pub(crate) periods: Vec<Period>,
    /// Kline intervals; required for K-line datasets, forbidden otherwise.
    #[serde(default)]
    pub(crate) intervals: Vec<Interval>,
}

/// Optional `[http]` table: timeouts of the shared client.
///
/// The whole-request cap defaults to zero (no cap) because a multi-gigabyte
/// monthly archive can legitimately take longer than any fixed budget; the
/// read timeout still turns a stalled connection into a retry.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
// The three TOML keys intentionally share the `_timeout_secs` suffix so the
// table reads as one unit; renaming them would break that contract.
#[allow(clippy::struct_field_names)]
pub(crate) struct RawHttp {
    /// TCP/TLS handshake budget, in seconds.
    #[serde(default = "default_connect_timeout_secs")]
    pub(crate) connect_timeout_secs: u64,
    /// Per-read idle budget, in seconds; `0` disables it.
    #[serde(default = "default_read_timeout_secs")]
    pub(crate) read_timeout_secs: u64,
    /// Whole-request budget, in seconds; `0` means no cap.
    #[serde(default)]
    pub(crate) request_timeout_secs: u64,
}

impl Default for RawHttp {
    fn default() -> Self {
        Self {
            connect_timeout_secs: default_connect_timeout_secs(),
            read_timeout_secs: default_read_timeout_secs(),
            request_timeout_secs: 0,
        }
    }
}

fn default_connect_timeout_secs() -> u64 {
    10
}

fn default_read_timeout_secs() -> u64 {
    60
}

/// Application configuration as written in TOML.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RawConfig {
    /// Market path: `spot`, `futures/um` or `futures/cm`.
    pub(crate) market: Market,
    /// Symbols as the user wrote them; validation uppercases and deduplicates
    /// them, but the raw spelling is kept here so errors can quote it.
    pub(crate) symbol: Vec<String>,
    /// Optional inclusive start date override.
    #[serde(default)]
    pub(crate) start: Option<chrono::NaiveDate>,
    /// Optional inclusive end date override.
    #[serde(default)]
    pub(crate) end: Option<chrono::NaiveDate>,
    /// Shared data root; this downloader appends `binance/`.
    #[serde(default = "default_output_dir")]
    pub(crate) output_dir: PathBuf,
    /// Maximum concurrent downloads.
    #[serde(default = "default_concurrency")]
    pub(crate) concurrency: usize,
    /// Optional threshold on the share of files the server did not have, in
    /// percent (`0 < t ≤ 100`).
    #[serde(default)]
    pub(crate) not_found_pct_threshold: Option<f64>,
    /// HTTP client timeouts.
    #[serde(default)]
    pub(crate) http: RawHttp,
    /// Dataset entries to download.
    pub(crate) dataset: Vec<RawDataset>,
}

fn default_output_dir() -> PathBuf {
    PathBuf::from("data")
}

fn default_concurrency() -> usize {
    64
}
