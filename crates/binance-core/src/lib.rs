//! Binance public data archive downloader for spot, USDⓈ-M and COIN-M.
//!
//! Downloads any of the eleven archive datasets (aggTrades, trades, klines,
//! bookDepth, bookTicker, fundingRate, liquidationSnapshot, metrics and the
//! three futures price-kline families) and saves the zip files in a tree that
//! mirrors the web page path exactly.
//!
//! The crate is internal and never published (see
//! `docs/adr/0004-internal-crates.md`). User-facing documentation lives under
//! `docs/binance/`; this crate only documents its own modules.
//!
//! Module layout: `app` is the five-step pipeline — `config`, `prepare`,
//! `start_dates`, `download` and `report`; `summary` writes the
//! machine-readable run document; supporting modules are `cache`,
//! `cancel`, `dataset`, `endpoints`, `error`, `limits` and `verify`. Retry,
//! HTTP, scanning, locking, process limits and signal handling come from
//! `dd-common`. The
//! `binance-data-verify` binary lives in the `data-downloader-cli` package
//! and shares [`verify_zip`] with the download pipeline.
//!
//! The modules are an implementation detail; the public surface is [`run`],
//! [`run_with_options`], [`RunOptions`], [`verify_zip`], [`AppError`] and
//! [`FailureReport`].

mod app;
mod cache;
mod cancel;
mod config;
mod dataset;
mod download;
mod endpoints;
mod error;
mod limits;
mod prepare;
mod report;
mod start_dates;
mod summary;
mod verify;

#[cfg(test)]
mod pipeline_tests;

pub use app::{RunOptions, run, run_with_options};
pub use error::{AppError, FailureReport};
pub use verify::verify_zip;
