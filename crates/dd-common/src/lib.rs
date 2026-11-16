//! Shared infrastructure for the market-data downloaders.
//!
//! This crate is deliberately free of domain nouns: no symbols, timeframes,
//! markets or datasets. It owns the parts of a downloader that are the same
//! whatever the feed is:
//!
//! - [`retry`] — a retry budget with an absolute deadline and `Retry-After`,
//! - [`http`] — client construction and status classification,
//! - [`transfer`] — two-phase atomic streaming to disk,
//! - [`scan`] — an output-tree scan with scratch cleanup,
//! - [`disk`] — free space on the filesystem a download writes to,
//! - [`limits`] — concurrency capped by the process descriptor limit,
//! - [`lock`] — a single-instance run lock,
//! - [`signal`] — termination-signal handling,
//! - [`config`] — TOML loading with the path attached,
//! - [`time`] — UTC calendar helpers.
//!
//! Each downloader keeps its own configuration schema, URL layout, payload
//! validation and failure policy; those are business decisions, not
//! infrastructure.

pub mod config;
pub mod disk;
pub mod http;
pub mod limits;
pub mod lock;
pub mod retry;
pub mod scan;
pub mod signal;
pub mod time;
pub mod transfer;
