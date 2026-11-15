//! Tracing initialisation shared by the downloader binaries.

use anyhow::Result;
use tracing_subscriber::EnvFilter;

/// Install the global tracing subscriber.
///
/// `RUST_LOG` wins when it is set; otherwise the level defaults to `info`.
/// `try_init` keeps a second initialisation (embedded use, tests) from
/// panicking.
///
/// # Errors
///
/// Returns an error when a subscriber is already installed.
pub fn init() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .try_init()
        .map_err(|e| anyhow::anyhow!("failed to initialize tracing: {e}"))
}
