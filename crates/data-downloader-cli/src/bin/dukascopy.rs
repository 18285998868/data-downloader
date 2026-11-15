//! Binary entry point for `dukascopy-data-downloader`.
//!
//! Initializes tracing, parses command-line arguments, then runs the
//! full download pipeline with the provided TOML configuration.

use anyhow::Context;
use clap::Parser;
use data_downloader_cli::dukascopy::Cli;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    data_downloader_cli::telemetry::init()?;

    let cli = Cli::parse();
    let opts = dukascopy_core::DownloadOptions::new().with_allow_missing(cli.allow_missing);
    dukascopy_core::run_with(&cli.config, &opts)
        .await
        .context("dukascopy-data-downloader run failed")?;
    Ok(())
}
