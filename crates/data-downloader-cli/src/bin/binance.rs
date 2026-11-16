//! Binary entry point for `binance-data-downloader`.
//!
//! Initializes tracing, parses command-line arguments, then runs the
//! full download pipeline with the provided TOML configuration.

use anyhow::Context;
use clap::Parser;
use data_downloader_cli::binance::Cli;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    data_downloader_cli::telemetry::init()?;

    let cli = Cli::parse();
    let options = binance_core::RunOptions::new()
        .with_verify(cli.verify)
        .with_checksum(!cli.no_checksum);
    binance_core::run_with_options(&cli.config, &options)
        .await
        .context("binance-data-downloader run failed")?;
    Ok(())
}
