//! Command-line interface: the `-c/--config` argument of the binary.

use clap::Parser;
use std::path::PathBuf;

/// Command-line arguments accepted by the `binance-data-downloader` binary.
///
/// # Examples
///
/// ```text
/// binance-data-downloader -c config.toml
/// ```
#[derive(Debug, Clone, Parser)]
#[command(
    name = "binance-data-downloader",
    long_about = "Command-line arguments accepted by the `binance-data-downloader` binary."
)]
pub struct Cli {
    /// Path to the TOML configuration file.
    #[arg(short = 'c', long = "config")]
    pub config: PathBuf,
    /// Validate every downloaded archive as a readable zip.
    ///
    /// Off by default: the magic-byte and content-length checks already reject
    /// truncated bodies and HTML error pages.
    #[arg(long = "verify")]
    pub verify: bool,
    /// Skip the `.CHECKSUM` sha256 verification.
    ///
    /// Verification is on by default; every archive Binance publishes has a
    /// sidecar and its digest is computed while the body streams.
    #[arg(long = "no-checksum")]
    pub no_checksum: bool,
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[test]
    fn parses_config_flag() {
        let cli = Cli::try_parse_from(["app", "-c", "foo.toml"]).unwrap();
        assert_eq!(cli.config.to_str().unwrap(), "foo.toml");
    }

    #[test]
    fn checksum_verification_is_on_by_default() {
        let cli = Cli::try_parse_from(["app", "-c", "foo.toml"]).unwrap();
        assert!(!cli.no_checksum);
        assert!(!cli.verify);
    }

    #[test]
    fn parses_no_checksum_flag() {
        let cli = Cli::try_parse_from(["app", "-c", "foo.toml", "--no-checksum"]).unwrap();
        assert!(cli.no_checksum);
    }

    #[test]
    fn parses_long_config_flag() {
        let cli = Cli::try_parse_from(["app", "--config", "bar.toml"]).unwrap();
        assert_eq!(cli.config.to_str().unwrap(), "bar.toml");
    }

    #[test]
    fn missing_config_flag_is_rejected() {
        assert!(Cli::try_parse_from(["app"]).is_err());
    }

    #[test]
    fn help_is_available() {
        let err = Cli::try_parse_from(["app", "--help"]).unwrap_err();
        assert_eq!(err.kind(), clap::error::ErrorKind::DisplayHelp);
    }

    #[test]
    fn an_unknown_flag_is_rejected() {
        assert!(Cli::try_parse_from(["app", "-c", "x.toml", "--nope"]).is_err());
    }
}
