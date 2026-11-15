//! Library surface of the `data-downloader-cli` package.
//!
//! The three binaries are thin wrappers around this library: they parse
//! arguments, call one function, render the result and map it to an exit code.
//! Everything that can be tested without spawning a process lives here.
//!
//! [`verify`] walks an existing Binance output tree and validates every
//! archive, for the case where files were copied, restored from a backup, or
//! written by an older build.

pub mod binance;
pub mod dukascopy;
pub mod telemetry;
pub mod verify;
