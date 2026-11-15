//! Configuration file loading.
//!
//! Only the file mechanics are shared: read the text, parse it as TOML, and
//! report the path exactly once. Each downloader keeps its own schema,
//! defaults and validation.

use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;

/// A configuration file that could not be read or parsed.
#[derive(Debug)]
pub struct ConfigError {
    path: PathBuf,
    message: String,
}

impl ConfigError {
    fn new(path: &Path, message: impl Into<String>) -> Self {
        Self {
            path: path.to_path_buf(),
            message: message.into(),
        }
    }

    /// Path of the configuration file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Human-readable reason, without the path prefix.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// Split into path and reason.
    #[must_use]
    pub fn into_parts(self) -> (PathBuf, String) {
        (self.path, self.message)
    }
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.path.display(), self.message)
    }
}

impl std::error::Error for ConfigError {}

/// Read and parse a TOML configuration file.
///
/// # Errors
///
/// Returns [`ConfigError`] when the file cannot be read, the TOML is invalid,
/// or a field does not match the schema.
pub async fn load<T: DeserializeOwned>(path: &Path) -> Result<T, ConfigError> {
    let raw = tokio::fs::read_to_string(path)
        .await
        .map_err(|error| ConfigError::new(path, error.to_string()))?;
    parse(&raw, path)
}

/// Blocking variant of [`load`], for callers already on a dedicated thread.
///
/// # Errors
///
/// Same as [`load`].
pub fn load_blocking<T: DeserializeOwned>(path: &Path) -> Result<T, ConfigError> {
    let raw =
        std::fs::read_to_string(path).map_err(|error| ConfigError::new(path, error.to_string()))?;
    parse(&raw, path)
}

fn parse<T: DeserializeOwned>(raw: &str, path: &Path) -> Result<T, ConfigError> {
    toml::from_str(raw).map_err(|error| ConfigError::new(path, error.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;

    #[derive(Debug, Deserialize, PartialEq)]
    struct Fixture {
        name: String,
    }

    #[tokio::test]
    async fn a_valid_file_is_parsed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ok.toml");
        std::fs::write(&path, "name = \"x\"").unwrap();
        let fixture: Fixture = load(&path).await.unwrap();
        assert_eq!(fixture, Fixture { name: "x".into() });
    }

    #[tokio::test]
    async fn a_missing_file_names_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.toml");
        let err = load::<Fixture>(&path).await.unwrap_err();
        assert_eq!(err.path(), path);
        assert!(err.to_string().starts_with(&path.display().to_string()));
    }

    #[tokio::test]
    async fn invalid_toml_names_the_path_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bad.toml");
        std::fs::write(&path, "name = [").unwrap();
        let err = load::<Fixture>(&path).await.unwrap_err();
        assert!(err.message().contains("TOML parse error"), "{err}");
        assert_eq!(
            err.to_string().matches(&path.display().to_string()).count(),
            1
        );
    }

    #[test]
    fn blocking_load_reads_the_same_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ok.toml");
        std::fs::write(&path, "name = \"y\"").unwrap();
        let fixture: Fixture = load_blocking(&path).unwrap();
        assert_eq!(fixture.name, "y");
    }
}
