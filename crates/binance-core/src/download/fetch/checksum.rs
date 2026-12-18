//! The `.CHECKSUM` sidecar Binance publishes next to every archive.
//!
//! The sidecar is a `sha256sum`-style line:
//!
//! ```text
//! 08bd122b...d6c1  BTCUSDT-metrics-2024-01-01.zip
//! ```
//!
//! Verifying it catches the failure modes the structural checks cannot: a
//! truncated body that still starts with the zip magic, a bit-flip in transit,
//! or an HTML error page that happens to be a valid zip. The digest is
//! computed while the body streams to disk, so verification costs no second
//! read of the file.

use std::time::Duration;

use dd_common::http::is_transient_status;
use dd_common::retry::{RetryError, parse_retry_after};
use sha2::{Digest as _, Sha256};

use crate::download::DownloadError;

/// Upper bound on the sidecar body. A real one is one short line.
const MAX_SIDECAR_BYTES: usize = 4096;

/// The sidecar is tiny; a stalled request must not eat the archive's retry
/// budget.
const SIDECAR_TIMEOUT: Duration = Duration::from_secs(30);

/// A parsed and validated `.CHECKSUM` sidecar.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Checksum {
    /// Expected SHA-256 of the archive body.
    digest: [u8; 32],
    /// Archive file name the sidecar belongs to.
    file: String,
}

impl Checksum {
    /// Parse a sidecar body and require it to describe `expected_file`.
    ///
    /// # Errors
    ///
    /// Returns a reason when the body does not hold a 64-character hex digest,
    /// is empty, or names a different archive.
    pub(super) fn parse(body: &str, expected_file: &str) -> Result<Self, String> {
        let line = body
            .lines()
            .map(str::trim)
            .find(|line| !line.is_empty())
            .ok_or_else(|| "empty .CHECKSUM body".to_string())?;
        let mut fields = line.split_whitespace();
        let hex = fields
            .next()
            .ok_or_else(|| "missing digest in .CHECKSUM".to_string())?;
        let digest =
            decode_hex(hex).ok_or_else(|| format!("digest is not 64 hex characters: {hex:?}"))?;
        // `sha256sum` writes the file name after the digest. Enforcing it
        // catches a sidecar served for a different archive (a stale cache
        // entry, a broken redirect); the digest alone would silently reject
        // every download in that case.
        let file = fields
            .next()
            .ok_or_else(|| "missing file name in .CHECKSUM".to_string())?;
        if file != expected_file {
            return Err(format!(
                ".CHECKSUM names {file:?}, expected {expected_file:?}"
            ));
        }
        Ok(Self {
            digest,
            file: file.to_owned(),
        })
    }

    /// The archive name this sidecar covers.
    #[cfg(test)]
    pub(super) fn file(&self) -> &str {
        &self.file
    }
}

/// Fetch the sidecar for `zip_url` and parse it.
///
/// The sidecar inherits the archive's 404 semantics: a missing sidecar means
/// the file is treated as not published, and the pair's not-found accounting
/// reports it. A malformed sidecar is a permanent failure — repeating the
/// request would return the same bytes.
///
/// # Errors
///
/// Returns a [`RetryError`] so the caller's retry loop can distinguish a
/// transient CDN failure from a permanent verdict.
pub(super) async fn fetch(
    client: &reqwest::Client,
    zip_url: &str,
    expected_file: &str,
) -> Result<Checksum, RetryError<DownloadError>> {
    let url = format!("{zip_url}.CHECKSUM");
    let mut resp = client
        .get(&url)
        .timeout(SIDECAR_TIMEOUT)
        .send()
        .await
        .map_err(|e| RetryError::Transient {
            err: DownloadError::from(e),
            retry_after: None,
        })?;
    let status = resp.status();
    if status != reqwest::StatusCode::OK {
        return if status == reqwest::StatusCode::NOT_FOUND {
            Err(RetryError::Permanent(DownloadError::NotFound {
                url: url.clone(),
            }))
        } else if is_transient_status(status) {
            Err(RetryError::Transient {
                err: DownloadError::Failed {
                    url: url.clone(),
                    reason: format!("HTTP {status} for .CHECKSUM"),
                },
                retry_after: parse_retry_after(&resp),
            })
        } else {
            Err(RetryError::Permanent(DownloadError::Failed {
                url: url.clone(),
                reason: format!("HTTP {status} for .CHECKSUM"),
            }))
        };
    }

    // The body is one line; cap the read so an error page cannot grow without
    // bound in memory.
    let mut body = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|e| RetryError::Transient {
        err: DownloadError::from(e),
        retry_after: None,
    })? {
        body.extend_from_slice(&chunk);
        if body.len() > MAX_SIDECAR_BYTES {
            return Err(RetryError::Permanent(DownloadError::Failed {
                url,
                reason: format!(".CHECKSUM body exceeds {MAX_SIDECAR_BYTES} bytes"),
            }));
        }
    }
    let body = String::from_utf8(body).map_err(|_| {
        RetryError::Permanent(DownloadError::Failed {
            url: url.clone(),
            reason: ".CHECKSUM is not UTF-8".into(),
        })
    })?;
    Checksum::parse(&body, expected_file).map_err(|reason| {
        RetryError::Permanent(DownloadError::Failed {
            url,
            reason: format!("invalid .CHECKSUM: {reason}"),
        })
    })
}

/// SHA-256 state fed the archive body while it streams to disk.
#[derive(Debug)]
pub(super) struct Hasher(Sha256);

impl Hasher {
    /// Start hashing a new body.
    pub(super) fn new() -> Self {
        Self(Sha256::new())
    }

    /// Feed bytes that were just written to the temporary file.
    pub(super) fn update(&mut self, bytes: &[u8]) {
        self.0.update(bytes);
    }

    /// Compare the accumulated digest with the sidecar.
    ///
    /// # Errors
    ///
    /// Returns [`DownloadError::Failed`] on a mismatch. The caller retries:
    /// a CDN can serve a stale object while a fresh one propagates.
    pub(super) fn verify(self, expected: &Checksum, url: &str) -> Result<(), DownloadError> {
        let actual = self.0.finalize();
        if actual.as_slice() == expected.digest {
            return Ok(());
        }
        Err(DownloadError::Failed {
            url: url.to_owned(),
            reason: format!(
                "sha256 mismatch: expected {}, got {}, sidecar for {}",
                format_hex(&expected.digest),
                format_hex(&actual),
                expected.file,
            ),
        })
    }
}

/// Decode exactly 64 hexadecimal characters into 32 bytes.
fn decode_hex(hex: &str) -> Option<[u8; 32]> {
    let bytes = hex.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    let (pairs, _) = bytes.as_chunks::<2>();
    for (index, pair) in pairs.iter().enumerate() {
        let high = hex_value(pair[0])?;
        let low = hex_value(pair[1])?;
        out[index] = (high << 4) | low;
    }
    Some(out)
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

pub(crate) fn format_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: &str = "08bd122b32cf7aa8b35e985c069117c17dc2ea4a138a66e5fb9a1064b290d6c1";
    const FILE: &str = "BTCUSDT-metrics-2024-01-01.zip";

    #[test]
    fn parses_a_sha256sum_style_line() {
        let checksum = Checksum::parse(&format!("{HASH}  {FILE}\n"), FILE).unwrap();
        assert_eq!(checksum.file(), FILE);
        assert_eq!(format_hex(&checksum.digest), HASH);
    }

    #[test]
    fn accepts_uppercase_hex() {
        let upper = HASH.to_uppercase();
        let checksum = Checksum::parse(&format!("{upper}  {FILE}\n"), FILE).unwrap();
        assert_eq!(format_hex(&checksum.digest), HASH);
    }

    #[test]
    fn skips_leading_blank_lines() {
        let checksum = Checksum::parse(&format!("\n\n{HASH} {FILE}\n"), FILE).unwrap();
        assert_eq!(checksum.file(), FILE);
    }

    #[test]
    fn rejects_a_digest_of_the_wrong_length() {
        for body in [String::new(), format!("{HASH}0  {FILE}\n"), "abc\n".into()] {
            assert!(Checksum::parse(&body, FILE).is_err(), "{body:?}");
        }
    }

    #[test]
    fn rejects_non_hex_digits() {
        let bad = format!("{}z  {FILE}\n", &HASH[..63]);
        assert!(Checksum::parse(&bad, FILE).is_err());
    }

    #[test]
    fn rejects_a_sidecar_for_another_file() {
        let err = Checksum::parse(&format!("{HASH}  OTHER.zip\n"), FILE).unwrap_err();
        assert!(err.contains("OTHER.zip"), "{err}");
    }

    #[test]
    fn rejects_a_missing_file_name() {
        assert!(Checksum::parse(HASH, FILE).is_err());
    }

    #[tokio::test]
    async fn fetch_reads_the_sidecar() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/data/x.zip.CHECKSUM"))
            .respond_with(ResponseTemplate::new(200).set_body_string(format!("{HASH}  {FILE}\n")))
            .mount(&server)
            .await;

        let checksum = fetch(
            &reqwest::Client::new(),
            &format!("{}/data/x.zip", server.uri()),
            FILE,
        )
        .await
        .unwrap();
        assert_eq!(checksum.file(), FILE);
    }

    #[tokio::test]
    async fn fetch_maps_a_missing_sidecar_to_not_found() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;

        let err = fetch(
            &reqwest::Client::new(),
            &format!("{}/data/x.zip", server.uri()),
            FILE,
        )
        .await
        .unwrap_err();
        match err {
            RetryError::Permanent(DownloadError::NotFound { url }) => {
                assert!(url.ends_with(".CHECKSUM"), "{url}");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[tokio::test]
    async fn fetch_retries_a_transient_sidecar_failure() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(503))
            .mount(&server)
            .await;

        let err = fetch(
            &reqwest::Client::new(),
            &format!("{}/data/x.zip", server.uri()),
            FILE,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, RetryError::Transient { .. }), "{err:?}");
    }

    #[tokio::test]
    async fn fetch_rejects_a_malformed_body_permanently() {
        use wiremock::matchers::method;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .respond_with(ResponseTemplate::new(200).set_body_string("<html>nope</html>"))
            .mount(&server)
            .await;

        let err = fetch(
            &reqwest::Client::new(),
            &format!("{}/data/x.zip", server.uri()),
            FILE,
        )
        .await
        .unwrap_err();
        match err {
            RetryError::Permanent(DownloadError::Failed { reason, .. }) => {
                assert!(reason.contains("invalid .CHECKSUM"), "{reason}");
            }
            other => panic!("unexpected: {other:?}"),
        }
    }

    #[test]
    fn hasher_accepts_the_matching_digest_and_rejects_a_mismatch() {
        let body = b"payload";
        let digest = Sha256::digest(body);
        let checksum = Checksum {
            digest: digest.into(),
            file: FILE.to_owned(),
        };
        let mut hasher = Hasher::new();
        hasher.update(body);
        hasher.verify(&checksum, "http://x").unwrap();

        let mut hasher = Hasher::new();
        hasher.update(b"tampered");
        let err = hasher.verify(&checksum, "http://x").unwrap_err();
        assert!(err.to_string().contains("sha256 mismatch"), "{err}");
    }
}
