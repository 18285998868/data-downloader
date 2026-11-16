//! Content checks for a single downloaded archive.
//!
//! These run before anything is renamed into place: the leading bytes must be
//! the zip signature, the body must match `Content-Length` when the server
//! sent one, and optionally the finished file must open as a zip.

use std::path::Path;

use crate::download::DownloadError;

/// Bytes every non-empty zip archive begins with.
pub(super) const ZIP_MAGIC: &[u8; 4] = b"PK\x03\x04";

/// Upper bound on chunks read while hunting for the zip magic.
///
/// Guards against a server that dribbles empty chunks: without it a stream of
/// zero-length frames would spin forever inside the retry window.
const MAX_MAGIC_CHUNKS: u32 = 8;

/// Read the leading bytes and require the zip magic.
///
/// Returns the bytes read (at least [`ZIP_MAGIC`]), so the caller can write
/// them to disk without re-reading. The magic is accumulated across chunks
/// rather than read from the first one: with chunked transfer encoding the
/// four magic bytes can straddle a frame boundary, and mistaking that for "not
/// a zip" would burn the entire retry window on a perfectly good file.
///
/// # Errors
///
/// Returns [`DownloadError::Failed`] for an empty or non-zip body, and
/// [`DownloadError::Http`] when reading the body fails.
pub(super) async fn read_zip_head(
    resp: &mut reqwest::Response,
    url: &str,
) -> Result<Vec<u8>, DownloadError> {
    let mut head = Vec::with_capacity(ZIP_MAGIC.len());
    let mut chunks_read = 0u32;
    while head.len() < ZIP_MAGIC.len() {
        chunks_read += 1;
        if chunks_read > MAX_MAGIC_CHUNKS {
            return Err(not_a_zip(url));
        }
        match resp.chunk().await {
            Ok(Some(chunk)) => head.extend_from_slice(&chunk),
            Ok(None) => {
                return Err(DownloadError::Failed {
                    url: url.to_owned(),
                    reason: "empty response body".into(),
                });
            }
            Err(e) => return Err(DownloadError::from(e)),
        }
    }
    if &head[..ZIP_MAGIC.len()] != ZIP_MAGIC {
        return Err(not_a_zip(url));
    }
    Ok(head)
}

/// Require the body length to match `Content-Length` when the server sent one.
///
/// # Errors
///
/// Returns [`DownloadError::Failed`] when the body is shorter or longer than
/// the declared length.
pub(super) fn check_content_length(
    written: u64,
    expected: Option<u64>,
    url: &str,
) -> Result<(), DownloadError> {
    if let Some(expected) = expected
        && written != expected
    {
        return Err(DownloadError::Failed {
            url: url.to_owned(),
            reason: format!("incomplete download: {written}/{expected} bytes"),
        });
    }
    Ok(())
}

/// A parsed `Content-Range` header of a `206 Partial Content` response.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ContentRange {
    /// First byte position of this body within the representation.
    pub(super) start: u64,
    /// Last byte position of this body, inclusive.
    pub(super) end: u64,
    /// Total representation size; `None` for the `*` form.
    pub(super) total: Option<u64>,
}

/// Parse `Content-Range: bytes {start}-{end}/{total}`.
///
/// Only the `bytes` unit is understood; any other unit is rejected. The total
/// may be `*`, in which case the caller cannot prove the finished length and
/// must restart rather than resume.
///
/// # Errors
///
/// Returns a reason when the header is missing, uses another unit, is
/// malformed, or describes an impossible range (`end < start`, `total <= end`).
pub(super) fn parse_content_range(raw: Option<&str>) -> Result<ContentRange, String> {
    let raw = raw.ok_or_else(|| "206 response without Content-Range".to_string())?;
    let rest = raw
        .strip_prefix("bytes ")
        .ok_or_else(|| format!("unsupported Content-Range unit: {raw:?}"))?;
    let (range, total) = rest
        .split_once('/')
        .ok_or_else(|| format!("malformed Content-Range: {raw:?}"))?;
    let (start, end) = range
        .split_once('-')
        .ok_or_else(|| format!("malformed Content-Range: {raw:?}"))?;
    let start = start
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("bad range start in Content-Range: {raw:?}"))?;
    let end = end
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("bad range end in Content-Range: {raw:?}"))?;
    if end < start {
        return Err(format!("inverted range in Content-Range: {raw:?}"));
    }
    let total = match total.trim() {
        "*" => None,
        value => Some(
            value
                .parse::<u64>()
                .map_err(|_| format!("bad total in Content-Range: {raw:?}"))?,
        ),
    };
    if let Some(total) = total
        && end >= total
    {
        return Err(format!("range end {end} is outside total {total}"));
    }
    Ok(ContentRange { start, end, total })
}

/// Optionally check that a finished file is a readable zip archive.
///
/// A corrupt archive is worth another attempt, so the caller treats this as
/// transient.
///
/// # Errors
///
/// Returns [`DownloadError::Failed`] when `verify` is set and the file does
/// not open as a zip with at least one entry.
pub(super) async fn check_archive(
    path: &Path,
    url: &str,
    verify: bool,
) -> Result<(), DownloadError> {
    if !verify {
        return Ok(());
    }
    if let Err(e) = crate::verify::verify_zip_archive(path).await {
        return Err(DownloadError::Failed {
            url: url.to_owned(),
            reason: format!("zip verification failed: {e}"),
        });
    }
    Ok(())
}

fn not_a_zip(url: &str) -> DownloadError {
    DownloadError::Failed {
        url: url.to_owned(),
        reason: "response is not a zip archive".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn zip_magic_constant_is_the_local_file_signature() {
        assert_eq!(ZIP_MAGIC, b"PK\x03\x04");
        assert_eq!(ZIP_MAGIC.len(), 4);
    }

    // — Content-Range —

    #[test]
    fn parses_a_complete_content_range() {
        assert_eq!(
            parse_content_range(Some("bytes 500-1233/1234")).unwrap(),
            ContentRange {
                start: 500,
                end: 1233,
                total: Some(1234),
            }
        );
    }

    #[test]
    fn accepts_the_unknown_total_form() {
        let range = parse_content_range(Some("bytes 0-99/*")).unwrap();
        assert_eq!(range.start, 0);
        assert_eq!(range.end, 99);
        assert_eq!(range.total, None);
    }

    #[test]
    fn rejects_a_missing_header() {
        assert!(parse_content_range(None).is_err());
    }

    #[test]
    fn rejects_another_unit() {
        assert!(parse_content_range(Some("items 0-99/100")).is_err());
    }

    #[test]
    fn rejects_malformed_values() {
        for raw in [
            "bytes 0-99",
            "bytes -99/100",
            "bytes 0-/100",
            "bytes a-b/c",
            "bytes 0-99/abc",
        ] {
            assert!(parse_content_range(Some(raw)).is_err(), "{raw:?}");
        }
    }

    #[test]
    fn rejects_an_inverted_or_out_of_bounds_range() {
        assert!(parse_content_range(Some("bytes 99-0/100")).is_err());
        assert!(parse_content_range(Some("bytes 0-100/100")).is_err());
    }

    #[test]
    fn content_length_accepts_an_exact_body() {
        assert!(check_content_length(10, Some(10), "http://x").is_ok());
        assert!(check_content_length(10, None, "http://x").is_ok());
    }

    #[test]
    fn content_length_rejects_a_short_or_long_body() {
        assert!(check_content_length(9, Some(10), "http://x").is_err());
        assert!(check_content_length(11, Some(10), "http://x").is_err());
    }
}
