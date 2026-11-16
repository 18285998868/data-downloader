//! Free-space queries for the output filesystem.
//!
//! An archive download is bounded by the size of the file, which can be
//! gigabytes. A run that starts on a nearly full filesystem therefore fails
//! only after it has written most of a batch, and may leave the volume with no
//! room for the atomic rename. This module answers the one question the
//! downloaders need before writing: how much space is available under a path.
//!
//! The query is advisory. Free space can shrink between the check and the
//! write (another process, another download), and a chunked response carries
//! no length at all; the check guards the common case, it is not a quota.

use std::io;
use std::path::Path;

/// Free bytes available to an unprivileged process under `path`.
///
/// When `path` does not exist yet -- a task's destination directory is usually
/// created by the transfer, after the space check -- the nearest existing
/// ancestor is queried. The result is `f_bavail * f_frsize`, the space a
/// non-root process may actually use, not the filesystem's total capacity.
///
/// # Errors
///
/// Returns the underlying filesystem error when no ancestor can be queried,
/// for example when `path` is empty. Callers treat a failed probe as "unknown"
/// rather than as "no space": failing a download because `statvfs` failed
/// would turn an observation into a hard error.
pub fn available_bytes(path: &Path) -> io::Result<u64> {
    let mut probe = path;
    loop {
        match rustix::fs::statvfs(probe) {
            Ok(stat) => {
                // `f_frsize` is the fragment size the POSIX interface
                // reports; some filesystems leave it at zero and only fill in
                // the block size.
                let unit = if stat.f_frsize == 0 {
                    stat.f_bsize
                } else {
                    stat.f_frsize
                };
                return Ok(stat.f_bavail.saturating_mul(unit));
            }
            Err(error) if error == rustix::io::Errno::NOENT => {
                let Some(parent) = probe.parent() else {
                    return Err(io::Error::from(rustix::io::Errno::NOENT));
                };
                if parent.as_os_str().is_empty() {
                    return Err(io::Error::from(rustix::io::Errno::NOENT));
                }
                probe = parent;
            }
            Err(error) => return Err(io::Error::from(error)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_existing_directory_reports_space() {
        let dir = tempfile::tempdir().unwrap();
        assert!(available_bytes(dir.path()).is_ok());
    }

    #[test]
    fn a_missing_path_uses_an_existing_ancestor() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("a/b/c");
        let available = available_bytes(&nested).unwrap();
        let parent = available_bytes(dir.path()).unwrap();
        assert_eq!(available, parent);
    }

    #[test]
    fn an_empty_path_is_an_error() {
        assert!(available_bytes(Path::new("")).is_err());
    }
}
