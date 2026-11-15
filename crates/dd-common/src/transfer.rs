//! Atomic two-phase payload transfer.
//!
//! A download streams into a scratch file beside its destination and only
//! becomes visible under the final name after the caller has validated it.
//! The payload is therefore never observable while incomplete, a retry never
//! appends to stale bytes, and a crash cannot leave a truncated file that the
//! next scan would mistake for complete.
//!
//! The scratch name is `{dest}.{pid}.tmp`: the pid suffix makes the owner
//! visible to the scan pass and prevents two processes targeting the same
//! path from clobbering each other's scratch file.

use std::io;
use std::path::{Path, PathBuf};

use tokio::io::AsyncWriteExt as _;

/// An I/O failure together with the path it happened on.
#[derive(Debug)]
pub struct TransferError {
    path: PathBuf,
    source: io::Error,
}

impl TransferError {
    fn new(path: impl Into<PathBuf>, source: io::Error) -> Self {
        Self {
            path: path.into(),
            source,
        }
    }

    /// Path that was being read or written.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Split into the path and the underlying error.
    #[must_use]
    pub fn into_parts(self) -> (PathBuf, io::Error) {
        (self.path, self.source)
    }
}

impl std::fmt::Display for TransferError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "i/o error at {}: {}", self.path.display(), self.source)
    }
}

impl std::error::Error for TransferError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// Scratch path for an in-flight transfer: `{dest}.{pid}.tmp`.
#[must_use]
pub fn temp_path_for(dest: &Path) -> PathBuf {
    let mut path = dest.as_os_str().to_os_string();
    path.push(format!(".{}.tmp", std::process::id()));
    PathBuf::from(path)
}

/// A half-written payload that becomes visible only when committed.
///
/// Dropping the value without [`TempFile::commit`] removes the scratch file,
/// so a failed attempt, a cancellation or an early return leaves nothing
/// behind. A process killed before the drop is covered by the scan pass.
#[derive(Debug)]
pub struct TempFile {
    dest: PathBuf,
    tmp: PathBuf,
    file: Option<tokio::fs::File>,
    written: u64,
    committed: bool,
}

impl TempFile {
    /// Create the parent directory, drop any stale scratch file and open a
    /// fresh one for `dest`.
    ///
    /// # Errors
    ///
    /// Returns [`TransferError`] when the directory, the removal or the
    /// scratch file cannot be created.
    pub async fn create(dest: &Path) -> Result<Self, TransferError> {
        if let Some(parent) = dest.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| TransferError::new(parent, e))?;
        }

        let tmp = temp_path_for(dest);
        match tokio::fs::remove_file(&tmp).await {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(TransferError::new(&tmp, e)),
        }
        let file = tokio::fs::File::create(&tmp)
            .await
            .map_err(|e| TransferError::new(&tmp, e))?;

        Ok(Self {
            dest: dest.to_path_buf(),
            tmp,
            file: Some(file),
            written: 0,
            committed: false,
        })
    }

    /// Path of the scratch file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.tmp
    }

    /// Bytes written so far.
    #[must_use]
    pub fn written(&self) -> u64 {
        self.written
    }

    /// Append one chunk to the scratch file.
    ///
    /// # Errors
    ///
    /// Returns [`TransferError`] when the write fails.
    pub async fn write(&mut self, chunk: &[u8]) -> Result<(), TransferError> {
        let Some(file) = self.file.as_mut() else {
            return Err(TransferError::new(
                &self.tmp,
                io::Error::other("write after commit"),
            ));
        };
        file.write_all(chunk)
            .await
            .map_err(|e| TransferError::new(&self.tmp, e))?;
        self.written = self.written.saturating_add(chunk.len() as u64);
        Ok(())
    }

    /// Flush the payload to stable storage and rename it into place.
    ///
    /// The scratch file's `sync_all` makes its contents durable before the
    /// rename, and the parent directory is synced afterwards so the rename
    /// itself survives a power loss. A directory that cannot be synced is
    /// logged rather than reported: the payload is already in place, and some
    /// filesystems refuse to open a directory at all.
    ///
    /// # Errors
    ///
    /// Returns [`TransferError`] when the sync or the rename fails. On
    /// failure the scratch file is removed by `Drop`.
    pub async fn commit(mut self) -> Result<(), TransferError> {
        let Some(file) = self.file.take() else {
            return Err(TransferError::new(
                &self.tmp,
                io::Error::other("commit without an open scratch file"),
            ));
        };
        file.sync_all()
            .await
            .map_err(|e| TransferError::new(&self.tmp, e))?;
        drop(file);

        tokio::fs::rename(&self.tmp, &self.dest)
            .await
            .map_err(|e| TransferError::new(&self.dest, e))?;
        self.committed = true;

        if let Some(parent) = self.dest.parent() {
            match tokio::fs::File::open(parent).await {
                Ok(dir) => {
                    if let Err(e) = dir.sync_all().await {
                        tracing::debug!(
                            path = %parent.display(),
                            error = %e,
                            "could not fsync the parent directory; the rename may not be durable",
                        );
                    }
                }
                Err(e) => {
                    tracing::debug!(
                        path = %parent.display(),
                        error = %e,
                        "could not open the parent directory for fsync; the rename may not be durable",
                    );
                }
            }
        }
        Ok(())
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        if self.committed {
            return;
        }
        // Closing the handle first matters on Windows, where an open file
        // cannot be unlinked; `take` drops it before the removal below.
        drop(self.file.take());
        // One unlink on the failure path. A missing file means another actor
        // already cleaned it up, and a process killed before this point is
        // covered by the scan pass.
        let _ = std::fs::remove_file(&self.tmp);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn commit_lands_the_payload_and_removes_the_scratch_file() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("nested/payload.bin");
        let mut temp = TempFile::create(&dest).await.unwrap();
        temp.write(b"hello ").await.unwrap();
        temp.write(b"world").await.unwrap();
        assert_eq!(temp.written(), 11);
        let scratch = temp.path().to_path_buf();
        temp.commit().await.unwrap();

        assert_eq!(std::fs::read(&dest).unwrap(), b"hello world");
        assert!(!scratch.exists(), "the scratch file must be renamed away");
    }

    #[tokio::test]
    async fn dropping_without_commit_removes_the_scratch_file() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("payload.bin");
        let temp = TempFile::create(&dest).await.unwrap();
        let scratch = temp.path().to_path_buf();
        drop(temp);

        assert!(!scratch.exists(), "a failed attempt must clean up");
        assert!(!dest.exists());
    }

    #[tokio::test]
    async fn a_stale_scratch_file_is_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("payload.bin");
        std::fs::write(temp_path_for(&dest), b"stale-stale-stale").unwrap();

        let mut temp = TempFile::create(&dest).await.unwrap();
        temp.write(b"fresh").await.unwrap();
        temp.commit().await.unwrap();

        assert_eq!(std::fs::read(&dest).unwrap(), b"fresh");
    }

    #[tokio::test]
    async fn missing_parent_directories_are_created() {
        let dir = tempfile::tempdir().unwrap();
        let dest = dir.path().join("a/b/c/payload.bin");
        let mut temp = TempFile::create(&dest).await.unwrap();
        temp.write(b"x").await.unwrap();
        temp.commit().await.unwrap();
        assert!(dest.exists());
    }

    #[test]
    fn the_scratch_name_is_scoped_to_this_pid() {
        let dest = Path::new("/tmp/x/payload.bin");
        let tmp = temp_path_for(dest);
        assert!(
            tmp.to_string_lossy()
                .ends_with(&format!(".{}.tmp", std::process::id()))
        );
    }

    #[tokio::test]
    async fn an_io_failure_names_the_path() {
        let dir = tempfile::tempdir().unwrap();
        let blocker = dir.path().join("blocker");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let dest = blocker.join("nested/payload.bin");

        let err = TempFile::create(&dest).await.unwrap_err();
        assert!(err.path().to_string_lossy().contains("blocker"), "{err}");
        assert!(err.into_parts().0.ends_with("nested"));
    }
}
