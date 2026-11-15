//! Single-instance guard: one run per output root.
//!
//! The guard is an OS advisory lock (`flock` on Unix, `LockFileEx` on
//! Windows). The kernel releases it when the process exits, so a crashed run
//! cannot leave a permanently stale lock. The lock file itself is deliberately
//! not unlinked: removing it while another process has it open is a classic
//! lock-file race.
//!
//! The file lives at `{root}/.cache/{name}.lock`. Earlier releases used a lock
//! *directory* (`{root}/.ddd.lock`); a tree carrying one can be started again
//! after removing that directory by hand.

use std::io::Write as _;
use std::path::{Path, PathBuf};

/// A failure to take the run lock.
#[derive(Debug)]
pub enum LockError {
    /// Another live process already holds the root.
    Held {
        /// Root directory the lock protects.
        root: PathBuf,
        /// Lock file that is held.
        path: PathBuf,
        /// Human-readable owner description.
        owner: String,
    },
    /// The lock file could not be created or locked.
    Io {
        /// Path that failed.
        path: PathBuf,
        /// Underlying error.
        source: std::io::Error,
    },
    /// The blocking worker failed.
    Join(tokio::task::JoinError),
}

impl std::fmt::Display for LockError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Held { root, owner, .. } => write!(
                f,
                "another downloader run ({owner}) already holds {}; \
                 concurrent runs over one output directory are not supported",
                root.display()
            ),
            Self::Io { path, source } => write!(f, "i/o error at {}: {source}", path.display()),
            Self::Join(error) => write!(f, "lock task failed: {error}"),
        }
    }
}

impl std::error::Error for LockError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Held { .. } => None,
            Self::Io { source, .. } => Some(source),
            Self::Join(error) => Some(error),
        }
    }
}

/// Exclusive guard over one output root.
///
/// The lock is taken with `try_lock` on an open file handle. The kernel
/// releases it when the handle is dropped or the process dies, which makes
/// crash recovery automatic and platform-independent. The file is kept on
/// disk after release so a second process never locks a different inode for
/// the same logical lock.
#[derive(Debug)]
pub struct RunLock {
    file: std::fs::File,
    path: PathBuf,
}

impl RunLock {
    /// Take the lock for `root`, using `name` to keep independent tools from
    /// blocking each other on the same tree.
    ///
    /// # Errors
    ///
    /// Returns [`LockError::Held`] when another live run already holds the
    /// root, [`LockError::Io`] when the file cannot be created or locked, and
    /// [`LockError::Join`] when the blocking worker fails.
    pub async fn acquire(root: &Path, name: &str) -> Result<Self, LockError> {
        let root = root.to_path_buf();
        let name = name.to_owned();
        tokio::task::spawn_blocking(move || Self::acquire_blocking(&root, &name))
            .await
            .map_err(LockError::Join)?
    }

    /// Take the lock from a blocking context.
    fn acquire_blocking(root: &Path, name: &str) -> Result<Self, LockError> {
        let dir = root.join(".cache");
        std::fs::create_dir_all(&dir).map_err(|source| LockError::Io {
            path: dir.clone(),
            source,
        })?;
        let path = dir.join(format!("{name}.lock"));

        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)
            .map_err(|source| LockError::Io {
                path: path.clone(),
                source,
            })?;

        match file.try_lock() {
            Ok(()) => {
                write_owner(&file).map_err(|source| LockError::Io {
                    path: path.clone(),
                    source,
                })?;
                Ok(Self { file, path })
            }
            Err(std::fs::TryLockError::WouldBlock) => Err(LockError::Held {
                root: root.to_path_buf(),
                path: path.clone(),
                owner: owner_of(&path),
            }),
            Err(std::fs::TryLockError::Error(source)) => Err(LockError::Io { path, source }),
        }
    }

    /// Path of the lock file, kept for diagnostics and tests.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for RunLock {
    fn drop(&mut self) {
        // Closing the file releases the kernel lock; unlocking explicitly makes
        // the intent obvious and does not rely on drop order. The file itself
        // stays on disk on purpose (see the module docs).
        let _ = self.file.unlock();
    }
}

/// Write this process's PID into the lock file for the diagnostic message.
fn write_owner(file: &std::fs::File) -> std::io::Result<()> {
    file.set_len(0)?;
    let mut file = file;
    file.write_all(format!("{}\n", std::process::id()).as_bytes())?;
    file.flush()?;
    file.sync_all()
}

/// Describe the current owner of the lock file, for the error message.
fn owner_of(path: &Path) -> String {
    match std::fs::read_to_string(path) {
        Ok(contents) => match contents.trim().parse::<u32>() {
            Ok(pid) => format!("pid {pid}"),
            Err(_) => "unidentified owner".to_owned(),
        },
        Err(_) => "unidentified owner".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn acquire_then_release_frees_the_root() {
        let dir = tempfile::tempdir().unwrap();
        {
            let lock = RunLock::acquire(dir.path(), "test").await.unwrap();
            assert!(lock.path().exists());
        }
        RunLock::acquire(dir.path(), "test").await.unwrap();
    }

    #[tokio::test]
    async fn a_second_acquire_while_held_is_rejected() {
        let dir = tempfile::tempdir().unwrap();
        let _held = RunLock::acquire(dir.path(), "test").await.unwrap();
        let err = RunLock::acquire(dir.path(), "test").await.unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("another downloader run"), "unexpected: {msg}");
        assert!(msg.contains("not supported"), "unexpected: {msg}");
        assert!(msg.contains("pid"), "the owner must be named: {msg}");
    }

    #[tokio::test]
    async fn a_stale_lock_file_is_reused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(".cache/test.lock");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        // A stale PID in the file is irrelevant: only the OS lock matters.
        std::fs::write(&path, "0\n").unwrap();

        let lock = RunLock::acquire(dir.path(), "test").await.unwrap();
        assert_eq!(
            std::fs::read_to_string(lock.path()).unwrap().trim(),
            std::process::id().to_string()
        );
    }

    #[tokio::test]
    async fn acquire_creates_the_cache_root() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("deep/nested/out");
        let lock = RunLock::acquire(&nested, "test").await.unwrap();
        assert!(lock.path().starts_with(&nested));
        assert!(lock.path().exists());
    }

    #[tokio::test]
    async fn independent_names_do_not_block_each_other() {
        let dir = tempfile::tempdir().unwrap();
        let _a = RunLock::acquire(dir.path(), "one").await.unwrap();
        RunLock::acquire(dir.path(), "two").await.unwrap();
    }

    #[tokio::test]
    async fn drop_keeps_the_lock_file_for_future_runs() {
        let dir = tempfile::tempdir().unwrap();
        let path;
        {
            let lock = RunLock::acquire(dir.path(), "test").await.unwrap();
            path = lock.path().to_path_buf();
        }
        assert!(
            path.exists(),
            "the file must stay so the next run locks the same inode"
        );
        RunLock::acquire(dir.path(), "test").await.unwrap();
    }
}
