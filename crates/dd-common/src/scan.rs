//! Output-tree scan: which payloads already exist, and scratch cleanup.
//!
//! Two shapes are produced from one walk:
//!
//! - [`scan_local_files`] returns 128-bit hashes of the relative paths. The
//!   set can hold millions of entries (≈200-300 MB as `String`s, ≈35 MB as
//!   `u128`s for 1.8M files), so the hashed form is what a large archive tree
//!   should use.
//! - [`scan_local_paths`] returns the relative path strings, for trees small
//!   enough that readability beats the memory saving.
//!
//! Both reclaim scratch files (see [`ScratchPolicy`]), optionally drop
//! zero-length payloads, and treat a missing root as an empty tree.

use std::collections::HashSet;
use std::hash::{BuildHasher, Hasher};
use std::path::Path;
use std::sync::OnceLock;

/// Upper bound on directory entries held in memory before a flush.
const SCAN_BATCH_ENTRIES: usize = 16 * 1024;

/// Which scratch files the scan may delete.
#[derive(Debug, Clone, Copy)]
pub enum ScratchPolicy {
    /// Remove scratch files older than this age; younger ones may belong to
    /// an in-flight transfer and are left alone.
    OlderThan(std::time::Duration),
    /// Remove every scratch file belonging to the payload suffix.
    All,
}

/// What a scan considers a complete payload.
#[derive(Debug, Clone, Copy)]
pub struct ScanPolicy<'a> {
    /// Suffix of a complete payload, including the dot (e.g. `".zip"`).
    pub suffix: &'a str,
    /// Which scratch files to reclaim.
    pub scratch: ScratchPolicy,
    /// Whether a zero-length payload is removed instead of reported.
    pub drop_empty: bool,
}

/// A failure to run the blocking scanner.
#[derive(Debug)]
pub struct ScanError {
    source: tokio::task::JoinError,
}

impl ScanError {
    /// The join error that stopped the scanner.
    #[must_use]
    pub fn into_join(self) -> tokio::task::JoinError {
        self.source
    }
}

impl std::fmt::Display for ScanError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "scan task failed: {}", self.source)
    }
}

impl std::error::Error for ScanError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

impl From<tokio::task::JoinError> for ScanError {
    fn from(source: tokio::task::JoinError) -> Self {
        Self { source }
    }
}

/// Scan `root` for existing payloads, returning hashes of their relative
/// paths.
///
/// The walk is single-threaded and entries are consumed in bounded batches
/// rather than materialized up front: `walkdir::DirEntry` owns a `PathBuf`, so
/// collecting all 1.8M of them would cost as much memory as the set this
/// function exists to keep small. Hashing and cleanup run one thread per core
/// within each batch.
///
/// # Errors
///
/// Returns [`ScanError`] if the blocking scanner task fails to join.
pub async fn scan_local_files(
    root: &Path,
    policy: ScanPolicy<'_>,
) -> Result<LocalFileSet, ScanError> {
    let root = root.to_path_buf();
    let suffix = policy.suffix.to_owned();
    tokio::task::spawn_blocking(move || {
        if !root.exists() {
            return LocalFileSet::default();
        }
        let policy = ScanPolicy {
            suffix: &suffix,
            ..policy
        };
        scan_hashed(&root, SCAN_BATCH_ENTRIES, policy)
    })
    .await
    .map_err(ScanError::from)
}

/// Scan `root` for existing payloads, returning their relative path strings
/// with `/` as the separator on every platform.
///
/// # Errors
///
/// Returns [`ScanError`] if the blocking scanner task fails to join.
pub async fn scan_local_paths(
    root: &Path,
    policy: ScanPolicy<'_>,
) -> Result<HashSet<String>, ScanError> {
    let root = root.to_path_buf();
    let suffix = policy.suffix.to_owned();
    tokio::task::spawn_blocking(move || {
        if !root.exists() {
            return HashSet::new();
        }
        let policy = ScanPolicy {
            suffix: &suffix,
            ..policy
        };
        scan_named(&root, SCAN_BATCH_ENTRIES, policy)
    })
    .await
    .map_err(ScanError::from)
}

/// Walk `root`, handing bounded batches to `handle`.
fn for_each_batch(root: &Path, batch_entries: usize, mut handle: impl FnMut(&[walkdir::DirEntry])) {
    let mut batch: Vec<walkdir::DirEntry> = Vec::with_capacity(batch_entries);
    for entry in walkdir::WalkDir::new(root) {
        match entry {
            Ok(entry) => {
                batch.push(entry);
                if batch.len() >= batch_entries {
                    handle(&batch);
                    // Reuse the allocation for the next batch.
                    batch.clear();
                }
            }
            Err(err) => tracing::warn!(error = ?err, "walkdir entry failed"),
        }
    }
    if !batch.is_empty() {
        handle(&batch);
    }
}

/// Run `handle` over chunks of `entries`, one thread per core.
fn parallel_chunks<T: Send>(
    entries: &[walkdir::DirEntry],
    root: &Path,
    handle: impl Fn(&[walkdir::DirEntry], &Path) -> T + Sync,
) -> Vec<T> {
    let n_threads = std::thread::available_parallelism()
        .map_or(1, std::num::NonZeroUsize::get)
        .min(entries.len().max(1));
    let chunk_size = entries.len().div_ceil(n_threads).max(1);

    let mut partials = Vec::with_capacity(n_threads);
    std::thread::scope(|scope| {
        let handles: Vec<_> = entries
            .chunks(chunk_size)
            .map(|chunk| scope.spawn(|| handle(chunk, root)))
            .collect();
        for handle in handles {
            match handle.join() {
                Ok(partial) => partials.push(partial),
                Err(panic) => tracing::warn!(
                    "scan worker panicked; its files may be re-downloaded: {panic:?}"
                ),
            }
        }
    });
    partials
}

fn scan_hashed(root: &Path, batch_entries: usize, policy: ScanPolicy<'_>) -> LocalFileSet {
    let mut merged = LocalFileSet::default();
    for_each_batch(root, batch_entries, |entries| {
        let partials =
            parallel_chunks(entries, root, |chunk, root| hash_chunk(chunk, root, policy));
        for partial in partials {
            merged.absorb(partial);
        }
    });
    merged
}

fn scan_named(root: &Path, batch_entries: usize, policy: ScanPolicy<'_>) -> HashSet<String> {
    let mut merged = HashSet::new();
    for_each_batch(root, batch_entries, |entries| {
        let partials =
            parallel_chunks(entries, root, |chunk, root| name_chunk(chunk, root, policy));
        for partial in partials {
            merged.extend(partial);
        }
    });
    merged
}

/// Hash the payloads of one chunk and reclaim its scratch files.
fn hash_chunk(chunk: &[walkdir::DirEntry], root: &Path, policy: ScanPolicy<'_>) -> LocalFileSet {
    let mut files = LocalFileSet::default();
    visit(chunk, root, policy, |stream| {
        files.insert_hash(rel_path_hash(stream));
    });
    files
}

/// Collect the payload paths of one chunk and reclaim its scratch files.
fn name_chunk(chunk: &[walkdir::DirEntry], root: &Path, policy: ScanPolicy<'_>) -> HashSet<String> {
    let mut files = HashSet::new();
    visit(chunk, root, policy, |stream| {
        files.insert(stream.to_owned());
    });
    files
}

/// Apply the policy to one chunk, calling `keep` for every complete payload.
fn visit(
    chunk: &[walkdir::DirEntry],
    root: &Path,
    policy: ScanPolicy<'_>,
    mut keep: impl FnMut(&str),
) {
    for entry in chunk {
        if !entry.file_type().is_file() {
            continue;
        }
        let Ok(rel) = entry.path().strip_prefix(root) else {
            // The entry is not below `root`, so its relative path is unknown
            // and can never match a download candidate.
            tracing::warn!(path = %entry.path().display(), "entry is outside the scan root");
            continue;
        };
        let rel = rel_to_slash(rel);

        // Case-sensitive on purpose: this tool only ever writes lowercase
        // suffixes, so `X.ZIP.123.tmp` belongs to somebody else.
        #[allow(clippy::case_sensitive_file_extension_comparisons)]
        if rel.ends_with(".tmp") {
            let Some(base) = rel.strip_suffix(".tmp") else {
                continue;
            };
            if !scratch_belongs_to(base, policy.suffix) {
                // Not our scratch file: never delete what we did not write.
                continue;
            }
            if let ScratchPolicy::OlderThan(min_age) = policy.scratch
                && is_recent(entry.path(), min_age)
            {
                continue;
            }
            if let Err(err) = std::fs::remove_file(entry.path()) {
                tracing::warn!(
                    path = %entry.path().display(),
                    error = ?err,
                    "failed to remove scratch file",
                );
            }
            continue;
        }

        if !rel.ends_with(policy.suffix) {
            continue;
        }

        if policy.drop_empty {
            match entry.metadata() {
                Ok(meta) if meta.len() == 0 => {
                    // An empty payload is not valid data. Caching it would
                    // freeze the hole forever, so it is removed and fetched
                    // again next run.
                    if let Err(err) = std::fs::remove_file(entry.path()) {
                        tracing::warn!(
                            path = %entry.path().display(),
                            error = %err,
                            "failed to remove empty payload",
                        );
                    }
                    continue;
                }
                Ok(_) => {}
                Err(err) => {
                    // Keep an entry we cannot stat: re-downloading would hit the
                    // same permission problem, and a re-download loop is worse
                    // than trusting the file.
                    tracing::warn!(
                        path = %entry.path().display(),
                        error = %err,
                        "failed to read metadata; treating the file as cached",
                    );
                }
            }
        }

        keep(&rel);
    }
}

/// Whether a scratch name without its `.tmp` suffix belongs to `suffix`.
///
/// Both our own `{name}{suffix}.{pid}` shape and a legacy `{name}{suffix}`
/// shape are accepted. Anything else is foreign and must never be deleted.
fn scratch_belongs_to(base: &str, suffix: &str) -> bool {
    if base.ends_with(suffix) {
        return true;
    }
    match base.rsplit_once('.') {
        Some((stem, pid)) if !pid.is_empty() && pid.bytes().all(|b| b.is_ascii_digit()) => {
            stem.ends_with(suffix)
        }
        _ => false,
    }
}

/// A path relative to the scan root, with `/` as the separator.
fn rel_to_slash(rel: &Path) -> String {
    let raw = rel.to_string_lossy();
    if std::path::MAIN_SEPARATOR == '/' {
        raw.into_owned()
    } else {
        raw.replace(std::path::MAIN_SEPARATOR, "/")
    }
}

/// Whether a scratch file was modified recently enough to be in flight.
fn is_recent(path: &Path, min_age: std::time::Duration) -> bool {
    let Ok(meta) = std::fs::metadata(path) else {
        return false;
    };
    let Ok(modified) = meta.modified() else {
        return false;
    };
    modified.elapsed().is_ok_and(|age| age < min_age)
}

/// A set of locally present files, keyed by [`rel_path_hash`].
///
/// Wraps a `HashSet<u128>` so callers do not depend on the hashing scheme: the
/// raw set stays private and every entry point goes through `*_hash` or takes
/// a relative path directly.
#[derive(Clone, Debug)]
pub struct LocalFileSet(HashSet<u128, ahash::RandomState>);

impl Default for LocalFileSet {
    /// A set with the same fixed seeds as [`rel_path_hash`], so the hash of a
    /// path is the same whatever produced it.
    fn default() -> Self {
        Self(HashSet::with_hasher(ahash::RandomState::with_seeds(
            0x517c_c1b7_2722_0a95,
            0x2545_f491_4f6c_dd1d,
            0x9e37_79b9_7f4a_7c15,
            0xbf58_476d_1ce4_e5b9,
        )))
    }
}

impl LocalFileSet {
    /// Whether a relative path is present in the set.
    #[must_use]
    pub fn contains_rel_path(&self, rel: &str) -> bool {
        self.contains_hash(rel_path_hash(rel))
    }

    /// Whether a hash produced by [`rel_path_hash`] is present in the set.
    #[must_use]
    pub fn contains_hash(&self, hash: u128) -> bool {
        self.0.contains(&hash)
    }

    /// Insert a hash produced by [`rel_path_hash`] into the set.
    pub fn insert_hash(&mut self, hash: u128) {
        self.0.insert(hash);
    }

    /// Move every entry of `other` into this set.
    pub fn absorb(&mut self, other: Self) {
        if other.is_empty() {
            return;
        }
        if self.is_empty() {
            self.0 = other.0;
            return;
        }
        self.0.extend(other.0);
    }

    /// Number of entries.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether the set is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

/// Hash of a relative path as stored in the scanned file set.
///
/// The set is queried once per candidate download and can hold millions of
/// entries, so only a 128-bit hash is kept instead of the path itself. A
/// collision would skip one file; two independent passes over the path make
/// this practically impossible, and the downstream readers check for gaps
/// anyway.
///
/// The hasher is `ahash` rather than `SipHash`: the paths are built by the
/// downloader from a validated symbol and a fixed date, so they are never
/// attacker-controlled and a cryptographic hash buys nothing. Fixed seeds keep
/// the hash reproducible across runs.
#[must_use]
pub fn rel_path_hash(rel: &str) -> u128 {
    static STATE: OnceLock<ahash::RandomState> = OnceLock::new();
    let state = STATE.get_or_init(|| {
        ahash::RandomState::with_seeds(
            0x517c_c1b7_2722_0a95,
            0x2545_f491_4f6c_dd1d,
            0x9e37_79b9_7f4a_7c15,
            0xbf58_476d_1ce4_e5b9,
        )
    });

    let first = state.hash_one(rel);
    // A different prefix makes the second pass decorrelated from the first.
    let mut second = state.build_hasher();
    second.write_u8(0xa5);
    std::hash::Hash::hash(rel, &mut second);
    (u128::from(first) << 64) | u128::from(second.finish())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn zip_policy() -> ScanPolicy<'static> {
        ScanPolicy {
            suffix: ".zip",
            scratch: ScratchPolicy::OlderThan(std::time::Duration::from_mins(5)),
            drop_empty: false,
        }
    }

    fn bi5_policy() -> ScanPolicy<'static> {
        ScanPolicy {
            suffix: ".bi5",
            scratch: ScratchPolicy::All,
            drop_empty: true,
        }
    }

    fn scan_with_batch_size(root: &Path, batch_entries: usize) -> LocalFileSet {
        scan_hashed(root, batch_entries, zip_policy())
    }

    fn age(path: &Path, by: std::time::Duration) {
        let file = std::fs::File::open(path).unwrap();
        let old = std::time::SystemTime::now() - by;
        file.set_times(std::fs::FileTimes::new().set_modified(old))
            .unwrap();
    }

    #[tokio::test]
    async fn an_empty_dir_yields_an_empty_set() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            scan_local_files(dir.path(), zip_policy())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn a_missing_dir_yields_an_empty_set() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("does-not-exist");
        assert!(
            scan_local_files(&missing, zip_policy())
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            scan_local_paths(&missing, bi5_policy())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn scan_finds_nested_payloads() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("a/b/c");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(data.join("x.zip"), b"zip").unwrap();

        let files = scan_local_files(dir.path(), zip_policy()).await.unwrap();
        assert_eq!(files.len(), 1);
        assert!(files.contains_rel_path("a/b/c/x.zip"));
    }

    #[tokio::test]
    async fn scan_paths_returns_forward_slash_paths() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("a/b");
        std::fs::create_dir_all(&data).unwrap();
        std::fs::write(data.join("x.bi5"), b"bi5").unwrap();

        let files = scan_local_paths(dir.path(), bi5_policy()).await.unwrap();
        assert_eq!(files.len(), 1);
        assert!(files.contains("a/b/x.bi5"));
    }

    #[tokio::test]
    async fn scan_ignores_files_with_another_suffix() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("readme.txt"), b"hello").unwrap();
        std::fs::write(dir.path().join("x.zip.bak"), b"hello").unwrap();
        std::fs::write(dir.path().join("x.zipx"), b"hello").unwrap();
        assert!(
            scan_local_files(dir.path(), zip_policy())
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn scan_reclaims_stale_scratch_files_only() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("x.zip"), b"zip").unwrap();
        let stale = dir.path().join("x.zip.1234.tmp");
        std::fs::write(&stale, b"stale").unwrap();
        age(&stale, std::time::Duration::from_mins(10));
        let live = dir.path().join("y.zip.5678.tmp");
        std::fs::write(&live, b"in-flight").unwrap();
        let foreign = dir.path().join("notes.tmp");
        std::fs::write(&foreign, b"not ours").unwrap();

        let files = scan_local_files(dir.path(), zip_policy()).await.unwrap();
        assert_eq!(files.len(), 1);
        assert!(!stale.exists(), "an old scratch file must be removed");
        assert!(live.exists(), "a fresh scratch file may be in flight");
        assert!(foreign.exists(), "an unrelated tmp file must survive");
    }

    #[tokio::test]
    async fn the_all_policy_reclaims_legacy_and_fresh_scratch_files() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path();
        std::fs::write(data.join("x.bi5"), b"bi5").unwrap();
        std::fs::write(data.join("x.bi5.tmp"), b"legacy").unwrap();
        std::fs::write(data.join("y.bi5.42.tmp"), b"fresh").unwrap();
        let foreign = data.join("somebody-elses.tmp");
        std::fs::write(&foreign, b"do not touch").unwrap();

        let files = scan_local_paths(dir.path(), bi5_policy()).await.unwrap();
        assert_eq!(files.len(), 1);
        assert!(files.contains("x.bi5"));
        assert!(!data.join("x.bi5.tmp").exists());
        assert!(!data.join("y.bi5.42.tmp").exists());
        assert!(foreign.exists());
    }

    #[tokio::test]
    async fn empty_payloads_are_removed_when_the_policy_says_so() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("empty.bi5"), b"").unwrap();
        std::fs::write(dir.path().join("full.bi5"), b"bi5").unwrap();

        let files = scan_local_paths(dir.path(), bi5_policy()).await.unwrap();
        assert_eq!(files.len(), 1);
        assert!(files.contains("full.bi5"));
        assert!(!dir.path().join("empty.bi5").exists());
    }

    #[tokio::test]
    async fn empty_payloads_are_kept_when_drop_empty_is_off() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("empty.zip"), b"").unwrap();
        let files = scan_local_files(dir.path(), zip_policy()).await.unwrap();
        assert_eq!(
            files.len(),
            1,
            "the zip policy leaves emptiness to the consumer"
        );
    }

    // — LocalFileSet —

    #[test]
    fn contains_hash_agrees_with_contains_rel_path() {
        let mut set = LocalFileSet::default();
        set.insert_hash(rel_path_hash("a/b/c.zip"));
        assert!(set.contains_rel_path("a/b/c.zip"));
        assert!(set.contains_hash(rel_path_hash("a/b/c.zip")));
        assert!(!set.contains_rel_path("a/b/d.zip"));
    }

    #[test]
    fn absorb_unions_two_sets() {
        let mut a = LocalFileSet::default();
        a.insert_hash(rel_path_hash("a.zip"));
        let mut b = LocalFileSet::default();
        b.insert_hash(rel_path_hash("b.zip"));
        a.absorb(b);
        assert_eq!(a.len(), 2);
        assert!(a.contains_rel_path("a.zip"));
        assert!(a.contains_rel_path("b.zip"));
    }

    #[test]
    fn rel_path_hash_is_stable_and_distinguishing() {
        assert_eq!(rel_path_hash("a/b/c.zip"), rel_path_hash("a/b/c.zip"));
        assert_ne!(rel_path_hash("a.zip"), rel_path_hash("b.zip"));
        assert_ne!(
            rel_path_hash("binance/data/um/daily/klines/BTCUSDT/1m/x.zip"),
            rel_path_hash("binance/data/um/daily/klines/BTCUSDT/1d/x.zip"),
        );
    }

    #[tokio::test]
    async fn batching_does_not_change_the_result_set() {
        let dir = tempfile::tempdir().unwrap();
        let n = 500;
        for i in 0..n {
            std::fs::write(dir.path().join(format!("{i:06}.zip")), b"z").unwrap();
        }
        for batch in [1, 7, 64, n - 1, n, n + 1] {
            let files = scan_with_batch_size(dir.path(), batch);
            assert_eq!(files.len(), n, "batch size {batch} lost entries");
        }
    }
}
