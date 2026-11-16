//! Step 2: acquire the run's exclusive resources.
//!
//! Everything here is per-run state that later steps borrow: the output
//! directory lock, the cache, the HTTP client, the local file index, the
//! resolved date window and the cancellation token.

use dd_common::http::{HttpTimeouts, build_client};
use dd_common::lock::{LockError, RunLock};
use dd_common::scan::{LocalFileSet, ScanPolicy, ScratchPolicy, scan_local_files};

use crate::AppError;
use crate::cache::Cache;
use crate::cancel::CancelToken;
use crate::config::Config;
use crate::dataset::DownloadJob;
use crate::endpoints::Endpoints;

/// Everything one run needs after configuration has been loaded.
pub(crate) struct PreparedRun {
    /// Shared HTTP client.
    pub(crate) client: reqwest::Client,
    /// Persistent start-date cache.
    pub(crate) cache: Cache,
    /// Relative paths already present on disk.
    pub(crate) local: LocalFileSet,
    /// Effective concurrency, capped by the descriptor limit.
    pub(crate) concurrency: usize,
    /// Inclusive end of the download window.
    pub(crate) end: chrono::NaiveDate,
    /// Normalized symbols (uppercased, sorted, deduplicated).
    pub(crate) symbols: Vec<String>,
    /// Expanded dataset jobs.
    pub(crate) jobs: Vec<DownloadJob>,
    /// Cooperative cancellation shared by every stage.
    pub(crate) cancel: CancelToken,
    /// Base URLs for this run.
    pub(crate) endpoints: Endpoints,
    /// Held until the run finishes; dropping it releases the source directory.
    _lock: RunLock,
}

/// Acquire every resource and derive the batch's fixed inputs.
///
/// # Errors
///
/// Returns [`AppError`] when the source directory is already locked by another
/// run, the HTTP client cannot be built, or the local file scan fails.
pub(crate) async fn run(
    cfg: &Config,
    endpoints: Endpoints,
    cancel: CancelToken,
) -> Result<PreparedRun, AppError> {
    // Concurrent runs over one source directory are not supported: they would
    // contend on the same cache documents and race on destination files. The
    // guard turns that into an immediate, explicit error.
    let source_root = cfg.source_root();
    let lock = RunLock::acquire(&source_root, "binance")
        .await
        .map_err(|error| match error {
            LockError::Held { root, owner, .. } => {
                AppError::Data(crate::error::FailureReport::new(format!(
                    "another downloader run ({owner}) already holds {}; \
                     concurrent runs over one source directory are not supported",
                    root.display()
                )))
            }
            LockError::Io { source, .. } => AppError::Io(source),
            LockError::Join(error) => AppError::Join(error),
        })?;

    let cache = Cache::new(&source_root);
    let client = build_client(
        concat!(env!("CARGO_PKG_NAME"), "/", env!("CARGO_PKG_VERSION")),
        HttpTimeouts::default(),
    )?;
    let local = scan_local_files(
        &source_root,
        ScanPolicy {
            suffix: ".zip",
            scratch: ScratchPolicy::OlderThan(std::time::Duration::from_mins(5)),
            drop_empty: false,
        },
    )
    .await
    .map_err(|e| AppError::Join(e.into_join()))?;

    // The configured concurrency is a request; the descriptor limit has the
    // final say. Every in-flight download holds a socket *and* a temporary
    // file, so exceeding the limit turns into `EMFILE` and a wave of failed
    // downloads rather than a faster run.
    let concurrency = dd_common::limits::effective_concurrency(cfg.concurrency());
    if concurrency < cfg.concurrency() {
        tracing::warn!(
            requested = cfg.concurrency(),
            effective = concurrency,
            "concurrency reduced to fit the process descriptor limit",
        );
    }

    // The archive partitions days by UTC midnight, so "yesterday" must be UTC.
    let end = cfg.resolved_end(dd_common::time::utc_today());
    let symbols = cfg.symbols().to_vec();
    let jobs = cfg.jobs().to_vec();

    tracing::info!(
        market = %cfg.market(),
        symbols = symbols.len(),
        jobs = jobs.len(),
        total = symbols.len() * jobs.len(),
        concurrency,
        local_files = local.len(),
        "starting batch download",
    );
    if cfg.start().is_none() {
        tracing::info!(
            count = symbols.len(),
            "the first start-date of every symbol is resolved up front -- one request to \
             the market API and one bucket listing per job -- and cached for 30 days; \
             this can take a while on a fresh run",
        );
    }

    Ok(PreparedRun {
        client,
        cache,
        local,
        concurrency,
        end,
        symbols,
        jobs,
        cancel,
        endpoints,
        _lock: lock,
    })
}
