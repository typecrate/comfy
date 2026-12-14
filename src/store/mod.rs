//! The native storage/domain layer: the workflow database, the generation
//! records, their logs and media assets, all below one database root.
//!
//! TypeScript origins:
//!   * `endpoints/workflows/workflow-{create,list,get,patch,delete}.ts`
//!   * `endpoints/workflows/generation-store.ts` (the record shape, per-file
//!     serialization, assets, migration, log trail)
//!   * `endpoints/workflows/workflow-generate.ts` (list/get reconciliation +
//!     migration sweep, create/update/delete record plumbing)
//!   * `jobs/generation-reconcile.ts` (restart-orphan reconciliation)
//!   * `jobs/preferences.ts` (lives in [`crate::preferences`])
//!
//! LAYOUT (unchanged, on purpose - the dashboard and the static media mount
//! depend on it byte for byte):
//! ```text
//! <root>/comfy-workflows/<workflowId>/
//!   workflow.json                     ComfyUI document (lossless)
//!   meta.json                         dashboard metadata
//!   generation/<generateId>.json      generation record
//!   generation/<generateId>.log       timestamped event trail
//!   generation/<generateId>/<i>.<ext> result media payloads (`file:` urls)
//!   chat-history.json                 per-chatbox dialog revisions (NOT in the
//!                                     TypeScript origin; see `store::chat`)
//! <root>/preferences/variables/<profile>.json
//! ```
//!
//! CONCURRENCY MODEL (the part that differs from an event-loop port):
//!   * Every read-modify-write of ONE file is serialized through a per-path
//!     tokio mutex ([`KeyedLocks`]); the origin used a per-path promise chain
//!     for the same guarantee. Locks are per generation json / meta json / log
//!     / asset file - never global, and never held across network IO (this
//!     layer has no network IO at all).
//!   * The lock MAP itself is guarded by a `std` mutex only long enough to
//!     clone an `Arc`; the map lock is never held while a file lock is awaited.
//!     Stale entries are swept when the map grows, so a long-lived server does
//!     not leak one entry per generation forever.
//!   * Independent reads (workflow meta sweep, generation list) run
//!     concurrently with a bounded `buffer_unordered`, so a directory with
//!     thousands of generations never opens thousands of files at once.
//!   * Writes are atomic: bytes go to a same-directory hidden temp file and are
//!     renamed over the destination. A concurrent reader therefore sees the old
//!     complete document or the new complete document, never a truncated one.
//!
//! ID SAFETY: every id that reaches `Path::join` is validated by
//! [`validate_path_component`] first. The origin passed `parameters.path.id`
//! straight into `path.join`; a port must not preserve that traversal hole.
//! Normal ids (timestamped folders, sanitized generation names) are unaffected.

pub mod chat;
pub mod generation;
pub mod workflow;

use std::collections::HashMap;
use std::ffi::OsStr;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use chrono::{DateTime, Local};
use tokio::sync::{Mutex, OwnedMutexGuard};

use crate::active_runs::ActiveRuns;
use crate::model::{COMFY_WORKFLOWS_DIRECTORY, GENERATION_DIRECTORY, WORKFLOW_META_FILE};
use crate::time::{Clock, SystemClock, iso_millis};

/// Sweep the lock map once it holds more than this many entries. Below the
/// threshold the map is tiny and sweeping on every acquisition would cost more
/// than the memory it saves.
const LOCK_SWEEP_THRESHOLD: usize = 1024;

/// One shared database handle.
///
/// Construct it once and share it (`Arc<ComfyStore>`) between the gateway and
/// both worker listeners - that is what makes per-file serialization and the
/// active-run registry cover the whole process, exactly like the origin's
/// module-level promise chains and `Set`.
pub struct ComfyStore {
    root: PathBuf,
    clock: Arc<dyn Clock>,
    locks: KeyedLocks,
    active_runs: ActiveRuns,
}

impl std::fmt::Debug for ComfyStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ComfyStore")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl ComfyStore {
    /// A store rooted at `root` using the system clock.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self::with_clock(root, Arc::new(SystemClock))
    }

    /// A store with an injected clock (deterministic tests/replay).
    pub fn with_clock(root: impl Into<PathBuf>, clock: Arc<dyn Clock>) -> Self {
        Self {
            root: root.into(),
            clock,
            locks: KeyedLocks::new(),
            active_runs: ActiveRuns::new(),
        }
    }

    /// The service-provided database root.
    pub fn data_root(&self) -> &Path {
        &self.root
    }

    /// `<root>/comfy-workflows` - this distribution's namespace.
    pub fn workflows_dir(&self) -> PathBuf {
        self.root.join(COMFY_WORKFLOWS_DIRECTORY)
    }

    /// The injected clock (read-only; tests may pin it).
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// The current local instant.
    pub fn now_local(&self) -> DateTime<Local> {
        self.clock.now()
    }

    /// The current instant as `toISOString()` (`YYYY-MM-DDTHH:MM:SS.sssZ`).
    pub fn now_iso(&self) -> String {
        iso_millis(&self.now_local())
    }

    /// The process-local active-run registry. Runs registered here survive
    /// reconciliation.
    pub fn active_runs(&self) -> &ActiveRuns {
        &self.active_runs
    }

    /// One workflow folder's paths, after id validation.
    pub fn workflow_paths(&self, workflow_id: &str) -> Result<WorkflowPaths, StoreError> {
        check_workflow_id(workflow_id)?;
        let dir = self.workflows_dir().join(workflow_id);
        Ok(WorkflowPaths {
            document: dir.join(crate::model::WORKFLOW_DOCUMENT_FILE),
            meta: dir.join(WORKFLOW_META_FILE),
            dir,
        })
    }

    /// One generation's record/log/asset paths, after id validation.
    ///
    /// The assets directory is a SIBLING folder named after the generation
    /// (not `<id>.json/`), exactly as `generationAssetsDirPath` specifies.
    pub fn generation_paths(
        &self,
        workflow_id: &str,
        generation_id: &str,
    ) -> Result<GenerationPaths, StoreError> {
        let workflow = self.workflow_paths(workflow_id)?;
        check_generation_id(generation_id)?;
        let dir = workflow.dir.join(GENERATION_DIRECTORY);
        Ok(GenerationPaths {
            json: dir.join(format!(
                "{generation_id}{}",
                crate::model::GENERATION_JSON_EXTENSION
            )),
            log: dir.join(format!(
                "{generation_id}{}",
                crate::model::GENERATION_LOG_EXTENSION
            )),
            assets: dir.join(generation_id),
            dir,
        })
    }

    /// The chat-history document path of one workflow, after id validation.
    ///
    /// ONE document holds every chatbox of the workflow
    /// (`<workflow>/chat-history.json`); the `chatboxKey` members are map keys
    /// inside it, never path components, so a `:`-carrying key is safe.
    pub fn chat_history_path(&self, workflow_id: &str) -> Result<PathBuf, StoreError> {
        let workflow = self.workflow_paths(workflow_id)?;
        Ok(workflow.dir.join(crate::model::CHAT_HISTORY_FILE))
    }

    /// Acquire the per-path file lock. The key is the full path so two stores
    /// over the same root in one process serialize each other for free.
    pub(crate) async fn lock_path(&self, path: &Path) -> OwnedMutexGuard<()> {
        self.locks.acquire(lock_key(path)).await
    }

    /// Acquire a namespace lock (used for generation-name reservation).
    pub(crate) async fn lock_namespace(&self, key: String) -> OwnedMutexGuard<()> {
        self.locks.acquire(key).await
    }
}

/// Paths of one workflow folder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkflowPaths {
    /// The workflow folder.
    pub dir: PathBuf,
    /// `workflow.json`.
    pub document: PathBuf,
    /// `meta.json`.
    pub meta: PathBuf,
}

/// Paths of one generation record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GenerationPaths {
    /// The containing `<workflow>/generation` directory.
    pub dir: PathBuf,
    /// `<id>.json`.
    pub json: PathBuf,
    /// `<id>.log`.
    pub log: PathBuf,
    /// `<id>/` media asset folder.
    pub assets: PathBuf,
}

/// The storage layer's single error type.
///
/// HTTP mapping notes for the transport wave (the origin's status codes are
/// deliberately preserved where they are surprising):
///   * [`StoreError::NameRequired`] / [`StoreError::RawRequired`] /
///     [`StoreError::EmptyWorkflowPatch`] -> 400.
///   * [`StoreError::RawDocumentNull`] -> 500 (the origin throws inside
///     `countNodes(null)` and its catch-all answers 500).
///   * [`StoreError::InvalidWorkflowId`] / [`StoreError::InvalidGenerationId`]
///     -> 400 (the origin would have attempted the path; traversal is refused
///     at the storage boundary instead).
///   * `get_workflow` / `get_generation` / `read_generation_log` answer
///     `Ok(None)` for a missing record -> 404.
///   * `patch_workflow` / any IO/JSON error -> 500, matching the origin's single
///     catch-all ("Failed to update workflow" / "Failed to read workflow data").
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// A workflow id contained a path separator, a control character, a drive
    /// separator, or was `.`/`..`/empty.
    #[error("invalid workflow id: {0:?}")]
    InvalidWorkflowId(String),
    /// A generation id contained a path separator, a control character, a
    /// drive separator, or was `.`/`..`/empty.
    #[error("invalid generation id: {0:?}")]
    InvalidGenerationId(String),
    /// `POST /v1/comfy/workflows` without a name.
    #[error("name is required")]
    NameRequired,
    /// `POST /v1/comfy/workflows` without a raw document.
    #[error("raw workflow JSON is required")]
    RawRequired,
    /// `PATCH /v1/comfy/workflows/:id` with an empty body.
    #[error("At least one field (name, description, raw, tags) must be provided")]
    EmptyWorkflowPatch,
    /// `PATCH` provided `raw: null`. The origin's `countNodes(null)` throws and
    /// its catch-all turns that into 500, so this is an error rather than a
    /// silent no-op (the transport maps it to 500).
    #[error("raw workflow JSON must not be null")]
    RawDocumentNull,
    /// The workflow folder/meta is gone (list/create callers treat it as 404;
    /// `patch_workflow` maps it to the origin's 500).
    #[error("workflow not found: {0}")]
    WorkflowNotFound(String),
    /// A stored workflow/meta document is present but unreadable as JSON, or an
    /// expected json shape is not an object.
    #[error("workflow data is unreadable: {0}")]
    CorruptWorkflow(String),
    /// Filesystem failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// JSON encoding failure (a value that cannot be serialized - impossible
    /// for the JSON value model, but kept as the honest error type).
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// Whether a string is safe as ONE path component.
///
/// Rejects empty, `.`, `..`, POSIX/Windows separators, NUL, other control
/// characters and `:` (a Windows drive/ADS separator). Every normal id this
/// server produces - local timestamps, sanitized names with letters, digits,
/// `_`, `-`, `.` - passes unchanged.
pub fn validate_path_component(value: &str) -> bool {
    !value.is_empty()
        && value != "."
        && value != ".."
        && !value
            .chars()
            .any(|character| matches!(character, '/' | '\\' | '\0' | ':') || character.is_control())
}

/// Validate a workflow id, producing the storage error the transport maps to
/// 400.
pub(crate) fn check_workflow_id(workflow_id: &str) -> Result<(), StoreError> {
    if validate_path_component(workflow_id) {
        Ok(())
    } else {
        Err(StoreError::InvalidWorkflowId(workflow_id.to_string()))
    }
}

/// Validate a generation id, producing the storage error the transport maps to
/// 400.
pub(crate) fn check_generation_id(generation_id: &str) -> Result<(), StoreError> {
    if validate_path_component(generation_id) {
        Ok(())
    } else {
        Err(StoreError::InvalidGenerationId(generation_id.to_string()))
    }
}

/// The per-file lock registry.
///
/// The origin chained `Promise`s per file path. A tokio mutex per path gives the
/// same FIFO effect without a promise chain whose rejection handling is subtle:
/// every waiter sees the lock after its predecessor releases it, whether that
/// predecessor succeeded or failed.
#[derive(Debug, Default)]
struct KeyedLocks {
    inner: StdMutex<HashMap<String, Arc<Mutex<()>>>>,
}

impl KeyedLocks {
    fn new() -> Self {
        Self::default()
    }

    async fn acquire(&self, key: String) -> OwnedMutexGuard<()> {
        // Clone the Arc out of the map under a SHORT std-lock section; awaiting
        // the tokio mutex after dropping it is what keeps the map lock
        // short-lived and non-blocking.
        let mutex = {
            let mut guard = self
                .inner
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard
                .entry(key)
                .or_insert_with(|| Arc::new(Mutex::new(())))
                .clone()
        };
        let owned = mutex.lock_owned().await;
        self.sweep();
        owned
    }

    /// Drop map entries nobody holds or queues on. Safe because:
    ///   * the map lock is held, so no new waiter can clone an entry mid-sweep;
    ///   * an entry with `strong_count == 1` is referenced by the map only
    ///     (a holder's `OwnedMutexGuard` owns an `Arc`, a queued waiter owns an
    ///     `Arc`, so either one would make the count >= 2).
    fn sweep(&self) {
        let mut guard = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if guard.len() <= LOCK_SWEEP_THRESHOLD {
            return;
        }
        let stale = guard
            .iter()
            .filter(|(_, mutex)| Arc::strong_count(mutex) == 1)
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>();
        for key in stale {
            if guard
                .get(&key)
                .is_some_and(|mutex| Arc::strong_count(mutex) == 1)
            {
                guard.remove(&key);
            }
        }
    }
}

/// A lock-map key for one filesystem path.
fn lock_key(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// Monotonic suffix for temp-file names. `pid + counter` is unique enough
/// within one process; a second process over the same database gets the pid
/// component (the store never coordinates two processes, matching the origin).
static ATOMIC_TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Write `bytes` to `path` atomically: temp file in the SAME directory, then
/// rename over the destination.
///
/// Temp-file+rename is what upgrades the origin's `fs.writeFile` (visible
/// truncated to a concurrent reader) into an all-or-nothing publish, and it is
/// the mechanism the objective's "prefer atomic writes" asks for. No fsync is
/// performed - the origin never waited for durability, and a per-write fsync
/// would serialize media-heavy workloads for a guarantee nobody observes
/// (process-crash durability, not power-loss durability).
pub(crate) async fn atomic_write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = path.parent().ok_or_else(|| {
        std::io::Error::new(ErrorKind::InvalidInput, "document path has no parent")
    })?;
    let name = path
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or("document");
    let sequence = ATOMIC_TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp = parent.join(format!(".{name}.tmp-{}-{sequence}", std::process::id()));

    tokio::fs::write(&temp, bytes).await?;
    let renamed = tokio::fs::rename(&temp, path).await;

    // Windows refuses to rename onto an existing file. The origin never needed
    // this branch (Node's fs.writeFile truncates in place), so the fallback is
    // unlink-then-rename and only on the two Windows error kinds.
    #[cfg(windows)]
    let renamed = match renamed {
        Err(error)
            if matches!(
                error.kind(),
                ErrorKind::PermissionDenied | ErrorKind::AlreadyExists
            ) =>
        {
            let _ = tokio::fs::remove_file(path).await;
            tokio::fs::rename(&temp, path).await
        }
        other => other,
    };

    if renamed.is_err() {
        let _ = tokio::fs::remove_file(&temp).await;
    }
    renamed
}

/// Serialize a JSON value in the store's canonical on-disk form: two-space
/// indented, no trailing newline - `JSON.stringify(value, null, 2)`.
pub(crate) fn pretty_json(value: &serde_json::Value) -> Result<Vec<u8>, serde_json::Error> {
    serde_json::to_vec_pretty(value)
}
