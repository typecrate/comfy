//! Generation records: create/list/get/patch/delete, the `.log` event trail,
//! file-backed result assets, legacy base64 migration, restart reconciliation
//! and the lightweight summary projection.
//!
//! TypeScript origin: `endpoints/workflows/generation-store.ts` (794 lines),
//! with the list/get orchestration from `workflow-generate.ts` and the orphan
//! rules from `jobs/generation-reconcile.ts`.
//!
//! STORED SHAPE (unchanged):
//! ```text
//! <root>/comfy-workflows/<workflowId>/generation/<generateId>.json
//! <root>/comfy-workflows/<workflowId>/generation/<generateId>.log
//! <root>/comfy-workflows/<workflowId>/generation/<generateId>/<index>.<ext>
//! ```
//! Result payloads are NEVER stored in the json after the one-time migration:
//! items carry `file:<index>.<ext>` and the result endpoint redirects to the
//! static media mount. (The HTTP redirect itself is the transport wave's job.)
//!
//! ORDERING CONTRACT of [`ComfyStore::create_generation`] (relied on by
//! `POST .../run`):
//!   1. the generation json becomes durable,
//!   2. the `on_durable` callback runs (active-run registration),
//!   3. the parent `meta.modifiedDate` recency touch completes,
//!   4. the in-memory entry is returned.
//!
//! Nothing between (1) and (2) yields: the callback is synchronous and runs
//! inline, so a concurrent read during (3) already sees a registered run and
//! restart reconciliation can never fail a live one.

use std::path::Path;

use futures_util::future::join_all;
use futures_util::stream::{self, StreamExt};
use serde_json::{Map, Value};
use tokio::fs;
use tokio::io::AsyncWriteExt;

use super::{ComfyStore, StoreError, atomic_write, pretty_json, validate_path_component};
use crate::active_runs::SERVER_RESTARTED_RUN_ERROR;
use crate::base64_node::decode_base64_node;
use crate::model::{
    FILE_URL_PREFIX, Field, GENERATION_DIRECTORY, GENERATION_JSON_EXTENSION, GenerationEntry,
    GenerationPatch, GenerationPhase, GenerationResultItem, GenerationStatus, GenerationSummary,
    WORKFLOW_META_FILE, result_mime_extension,
};
use crate::time::{iso_millis, timestamp_id};

/// Longest sanitized generation name, in characters. The origin slices to 150
/// UTF-16 code units; code points are used here so a name can never be cut
/// mid-surrogate-pair (which would produce an unencodable file name).
pub const GENERATION_NAME_MAX_CHARS: usize = 150;

/// Bounded concurrency for the generation list sweep (each row may read a json,
/// reconcile it, migrate its assets and rewrite it).
const GENERATION_SCAN_CONCURRENCY: usize = 64;

/// A callback invoked once the generation json is durable and BEFORE the parent
/// meta recency touch. See [`CreateGenerationInput::on_durable`].
pub type DurableCallback = Box<dyn FnOnce(&GenerationEntry) + Send>;

/// Input for [`ComfyStore::create_generation`].
///
/// The origin's options object, minus the root/workflowId which the store owns.
/// `on_durable` is synchronous here: the only consumer registers in a
/// `HashSet`, and a synchronous callback is what makes the "nothing yields
/// between durable and registered" invariant structural instead of aspirational.
pub struct CreateGenerationInput {
    /// The workflow document snapshot to store (already preference-resolved
    /// for a run; the raw stored document for a snapshot).
    pub prompt: Map<String, Value>,
    /// Optional caller name; sanitized, with `-01`/`-02` collision suffixes.
    pub name: Option<String>,
    /// Display-name prefix for the fallback id:
    /// `<prefix>_<YYYYMMDD-HHMMSS>` (the historical dashboard run-name shape).
    pub name_prefix: Option<String>,
    /// True for `POST .../run`: stamps `runRequested: true` + `phase:
    /// 'preparing'` and leaves the historical snapshot shape otherwise.
    pub run_requested: bool,
    /// Runs exactly once after the json is durable and BEFORE the parent meta
    /// recency touch (active-run registration lives here).
    pub on_durable: Option<DurableCallback>,
}

impl CreateGenerationInput {
    /// A snapshot-only input (no server-owned run fields).
    pub fn new(prompt: Map<String, Value>) -> Self {
        Self {
            prompt,
            name: None,
            name_prefix: None,
            run_requested: false,
            on_durable: None,
        }
    }

    /// Set the caller-provided name (sanitized later).
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Set the display-name prefix used when the caller name is absent/unsafe.
    pub fn with_name_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.name_prefix = Some(prefix.into());
        self
    }

    /// Mark this as a server-owned run (`runRequested` + `phase: preparing`).
    pub fn server_owned(mut self) -> Self {
        self.run_requested = true;
        self
    }

    /// Register a durable callback (see [`Self::on_durable`]).
    pub fn on_durable<F>(mut self, callback: F) -> Self
    where
        F: FnOnce(&GenerationEntry) + Send + 'static,
    {
        self.on_durable = Some(Box::new(callback));
        self
    }
}

/// Make a caller-provided generation name safe as a file/id base.
///
/// Mirrors `sanitizeGenerationName` exactly, in its exact order:
/// trim -> filesystem-forbidden/control chars to `-` -> whitespace runs to `_`
/// -> leading dots removed -> trailing dots removed -> 150-character cap.
/// Returns `''` when nothing usable survives; the caller then falls back to the
/// timestamped default id.
///
/// JS `trim`/`\s` use the JavaScript whitespace set (see
/// [`crate::model::is_js_whitespace`]), which is why this does not call
/// `str::trim` directly.
pub fn sanitize_generation_name(name: &str) -> String {
    let cleaned: String = crate::model::js_trim(name)
        .chars()
        .map(|character| {
            // `[<>:"/\\|?*\x00-\x1f]` -> '-'. Control characters cover the
            // \x00-\x1f range; `< > " / \ | ? *` are the Windows-forbidden set.
            if character < '\u{20}'
                || matches!(
                    character,
                    '<' | '>' | '"' | '/' | '\\' | '|' | '?' | '*' | ':'
                )
            {
                '-'
            } else {
                character
            }
        })
        .collect();

    // `\s+` -> '_' (a run becomes one underscore).
    let mut collapsed = String::with_capacity(cleaned.len());
    let mut in_whitespace = false;
    for character in cleaned.chars() {
        if crate::model::is_js_whitespace(character) {
            if !in_whitespace {
                collapsed.push('_');
                in_whitespace = true;
            }
        } else {
            collapsed.push(character);
            in_whitespace = false;
        }
    }

    // No leading dots (hidden on POSIX) / trailing dots (invalid on Windows).
    let without_leading = collapsed.trim_start_matches('.');
    let without_trailing = without_leading.trim_end_matches('.');
    without_trailing
        .chars()
        .take(GENERATION_NAME_MAX_CHARS)
        .collect()
}

impl ComfyStore {
    /// Create one generation record below
    /// `<root>/comfy-workflows/<workflowId>/generation/` and touch the parent
    /// workflow's `modifiedDate`.
    ///
    /// One captured clock value drives the fallback id, `createdDate` and the
    /// parent recency stamp, so persisted ordering and the response agree
    /// exactly. The id base is reserved with `create_new`, so concurrent
    /// creates (even from two stores over the same root) can never overwrite
    /// one another.
    ///
    /// The caller is responsible for validating the workflow exists and for
    /// resolving the prompt document. An error AFTER the json becomes durable
    /// (the meta touch fails) leaves the record behind, exactly like the origin;
    /// the run orchestrator's `on_durable` capture is its cleanup hook.
    pub async fn create_generation(
        &self,
        workflow_id: &str,
        input: CreateGenerationInput,
    ) -> Result<GenerationEntry, StoreError> {
        let workflow = self.workflow_paths(workflow_id)?;
        let generation_dir = workflow.dir.join(GENERATION_DIRECTORY);

        let now = self.now_local();
        let now_iso = iso_millis(&now);

        let requested_name = input
            .name
            .as_deref()
            .map(sanitize_generation_name)
            .unwrap_or_default();
        let name_prefix = input
            .name_prefix
            .as_deref()
            .map(sanitize_generation_name)
            .unwrap_or_default();
        let stamp = timestamp_id(&now);
        let fallback_id = if name_prefix.is_empty() {
            stamp
        } else {
            format!("{name_prefix}_{stamp}")
        };
        // An explicit sanitized name wins over the prefix fallback.
        let base_id = if requested_name.is_empty() {
            fallback_id
        } else {
            requested_name
        };

        let generation = {
            // Serialize name reservation across this process. The lock scope is
            // the generation directory, not a file, because the candidate name
            // is what the critical section computes.
            let _reservation = self
                .lock_namespace(format!(
                    "{}|create-generation",
                    generation_dir.to_string_lossy()
                ))
                .await;
            fs::create_dir_all(&generation_dir).await?;

            let (generation_id, path, placeholder) =
                reserve_generation_record(&generation_dir, &base_id).await?;
            // The placeholder only reserves the name; the content is published
            // by the atomic rename below.
            drop(placeholder);

            let mut generation = GenerationEntry {
                id: generation_id,
                // Creation never seeds a display title: the caller `name` is an
                // id base only (see `requested_name` above), never a title.
                title: None,
                status: GenerationStatus::Pending,
                created_date: now_iso.clone(),
                completed_date: None,
                generated_time: None,
                error: None,
                prompt: input.prompt,
                result: Vec::new(),
                run_requested: None,
                phase: None,
                pod_url: None,
                prompt_id: None,
                started_date: None,
                attempts: None,
            };
            if input.run_requested {
                generation.run_requested = Some(true);
                generation.phase = Some(GenerationPhase::Preparing);
            }

            let bytes = serde_json::to_vec_pretty(&generation)?;
            if let Err(error) = atomic_write(&path, &bytes).await {
                // Leave no half-created record behind: the placeholder exists,
                // but its content was never published.
                let _ = fs::remove_file(&path).await;
                return Err(StoreError::Io(error));
            }
            generation
        };

        // (2) Registration window: synchronous, inline, no await in between.
        if let Some(callback) = input.on_durable {
            callback(&generation);
        }

        // (3) Parent recency touch. The workflow list already sorts on
        // `meta.modifiedDate`, so a new generation moves its workflow to the
        // top for every client.
        self.touch_workflow_modified_date(workflow_id, &workflow.dir, &now_iso)
            .await?;

        Ok(generation)
    }

    /// Read + normalize one generation record.
    ///
    /// `Ok(None)` for a missing, unreadable, invalid-UTF-8 or invalid-JSON file
    /// (`readGenerationFile`'s `catch { return null }`); an invalid id is
    /// [`StoreError::InvalidGenerationId`].
    pub async fn read_generation(
        &self,
        workflow_id: &str,
        generation_id: &str,
    ) -> Result<Option<GenerationEntry>, StoreError> {
        let paths = self.generation_paths(workflow_id, generation_id)?;
        let bytes = match fs::read(&paths.json).await {
            Ok(bytes) => bytes,
            Err(_) => return Ok(None),
        };
        let value: Value = match serde_json::from_slice(&bytes) {
            Ok(value) => value,
            Err(_) => return Ok(None),
        };
        Ok(GenerationEntry::from_json(&value, generation_id))
    }

    /// Replace one generation record (serialized with every other writer of the
    /// same file). The record is written pretty-printed, no trailing newline.
    pub async fn write_generation(
        &self,
        workflow_id: &str,
        generation_id: &str,
        entry: &GenerationEntry,
    ) -> Result<(), StoreError> {
        let paths = self.generation_paths(workflow_id, generation_id)?;
        let bytes = serde_json::to_vec_pretty(entry)?;
        let _guard = self.lock_path(&paths.json).await;
        fs::create_dir_all(&paths.dir).await?;
        atomic_write(&paths.json, &bytes).await?;
        Ok(())
    }

    /// Merge a partial patch into an existing generation record.
    ///
    /// The whole read-modify-write runs as ONE per-file operation, so two
    /// concurrent PATCHes/background stream writes apply in call order instead
    /// of losing an update. A replacement result array has its inline `data:`
    /// payloads persisted to asset files FIRST (the origin's endpoint does the
    /// same), so the stored json keeps only `file:` references.
    ///
    /// `Ok(None)` when the record is missing/unreadable.
    pub async fn patch_generation(
        &self,
        workflow_id: &str,
        generation_id: &str,
        patch: GenerationPatch,
    ) -> Result<Option<GenerationEntry>, StoreError> {
        let paths = self.generation_paths(workflow_id, generation_id)?;

        // Asset persistence is filesystem work on independent files and does
        // not need the record lock; taking it afterwards keeps the lock section
        // to the read-modify-write of the json.
        let mut patch = patch;
        if let Field::Value(items) = std::mem::take(&mut patch.result) {
            let persisted = self
                .persist_result_assets(workflow_id, generation_id, items)
                .await?;
            patch.result = Field::Value(persisted);
        }

        let _guard = self.lock_path(&paths.json).await;
        let Some(mut existing) = self.read_generation(workflow_id, generation_id).await? else {
            return Ok(None);
        };
        patch.apply(&mut existing);
        let bytes = serde_json::to_vec_pretty(&existing)?;
        atomic_write(&paths.json, &bytes).await?;
        Ok(Some(existing))
    }

    /// Delete a generation's files: the json record, its sibling `.log` trail
    /// and its media assets folder.
    ///
    /// Returns `false` when the json does not exist (the caller's 404 case).
    /// Log/asset cleanup is best-effort - a broken removal never fails the
    /// delete. Serialized with patches of the SAME record, so a delete queued
    /// while a patch is in flight runs after it.
    pub async fn delete_generation(
        &self,
        workflow_id: &str,
        generation_id: &str,
    ) -> Result<bool, StoreError> {
        let paths = self.generation_paths(workflow_id, generation_id)?;
        let _guard = self.lock_path(&paths.json).await;
        if fs::remove_file(&paths.json).await.is_err() {
            return Ok(false);
        }
        let _ = fs::remove_file(&paths.log).await;
        let _ = fs::remove_dir_all(&paths.assets).await;
        Ok(true)
    }

    /// List every generation as a lightweight summary, newest `createdDate`
    /// first.
    ///
    /// The sweep also heals: a run-owned record whose registration vanished
    /// (process restart) is reconciled to a terminal failure, and legacy inline
    /// base64 results are migrated to asset files. A missing generation folder
    /// is an empty list. Rows that fail to read/write are skipped rather than
    /// failing the whole poll.
    pub async fn list_generations(
        &self,
        workflow_id: &str,
    ) -> Result<Vec<GenerationSummary>, StoreError> {
        let workflow = self.workflow_paths(workflow_id)?;
        let generation_dir = workflow.dir.join(GENERATION_DIRECTORY);

        let mut generation_ids: Vec<String> = Vec::new();
        if let Ok(mut entries) = fs::read_dir(&generation_dir).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let is_file = entry
                    .file_type()
                    .await
                    .map(|kind| kind.is_file())
                    .unwrap_or(false);
                if !is_file {
                    continue;
                }
                let Some(file_name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                let Some(stem) = file_name.strip_suffix(GENERATION_JSON_EXTENSION) else {
                    continue;
                };
                // A json whose stem is not a safe single component (impossible
                // for files this server writes) is ignored, never allowed to
                // drive path construction.
                if validate_path_component(stem) {
                    generation_ids.push(stem.to_string());
                }
            }
        }

        let summaries = stream::iter(generation_ids.into_iter().map(|generation_id| async move {
            self.read_generation_summary(workflow_id, &generation_id)
                .await
        }))
        .buffer_unordered(GENERATION_SCAN_CONCURRENCY)
        .filter_map(|summary| async move { summary })
        .collect::<Vec<_>>()
        .await;

        Ok(sort_generation_summaries(summaries))
    }

    /// Read one full generation, applying the same reconciliation + migration
    /// heal as the list endpoint. `Ok(None)` when the record is missing.
    pub async fn get_generation(
        &self,
        workflow_id: &str,
        generation_id: &str,
    ) -> Result<Option<GenerationEntry>, StoreError> {
        let Some(entry) = self.read_generation(workflow_id, generation_id).await? else {
            return Ok(None);
        };
        let reconciled = self.reconcile_generation_run(workflow_id, entry).await?;
        let migrated = self
            .migrate_generation_assets(workflow_id, generation_id, reconciled)
            .await?;
        Ok(Some(migrated))
    }

    /// Reconcile one generation against this process's active-run registry.
    ///
    /// Rules (verbatim from `generation-reconcile.ts`):
    ///   * snapshot-only generations (`runRequested` absent) are never touched;
    ///   * completed/failed entries are already terminal;
    ///   * an entry with a live registration in THIS process is left running;
    ///   * everything else is patched failed + phase failed + completedDate now,
    ///     and a log line is appended.
    ///
    /// RACE-CRITICAL: `entry` was read OUTSIDE the per-record lock by the
    /// caller (`get_generation` / the list sweep). A live tracker can persist a
    /// terminal state and the orchestrator can unregister the active run in
    /// that window, so deciding from `entry` alone would overwrite a completed
    /// run with `SERVER_RESTARTED_RUN_ERROR`. The decision is therefore made
    /// against a FRESH read taken while holding the same per-generation lock
    /// that publishes the failed patch: terminal or still-active current state
    /// is served unchanged, and only a still-orphaned current record is failed.
    /// The lock is released before the independent `.log` append; calling
    /// `patch_generation` here would re-acquire the same non-reentrant lock.
    ///
    /// A record that disappeared mid-read is served unchanged. The patch/log are
    /// best-effort only in their file operations; an invalid id is an error.
    pub async fn reconcile_generation_run(
        &self,
        workflow_id: &str,
        entry: GenerationEntry,
    ) -> Result<GenerationEntry, StoreError> {
        // Fast path: snapshot-only records can never be reconciled, and an
        // already-terminal observation needs no lock (the terminal state is the
        // answer regardless of which terminal it is).
        if entry.run_requested != Some(true) || entry.status.is_terminal() {
            return Ok(entry);
        }

        let paths = self.generation_paths(workflow_id, &entry.id)?;
        let guard = self.lock_path(&paths.json).await;

        // Re-read under the write lock. This single read straddles both
        // racers: a completed/failed patch that won before us is seen as
        // terminal, and an active registration that still exists is seen as
        // live. Neither may be overwritten.
        let Some(mut current) = self.read_generation(workflow_id, &entry.id).await? else {
            // File disappeared mid-read - serve the last observed entry.
            return Ok(entry);
        };
        if current.run_requested != Some(true) || current.status.is_terminal() {
            return Ok(current);
        }
        if self
            .active_runs()
            .is_active(self.data_root(), workflow_id, &current.id)
        {
            return Ok(current);
        }

        let completed_date = self.now_iso();
        let patch = GenerationPatch {
            status: Field::Value(GenerationStatus::Failed),
            phase: Field::Value(GenerationPhase::Failed),
            error: Field::Value(SERVER_RESTARTED_RUN_ERROR.to_string()),
            completed_date: Field::Value(completed_date),
            ..GenerationPatch::default()
        };
        // Apply the patch to the FRESH state and publish it while the lock is
        // still held; this is the same read-modify-write section
        // `patch_generation` uses, just inlined to avoid recursive locking.
        patch.apply(&mut current);
        let bytes = serde_json::to_vec_pretty(&current)?;
        atomic_write(&paths.json, &bytes).await?;
        // The log file has its own lock, so it can be appended after the record
        // lock is released without producing an out-of-order record.
        drop(guard);
        self.append_generation_log(
            workflow_id,
            &entry.id,
            &format!("Generation FAILED: {SERVER_RESTARTED_RUN_ERROR}"),
        )
        .await;
        Ok(current)
    }

    /// Append a timestamped line to the generation's `.log` file.
    ///
    /// Best-effort: every filesystem failure is swallowed so a broken log never
    /// fails an in-flight generation. Appends are serialized per log file, so
    /// lines keep their chronological order even when many are emitted in rapid
    /// succession by the pod stream consumer.
    pub async fn append_generation_log(
        &self,
        workflow_id: &str,
        generation_id: &str,
        message: &str,
    ) {
        let Ok(paths) = self.generation_paths(workflow_id, generation_id) else {
            return;
        };
        let line = format!("[{}] {message}\n", self.now_iso());
        let _guard = self.lock_path(&paths.log).await;
        if let Some(parent) = paths.log.parent() {
            let _ = fs::create_dir_all(parent).await;
        }
        if let Ok(mut file) = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&paths.log)
            .await
        {
            let _ = file.write_all(line.as_bytes()).await;
            let _ = file.flush().await;
        }
    }

    /// Read a generation's `.log` trail as the log endpoint serves it.
    ///
    /// `Ok(None)` when the generation record itself is missing (the 404 case).
    /// A record without a `.log` file gets a trail synthesized from the json;
    /// a stored log is served in full, with no size cap.
    pub async fn read_generation_log(
        &self,
        workflow_id: &str,
        generation_id: &str,
    ) -> Result<Option<String>, StoreError> {
        let Some(entry) = self.read_generation(workflow_id, generation_id).await? else {
            return Ok(None);
        };
        let paths = self.generation_paths(workflow_id, generation_id)?;
        let Ok(raw) = fs::read(&paths.log).await else {
            return Ok(Some(self.synthesize_generation_log(&entry)));
        };
        Ok(Some(String::from_utf8_lossy(&raw).into_owned()))
    }

    /// Synthesize a chronological trail from the generation json, using the
    /// store clock for the "current status" line.
    pub fn synthesize_generation_log(&self, entry: &GenerationEntry) -> String {
        synthesize_generation_log_at(entry, &self.now_iso())
    }

    /// Persist inline `data:` result payloads as plain asset files.
    ///
    /// Per item (`persistResultAssets`):
    ///   * `data:` url -> bytes written to
    ///     `<assetsDir>/<index>.<ext>` (extension by resolved MIME type); the
    ///     item is returned with `url: "file:<index>.<ext>"`, the normalized
    ///     MIME type and the exact decoded byte size;
    ///   * `file:` / `http(s):` / malformed data URL -> untouched.
    ///
    /// All-or-nothing PER ITEM: a failed asset write keeps that item's original
    /// inline payload (the legacy result path still serves it). When nothing is
    /// inline the result array is returned without touching the filesystem.
    /// Decoding happens up front; the files are then written CONCURRENTLY.
    pub async fn persist_result_assets(
        &self,
        workflow_id: &str,
        generation_id: &str,
        results: Vec<GenerationResultItem>,
    ) -> Result<Vec<GenerationResultItem>, StoreError> {
        let paths = self.generation_paths(workflow_id, generation_id)?;

        let decoded = results
            .iter()
            .enumerate()
            .map(|(index, item)| {
                decode_data_url_payload(&item.url).map(|payload| {
                    // `item.mimeType || decoded.mime`: an item-supplied MIME
                    // wins, an empty one falls back to the data: meta.
                    let resolved_mime = if item.mime_type.is_empty() {
                        payload.mime
                    } else {
                        item.mime_type.clone()
                    };
                    let file_name = format!("{index}{}", result_mime_extension(&resolved_mime));
                    PreparedAsset {
                        bytes: payload.bytes,
                        file_name,
                        resolved_mime,
                    }
                })
            })
            .collect::<Vec<_>>();

        if decoded.iter().all(Option::is_none) {
            // Nothing inline - zero filesystem work.
            return Ok(results);
        }
        if fs::create_dir_all(&paths.assets).await.is_err() {
            // Cannot even create the folder: keep every payload inline.
            return Ok(results);
        }

        let writes = results.into_iter().zip(decoded).map(|(mut item, asset)| {
            let assets_dir = paths.assets.clone();
            async move {
                let Some(asset) = asset else {
                    return item;
                };
                let asset_path = assets_dir.join(&asset.file_name);
                // Asset files are read by the static media mount without a
                // lock; serialize + publish atomically so a concurrent viewer
                // never sees a truncated image.
                let _guard = self.lock_path(&asset_path).await;
                if atomic_write(&asset_path, &asset.bytes).await.is_ok() {
                    item.url = format!("{FILE_URL_PREFIX}{}", asset.file_name);
                    item.mime_type = asset.resolved_mime;
                    item.size = asset.bytes.len() as u64;
                }
                item
            }
        });
        Ok(join_all(writes).await)
    }

    /// One-time heal for generations stored before file-backed results.
    ///
    /// If the entry still carries inline `data:` payloads, move them to asset
    /// files and rewrite the json with `file:` references. Returns the entry to
    /// serve from - migrated whenever possible, the ORIGINAL when the json
    /// rewrite fails (the read endpoints then hit their fallback path and the
    /// next read retries). A no-op (same entry, no I/O) when nothing inline
    /// remains.
    pub async fn migrate_generation_assets(
        &self,
        workflow_id: &str,
        generation_id: &str,
        entry: GenerationEntry,
    ) -> Result<GenerationEntry, StoreError> {
        if !entry
            .result
            .iter()
            .any(|item| item.url.starts_with("data:"))
        {
            return Ok(entry);
        }
        let mut migrated = entry;
        migrated.result = self
            .persist_result_assets(workflow_id, generation_id, migrated.result)
            .await?;
        // Best-effort rewrite: a failed rewrite never loses data - the asset
        // files exist and the original json stays authoritative until retry.
        let _ = self
            .write_generation(workflow_id, generation_id, &migrated)
            .await;
        Ok(migrated)
    }

    /// Read, reconcile, migrate and project one generation for the list sweep.
    async fn read_generation_summary(
        &self,
        workflow_id: &str,
        generation_id: &str,
    ) -> Option<GenerationSummary> {
        let entry = self
            .read_generation(workflow_id, generation_id)
            .await
            .ok()??;
        let reconciled = self
            .reconcile_generation_run(workflow_id, entry)
            .await
            .ok()?;
        let migrated = self
            .migrate_generation_assets(workflow_id, generation_id, reconciled)
            .await
            .ok()?;
        Some(migrated.to_summary())
    }

    /// Persist `modifiedDate` into the parent `meta.json` under the meta lock.
    ///
    /// A missing/malformed meta is an error that propagates out of
    /// [`Self::create_generation`] AFTER the generation json became durable,
    /// exactly like the origin's throwing `touchWorkflowModifiedDate`.
    async fn touch_workflow_modified_date(
        &self,
        workflow_id: &str,
        workflow_dir: &Path,
        modified_date: &str,
    ) -> Result<(), StoreError> {
        let meta_path = workflow_dir.join(WORKFLOW_META_FILE);
        let _guard = self.lock_path(&meta_path).await;
        let bytes = fs::read(&meta_path)
            .await
            .map_err(|_| StoreError::WorkflowNotFound(workflow_id.to_string()))?;
        let mut meta: Value = serde_json::from_slice(&bytes)
            .map_err(|_| StoreError::CorruptWorkflow(workflow_id.to_string()))?;
        let object = meta
            .as_object_mut()
            .ok_or_else(|| StoreError::CorruptWorkflow(workflow_id.to_string()))?;
        object.insert(
            "modifiedDate".to_string(),
            Value::String(modified_date.to_string()),
        );
        atomic_write(&meta_path, &pretty_json(&meta)?).await?;
        Ok(())
    }
}

/// A decoded inline payload ready to be written as an asset file.
struct PreparedAsset {
    bytes: Vec<u8>,
    file_name: String,
    resolved_mime: String,
}

/// The MIME + raw bytes decoded from a `data:` URL.
struct DecodedDataUrl {
    mime: String,
    bytes: Vec<u8>,
}

/// Decode a `data:` URL body (the caller has already stripped/checked the
/// `data:` prefix): only `;base64` payloads are understood, the MIME is the
/// `^data:([^;,]*)` capture, and a structurally invalid data URL returns
/// `None`.
///
/// Node's `Buffer.from(payload, 'base64')` is infallible, so once the data URL
/// shape is valid the bytes are always produced (possibly empty). See
/// [`decode_base64_node`] for the exact lenient semantics shared by every
/// legacy payload path.
fn decode_data_url_payload(url: &str) -> Option<DecodedDataUrl> {
    // `if (!url.startsWith('data:')) return null`.
    let url = url.strip_prefix("data:")?;
    let comma = url.find(',')?;
    let meta = &url[..comma];
    let payload = &url[comma + 1..];
    // `if (!/;base64/i.test(meta)) return null`.
    if !meta.to_ascii_lowercase().contains(";base64") {
        return None;
    }
    // `^data:([^;,]*)` on the ORIGINAL url; after stripping the prefix the
    // capture is the leading run before ';'/','.
    let mime = meta.split([';', ',']).next().unwrap_or("").to_string();
    let bytes = decode_base64_node(payload);
    Some(DecodedDataUrl { mime, bytes })
}

/// Whether a `file:` reference names exactly what this server writes into a
/// generation's assets folder: `<index>` or `<index>.<alphanumeric extension>`.
///
/// The origin's result endpoint guards every stored `file:` reference with
/// `/^\d+(\.[a-z0-9]+)?$/i` before building the static-media redirect, so a
/// hand-edited generation json cannot escape its asset directory. The transport
/// should call this before constructing a path; the store never resolves a
/// `file:` reference by itself.
pub fn is_result_asset_file_name(file_name: &str) -> bool {
    let mut parts = file_name.splitn(2, '.');
    let Some(index) = parts.next() else {
        return false;
    };
    if index.is_empty() || !index.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    match parts.next() {
        None => true,
        Some(extension) => {
            !extension.is_empty() && extension.bytes().all(|byte| byte.is_ascii_alphanumeric())
        }
    }
}

/// Reserve a fresh `<base>.json`, `<base>-01.json`, `<base>-02.json`, ...
/// record. `create_new` is the atomic name reservation: it fails if the file
/// already exists, so no exists-then-write race can overwrite a concurrent
/// record. The returned handle is the placeholder the atomic rename replaces.
async fn reserve_generation_record(
    directory: &Path,
    base: &str,
) -> std::io::Result<(String, std::path::PathBuf, fs::File)> {
    let mut counter: u64 = 0;
    loop {
        let generation_id = if counter == 0 {
            base.to_string()
        } else {
            // `String(counter).padStart(2, '0')`: -01..-99, then -100.
            format!("{base}-{counter:02}")
        };
        let path = directory.join(format!("{generation_id}{GENERATION_JSON_EXTENSION}"));
        match fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .await
        {
            Ok(placeholder) => return Ok((generation_id, path, placeholder)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                counter += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

/// `createdDate` descending, missing dates as `''`; ties break by id descending
/// so the list is deterministic even with a pinned clock. The origin sorts the
/// same field descending over an unspecified readdir order.
fn sort_generation_summaries(mut summaries: Vec<GenerationSummary>) -> Vec<GenerationSummary> {
    summaries.sort_by(|left, right| {
        right
            .created_date
            .cmp(&left.created_date)
            .then_with(|| right.id.cmp(&left.id))
    });
    summaries
}

/// Build the fallback trail for a generation without a `.log` file.
///
/// Format is the origin's verbatim (`workflow-log.ts:64-87`): a notice line, a
/// blank line, creation, terminal-or-current status, then the error or the
/// result count. `now_iso` is injected so tests are deterministic.
pub fn synthesize_generation_log_at(entry: &GenerationEntry, now_iso: &str) -> String {
    let mut lines: Vec<String> = vec![
        "(no .log file recorded for this generation — trail synthesized from the generation json)"
            .to_string(),
        String::new(),
    ];
    if !entry.created_date.is_empty() {
        lines.push(format!(
            "[{}] Generation created (status: pending)",
            entry.created_date
        ));
    }
    match entry
        .completed_date
        .as_deref()
        .filter(|value| !value.is_empty())
    {
        Some(completed_date) => {
            let mut line = format!(
                "[{completed_date}] Generation {}",
                entry.status.as_str().to_uppercase()
            );
            if let Some(generated_time) = entry
                .generated_time
                .as_deref()
                .filter(|value| !value.is_empty())
            {
                line.push_str(&format!(" in {generated_time}"));
            }
            lines.push(line);
        }
        None => lines.push(format!(
            "[{now_iso}] Current status: {} (not finished)",
            entry.status.as_str()
        )),
    }
    if let Some(error) = entry.error.as_deref().filter(|value| !value.is_empty()) {
        lines.push(format!("Error: {error}"));
    } else if entry.status == GenerationStatus::Completed {
        lines.push(format!("{} result(s)", entry.result.len()));
    }
    lines.join("\n")
}
