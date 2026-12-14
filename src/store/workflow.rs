//! Workflow CRUD over `<root>/comfy-workflows/<id>/{workflow.json,meta.json}`.
//!
//! TypeScript origins: `workflow-create.ts` (create + metadata extraction),
//! `workflow-list.ts` (search/sort), `workflow-get.ts` (full read),
//! `workflow-patch.ts` (partial update), `workflow-delete.ts` (folder delete).
//!
//! NORMALIZATION the port preserves:
//!   * `id` is the folder name; `name` falls back to `'Untitled Workflow'`;
//!     `nodeCount` is `typeof number ? value : 0`; unknown keys survive a PATCH.
//!   * The list sorts by `modifiedDate` DESCENDING with `''` for a missing
//!     date; the create/PATCH stamp is the SAME captured clock value that names
//!     the folder, so the persisted ordering and the response agree exactly.
//!   * Search is `q = query.trim().toLowerCase()` matched as a case-insensitive
//!     substring against name, description and tags; a blank query disables it.
//!   * A PATCH with `raw` re-derives `nodeCount`, `tags` (unless an explicit
//!     `tags` was sent) and `inputFields`, rewrites `workflow.json`, and always
//!     bumps `modifiedDate`.
//!   * A PATCH on a missing/corrupt meta answers the origin's catch-all 500
//!     (represented here as an error the transport maps); a GET on a missing
//!     folder/file answers 404.

use std::path::Path;

use futures_util::stream::{self, StreamExt};
use serde_json::{Value, json};
use tokio::fs;

use super::{ComfyStore, StoreError, atomic_write, pretty_json};
use crate::model::{
    CreateWorkflowInput, WORKFLOW_DOCUMENT_FILE, WORKFLOW_META_FILE, Workflow, WorkflowMeta,
    WorkflowPatch, js_string, js_trim, js_truthy,
};
use crate::time::{iso_millis, timestamp_id};

/// Bounded concurrency for the meta sweep. The list endpoint is polled while
/// generations run; reading every meta.json concurrently but with a cap keeps
/// the sweep fast without letting a huge database exhaust file descriptors.
const WORKFLOW_SCAN_CONCURRENCY: usize = 64;

impl ComfyStore {
    /// List every workflow metadata row, newest `modifiedDate` first.
    ///
    /// A missing database directory is an empty list (never an error), a
    /// folder without a readable `meta.json` is skipped, and search mirrors the
    /// origin's trim/lowercase substring rule.
    pub async fn list_workflows(
        &self,
        search: Option<&str>,
    ) -> Result<Vec<WorkflowMeta>, StoreError> {
        let database_dir = self.workflows_dir();
        let mut folder_names: Vec<String> = Vec::new();

        // `readdir` failure (missing dir included) is an empty list, exactly
        // like the origin's `catch { return { workflows: [] } }`.
        if let Ok(mut entries) = fs::read_dir(&database_dir).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let is_directory = entry
                    .file_type()
                    .await
                    .map(|kind| kind.is_dir())
                    .unwrap_or(false);
                if !is_directory {
                    continue;
                }
                if let Some(name) = entry.file_name().to_str() {
                    folder_names.push(name.to_string());
                }
            }
        }

        let query = search
            .map(|value| js_trim(value).to_lowercase())
            .filter(|value| !value.is_empty());

        let metas = stream::iter(folder_names.into_iter().map(|folder| {
            let database_dir = database_dir.clone();
            async move {
                let bytes = fs::read(database_dir.join(&folder).join(WORKFLOW_META_FILE))
                    .await
                    .ok()?;
                let parsed: Value = serde_json::from_slice(&bytes).ok()?;
                Some(WorkflowMeta::from_json(&parsed, &folder))
            }
        }))
        .buffer_unordered(WORKFLOW_SCAN_CONCURRENCY)
        .filter_map(|meta| async move { meta })
        .collect::<Vec<_>>()
        .await;

        let workflows = metas
            .into_iter()
            .filter(|meta| match &query {
                None => true,
                Some(query) => workflow_matches_query(meta, query),
            })
            .collect::<Vec<_>>();

        Ok(sort_workflow_metas(workflows))
    }

    /// Create a workflow folder with `workflow.json` + `meta.json`.
    ///
    /// The folder is a LOCAL `YYYYMMDD-HHMMSS` timestamp with `-01`, `-02`, ...
    /// collision suffixes; creation is serialized on the database directory and
    /// uses `create_dir` (not `create_dir_all`) as the atomic reservation, so
    /// two concurrent creates never share a folder.
    ///
    /// Errors: [`StoreError::NameRequired`] / [`StoreError::RawRequired`] for
    /// the origin's two 400s; IO errors otherwise.
    pub async fn create_workflow(
        &self,
        input: CreateWorkflowInput,
    ) -> Result<WorkflowMeta, StoreError> {
        if input.name.is_empty() {
            return Err(StoreError::NameRequired);
        }
        // The origin's `if (!body.raw)` rejects every JS-FALSY document:
        // `null`, `false`, `0` and `""`. Arrays/objects (including `{}` and
        // `[]`) pass and are stored verbatim.
        if !crate::model::js_truthy(&input.raw) {
            return Err(StoreError::RawRequired);
        }

        let now = self.now_local();
        let now_iso = iso_millis(&now);
        let node_count = count_nodes(&input.raw);
        let tags = extract_tags(&input.raw);
        let input_fields = extract_input_fields(&input.raw);

        let database_dir = self.workflows_dir();
        fs::create_dir_all(&database_dir).await?;

        // One lock for the whole collection: folder-name reservation is a
        // read-then-create race, the generation counterpart of the origin's
        // exists-then-write loop.
        let _guard = self
            .lock_namespace(format!(
                "{}|create-workflow",
                database_dir.to_string_lossy()
            ))
            .await;

        let base = timestamp_id(&now);
        let (folder_id, folder) = reserve_unique_directory(&database_dir, &base).await?;

        let meta = WorkflowMeta {
            id: folder_id,
            name: input.name,
            description: input.description,
            description_present: true,
            node_count,
            created_date: now_iso.clone(),
            modified_date: now_iso,
            tags,
            input_fields,
        };

        // workflow.json first, meta.json second (the origin writes them in
        // this order; a crash between them leaves an inert folder that the list
        // skips because meta.json is missing).
        atomic_write(
            &folder.join(WORKFLOW_DOCUMENT_FILE),
            &pretty_json(&input.raw)?,
        )
        .await?;
        atomic_write(
            &folder.join(WORKFLOW_META_FILE),
            &pretty_json(&meta.to_json())?,
        )
        .await?;

        Ok(meta)
    }

    /// Read a workflow with its document. `Ok(None)` when either file is
    /// missing/unreadable (the origin answers 404); a present-but-invalid JSON
    /// document is [`StoreError::CorruptWorkflow`] (the origin answers 500).
    pub async fn get_workflow(&self, workflow_id: &str) -> Result<Option<Workflow>, StoreError> {
        let paths = self.workflow_paths(workflow_id)?;
        let (meta_bytes, document_bytes) =
            tokio::join!(fs::read(&paths.meta), fs::read(&paths.document));
        // The origin `.catch(() => null)`s BOTH reads and 404s when either is
        // null, so any read failure is the 404 path.
        let (Ok(meta_bytes), Ok(document_bytes)) = (meta_bytes, document_bytes) else {
            return Ok(None);
        };

        let meta_value: Value = serde_json::from_slice(&meta_bytes)
            .map_err(|_| StoreError::CorruptWorkflow(workflow_id.to_string()))?;
        let document: Value = serde_json::from_slice(&document_bytes)
            .map_err(|_| StoreError::CorruptWorkflow(workflow_id.to_string()))?;

        Ok(Some(Workflow {
            meta: WorkflowMeta::from_json(&meta_value, workflow_id),
            raw: document,
        }))
    }

    /// Apply a partial update to an existing workflow.
    ///
    /// The whole read-modify-write runs under the meta-file lock, so two
    /// concurrent PATCHes cannot lose an update. The meta document is mutated
    /// IN PLACE as a JSON object (unknown keys preserved); `workflow.json` is
    /// rewritten only when `raw` was provided.
    ///
    /// Errors: [`StoreError::EmptyWorkflowPatch`] for an empty body (400);
    /// missing/corrupt meta or document is an error the transport maps to the
    /// origin's 500.
    pub async fn patch_workflow(
        &self,
        workflow_id: &str,
        patch: WorkflowPatch,
    ) -> Result<Workflow, StoreError> {
        if patch.is_empty() {
            return Err(StoreError::EmptyWorkflowPatch);
        }
        let paths = self.workflow_paths(workflow_id)?;

        // `raw: null` makes the origin throw inside `countNodes` and its
        // catch-all answers 500; represent that explicitly instead of treating
        // the member as absent.
        if matches!(patch.raw, crate::model::Field::Null) {
            return Err(StoreError::RawDocumentNull);
        }

        // `raw` is moved out first so the meta mutation can borrow it and the
        // document write/response can still consume it.
        let raw_document = match patch.raw {
            crate::model::Field::Value(value) => Some(value),
            _ => None,
        };

        let _guard = self.lock_path(&paths.meta).await;

        let meta_bytes = fs::read(&paths.meta)
            .await
            .map_err(|_| StoreError::WorkflowNotFound(workflow_id.to_string()))?;
        let mut meta_value: Value = serde_json::from_slice(&meta_bytes)
            .map_err(|_| StoreError::CorruptWorkflow(workflow_id.to_string()))?;
        let meta_object = meta_value
            .as_object_mut()
            .ok_or_else(|| StoreError::CorruptWorkflow(workflow_id.to_string()))?;

        // Field application order mirrors `workflow-patch.ts`: name,
        // description, tags (explicit list wins; otherwise derive from raw),
        // then the raw-derived nodeCount/inputFields.
        if let crate::model::Field::Value(name) = &patch.name {
            meta_object.insert("name".to_string(), Value::String(name.clone()));
        }
        match &patch.description {
            crate::model::Field::Value(description) => {
                meta_object.insert(
                    "description".to_string(),
                    Value::String(description.clone()),
                );
            }
            crate::model::Field::Null => {
                meta_object.insert("description".to_string(), Value::Null);
            }
            crate::model::Field::Absent => {}
        }

        let explicit_tags = match &patch.tags {
            crate::model::Field::Value(tags) => {
                meta_object.insert("tags".to_string(), json!(tags));
                true
            }
            // The origin persists `null` for an explicit null tags member; the
            // contract types tags as an array, so an explicit null normalizes
            // to the empty list (the value a client can actually use).
            crate::model::Field::Null => {
                meta_object.insert("tags".to_string(), Value::Array(Vec::new()));
                true
            }
            crate::model::Field::Absent => false,
        };

        if let Some(raw) = &raw_document {
            if !explicit_tags {
                meta_object.insert("tags".to_string(), json!(extract_tags(raw)));
            }
            meta_object.insert("nodeCount".to_string(), json!(count_nodes(raw)));
            meta_object.insert("inputFields".to_string(), json!(extract_input_fields(raw)));
        }

        // One captured stamp for the meta write and the response - the recency
        // field the list sorts on.
        meta_object.insert(
            "modifiedDate".to_string(),
            Value::String(iso_millis(&self.now_local())),
        );

        atomic_write(&paths.meta, &pretty_json(&meta_value)?).await?;

        if let Some(raw) = &raw_document {
            atomic_write(&paths.document, &pretty_json(raw)?).await?;
        }

        // Response document: the replacement when supplied, else the stored
        // workflow.json. A missing/corrupt stored document is the origin's 500.
        let raw = match raw_document {
            Some(raw) => raw,
            None => {
                let bytes = fs::read(&paths.document)
                    .await
                    .map_err(|_| StoreError::CorruptWorkflow(workflow_id.to_string()))?;
                serde_json::from_slice(&bytes)
                    .map_err(|_| StoreError::CorruptWorkflow(workflow_id.to_string()))?
            }
        };

        Ok(Workflow {
            meta: WorkflowMeta::from_json(&meta_value, workflow_id),
            raw,
        })
    }

    /// Delete a workflow folder recursively.
    ///
    /// `Ok(false)` when the folder does not exist (or is not a directory) - the
    /// origin's 404 - and an IO error only for a real removal failure. The meta
    /// lock serializes the removal against a concurrent PATCH/meta touch.
    pub async fn delete_workflow(&self, workflow_id: &str) -> Result<bool, StoreError> {
        let paths = self.workflow_paths(workflow_id)?;
        let _guard = self.lock_path(&paths.meta).await;
        match fs::metadata(&paths.dir).await {
            Ok(metadata) if metadata.is_dir() => {}
            _ => return Ok(false),
        }
        fs::remove_dir_all(&paths.dir).await?;
        Ok(true)
    }

    /// Whether `workflow.json` exists - the run/generate precondition
    /// (`pathExists(workflowJsonPath)`).
    pub async fn workflow_document_exists(&self, workflow_id: &str) -> Result<bool, StoreError> {
        let paths = self.workflow_paths(workflow_id)?;
        Ok(fs::metadata(&paths.document)
            .await
            .map(|metadata| metadata.is_file())
            .unwrap_or(false))
    }

    /// Best-effort workflow display name for the historical run-name default
    /// (`<workflow name>_<timestamp>`).
    ///
    /// `None` for a missing/corrupt meta, a non-string name, or a name that is
    /// blank after JS trimming - exactly `readWorkflowDisplayName` in
    /// `jobs/workflow-run.ts`.
    pub async fn workflow_display_name(
        &self,
        workflow_id: &str,
    ) -> Result<Option<String>, StoreError> {
        let paths = self.workflow_paths(workflow_id)?;
        let Ok(bytes) = fs::read(&paths.meta).await else {
            return Ok(None);
        };
        let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) else {
            return Ok(None);
        };
        Ok(parsed
            .as_object()
            .and_then(|meta| meta.get("name"))
            .and_then(Value::as_str)
            .filter(|name| !js_trim(name).is_empty())
            .map(str::to_owned))
    }
}

/// Case-insensitive substring search over name, description and tags.
fn workflow_matches_query(meta: &WorkflowMeta, query: &str) -> bool {
    meta.name.to_lowercase().contains(query)
        || meta
            .description
            .as_deref()
            .unwrap_or("")
            .to_lowercase()
            .contains(query)
        || meta
            .tags
            .iter()
            .any(|tag| tag.to_lowercase().contains(query))
}

/// `modifiedDate` descending, missing dates as `''`. Ties break by id
/// descending so the list is deterministic even when a clock is pinned and two
/// workflows share a stamp (the origin's `Array.prototype.sort` is stable over
/// an unspecified readdir order, which is not a contract a port can reproduce).
fn sort_workflow_metas(mut workflows: Vec<WorkflowMeta>) -> Vec<WorkflowMeta> {
    workflows.sort_by(|left, right| {
        right
            .modified_date
            .cmp(&left.modified_date)
            .then_with(|| right.id.cmp(&left.id))
    });
    workflows
}

/// Reserve a fresh `base`, `base-01`, `base-02`, ... folder with `create_dir`,
/// which fails atomically if the name exists. This is the folder counterpart of
/// the generation-name reservation, and it is cross-process safe (unlike an
/// exists-then-create check).
async fn reserve_unique_directory(
    parent: &Path,
    base: &str,
) -> std::io::Result<(String, std::path::PathBuf)> {
    let mut counter: u64 = 0;
    loop {
        let folder_id = if counter == 0 {
            base.to_string()
        } else {
            format!("{base}-{counter:02}")
        };
        let path = parent.join(&folder_id);
        match fs::create_dir(&path).await {
            Ok(()) => return Ok((folder_id, path)),
            Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {
                counter += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

// ---------------------------------------------------------------------------
// Metadata extraction (`workflow-create.ts` / `workflow-patch.ts`).
// ---------------------------------------------------------------------------

/// Count workflow nodes, handling every ComfyUI document shape the origin does:
///   * an editor document (`nodes` array) -> the array length;
///   * a flat API prompt (`{ "3": { class_type, inputs }, ... }`) or a wrapper
///     `{ prompt: {...} }` -> the number of entries that carry `class_type`.
///
/// `raw.prompt ?? raw` is modelled with `is_null` (a `false`/`0`/`''` prompt
/// stays the value and counts as non-object -> 0, exactly like `??`).
pub fn count_nodes(raw: &Value) -> u64 {
    if let Some(nodes) = raw.get("nodes").and_then(Value::as_array) {
        return nodes.len() as u64;
    }
    let prompt = match raw.get("prompt") {
        Some(value) if !value.is_null() => value,
        _ => raw,
    };
    // JS `typeof promptObj === 'object'` includes arrays; `Object.keys` then
    // iterates their indices, so iterating array values is the same count.
    let values: Vec<&Value> = if let Some(object) = prompt.as_object() {
        object.values().collect()
    } else if let Some(array) = prompt.as_array() {
        array.iter().collect()
    } else {
        return 0;
    };
    values
        .into_iter()
        .filter(|value| {
            value
                .as_object()
                .is_some_and(|node| node.contains_key("class_type"))
        })
        .count() as u64
}

/// Derive at most five node-type tags, lowercased, first-seen order.
///
/// Editor format: every `node.type` that is JS-truthy (the origin's
/// `if (node.type)`). API format: every `node.class_type` present on an object
/// entry. `String(...)` + `toLowerCase()` is reproduced by [`js_string`].
pub fn extract_tags(raw: &Value) -> Vec<String> {
    let mut types: Vec<String> = Vec::new();
    {
        let mut push = |value: &Value| {
            types.push(js_string(value).to_lowercase());
        };
        if let Some(nodes) = raw.get("nodes").and_then(Value::as_array) {
            for node in nodes {
                if let Some(node_type) = node.get("type")
                    && js_truthy(node_type)
                {
                    push(node_type);
                }
            }
        } else {
            let prompt = match raw.get("prompt") {
                Some(value) if !value.is_null() => value,
                _ => raw,
            };
            let values: Vec<&Value> = if let Some(object) = prompt.as_object() {
                object.values().collect()
            } else if let Some(array) = prompt.as_array() {
                array.iter().collect()
            } else {
                Vec::new()
            };
            for node in values {
                if let Value::Object(object) = node
                    && let Some(class_type) = object.get("class_type")
                {
                    push(class_type);
                }
            }
        }
    }

    // `Set` insertion order, first five.
    let mut tags: Vec<String> = Vec::new();
    for node_type in types {
        if !tags.contains(&node_type) {
            tags.push(node_type);
            if tags.len() == 5 {
                break;
            }
        }
    }
    tags
}

/// `raw.extra.inputFields` filtered to strings - the mirrored widget keys the
/// dashboard's PROMPT tab persists.
pub fn extract_input_fields(raw: &Value) -> Vec<String> {
    raw.get("extra")
        .and_then(|extra| extra.get("inputFields"))
        .and_then(Value::as_array)
        .map(|fields| {
            fields
                .iter()
                .filter_map(|field| field.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}
