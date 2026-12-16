//! The JSON domain model: workflow metadata/documents, generation entries and
//! their summaries, lifecycle phases, and the patch envelopes the HTTP layer
//! will deserialize.
//!
//! TypeScript origins (these files are the specification):
//!   * `workflow-create.ts`, `workflow-list.ts`, `workflow-get.ts`,
//!     `workflow-patch.ts` - [`WorkflowMeta`] / [`Workflow`] and the exact
//!     normalization the origin applies when it reads `meta.json`.
//!   * `generation-store.ts` - [`GenerationEntry`], [`GenerationSummary`],
//!     [`GenerationResultItem`], [`GenerationResultMeta`], [`GenerationPhase`],
//!     [`GenerationStatus`], the optional-run-field presence rules and the
//!     summary projection.
//!   * `workflow-generate.ts` / `workflow-run.ts` - [`GenerationPatch`],
//!     [`WorkflowPatch`].
//!
//! LOSSLESSNESS RULES:
//!   * A workflow document (`workflow.json`) and a generation `prompt` are kept
//!     as [`serde_json::Value`] / [`serde_json::Map`]. `serde_json` is built
//!     with `preserve_order` + `arbitrary_precision` (Cargo.toml), so unknown
//!     node/group/widget data keeps its key order and every number literal -
//!     including seeds larger than 2^53 or u64 - survives verbatim.
//!   * `meta.json` is PATCHed in place as a JSON object by the store, so unknown
//!     meta keys survive on disk; the API responses carry only the typed
//!     `WorkflowMeta` members, exactly like the origin's response literals.
//!
//! NULL vs ABSENT is part of the wire contract:
//!   * Generation records ALWAYS carry `completedDate`, `generatedTime` and
//!     `error` (null when unset) but NEVER carry the optional run fields
//!     (`runRequested`, `phase`, `podUrl`, `promptId`, `startedDate`,
//!     `attempts`) unless they exist. `skip_serializing_if` enforces that.
//!   * Workflow `description` is present-and-null after a create without one
//!     (the origin writes `description: body.description ?? null`), while a
//!     legacy `meta.json` that has no description key keeps omitting it on
//!     list/get. [`WorkflowMeta::description_present`] carries that bit.

use std::collections::BTreeMap;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::{Map, Value, json};

/// Child directory this distribution owns below the service-provided database
/// root (`generation-store.ts:48`, `workflow-create.ts`).
pub const COMFY_WORKFLOWS_DIRECTORY: &str = "comfy-workflows";
/// Per-workflow generation directory (`generation-store.ts`).
pub const GENERATION_DIRECTORY: &str = "generation";
/// The ComfyUI document file inside a workflow folder.
pub const WORKFLOW_DOCUMENT_FILE: &str = "workflow.json";
/// The dashboard metadata file inside a workflow folder.
pub const WORKFLOW_META_FILE: &str = "meta.json";
/// Generation record/log file extension (the id is the base name).
pub const GENERATION_JSON_EXTENSION: &str = ".json";
/// Generation event-trail file extension.
pub const GENERATION_LOG_EXTENSION: &str = ".log";
/// The per-workflow chat-history document (see [`ChatDocument`]); one file next
/// to `workflow.json`/`meta.json` inside the workflow folder. NOT part of the
/// TypeScript origin: the dashboard's text boxes had no durable history there,
/// so this distribution keeps it in ONE document per workflow (all chatboxes
/// share the file and are keyed by `chatboxKey`).
pub const CHAT_HISTORY_FILE: &str = "chat-history.json";
/// On-disk schema version of [`ChatDocument`]. A read accepts any version
/// (tolerant), a write always stamps this one.
pub const CHAT_DOCUMENT_VERSION: u64 = 1;
/// Hard caps the chat endpoint enforces on a PUT body. They bound one workflow
/// document to roughly 200 x 100_000 characters per chatbox, which keeps the
/// read-modify-write (it rewrites the WHOLE per-workflow document) small.
pub const CHAT_MESSAGES_MAX: usize = 200;
/// Maximum character count (Unicode scalar values) of one message's content.
pub const CHAT_CONTENT_MAX_CHARS: usize = 100_000;
/// Maximum character count of a `chatboxKey` (the dashboard sends
/// `{nodeId}:{widgetIndex}`, e.g. `17:9`).
pub const CHATBOX_KEY_MAX_CHARS: usize = 200;

/// URL scheme marking a result payload stored as a PLAIN FILE in the
/// generation's assets folder (`generation-store.ts:32`). The remainder is the
/// file name within that folder (`<index>.<ext>`), never a path or absolute URL.
pub const FILE_URL_PREFIX: &str = "file:";

/// Best-known extension per result MIME type (`generation-store.ts:56-66`).
/// The asset files get real extensions so the static media mount infers the
/// right `Content-Type` and browsers never sniff.
pub const RESULT_MIME_EXTENSIONS: &[(&str, &str)] = &[
    ("image/png", ".png"),
    ("image/jpeg", ".jpg"),
    ("image/webp", ".webp"),
    ("image/gif", ".gif"),
    ("video/mp4", ".mp4"),
    ("video/webm", ".webm"),
    ("video/quicktime", ".mov"),
    ("audio/mpeg", ".mp3"),
    ("audio/wav", ".wav"),
];

/// Extension for one result MIME type (`''` when unknown, exactly like the
/// origin's `RESULT_MIME_EXTENSIONS[mime] ?? ''`).
pub fn result_mime_extension(mime: &str) -> &'static str {
    RESULT_MIME_EXTENSIONS
        .iter()
        .find_map(|(candidate, extension)| (*candidate == mime).then_some(*extension))
        .unwrap_or("")
}

// ---------------------------------------------------------------------------
// JS string helpers used by the ported sanitizers/normalizers.
// ---------------------------------------------------------------------------

/// ECMAScript `\s` / `String.prototype.trim()` whitespace set.
///
/// Rust's `char::is_whitespace` follows Unicode `White_Space`; JS's set differs
/// in exactly two places: U+FEFF (zero-width no-break space) IS JS whitespace,
/// while U+0085 (NEL) is NOT. Matching JS exactly keeps generation-id
/// sanitization and preference-profile validation byte-identical.
pub fn is_js_whitespace(character: char) -> bool {
    character == '\u{feff}' || (character != '\u{0085}' && character.is_whitespace())
}

/// `String.prototype.trim()` with the JS whitespace set.
pub fn js_trim(value: &str) -> &str {
    value.trim_matches(is_js_whitespace)
}

/// ECMAScript truthiness for JSON primitives (`if (node.type)`, `if (q)`).
/// JSON has no `undefined`/`NaN`; objects and arrays are always truthy.
pub fn js_truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(flag) => *flag,
        Value::Number(number) => number.as_f64().map(|n| n != 0.0).unwrap_or(true),
        Value::String(text) => !text.is_empty(),
        Value::Array(_) | Value::Object(_) => true,
    }
}

/// The `String(value)` conversion used where the origin interpolates node
/// types (`String(node.type).toLowerCase()`). Handles the JSON-representable
/// cases exactly; JS's `[object Object]` is reproduced for object values.
pub fn js_string(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number.to_string(),
        Value::String(text) => text.clone(),
        Value::Array(items) => items
            .iter()
            .map(|item| match item {
                // Array.prototype.join turns null/undefined elements into ''.
                Value::Null => String::new(),
                other => js_string(other),
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".to_string(),
    }
}

// ---------------------------------------------------------------------------
// Workflow models.
// ---------------------------------------------------------------------------

/// Fallback name for a `meta.json` without a usable `name` (`workflow-list.ts:33`).
pub const UNTITLED_WORKFLOW_NAME: &str = "Untitled Workflow";

/// Workflow metadata mirrored from `meta.json` / returned by the workflow
/// endpoints (Swagger `WorkflowMeta`).
///
/// Field order on serialization matches `workflow-create.ts`'s literal:
/// `id, name, description, nodeCount, createdDate, modifiedDate, tags,
/// inputFields`, then preserved unknown keys.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct WorkflowMeta {
    /// Folder id (the local `YYYYMMDD-HHMMSS[-nn]` name).
    pub id: String,
    /// Display name (`'Untitled Workflow'` when the stored meta has none).
    pub name: String,
    /// Description; `None` is JSON null when [`Self::description_present`].
    pub description: Option<String>,
    /// Whether the `description` key existed in the source document. Create
    /// always sets it (null when omitted); reads preserve a legacy absence.
    pub description_present: bool,
    /// Node count extracted by [`crate::store::workflow::count_nodes`].
    pub node_count: u64,
    /// UTC ISO-millis creation timestamp (`''` when the stored meta lacks one).
    pub created_date: String,
    /// UTC ISO-millis last-modified timestamp (`''` when absent).
    pub modified_date: String,
    /// Node-type tags derived from the document (at most 5).
    pub tags: Vec<String>,
    /// Widget keys marked as workflow Inputs (`raw.extra.inputFields` mirror).
    pub input_fields: Vec<String>,
}

impl WorkflowMeta {
    /// Normalize one parsed `meta.json` exactly like `workflow-list.ts:29-45`
    /// and `workflow-get.ts:40-52`:
    /// `id ?? folder`, `name ?? 'Untitled Workflow'`, `typeof nodeCount ===
    /// 'number' ? nodeCount : 0`, `createdDate ?? ''`, `modifiedDate ?? ''`,
    /// array-or-empty `tags` / `inputFields`.
    ///
    /// `value` may be ANY JSON value: the origin reads `data.id` off a parsed
    /// array/number without throwing and gets `undefined`, so those documents
    /// still normalize to a meta row. Only a JSON parse failure is a corrupt
    /// file (handled by the caller).
    pub fn from_json(value: &Value, folder_id: &str) -> Self {
        let empty = Map::new();
        let data = value.as_object().unwrap_or(&empty);

        let id = data
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| folder_id.to_owned());
        let name = data
            .get("name")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| UNTITLED_WORKFLOW_NAME.to_owned());

        // `description` is only typed as a string in the contract. A string or
        // null is carried exactly (presence recorded); any other JSON type is
        // outside the contract and normalizes to "absent" like the origin's
        // typed response literal would not include it.
        let (description, description_present) = match data.get("description") {
            Some(Value::String(text)) => (Some(text.clone()), true),
            Some(Value::Null) => (None, true),
            _ => (None, false),
        };

        let node_count = data
            .get("nodeCount")
            .and_then(Value::as_u64)
            .unwrap_or_else(|| {
                // `typeof === 'number'` accepts a JSON float; the contract says
                // integer, so an integral float still counts and a fractional
                // one degrades to 0 rather than truncating silently.
                data.get("nodeCount")
                    .and_then(Value::as_f64)
                    .filter(|n| n.is_finite() && n.fract() == 0.0 && *n >= 0.0)
                    .map(|n| n as u64)
                    .unwrap_or(0)
            });

        let created_date = data
            .get("createdDate")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let modified_date = data
            .get("modifiedDate")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let tags = string_array(data.get("tags"));
        let input_fields = string_array(data.get("inputFields"));

        Self {
            id,
            name,
            description,
            description_present,
            node_count,
            created_date,
            modified_date,
            tags,
            input_fields,
        }
    }

    /// Serialize to the exact `meta.json` / response shape.
    pub fn to_json(&self) -> Value {
        let mut map = Map::new();
        map.insert("id".to_string(), Value::String(self.id.clone()));
        map.insert("name".to_string(), Value::String(self.name.clone()));
        if self.description_present {
            map.insert(
                "description".to_string(),
                match &self.description {
                    Some(text) => Value::String(text.clone()),
                    None => Value::Null,
                },
            );
        }
        map.insert("nodeCount".to_string(), Value::from(self.node_count));
        map.insert(
            "createdDate".to_string(),
            Value::String(self.created_date.clone()),
        );
        map.insert(
            "modifiedDate".to_string(),
            Value::String(self.modified_date.clone()),
        );
        map.insert("tags".to_string(), json!(self.tags));
        map.insert("inputFields".to_string(), json!(self.input_fields));
        Value::Object(map)
    }
}

impl Serialize for WorkflowMeta {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for WorkflowMeta {
    /// A meta read through serde uses the same normalization as the file path
    /// (folder id is `''` because no folder context is available).
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = Value::deserialize(deserializer)?;
        Ok(Self::from_json(&value, ""))
    }
}

/// Collect a JSON array's string members. `Array.isArray(data.tags) ? data.tags
/// : []` with non-string elements dropped (the contract types them as strings;
/// the origin would pass them through, which no dashboard code can use).
fn string_array(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Full workflow: metadata plus the stored ComfyUI document (`workflow.json`).
#[derive(Clone, Debug, PartialEq)]
pub struct Workflow {
    /// Normalized `meta.json`.
    pub meta: WorkflowMeta,
    /// The raw ComfyUI document, lossless (editor format or flat API prompt).
    pub raw: Value,
}

impl Workflow {
    /// Response shape: every meta field followed by `raw` (`workflow-get.ts:51`).
    pub fn to_json(&self) -> Value {
        let mut document = self.meta.to_json();
        if let Value::Object(map) = &mut document {
            map.insert("raw".to_string(), self.raw.clone());
        }
        document
    }
}

impl Serialize for Workflow {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.to_json().serialize(serializer)
    }
}

/// `POST /v1/comfy/workflows` body (`CreateWorkflowRequest`).
///
/// `name: ''` and `raw: null` are rejected by the store with the same 400 the
/// origin returns for `!body.name` / `!body.raw`.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct CreateWorkflowInput {
    /// Display name; must be non-empty (whitespace is accepted, as in JS).
    #[serde(default)]
    pub name: String,
    /// Optional description; omitted means JSON null in the stored meta.
    #[serde(default)]
    pub description: Option<String>,
    /// Raw ComfyUI document; `null` is rejected, any other JSON is stored as-is
    /// (the origin's `extractComfyWorkflow` is an identity).
    #[serde(default)]
    pub raw: Value,
}

/// `PATCH /v1/comfy/workflows/:id` body (`UpdateWorkflowRequest`).
///
/// [`Field`] distinguishes an ABSENT member from an explicit `null`, which the
/// origin's `body.name !== undefined` checks distinguish too. Tags semantics are
/// the origin's: an explicit `tags` list wins; otherwise a `raw` replacement
/// re-derives tags from the new document.
#[derive(Clone, Debug, Default, Deserialize)]
pub struct WorkflowPatch {
    /// New display name.
    #[serde(default)]
    pub name: Field<String>,
    /// New description; `null` clears it.
    #[serde(default)]
    pub description: Field<String>,
    /// Replacement ComfyUI document.
    #[serde(default)]
    pub raw: Field<Value>,
    /// Replacement tag list.
    #[serde(default)]
    pub tags: Field<Vec<String>>,
    /// Unknown body members, captured only so `is_empty` matches the origin's
    /// `Object.keys(body).length === 0` rejection rule.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl WorkflowPatch {
    /// Whether the request carried no members at all (the origin's 400 case).
    pub fn is_empty(&self) -> bool {
        self.name.is_absent()
            && self.description.is_absent()
            && self.raw.is_absent()
            && self.tags.is_absent()
            && self.extra.is_empty()
    }
}

// ---------------------------------------------------------------------------
// Generation models.
// ---------------------------------------------------------------------------

/// Coarse lifecycle pole the dashboard has always polled
/// (`generation-store.ts:150`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GenerationStatus {
    Pending,
    Processing,
    Completed,
    Failed,
}

impl GenerationStatus {
    /// Every contract value, in the order the Swagger enum lists them.
    pub const ALL: [Self; 4] = [
        Self::Pending,
        Self::Processing,
        Self::Completed,
        Self::Failed,
    ];

    /// The lowercase wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Processing => "processing",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    /// Parse a stored status string; unknown values degrade to `pending`
    /// (the origin's missing-status default) instead of failing a whole read.
    pub fn from_str_lossy(value: &str) -> Self {
        Self::ALL
            .into_iter()
            .find(|status| status.as_str() == value)
            .unwrap_or(Self::Pending)
    }

    /// Terminal states never get restart reconciliation.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed)
    }
}

/// Fine-grained lifecycle phase of a server-owned run
/// (`generation-store.ts:97-112`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GenerationPhase {
    Preparing,
    Spawning,
    Submitting,
    Running,
    Completed,
    Failed,
}

impl GenerationPhase {
    /// Every contract value, in transition order.
    pub const ALL: [Self; 6] = [
        Self::Preparing,
        Self::Spawning,
        Self::Submitting,
        Self::Running,
        Self::Completed,
        Self::Failed,
    ];

    /// The lowercase wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Preparing => "preparing",
            Self::Spawning => "spawning",
            Self::Submitting => "submitting",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    /// Runtime guard for phase values read back from (possibly older) json
    /// (`isGenerationPhase`). An invalid value is simply absent.
    pub fn parse(value: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|phase| phase.as_str() == value)
    }
}

/// Result media kind (`GenerationResultItem.type`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GenerationResultKind {
    #[default]
    Image,
    Video,
    Audio,
}

impl GenerationResultKind {
    /// Parse a stored kind; unknown values degrade to `image` (the enum's first
    /// contract value) rather than failing the read.
    pub fn from_str_lossy(value: &str) -> Self {
        match value {
            "video" => Self::Video,
            "audio" => Self::Audio,
            _ => Self::Image,
        }
    }

    /// Strict parser for the `type=` query of the global result list
    /// (`GET /v1/comfy/results`): exact lowercase `image`, `video` or `audio`;
    /// every other value is `None` (mapped to the contract's structured 400).
    pub fn parse_exact(value: &str) -> Option<Self> {
        match value {
            "image" => Some(Self::Image),
            "video" => Some(Self::Video),
            "audio" => Some(Self::Audio),
            _ => None,
        }
    }
}

/// A single generation result (`GenerationResultItem`).
///
/// `url` is one of the three shapes documented on [`FILE_URL_PREFIX`]:
/// `file:<index>.<ext>` (current), a legacy `data:` base64 URL, or a remote
/// `http(s)` URL. Unknown item keys are preserved in [`Self::extra`] so the
/// lossless document guarantee holds even for a hand-edited result array.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationResultItem {
    /// Media kind.
    #[serde(rename = "type", default)]
    pub kind: GenerationResultKind,
    /// Persisted location / legacy payload / remote URL.
    #[serde(default)]
    pub url: String,
    /// MIME type (`''` only for a malformed legacy item).
    #[serde(default)]
    pub mime_type: String,
    /// Payload size in bytes.
    #[serde(default)]
    pub size: u64,
    /// Id of the workflow node that produced the result.
    #[serde(default)]
    pub node_id: String,
    /// User-assigned tags for this result (Rust-only extension; see
    /// [`crate::tags`]). The write path stores them normalized (trimmed,
    /// deduped case-insensitively, bounded); the read path serves whatever the
    /// json holds and treats a missing/non-array member as untagged.
    ///
    /// OMITTED when empty so every historical, untagged record keeps the exact
    /// wire/disk shape it had before tags existed (no migration, no diff churn).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Unknown item members, preserved verbatim.
    #[serde(flatten, default)]
    pub extra: Map<String, Value>,
}

impl GenerationResultItem {
    /// Normalize one result member the same tolerant way the origin's
    /// unvalidated `data.result` array behaves: missing/invalid members take
    /// contract defaults instead of failing the whole generation read.
    pub fn from_json(value: &Value) -> Self {
        let empty = Map::new();
        let data = value.as_object().unwrap_or(&empty);
        let kind = data
            .get("type")
            .and_then(Value::as_str)
            .map(GenerationResultKind::from_str_lossy)
            .unwrap_or_default();
        let url = data
            .get("url")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let mime_type = data
            .get("mimeType")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let size = data
            .get("size")
            .and_then(Value::as_u64)
            .or_else(|| {
                data.get("size")
                    .and_then(Value::as_f64)
                    .filter(|n| n.is_finite() && *n >= 0.0)
                    .map(|n| n as u64)
            })
            .unwrap_or(0);
        let node_id = data
            .get("nodeId")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        // Tolerant read: only string members of a `tags` array survive (a
        // hand-edited non-array or mixed array degrades to the strings it has,
        // never failing the whole generation read). Stored spelling is
        // preserved verbatim - normalization happens on write only.
        let tags = data
            .get("tags")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        // `tags` is a KNOWN member: keeping it out of `extra` is what makes
        // the typed field authoritative on rewrite (no duplicate key can be
        // emitted by the flattened map).
        let known: &[&str] = &["type", "url", "mimeType", "size", "nodeId", "tags"];
        let mut extra = Map::new();
        for (key, stored) in data {
            if !known.contains(&key.as_str()) {
                extra.insert(key.clone(), stored.clone());
            }
        }
        Self {
            kind,
            url,
            mime_type,
            size,
            node_id,
            tags,
            extra,
        }
    }
}

/// A result item WITHOUT its heavy `url` payload (`GenerationResultMeta`) -
/// what summary responses carry so a caller can label/count results without
/// pulling megabytes of base64.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationResultMeta {
    /// Media kind.
    #[serde(rename = "type")]
    pub kind: GenerationResultKind,
    /// MIME type.
    pub mime_type: String,
    /// Payload size in bytes.
    pub size: u64,
    /// Id of the workflow node that produced the result.
    pub node_id: String,
    /// Tags projected from [`GenerationResultItem::tags`]; omitted when empty
    /// so historical summary JSON stays byte-identical.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
}

impl From<&GenerationResultItem> for GenerationResultMeta {
    fn from(item: &GenerationResultItem) -> Self {
        Self {
            kind: item.kind,
            mime_type: item.mime_type.clone(),
            size: item.size,
            node_id: item.node_id.clone(),
            tags: item.tags.clone(),
        }
    }
}

/// `PUT .../result/{index}/tags` success body (Rust-only extension).
///
/// Whole-set replacement is acknowledged with the normalized set that is now
/// stored, so the caller never has to re-GET the generation to learn the
/// deduped spelling/order.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateResultTagsResponse {
    /// The generation whose result was updated.
    pub generation_id: String,
    /// Zero-based position of the updated result item.
    pub result_index: usize,
    /// The normalized tags now stored on the item.
    pub tags: Vec<String>,
}

/// One item in a [`TagSearchResponse`] or [`ResultListResponse`] (Rust-only
/// extension).
///
/// The two endpoints share this exact entry shape (and serialization) so the
/// global result list does not duplicate the tag-search DTO; the tag search
/// keeps its image-only, non-empty-tags contract while the result list may
/// carry any media kind and an empty `tags` array for untagged items.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TagSearchResult {
    /// Workflow folder id owning the generation.
    pub workflow_id: String,
    /// Generation record id.
    pub generation_id: String,
    /// Zero-based position of the matched item in the generation's `result`.
    pub result_index: usize,
    /// Display title of the generation, omitted when unset (same rule as
    /// [`GenerationSummary::title`]).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// The generation's `createdDate` (UTC ISO millis), used for ordering.
    pub created_date: String,
    /// The matched result item, including its tags.
    pub result: TagSearchResultItem,
}

/// The result payload of a [`TagSearchResult`]: the stored item's typed fields
/// plus the canonical result-serving `url` (never an internal filesystem path
/// and never a heavy inline `data:` payload - see the search handler).
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TagSearchResultItem {
    /// Media kind (always `image` for the tag search; any supported result kind
    /// when reused by the global result list).
    #[serde(rename = "type")]
    pub kind: GenerationResultKind,
    /// Root-relative serving path (`/v1/comfy/workflows/{id}/generate/
    /// {generate_id}/result/{index}`), usable directly as an `<img src>` or
    /// media source.
    pub url: String,
    /// MIME type.
    pub mime_type: String,
    /// Payload size in bytes.
    pub size: u64,
    /// Id of the workflow node that produced the result.
    pub node_id: String,
    /// Stored tags on the matched item (always non-empty for the tag search;
    /// may be empty for an untagged item in the global result list).
    pub tags: Vec<String>,
}

/// `GET /v1/comfy/results/search?tags=...` success body (Rust-only extension).
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TagSearchResponse {
    /// Matching result items across every workflow, newest generation first.
    pub results: Vec<TagSearchResult>,
}

/// `GET /v1/comfy/results` success body (Rust-only extension).
///
/// Global, paginated inventory of generated result assets across every
/// workflow. Reuses [`TagSearchResult`] for each entry so the wire shape of one
/// result item stays identical to the tag search (including the canonical
/// root-relative serving `url`). `total` is the number of filtered matches
/// BEFORE pagination; `results` is the requested page.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ResultListResponse {
    /// The requested page of matching result items, newest generation first.
    pub results: Vec<TagSearchResult>,
    /// Number of filtered matches across every workflow before pagination.
    pub total: usize,
    /// Effective page size (`limit`, default 100, max 200).
    pub limit: usize,
    /// Effective zero-based offset into the filtered result set.
    pub offset: usize,
}

/// A generation snapshot (`GenerationEntry`).
///
/// REQUIRED-NULL vs OPTIONAL-ABSENT is the serialization contract:
/// `completedDate`/`generatedTime`/`error` are always present (null when
/// unset), while the server-owned run members are only emitted when they exist
/// - so a historical snapshot's summary JSON stays byte-identical.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationEntry {
    /// Generation id = the json/log file base name.
    pub id: String,
    /// User-assigned display title, absent when unset (clients fall back to
    /// `id`). Purely presentational: it never changes the id or any stored
    /// file/run/media key.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Coarse status pole.
    pub status: GenerationStatus,
    /// UTC ISO-millis creation timestamp.
    pub created_date: String,
    /// UTC ISO-millis completion timestamp (always present, null unset).
    pub completed_date: Option<String>,
    /// Human-readable duration (always present, null unset).
    pub generated_time: Option<String>,
    /// Terminal error text (always present, null unset).
    pub error: Option<String>,
    /// The ORIGINAL workflow document snapshot, lossless.
    pub prompt: Map<String, Value>,
    /// Generated outputs.
    pub result: Vec<GenerationResultItem>,
    /// True only for a run this server owns (`POST .../run`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_requested: Option<bool>,
    /// Fine-grained lifecycle phase.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<GenerationPhase>,
    /// Normalized pod URL selected for this run.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pod_url: Option<String>,
    /// ComfyUI prompt_id acknowledged by the pod.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_id: Option<String>,
    /// UTC ISO-millis timestamp when the pod accepted the prompt.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_date: Option<String>,
    /// Number of POST /prompt submission attempts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u64>,
}

impl GenerationEntry {
    /// Normalize a parsed generation json exactly like `readGenerationFile`.
    ///
    /// Returns `None` only for a JSON `null` document (the origin dereferences
    /// `data.id` and throws, which the read path maps to "missing/corrupt").
    /// Every other JSON value yields an entry with contract defaults, matching
    /// the origin's `data.x ?? default` chain.
    ///
    /// Notes on deliberate narrowing for invalid files (all outside the
    /// contract): a non-object `prompt` becomes `{}` (the origin would carry an
    /// array/number), and non-string/non-null text fields become their absent
    /// value.
    pub fn from_json(value: &Value, fallback_id: &str) -> Option<Self> {
        if value.is_null() {
            return None;
        }
        let empty = Map::new();
        let data = value.as_object().unwrap_or(&empty);

        let id = data
            .get("id")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| fallback_id.to_owned());
        let status = data
            .get("status")
            .and_then(Value::as_str)
            .map(GenerationStatus::from_str_lossy)
            .unwrap_or(GenerationStatus::Pending);
        let created_date = data
            .get("createdDate")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let completed_date = nullable_string(data.get("completedDate"));
        let generated_time = nullable_string(data.get("generatedTime"));
        let error = nullable_string(data.get("error"));
        let prompt = data
            .get("prompt")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        let result = data
            .get("result")
            .and_then(Value::as_array)
            .map(|items| items.iter().map(GenerationResultItem::from_json).collect())
            .unwrap_or_default();

        Some(Self {
            id,
            // Same tolerant read as the other stored optional strings: only a
            // JSON string survives; a historic document without `title` (or a
            // hand-edited non-string) reads as unset and stays absent on write.
            title: stored_string(data.get("title")),
            status,
            created_date,
            completed_date,
            generated_time,
            error,
            prompt,
            result,
            // `runRequested === true` exactly: a false/null/hand-edited value
            // means "not a server-owned run" (reconciliation must never touch
            // the historical snapshot records).
            run_requested: (data.get("runRequested") == Some(&Value::Bool(true))).then_some(true),
            phase: data
                .get("phase")
                .and_then(Value::as_str)
                .and_then(GenerationPhase::parse),
            pod_url: stored_string(data.get("podUrl")),
            prompt_id: stored_string(data.get("promptId")),
            started_date: stored_string(data.get("startedDate")),
            attempts: data.get("attempts").and_then(|value| match value {
                Value::Number(number) => number.as_u64().or_else(|| {
                    number
                        .as_f64()
                        .filter(|n| n.is_finite() && n.fract() == 0.0 && *n >= 0.0)
                        .map(|n| n as u64)
                }),
                _ => None,
            }),
        })
    }

    /// Project down to the lightweight summary the list endpoint returns
    /// (`toGenerationSummary`). Heavy `prompt` and result `url` payloads are
    /// dropped; optional run members ride along only when present.
    pub fn to_summary(&self) -> GenerationSummary {
        GenerationSummary {
            id: self.id.clone(),
            title: self.title.clone(),
            status: self.status,
            created_date: self.created_date.clone(),
            completed_date: self.completed_date.clone(),
            generated_time: self.generated_time.clone(),
            error: self.error.clone(),
            result_count: self.result.len() as u64,
            result_items: self.result.iter().map(GenerationResultMeta::from).collect(),
            run_requested: self.run_requested,
            phase: self.phase,
            pod_url: self.pod_url.clone(),
            prompt_id: self.prompt_id.clone(),
            started_date: self.started_date.clone(),
            attempts: self.attempts,
        }
    }
}

/// `string | null | undefined` -> `Option<String>` with only strings kept
/// (the read path's `typeof data.x === 'string'` guard for run fields, and the
/// `?? null` default for the required-null fields).
fn nullable_string(value: Option<&Value>) -> Option<String> {
    match value {
        Some(Value::String(text)) => Some(text.clone()),
        _ => None,
    }
}

/// Optional run field: only a stored string survives (`podUrl`/`promptId`/
/// `startedDate`).
fn stored_string(value: Option<&Value>) -> Option<String> {
    value.and_then(Value::as_str).map(str::to_owned)
}

/// Lightweight summary (`GenerationSummary`) returned by the list endpoint.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationSummary {
    /// Generation id.
    pub id: String,
    /// See [`GenerationEntry::title`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    /// Coarse status pole.
    pub status: GenerationStatus,
    /// UTC ISO-millis creation timestamp.
    pub created_date: String,
    /// Completion timestamp (present, null unset).
    pub completed_date: Option<String>,
    /// Duration text (present, null unset).
    pub generated_time: Option<String>,
    /// Error text (present, null unset).
    pub error: Option<String>,
    /// Number of result items in the full entry.
    pub result_count: u64,
    /// Per-result display metadata (everything except the heavy url payload).
    pub result_items: Vec<GenerationResultMeta>,
    /// See [`GenerationEntry::run_requested`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub run_requested: Option<bool>,
    /// See [`GenerationEntry::phase`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phase: Option<GenerationPhase>,
    /// See [`GenerationEntry::pod_url`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pod_url: Option<String>,
    /// See [`GenerationEntry::prompt_id`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub prompt_id: Option<String>,
    /// See [`GenerationEntry::started_date`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub started_date: Option<String>,
    /// See [`GenerationEntry::attempts`].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub attempts: Option<u64>,
}

/// `PUT /v1/comfy/workflows/:id/generate/:generate_id` body
/// (`UpdateGenerationRequest`).
///
/// [`Field`] keeps "absent" (leave the stored value alone) distinct from
/// "explicit null" (clear a nullable member), which is exactly the origin's
/// `patch.x !== undefined` guard. Clearing rules for members whose Swagger type
/// is non-nullable: `phase`, `runRequested`, `attempts` and result arrays are
/// cleared by null (`None`) where the origin would persist `null` and the next
/// read would drop it; `status: null` degrades to `pending` (the read default).
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GenerationPatch {
    /// New coarse status.
    #[serde(default)]
    pub status: Field<GenerationStatus>,
    /// Replacement result array (inline `data:` payloads are persisted to
    /// assets before the patch is applied).
    #[serde(default)]
    pub result: Field<Vec<GenerationResultItem>>,
    /// Human-readable duration.
    #[serde(default)]
    pub generated_time: Field<String>,
    /// Completion timestamp.
    #[serde(default)]
    pub completed_date: Field<String>,
    /// Terminal error text.
    #[serde(default)]
    pub error: Field<String>,
    /// User-assigned display title (absent keeps it, null clears it). The id is
    /// never rewritten by a title patch.
    #[serde(default)]
    pub title: Field<String>,
    /// Server-owned run marker.
    #[serde(default)]
    pub run_requested: Field<bool>,
    /// Fine-grained phase.
    #[serde(default)]
    pub phase: Field<GenerationPhase>,
    /// Selected pod URL.
    #[serde(default)]
    pub pod_url: Field<String>,
    /// Acknowledged ComfyUI prompt_id.
    #[serde(default)]
    pub prompt_id: Field<String>,
    /// Prompt-accepted timestamp.
    #[serde(default)]
    pub started_date: Field<String>,
    /// Submission attempt count.
    #[serde(default)]
    pub attempts: Field<u64>,
    /// Unknown members the origin ignores.
    #[serde(flatten)]
    pub extra: Map<String, Value>,
}

impl GenerationPatch {
    /// Merge this patch into an existing entry, touching only provided members.
    pub fn apply(&self, entry: &mut GenerationEntry) {
        match &self.status {
            Field::Absent => {}
            // Writing null makes the next read apply `?? 'pending'`; do it now.
            Field::Null => entry.status = GenerationStatus::Pending,
            Field::Value(status) => entry.status = *status,
        }
        if let Field::Value(result) = &self.result {
            entry.result = result.clone();
        }
        match &self.generated_time {
            Field::Absent => {}
            Field::Null => entry.generated_time = None,
            Field::Value(value) => entry.generated_time = Some(value.clone()),
        }
        match &self.completed_date {
            Field::Absent => {}
            Field::Null => entry.completed_date = None,
            Field::Value(value) => entry.completed_date = Some(value.clone()),
        }
        match &self.error {
            Field::Absent => {}
            Field::Null => entry.error = None,
            Field::Value(value) => entry.error = Some(value.clone()),
        }
        // Title follows the same three-state rule as every nullable string:
        // absent preserves it, an explicit null clears it (clients fall back to
        // the id), a value replaces it. `id` is deliberately untouched.
        match &self.title {
            Field::Absent => {}
            Field::Null => entry.title = None,
            Field::Value(value) => entry.title = Some(value.clone()),
        }
        match &self.run_requested {
            Field::Absent => {}
            Field::Null => entry.run_requested = None,
            Field::Value(value) => entry.run_requested = Some(*value),
        }
        match &self.phase {
            Field::Absent => {}
            Field::Null => entry.phase = None,
            Field::Value(value) => entry.phase = Some(*value),
        }
        match &self.pod_url {
            Field::Absent => {}
            Field::Null => entry.pod_url = None,
            Field::Value(value) => entry.pod_url = Some(value.clone()),
        }
        match &self.prompt_id {
            Field::Absent => {}
            Field::Null => entry.prompt_id = None,
            Field::Value(value) => entry.prompt_id = Some(value.clone()),
        }
        match &self.started_date {
            Field::Absent => {}
            Field::Null => entry.started_date = None,
            Field::Value(value) => entry.started_date = Some(value.clone()),
        }
        match &self.attempts {
            Field::Absent => {}
            Field::Null => entry.attempts = None,
            Field::Value(value) => entry.attempts = Some(*value),
        }
    }

    /// Whether a replacement result array must be written through the asset
    /// migrator before the patch is applied.
    pub fn has_result_payload(&self) -> bool {
        matches!(self.result, Field::Value(_))
    }
}

// ---------------------------------------------------------------------------
// Patch field presence.
// ---------------------------------------------------------------------------

/// A PATCH member with THREE states: absent (not in the request), explicit
/// `null`, or a value.
///
/// `Option<T>` cannot express this (serde maps both a missing member and a
/// `null` member to `None`), and the distinction is contractual: an absent
/// `completedDate` keeps the stored timestamp, while `"completedDate": null`
/// clears it.
///
/// Deserialization maps `null` to [`Field::Null`] and any other JSON value to
/// [`Field::Value`]; `#[serde(default)]` on the owning member supplies
/// [`Field::Absent`] when the key was not sent.
#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub enum Field<T> {
    /// The member was not present in the request.
    #[default]
    Absent,
    /// The member was explicitly `null`.
    Null,
    /// The member carried a value.
    Value(T),
}

impl<T> Field<T> {
    /// Whether the member was omitted from the request.
    pub fn is_absent(&self) -> bool {
        matches!(self, Self::Absent)
    }

    /// Borrow a provided value (`None` for absent or null).
    pub fn as_value(&self) -> Option<&T> {
        match self {
            Self::Value(value) => Some(value),
            _ => None,
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Field<T> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        // `Option::deserialize` yields None exactly for a JSON null; the owning
        // member's `#[serde(default)]` handles the absent case without calling
        // this function at all.
        Ok(match Option::<T>::deserialize(deserializer)? {
            Some(value) => Self::Value(value),
            None => Self::Null,
        })
    }
}

// ---------------------------------------------------------------------------
// Chat history (durable per-chatbox revisions).
// ---------------------------------------------------------------------------
//
// The dashboard owns the dialog: it PUTs the whole message array of ONE text
// box (`chatboxKey = "{nodeId}:{widgetIndex}"`) and reads it back on reopen.
// Revisions are NOT a separate resource - a revision is simply an
// `assistant`-role message inside the stored array, so the client derives its
// revision dropdown from `messages`.
//
// ON-DISK SHAPE (`<root>/comfy-workflows/<workflowId>/chat-history.json`):
// ```json
// { "version": 1, "chats": { "<chatboxKey>": { "messages": [...], "updatedDate": "..." } } }
// ```
// `chats` is a `BTreeMap`, so keys are written in deterministic sorted order
// (byte-stable files for review/diffing); the key is opaque - it is never used
// as a path component, so `:` (and any other character the URL can carry) is
// safe.
//
// `updatedDate` uses the SAME format as `GenerationEntry.createdDate`
// (`crate::time::iso_millis`: `YYYY-MM-DDTHH:MM:SS.sssZ`).

/// The role of one dialog message. Strictly two values on the wire; the
/// dashboard only ever stores user prompts and assistant answers.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChatRole {
    /// Model answer. Each one is a selectable "revision" in the dashboard.
    Assistant,
    /// The user's prompt that triggered the answer(s).
    User,
}

impl ChatRole {
    /// Parse the exact wire spelling. Anything else is `None` (the PUT handler
    /// turns that into its 400; the document reader skips such a message).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "assistant" => Some(Self::Assistant),
            "user" => Some(Self::User),
            _ => None,
        }
    }
}

/// One dialog message (`{"role":"assistant"|"user","content":string}`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ChatMessage {
    /// Who produced the message.
    pub role: ChatRole,
    /// Verbatim text (may be empty - the frontend clears a box that way).
    pub content: String,
}

impl ChatMessage {
    /// Tolerant read of one stored message object. An unknown role, a
    /// non-string/absent member, or a non-object is `None` and the caller drops
    /// it: the document is server-written, so anything else is hand-editing and
    /// must not wedge a chatbox forever.
    pub fn from_json(value: &Value) -> Option<Self> {
        let data = value.as_object()?;
        let role = data
            .get("role")
            .and_then(Value::as_str)
            .and_then(ChatRole::parse)?;
        let content = data.get("content").and_then(Value::as_str)?;
        Some(Self {
            role,
            content: content.to_string(),
        })
    }
}

/// One chatbox's saved state: the complete dialog array plus the moment it was
/// last written. This is also the per-key member of [`ChatDocument`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ChatRecord {
    /// The client-owned dialog, in display order (user/assistant interleaved).
    pub messages: Vec<ChatMessage>,
    /// UTC ISO-millis of the last successful PUT (always present on disk).
    pub updated_date: Option<String>,
}

impl ChatRecord {
    /// Tolerant read of one stored record. A non-object record is `None`; a
    /// non-array `messages` member reads as empty; invalid message entries are
    /// skipped individually (see [`ChatMessage::from_json`]).
    pub fn from_json(value: &Value) -> Option<Self> {
        let data = value.as_object()?;
        let messages = data
            .get("messages")
            .and_then(Value::as_array)
            .map(|items| items.iter().filter_map(ChatMessage::from_json).collect())
            .unwrap_or_default();
        let updated_date = data
            .get("updatedDate")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Some(Self {
            messages,
            updated_date,
        })
    }
}

/// The whole `chat-history.json` document of one workflow.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ChatDocument {
    /// Schema version. Written as [`CHAT_DOCUMENT_VERSION`]; tolerated as any
    /// number on read (a future version still yields its readable chats).
    pub version: u64,
    /// Every chatbox of this workflow, keyed by its opaque `chatboxKey`.
    pub chats: BTreeMap<String, ChatRecord>,
}

impl ChatDocument {
    /// An empty document stamped with the current schema version.
    pub fn empty() -> Self {
        Self {
            version: CHAT_DOCUMENT_VERSION,
            chats: BTreeMap::new(),
        }
    }

    /// Tolerant read of a parsed `chat-history.json`. A non-object document,
    /// missing members or unreadable entries all degrade to an empty subset
    /// instead of an error: the chat surface must always answer (the store
    /// treats a corrupt file as "no history yet" and the next write replaces
    /// it wholesale).
    pub fn from_json(value: &Value) -> Self {
        let Some(data) = value.as_object() else {
            return Self::empty();
        };
        let version = data
            .get("version")
            .and_then(Value::as_u64)
            .unwrap_or(CHAT_DOCUMENT_VERSION);
        let chats = data
            .get("chats")
            .and_then(Value::as_object)
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|(key, record)| {
                        ChatRecord::from_json(record).map(|record| (key.clone(), record))
                    })
                    .collect::<BTreeMap<_, _>>()
            })
            .unwrap_or_default();
        Self { version, chats }
    }
}
