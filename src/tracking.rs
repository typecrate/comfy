//! Generation event tracking + terminal persistence for every server-owned
//! ComfyUI run.
//!
//! TypeScript origin: `packages/underload/comfy/src/server/endpoints/cloud/
//! generation-tracking.ts` (409 lines) and the result-capture helpers it pulls
//! from `@presource/comfy`'s `node/stream-results.ts`. The golden cases live in
//! `distribution/comfy-dashboard/src/frontend/features/workflow/
//! WorkflowDashboard.{streamResults,streamChunks}.test.ts`, which pin the exact
//! MIME table, extraction rules and chunk-assembly semantics copied below.
//!
//! WHAT THIS MODULE OWNS
//!   * consuming one prompt's event stream until a terminal event;
//!   * appending the same timestamped `.log` trail the origin writes;
//!   * folding status/phase/results/timing/error into the generation JSON;
//!   * capturing results from `imagepreview.update`, `server_client_data`,
//!     `server_client_data_chunk` and (native, additive) `executed` /view
//!     output descriptors;
//!   * writing media bytes to the generation's asset folder with `file:`
//!     references so the JSON never stores base64.
//!
//! DESIGN BOUNDARY: this module deliberately depends only on the T5 foundation
//! (`store`, `model`, `time`) and reqwest. It never imports `cloud`, `prompt`
//! or `http`, which are implemented by parallel waves. The event input is a
//! tiny tracking-local DTO ([`TrackingEvent`]); a pod subscriber only has to
//! map its own event type into it (ideally through `From`). The pure chunk /
//! file-extraction helpers are public so callers outside the tracker can reuse
//! them; the transport tree has its own equivalent assembler because `cloud`
//! must stay independent of `store`/`tracking` (see [`ChunkAssembler`]).
//!
//! TERMINALS (verbatim from the origin):
//!   * `execution_success` / `execution_interrupted` -> completed/completed,
//!     `error: null`;
//!   * `execution_error` / `prompt_error` -> failed/failed, the event's
//!     `exception_message` (then `error`) or `Generation failed (<type>)`.
//!
//! TIMING: `generatedTime` is `${(Date.now()-startedAt)/1000}s` with JS
//! `toFixed(1)` semantics, reproduced by [`crate::time::format_elapsed_millis`].
//! `completedDate` is one `toISOString()` capture. Both are derived from the
//! store's injectable clock so deterministic tests can pin them.
//!
//! STORED SHAPE: the result array is ordered by capture. Asset files are named
//! `<final-index>.<ext>` exactly like `persistResultAssets`, so the dashboard's
//! `/result/{index}` URLs and the on-disk names stay in lockstep even when a
//! native `/view` download is dropped from the middle of the list.
//!
//! DELIBERATE DEVIATIONS from the TypeScript tracker (narrow, all safety or
//! native-output related; see the individual sites):
//!   1. Native `executed` outputs are captured through ComfyUI `/view` and
//!      streamed straight to disk. The origin never captured them; this is the
//!      additive capability the Rust rebuild requires. `type: "temp"`/`"input"`
//!      descriptors are skipped (they are previews, already captured through
//!      `imagepreview.update`, and are not persistent outputs). A download that
//!      fails (HTTP error, non-media response, asset-write failure) is omitted
//!      from the result array and traced in the `.log`; later results are
//!      compacted so every `file:` name still equals its `/result/{index}`.
//!      There is no TypeScript behavior to mirror for this protocol, and
//!      pointing a result at the pod-local `/view` URL would be a stale link.
//!   2. A generation record deleted mid-run stops the tracker. The origin would
//!      still rewrite the asset folder / `.log` and log a terminal line even
//!      though the JSON was gone. Here every event checks the JSON still exists,
//!      pending writes are aborted, temporary files are removed, and no record,
//!      asset folder or terminal log is recreated.
//!   3. A finite event stream that ends WITHOUT a terminal is treated like the
//!      pod registry's socket-death terminal (`prompt_error` with
//!      `ComfyUI websocket closed before the prompt finished`). The origin's
//!      registry synthesizes that event; a caller passing the raw subscriber
//!      stream must get the same safe failure instead of a ghost active run.
//!   4. Duplicate captures (same non-empty filename delivered by both
//!      `server_client_data` and `executed`) are folded to the first one, so
//!      native capture cannot double the dashboard's result list.
//!   5. An `execution_error` whose `exception_message`/`error` is not a JSON
//!      string falls back to the generic message. The stored model's `error`
//!      field is a string; real ComfyUI terminals always send strings.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use chrono::{DateTime, Local};
use futures_util::StreamExt;
use futures_util::stream::Stream;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::{OnceCell, Semaphore, mpsc, oneshot};
use tokio::task::JoinHandle;
use url::form_urlencoded;

use crate::base64_node::decode_base64_node;
use crate::model::{
    FILE_URL_PREFIX, Field, GenerationPatch, GenerationPhase, GenerationResultItem,
    GenerationResultKind, GenerationStatus, result_mime_extension,
};
use crate::store::{ComfyStore, GenerationPaths};
use crate::time::{format_elapsed_millis, iso_millis};

/// Event name one chunk frame arrives under (streaming.py `EVENT_NAME`).
pub const CLIENT_DATA_CHUNK_EVENT: &str = "server_client_data_chunk";
/// Legacy complete-file event the CloudClient pack emits (and the shape a
/// reassembled chunk transfer becomes).
pub const SERVER_CLIENT_DATA_EVENT: &str = "server_client_data";
/// Preview frame event the registry synthesizes from ComfyUI's binary frames.
pub const PREVIEW_EVENT: &str = "imagepreview.update";
/// Native ComfyUI event carrying output descriptors for `POST /view`.
pub const EXECUTED_EVENT: &str = "executed";
/// How long an incomplete chunk transfer may stay SILENT before the assembler
/// sweeps it. Activity-based, mirroring `CHUNK_TRANSFER_STALE_MS` in
/// `stream-results.ts` and the CloudClient JavaScript receiver.
pub const CHUNK_TRANSFER_STALE_MS: u64 = 10 * 60 * 1000;
/// Hard protocol ceiling for one transfer's declared slot count.
///
/// Mirrors `crate::cloud::event::MAX_TRANSFER_CHUNKS` DELIBERATELY instead of
/// importing it: this module's design boundary is the foundation only (it must
/// never depend on the transport tree), and its public frame type carries the
/// wire numbers as `u64`, while the transport's `ChunkFrame` uses `usize`.
/// streaming.py slices 384 KiB of raw bytes per frame (~512 KiB base64), so
/// 65,536 slots is ~32 GiB of encoded payload - far beyond any real result. A
/// frame declaring more is malformed and ignored, so a hostile total can never
/// pin assembly state for billions of slots.
pub const MAX_TRANSFER_CHUNKS: u64 = 65_536;
/// Maximum incomplete transfers this assembler buffers before refusing to open
/// more. Mirrors `crate::cloud::event::MAX_PENDING_TRANSFERS` for the same
/// boundary/type reason. A real generation sees one transfer per output file,
/// with at most a handful of prompts interleaved on the shared pod socket; 64
/// is generous while still bounding per-consumer state if a pod keeps
/// announcing transfer ids that never complete.
pub const MAX_PENDING_TRANSFERS: usize = 64;
/// Upper bound on concurrent result materializations (network downloads and
/// asset writes). Four keeps a burst of `/view` outputs from stampeding the
/// pod while still overlapping latency.
pub const RESULT_DOWNLOAD_CONCURRENCY: usize = 4;
/// Payloads at/above this size decode base64 on the blocking thread pool, like
/// the preview encoder does (`pod-base64-pool.ts`).
pub const BASE64_DECODE_OFFLOAD_THRESHOLD: usize = 128 * 1024;
/// Message the pod registry uses when a socket dies before a prompt finishes
/// (`pod-socket.ts`). The tracker synthesizes it when its event stream ends
/// without a terminal (deviation 3 above).
pub const STREAM_CLOSED_ERROR: &str = "ComfyUI websocket closed before the prompt finished";
/// Longest string/JSON fragment a one-line event summary keeps, in UTF-16 code
/// units (JS `String.prototype.length`/`slice`). The origin's `80`.
const SUMMARY_MAX_JS_UNITS: usize = 80;

/// Viewable file extension -> MIME table, verbatim from
/// `stream-results.ts` (`FILE_FORMAT_MIME`). Only image/video/audio formats
/// become generation results.
pub const FILE_FORMAT_MIME: &[(&str, &str)] = &[
    ("png", "image/png"),
    ("jpg", "image/jpeg"),
    ("jpeg", "image/jpeg"),
    ("webp", "image/webp"),
    ("gif", "image/gif"),
    ("mp4", "video/mp4"),
    ("webm", "video/webm"),
    ("mov", "video/quicktime"),
    ("mp3", "audio/mpeg"),
    ("wav", "audio/wav"),
];

/// Resolve a lowercase extension/format label to its MIME type.
pub fn format_mime(format: &str) -> Option<&'static str> {
    let lowered = format.to_ascii_lowercase();
    FILE_FORMAT_MIME
        .iter()
        .find_map(|(candidate, mime)| (*candidate == lowered).then_some(*mime))
}

/// Whether a MIME type is one the dashboard renders (image/video/audio).
pub fn is_media_mime(mime: &str) -> bool {
    mime.starts_with("image/") || mime.starts_with("video/") || mime.starts_with("audio/")
}

/// The result kind implied by a MIME type (`image` for anything unknown, the
/// same default the model applies when a stored item has no type).
pub fn kind_from_mime(mime: &str) -> GenerationResultKind {
    if mime.starts_with("video/") {
        GenerationResultKind::Video
    } else if mime.starts_with("audio/") {
        GenerationResultKind::Audio
    } else {
        GenerationResultKind::Image
    }
}

/// Approximate byte size of a base64 payload (`base64ByteSize` in
/// `@presource/comfy/src/node/base64.ts`), including padding.
pub fn base64_byte_size(payload: &str) -> u64 {
    let padding = if payload.ends_with("==") {
        2
    } else if payload.ends_with('=') {
        1
    } else {
        0
    };
    let raw = (payload.len() as u64).saturating_mul(3) / 4;
    raw.saturating_sub(padding)
}

/// Filename extension, lowercased, `''` when there is none (`extensionOf`).
fn extension_of(filename: &str) -> String {
    match filename.rfind('.') {
        Some(index) => filename[index + 1..].to_ascii_lowercase(),
        None => String::new(),
    }
}

/// The `(unnamed)` placeholder the origin's log lines use for an empty name.
fn display_filename(filename: &str) -> &str {
    if filename.is_empty() {
        "(unnamed)"
    } else {
        filename
    }
}

// ---------------------------------------------------------------------------
// Event DTO.
// ---------------------------------------------------------------------------

/// One ComfyUI JSON event (`{type, data}`), the tracking-local input DTO.
///
/// A pod subscriber maps its own event into this type; `From<PodEvent> for
/// TrackingEvent` is a one-liner and keeps this module independent of the
/// unfinished cloud wave's concrete types.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TrackingEvent {
    /// Native event name (`execution_success`, `server_client_data_chunk`, ...).
    #[serde(rename = "type")]
    pub kind: String,
    /// Event payload. Objects preserve their key order (`serde_json` is built
    /// with `preserve_order`), which the `.log` summary relies on.
    #[serde(default)]
    pub data: Value,
}

impl TrackingEvent {
    /// Construct an event from a type and JSON payload.
    pub fn new(kind: impl Into<String>, data: Value) -> Self {
        Self {
            kind: kind.into(),
            data,
        }
    }

    /// Parse one NDJSON line into the event shape the origin's socket reader
    /// produced: malformed JSON is dropped, a non-object document becomes a
    /// `raw` event with `{}`, and an object/array `data` is preserved.
    pub fn from_json_text(text: &str) -> Option<Self> {
        let value: Value = serde_json::from_str(text).ok()?;
        let Value::Object(object) = value else {
            return Some(Self::new("raw", Value::Object(Map::new())));
        };
        let kind = object
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("raw")
            .to_string();
        let data = match object.get("data") {
            Some(Value::Object(_) | Value::Array(_)) => {
                object.get("data").cloned().unwrap_or_default()
            }
            _ => Value::Object(Map::new()),
        };
        Some(Self { kind, data })
    }

    /// The routing key: a non-empty string `data.prompt_id`.
    ///
    /// A missing/non-string/empty value is an unattributed broadcast, exactly
    /// like the origin's `if (promptId)` routing check.
    pub fn prompt_id(&self) -> Option<&str> {
        self.data
            .get("prompt_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
    }

    /// Whether this event ends the prompt's life on the pod.
    pub fn is_terminal(&self) -> bool {
        is_terminal_event(&self.kind)
    }
}

/// The event types that end a prompt's life: the same set `deliverEvent`
/// uses to drain the pod's queue (`pod-socket.ts`).
pub fn is_terminal_event(kind: &str) -> bool {
    matches!(
        kind,
        "execution_success" | "execution_interrupted" | "execution_error" | "prompt_error"
    )
}

/// Only the prompt's own events plus unattributed broadcasts participate.
///
/// The origin's subscription is already filtered by the socket router. Keeping
/// the same rule here makes the tracker safe when a caller hands it a broader
/// stream: `prompt_id == ours`, or no prompt id at all. With an empty tracked
/// prompt id only broadcasts are accepted (the origin registered such a
/// subscriber under the empty key, which could never match a real prompt).
fn event_matches(tracked_prompt_id: &str, event: &TrackingEvent) -> bool {
    match event.prompt_id() {
        Some(prompt_id) => !tracked_prompt_id.is_empty() && prompt_id == tracked_prompt_id,
        None => true,
    }
}

// ---------------------------------------------------------------------------
// Legacy server_client_data extraction.
// ---------------------------------------------------------------------------

/// One parsed `server_client_data` file entry: the exact result metadata plus
/// the raw base64 payload the tracker moves to disk without re-parsing a
/// `data:` URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientDataFileResult {
    /// Original filename (may be empty).
    pub filename: String,
    /// Resolved MIME type (always image/*, video/* or audio/*).
    pub mime_type: String,
    /// Result kind derived from the MIME type.
    pub kind: GenerationResultKind,
    /// Raw base64 payload WITHOUT the `data:` URI prefix.
    pub payload: String,
    /// `base64ByteSize(payload)` - the exact decoded size is written when the
    /// asset materializes.
    pub size: u64,
    /// Id of the node that produced the file (`''` for the chunk protocol).
    pub node_id: String,
}

impl ClientDataFileResult {
    /// The canonical inline `data:` URL the origin constructs.
    pub fn data_url(&self) -> String {
        format!("data:{};base64,{}", self.mime_type, self.payload)
    }

    /// Convert into the persisted result item shape (still inline here; the
    /// tracker swaps the URL for a `file:` reference after the asset write).
    pub fn into_item(self) -> GenerationResultItem {
        let url = self.data_url();
        GenerationResultItem {
            kind: self.kind,
            url,
            mime_type: self.mime_type,
            size: self.size,
            node_id: self.node_id,
            tags: Vec::new(),
            extra: Map::new(),
        }
    }
}

/// Convert ONE legacy file entry (`{filename, data, format}`) into a parsed
/// result, or `None` when it is non-viewable or malformed.
///
/// This is `streamResultFromClientDataFile` verbatim:
///   * empty/non-string data -> skip;
///   * `data:` URI payloads are split back into MIME + payload, and require a
///     case-insensitive `;base64` marker;
///   * otherwise `format` (lowercased) wins over the filename extension;
///   * an unknown format, or a MIME that is not image/video/audio, is skipped.
pub fn parse_client_data_file(
    filename: &str,
    raw_data: &str,
    format: &str,
    node_id: &str,
) -> Option<ClientDataFileResult> {
    if raw_data.is_empty() {
        return None;
    }

    let (mime, payload) = if raw_data.starts_with("data:") {
        // Defensive emitter shape: a full data: URI. Split it back apart and
        // re-wrap canonically (identical to the origin).
        let comma = raw_data.find(',')?;
        let meta = &raw_data[..comma];
        if !meta.to_ascii_lowercase().contains(";base64") {
            return None;
        }
        let mime = meta
            .strip_prefix("data:")
            .map(|rest| rest.split([';', ',']).next().unwrap_or(""))
            .unwrap_or("");
        (mime.to_string(), raw_data[comma + 1..].to_string())
    } else {
        // CloudClient shape: raw base64 + a `format` extension hint. The
        // filename extension is the fallback when `format` is absent.
        let resolved_format = if format.is_empty() {
            extension_of(filename)
        } else {
            format.to_ascii_lowercase()
        };
        let mime = format_mime(&resolved_format)?.to_string();
        (mime, raw_data.to_string())
    };

    // Empty MIME (a malformed `data:` header) and non-viewable MIME types are
    // skipped: the OUTPUT tab only renders image/video/audio.
    if mime.is_empty() || !is_media_mime(&mime) {
        return None;
    }

    Some(ClientDataFileResult {
        filename: filename.to_string(),
        mime_type: mime.clone(),
        kind: kind_from_mime(&mime),
        size: base64_byte_size(&payload),
        payload,
        node_id: node_id.to_string(),
    })
}

/// Public compatibility helper: the result item only, in the origin's
/// `{type,url,mimeType,size,nodeId}` shape.
pub fn stream_result_from_client_data_file(
    filename: &str,
    raw_data: &str,
    format: &str,
    node_id: &str,
) -> Option<GenerationResultItem> {
    parse_client_data_file(filename, raw_data, format, node_id).map(ClientDataFileResult::into_item)
}

/// One captured legacy file: its original name + result item (the shape
/// `extractServerClientDataResults` returns).
#[derive(Clone, Debug, PartialEq)]
pub struct ExtractedStreamFile {
    /// Original filename (empty when absent).
    pub filename: String,
    /// Persisted result item (still a `data:` URL here).
    pub result: GenerationResultItem,
}

/// Convert a legacy `server_client_data` event into result items, one per
/// viewable file, in event order. Any other event type yields `[]`.
pub fn extract_server_client_data_results(event: &TrackingEvent) -> Vec<ExtractedStreamFile> {
    extract_server_client_data_files(event)
        .into_iter()
        .map(|file| ExtractedStreamFile {
            filename: file.filename.clone(),
            result: file.into_item(),
        })
        .collect()
}

/// Richer variant of [`extract_server_client_data_results`] that also exposes
/// the raw payload, so the tracker can decode/write bytes without constructing
/// a mega-`data:` URL first.
pub fn extract_server_client_data_files(event: &TrackingEvent) -> Vec<ClientDataFileResult> {
    if event.kind != SERVER_CLIENT_DATA_EVENT {
        return Vec::new();
    }
    let Some(data) = event.data.as_object() else {
        return Vec::new();
    };
    let Some(files) = data.get("files").and_then(Value::as_array) else {
        return Vec::new();
    };
    // The origin passes the EVENT data as the node-id source, so every file in
    // one event shares `data.node_id`.
    let node_id = data.get("node_id").and_then(Value::as_str).unwrap_or("");

    let mut out = Vec::new();
    for entry in files {
        let Some(file) = entry.as_object() else {
            continue;
        };
        let filename = file
            .get("filename")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let raw_data = file.get("data").and_then(Value::as_str).unwrap_or_default();
        let format = file
            .get("format")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if let Some(parsed) = parse_client_data_file(filename, raw_data, format, node_id) {
            out.push(parsed);
        }
    }
    out
}

// ---------------------------------------------------------------------------
// imagepreview.update extraction.
// ---------------------------------------------------------------------------

/// One parsed preview event: the result item plus the raw base64 payload.
#[derive(Clone, Debug, PartialEq)]
pub struct PreviewCapture {
    /// Result item whose URL is the original `data:` image URL.
    pub item: GenerationResultItem,
    /// Raw base64 payload (the part after the comma).
    pub payload: String,
}

/// Convert an `imagepreview.update` event into a preview capture.
///
/// Verbatim from `extractPreviewResult`: only a `data:` image is accepted; the
/// MIME is the `^data:(.*?);` capture (default `image/png`), the size uses the
/// base64 approximation, and `node_id` degrades to `''`. A malformed data URL
/// without a comma is ignored.
pub fn parse_preview_event(event: &TrackingEvent) -> Option<PreviewCapture> {
    if event.kind != PREVIEW_EVENT {
        return None;
    }
    let data = event.data.as_object()?;
    let image = data.get("image").and_then(Value::as_str)?;
    let image = image.strip_prefix("data:")?;
    // `image` still contains the MIME header; split at the comma.
    let comma = image.find(',')?;
    let meta = &image[..comma];
    let payload = &image[comma + 1..];
    let mime = match meta.find(';') {
        Some(index) => &meta[..index],
        // The origin's regex simply fails and falls back to image/png.
        None => "image/png",
    };
    let node_id = data.get("node_id").and_then(Value::as_str).unwrap_or("");
    Some(PreviewCapture {
        item: GenerationResultItem {
            kind: kind_from_mime(mime),
            // The stored fallback URL is the ORIGINAL data URL, exactly as the
            // origin captured it (persistResultAssets rewrites it later).
            url: format!("data:{meta},{payload}"),
            mime_type: mime.to_string(),
            size: base64_byte_size(payload),
            node_id: node_id.to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        },
        payload: payload.to_string(),
    })
}

/// Compatibility helper returning only the result item.
pub fn extract_preview_result(event: &TrackingEvent) -> Option<GenerationResultItem> {
    parse_preview_event(event).map(|capture| capture.item)
}

// ---------------------------------------------------------------------------
// Chunked server_client_data (streaming.py protocol).
// ---------------------------------------------------------------------------

/// One validated chunk frame (`extractServerClientDataChunk`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientDataChunkFrame {
    /// Transfer key; frames of different transfers are never mixed.
    pub transfer_id: String,
    /// Final filename echoed by every frame.
    pub filename: String,
    /// Lowercased format label.
    pub format: String,
    /// Zero-based slot index.
    pub chunk_index: u64,
    /// Number of slots in the transfer.
    pub total_chunks: u64,
    /// This frame's raw base64 payload.
    pub data: String,
    /// Optional prompt attribution echoed by the sender.
    pub prompt_id: Option<String>,
}

/// One fully assembled transfer, equivalent to a legacy `server_client_data`
/// file entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletedChunkFile {
    /// Final filename.
    pub filename: String,
    /// Lowercased format label.
    pub format: String,
    /// Prompt attribution echoed by the frames, when present.
    pub prompt_id: Option<String>,
    /// Complete base64 payload (chunks concatenated in slot order).
    pub data: String,
    /// Slot count the transfer declared (TS `totalChunks`).
    pub total_chunks: u64,
}

/// JSON integer coercion matching `Number.isInteger` for the chunk protocol:
/// an unsigned integer, or a float with no fractional part. Strings/booleans
/// are rejected (the origin checks `typeof === 'number'`).
fn json_integer(value: &Value) -> Option<u64> {
    if let Some(unsigned) = value.as_u64() {
        return Some(unsigned);
    }
    if let Some(signed) = value.as_i64() {
        return (signed >= 0).then_some(signed as u64);
    }
    let float = value.as_f64()?;
    if !float.is_finite() || float < 0.0 || float.fract() != 0.0 || float > u64::MAX as f64 {
        return None;
    }
    Some(float as u64)
}

/// Extract + validate one chunk frame. A malformed frame is `None` (the
/// assembler treats it as a no-op, never as an error): missing/empty transfer
/// id, non-integer or out-of-range index, non-positive or above-
/// [`MAX_TRANSFER_CHUNKS`] total, or empty payload. Huge adversarial totals are
/// ignored at the edge, never allowed to size state.
pub fn extract_server_client_data_chunk(event: &TrackingEvent) -> Option<ClientDataChunkFrame> {
    if event.kind != CLIENT_DATA_CHUNK_EVENT {
        return None;
    }
    let data = event.data.as_object()?;
    let transfer_id = data.get("transfer_id").and_then(Value::as_str)?;
    if transfer_id.is_empty() {
        return None;
    }
    let chunk_index = json_integer(data.get("chunk_index")?)?;
    let total_chunks = json_integer(data.get("total_chunks")?)?;
    if !(1..=MAX_TRANSFER_CHUNKS).contains(&total_chunks) || chunk_index >= total_chunks {
        return None;
    }
    let payload = data.get("data").and_then(Value::as_str)?;
    if payload.is_empty() {
        return None;
    }
    Some(ClientDataChunkFrame {
        transfer_id: transfer_id.to_string(),
        filename: data
            .get("filename")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
        format: data
            .get("format")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_lowercase(),
        chunk_index,
        total_chunks,
        data: payload.to_string(),
        prompt_id: data
            .get("prompt_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string),
    })
}

/// Stateful, per-consumer reassembler for chunked transfers.
///
/// SHARED SEMANTICS WITH THE TRANSPORT TREE: `src/cloud/event.rs` carries the
/// direct-NDJSON assembler. It is not re-exported here because the design
/// boundary at the top of this module forbids `tracking` from depending on
/// `cloud`, and the two public frame types deliberately differ (`u64` here vs
/// `usize`/`Duration`-constructor there). The bounds, numeric coercion and
/// eviction rules are kept in lockstep instead: cap the declared total at
/// [`MAX_TRANSFER_CHUNKS`], refuse to open more than [`MAX_PENDING_TRANSFERS`]
/// incomplete transfers, size slots by ARRIVAL (never `total_chunks`), and
/// re-validate directly-constructed frames in `push_at`.
///
/// Semantics are copied from `createChunkAssembler`:
///   * assembly is by SLOT, not arrival order; duplicate slots keep the first
///     payload (`received` is not double-incremented);
///   * an opening frame may be any chunk index; later frames with an index
///     outside the first frame's slot count are ignored;
///   * a transfer completes only when every declared slot is filled, then it
///     is removed and its payload is concatenated in SLOT order;
///   * an incomplete transfer is swept once it has been SILENT for more than
///     the stale window (activity refresh on every frame, duplicates included);
///   * each assembler instance has its own transfers, so generations sharing
///     one pod socket can never inherit each other's slots.
///
/// The implementation stores slots in a `HashMap` instead of allocating
/// `total_chunks` nulls. The observable behavior is identical for every real
/// frame (streaming.py slices on a multiple-of-3 boundary) and a hostile
/// `total_chunks` can no longer force a giant allocation.
#[derive(Debug)]
pub struct ChunkAssembler {
    stale: Duration,
    transfers: HashMap<String, ChunkTransfer>,
}

#[derive(Debug)]
struct ChunkTransfer {
    filename: String,
    format: String,
    prompt_id: Option<String>,
    /// First frame's declared slot count; later frames may not grow it.
    expected_total: u64,
    slots: HashMap<u64, String>,
    last_seen: Instant,
}

impl ChunkAssembler {
    /// New assembler with the production 10-minute stale window.
    pub fn new() -> Self {
        Self::with_stale(Duration::from_millis(CHUNK_TRANSFER_STALE_MS))
    }

    /// New assembler with an explicit stale window (tests / replay).
    pub fn with_stale(stale: Duration) -> Self {
        Self {
            stale,
            transfers: HashMap::new(),
        }
    }

    /// Feed one frame (or `None` for a non-chunk/malformed frame). Returns the
    /// files that just completed, in completion order.
    pub fn push(&mut self, frame: Option<ClientDataChunkFrame>) -> Vec<CompletedChunkFile> {
        self.push_at(frame, Instant::now())
    }

    /// Testable variant: `now` drives the stale sweep.
    pub fn push_at(
        &mut self,
        frame: Option<ClientDataChunkFrame>,
        now: Instant,
    ) -> Vec<CompletedChunkFile> {
        self.prune_at(now);
        let Some(frame) = frame else {
            return Vec::new();
        };

        // Defence in depth for directly-constructed frames: an impossible
        // total (zero, above the protocol ceiling) or an index outside the
        // declared range can never assemble and must not open state. The
        // extractor already rejects these; `ClientDataChunkFrame` is public.
        if !(1..=MAX_TRANSFER_CHUNKS).contains(&frame.total_chunks)
            || frame.chunk_index >= frame.total_chunks
        {
            return Vec::new();
        }

        // Bound the number of concurrent incomplete transfers. A frame for an
        // ALREADY-BUFFERED transfer is still accepted (it may complete one);
        // only opening a NEW transfer id is refused while the cap is reached.
        // `prune_at` above swept stale transfers first, so a stream that keeps
        // making progress is never starved by this cap.
        if self.transfers.len() >= MAX_PENDING_TRANSFERS
            && !self.transfers.contains_key(&frame.transfer_id)
        {
            return Vec::new();
        }

        let transfer = self
            .transfers
            .entry(frame.transfer_id.clone())
            .or_insert_with(|| ChunkTransfer {
                filename: frame.filename.clone(),
                format: frame.format.clone(),
                prompt_id: frame.prompt_id.clone(),
                expected_total: frame.total_chunks,
                slots: HashMap::new(),
                last_seen: now,
            });
        // Activity marker: staleness measures SILENCE, so a long video that
        // keeps delivering chunks is never swept mid-stream.
        transfer.last_seen = now;

        // Out-of-range or duplicate slot: ignore (first base64 wins). A later
        // frame with a larger total could fill a slot the opener did not
        // declare; the origin sized the array from the opener and ignored it.
        if frame.chunk_index >= transfer.expected_total
            || transfer.slots.contains_key(&frame.chunk_index)
        {
            return Vec::new();
        }
        transfer.slots.insert(frame.chunk_index, frame.data);
        if (transfer.slots.len() as u64) != transfer.expected_total {
            return Vec::new();
        }

        // Complete: concatenate IN SLOT ORDER and drop the transfer. Every
        // chunk was encoded on a multiple-of-3 byte boundary upstream, so plain
        // concatenation reconstructs the original byte stream exactly.
        let Some(transfer) = self.transfers.remove(&frame.transfer_id) else {
            return Vec::new();
        };
        let mut slots = transfer.slots.into_iter().collect::<Vec<_>>();
        slots.sort_by_key(|(index, _)| *index);
        let data = slots
            .into_iter()
            .map(|(_, payload)| payload)
            .collect::<String>();
        vec![CompletedChunkFile {
            filename: transfer.filename,
            format: transfer.format,
            prompt_id: transfer.prompt_id,
            data,
            total_chunks: transfer.expected_total,
        }]
    }

    /// Drop transfers idle past the stale window.
    pub fn prune(&mut self) {
        self.prune_at(Instant::now());
    }

    /// Testable variant of [`Self::prune`].
    pub fn prune_at(&mut self, now: Instant) {
        let stale = self.stale;
        self.transfers
            .retain(|_, transfer| now.saturating_duration_since(transfer.last_seen) <= stale);
    }

    /// Number of incomplete transfers currently buffered (diagnostics/tests).
    pub fn pending_transfers(&self) -> usize {
        self.transfers.len()
    }
}

impl Default for ChunkAssembler {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Native `executed` output descriptors -> ComfyUI /view.
// ---------------------------------------------------------------------------

/// One `/view` descriptor from a native `executed` event.
///
/// ComfyUI's `executed` payload is `{node, prompt_id, output: {images: [
/// {filename, subfolder, type}], videos: [...], gifs: [...], audio: [...]}}`.
/// The descriptor's `type` is the ComfyUI folder: `output` (persistent),
/// `temp` (previews) or `input`. Only persistent output folders are captured;
/// previews already arrive as `imagepreview.update` results.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutedViewDescriptor {
    /// Filename inside the ComfyUI output folder.
    pub filename: String,
    /// Subfolder (`''` for the root).
    pub subfolder: String,
    /// Folder kind passed as `/view?type=...` (`output` by default).
    pub folder_type: String,
    /// Optional VHS-style format hint (e.g. `video/h264-mp4` or `mp4`).
    pub format: Option<String>,
    /// Id of the node that produced the output (`''` when absent).
    pub node_id: String,
}

impl ExecutedViewDescriptor {
    /// Build the ComfyUI `/view` URL for this descriptor.
    ///
    /// The pod URL is trimmed at its trailing slash; query values are
    /// form-encoded exactly like `URLSearchParams` (space -> `+`). ComfyUI's
    /// `/view` handler decodes both.
    pub fn view_url(&self, pod_url: &str) -> String {
        view_url(pod_url, &self.filename, &self.subfolder, &self.folder_type)
    }
}

/// Build `<pod_url>/view?filename=...&subfolder=...&type=...`.
pub fn view_url(pod_url: &str, filename: &str, subfolder: &str, folder_type: &str) -> String {
    let query = form_urlencoded::Serializer::new(String::new())
        .append_pair("filename", filename)
        .append_pair("subfolder", subfolder)
        .append_pair("type", folder_type)
        .finish();
    format!("{}/view?{query}", pod_url.trim_end_matches('/'))
}

/// Output keys ComfyUI nodes use for media results. Restricting the scan keeps
/// unrelated output arrays (text chunks, masks, ...) from being mistaken for
/// viewable files.
const MEDIA_OUTPUT_KEYS: &[&str] = &["images", "gifs", "videos", "audio"];

/// Extract the persistent `/view` descriptors from an `executed` event, in the
/// output object's original key order and each array's order.
///
/// A descriptor needs a non-empty string `filename`; a non-object element, an
/// unknown output key, or a `temp`/`input` folder is skipped. `type` defaults
/// to `output` when absent (ComfyUI's own default).
pub fn extract_executed_view_descriptors(event: &TrackingEvent) -> Vec<ExecutedViewDescriptor> {
    if event.kind != EXECUTED_EVENT {
        return Vec::new();
    }
    let Some(data) = event.data.as_object() else {
        return Vec::new();
    };
    let node_id = match data.get("node") {
        Some(Value::String(value)) => value.clone(),
        Some(Value::Number(value)) => value.to_string(),
        _ => String::new(),
    };
    let Some(output) = data.get("output").and_then(Value::as_object) else {
        return Vec::new();
    };

    let mut descriptors = Vec::new();
    for (key, value) in output {
        if !MEDIA_OUTPUT_KEYS.contains(&key.as_str()) {
            continue;
        }
        let Some(entries) = value.as_array() else {
            continue;
        };
        for entry in entries {
            let Some(entry) = entry.as_object() else {
                continue;
            };
            let Some(filename) = entry
                .get("filename")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
            else {
                continue;
            };
            let folder_type = entry
                .get("type")
                .and_then(Value::as_str)
                .unwrap_or("output");
            // Previews (`temp`) already arrive through imagepreview.update;
            // `input` files are uploads, never results.
            if folder_type != "output" {
                continue;
            }
            descriptors.push(ExecutedViewDescriptor {
                filename: filename.to_string(),
                subfolder: entry
                    .get("subfolder")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string(),
                folder_type: folder_type.to_string(),
                format: entry
                    .get("format")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                node_id: node_id.clone(),
            });
        }
    }
    descriptors
}

// ---------------------------------------------------------------------------
// One-line event summaries for the .log trail.
// ---------------------------------------------------------------------------

/// JS `String.prototype.length` for a string (UTF-16 code units).
fn js_length(value: &str) -> usize {
    value.encode_utf16().count()
}

/// JS `slice(0, max) + '…'` when longer than `max` UTF-16 units.
///
/// A lone surrogate cannot be represented in a Rust `String`; in that one
/// impossible-for-protocol-data case the split lands before the astral
/// character instead of mid-pair.
fn truncate_js(value: &str, max: usize) -> String {
    if js_length(value) <= max {
        return value.to_string();
    }
    let mut units = 0usize;
    let mut out = String::new();
    for character in value.chars() {
        let width = character.len_utf16();
        if units + width > max {
            break;
        }
        units += width;
        out.push(character);
    }
    out.push('…');
    out
}

/// Compact one-line summary of an event's data, verbatim from
/// `summarizeEventData`:
///   * `image` (preview data URL) and `data` (chunk frame) become
///     `key=<N chars>`, never the megabytes themselves;
///   * `files` becomes `files=[name <N chars>, ...]`;
///   * strings are shown up to 80 UTF-16 units, numbers/booleans stringified,
///     null as `null`, anything else JSON-stringified and truncated.
pub fn summarize_event_data(data: &Value) -> String {
    let entries: Vec<(String, &Value)> = match data {
        Value::Object(object) => object
            .iter()
            .map(|(key, value)| (key.clone(), value))
            .collect(),
        // JS `Object.entries(array)` yields index keys; preserving that makes
        // the summary identical for a non-object payload.
        Value::Array(items) => items
            .iter()
            .enumerate()
            .map(|(index, value)| (index.to_string(), value))
            .collect(),
        _ => return String::new(),
    };

    let mut parts = Vec::with_capacity(entries.len());
    for (key, value) in entries {
        match (key.as_str(), value) {
            ("image", Value::String(payload)) | ("data", Value::String(payload)) => {
                parts.push(format!("{key}=<{} chars>", js_length(payload)));
            }
            ("files", Value::Array(files)) => {
                let summaries = files
                    .iter()
                    .map(|file| {
                        let object = file.as_object();
                        let name = object
                            .and_then(|object| object.get("filename"))
                            .and_then(Value::as_str)
                            .filter(|name| !name.is_empty())
                            .unwrap_or("(unnamed)");
                        let size = object
                            .and_then(|object| object.get("data"))
                            .and_then(Value::as_str)
                            .map(|payload| format!(" <{} chars>", js_length(payload)))
                            .unwrap_or_default();
                        format!("{name}{size}")
                    })
                    .collect::<Vec<_>>();
                parts.push(format!("{key}=[{}]", summaries.join(", ")));
            }
            (_, Value::String(text)) => {
                parts.push(format!("{key}={}", truncate_js(text, SUMMARY_MAX_JS_UNITS)));
            }
            (_, Value::Number(number)) => {
                parts.push(format!("{key}={number}"));
            }
            (_, Value::Bool(flag)) => {
                parts.push(format!("{key}={flag}"));
            }
            (_, Value::Null) => {
                parts.push(format!("{key}=null"));
            }
            (_, other) => {
                let json = serde_json::to_string(other).unwrap_or_else(|_| "?".to_string());
                parts.push(format!(
                    "{key}={}",
                    truncate_js(&json, SUMMARY_MAX_JS_UNITS)
                ));
            }
        }
    }
    parts.join(" ")
}

// ---------------------------------------------------------------------------
// Tracker configuration / outcome.
// ---------------------------------------------------------------------------

/// Everything the tracker needs that is known before the first event.
#[derive(Clone, Debug)]
pub struct TrackingConfig {
    /// Workflow folder id (generation JSON location).
    pub workflow_id: String,
    /// Generation record id (JSON/`.log` base name).
    pub generation_id: String,
    /// Pod URL as the registry normalized it (`URL.toString()`, usually with a
    /// trailing slash) so the start log line and `/view` URLs match.
    pub pod_url: String,
    /// ComfyUI prompt id the events are matched against.
    pub prompt_id: String,
    /// Shared pod socket client id, echoed into the start log line.
    pub client_id: String,
    /// Optional raw `Authorization` header value for `/view` downloads on
    /// authenticated pods (the origin forwarded it on submissions).
    pub authorization: Option<String>,
    /// Submission-time validation errors (`ack.node_errors`). A non-empty
    /// object/array fails the generation immediately, exactly like the origin's
    /// `trackGenerationOnPod` pre-check, without waiting for an event that will
    /// never arrive.
    pub node_errors: Option<Value>,
}

impl TrackingConfig {
    /// Minimal configuration (empty client id, no auth, no node errors).
    pub fn new(
        workflow_id: impl Into<String>,
        generation_id: impl Into<String>,
        pod_url: impl Into<String>,
        prompt_id: impl Into<String>,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            generation_id: generation_id.into(),
            pod_url: pod_url.into(),
            prompt_id: prompt_id.into(),
            client_id: String::new(),
            authorization: None,
            node_errors: None,
        }
    }

    /// Set the shared socket client id (logged).
    pub fn with_client_id(mut self, client_id: impl Into<String>) -> Self {
        self.client_id = client_id.into();
        self
    }

    /// Set the raw Authorization header for `/view` downloads.
    pub fn with_authorization(mut self, authorization: impl Into<String>) -> Self {
        self.authorization = Some(authorization.into());
        self
    }

    /// Set the submission's `node_errors` (see the field docs).
    pub fn with_node_errors(mut self, node_errors: Value) -> Self {
        self.node_errors = Some(node_errors);
        self
    }
}

/// Final lifecycle verdict the tracker persisted (or could not persist).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TrackingStatus {
    /// `execution_success` or `execution_interrupted` persisted.
    Completed,
    /// `execution_error` / `prompt_error` / stream death persisted.
    Failed,
    /// The generation record was missing at start or deleted mid-run; no
    /// terminal state was written (and nothing was recreated).
    Aborted,
}

impl TrackingStatus {
    /// Lowercase spelling for diagnostics.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Aborted => "aborted",
        }
    }
}

/// Concise result of one tracked run. The run manager can await the tracker
/// future and unregister its active-run entry as soon as this is returned.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TrackingOutcome {
    /// Terminal verdict.
    pub status: TrackingStatus,
    /// Persisted failure message (`None` for completed/aborted).
    pub error: Option<String>,
    /// Number of routed events (the origin's `.log` count).
    pub event_count: u64,
    /// Number of results persisted (or attempted on a patch failure).
    pub result_count: usize,
    /// `generatedTime` computed at finalize, when one was computed.
    pub generated_time: Option<String>,
    /// `completedDate` computed at finalize, when one was computed.
    pub completed_date: Option<String>,
    /// Whether the terminal state actually landed in the generation JSON.
    pub persisted: bool,
}

/// Mark a generation failed when its prompt never reached tracked execution:
/// the pod rejected it (4xx/5xx relay), placement/spawn failed, or the retry
/// budget expired before acceptance.
///
/// TypeScript origin: `failGenerationSubmission` (`generation-tracking.ts:49`).
/// Without this the entry would sit `pending` forever - a ghost job the UI can
/// neither complete nor retry from the log trail.
///
/// Best-effort exactly like the origin: a failed patch is traced, never
/// returned/thrown (callers are already mid-error-path, and a background
/// consumer must never crash the server). `attempts` is written only when the
/// caller supplies it, preserving the origin's conditional spread.
pub async fn fail_generation_submission(
    store: &ComfyStore,
    workflow_id: &str,
    generation_id: &str,
    message: &str,
    attempts: Option<u64>,
) {
    store
        .append_generation_log(
            workflow_id,
            generation_id,
            &format!("Generation FAILED at submission: {message}"),
        )
        .await;

    let patch = GenerationPatch {
        status: Field::Value(GenerationStatus::Failed),
        phase: Field::Value(GenerationPhase::Failed),
        error: Field::Value(message.to_string()),
        // The origin writes a replacement empty result array here.
        result: Field::Value(Vec::new()),
        generated_time: Field::Null,
        completed_date: Field::Value(store.now_iso()),
        attempts: match attempts {
            Some(attempts) => Field::Value(attempts),
            None => Field::Absent,
        },
        ..GenerationPatch::default()
    };

    if let Err(error) = store
        .patch_generation(workflow_id, generation_id, patch)
        .await
    {
        tracing::error!(
            target: "typecrate_comfy::tracking",
            generation = %generation_id,
            workflow = %workflow_id,
            "failed to mark generation failed at submission: {error}"
        );
    }
}

// ---------------------------------------------------------------------------
// Log sink.
// ---------------------------------------------------------------------------

/// One message on the serialized `.log` queue.
enum LogCommand {
    /// Append one timestamped line.
    Line(String),
    /// Complete after every previously queued line has been appended.
    Flush(oneshot::Sender<()>),
}

/// Serialized, fire-and-forget `.log` writer.
///
/// The origin chains every append per log file, so callers may fire events
/// rapidly while lines still land in strict chronological order. One sink task
/// owns that sequence; `flush` (awaited at finalize) makes the trail durable
/// before the tracker's future resolves, so a run manager never sees a
/// half-written trail.
///
/// DELETION GUARD (deviation 2): once the generation record has been observed
/// present, the sink re-checks the JSON before each append and silently drops
/// queued lines after the record disappears. The origin would recreate the
/// `.log` next to a deleted generation.
struct LogSink {
    tx: mpsc::UnboundedSender<LogCommand>,
    handle: JoinHandle<()>,
}

impl LogSink {
    fn new(
        store: Arc<ComfyStore>,
        workflow_id: String,
        generation_id: String,
        json_path: Option<PathBuf>,
        record_present: Arc<AtomicBool>,
    ) -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<LogCommand>();
        let handle = tokio::spawn(async move {
            while let Some(command) = rx.recv().await {
                match command {
                    LogCommand::Line(message) => {
                        // Only guard after the record was seen present; a
                        // never-existing record still gets the origin's
                        // "started" / "not found" trail lines.
                        if record_present.load(Ordering::Relaxed)
                            && let Some(json_path) = json_path.as_ref()
                            && fs::metadata(json_path).await.is_err()
                        {
                            record_present.store(false, Ordering::Relaxed);
                            continue;
                        }
                        store
                            .append_generation_log(&workflow_id, &generation_id, &message)
                            .await;
                    }
                    LogCommand::Flush(done) => {
                        let _ = done.send(());
                    }
                }
            }
        });
        Self { tx, handle }
    }

    /// Queue one line. Never blocks, never fails a run.
    fn line(&self, message: impl Into<String>) {
        let _ = self.tx.send(LogCommand::Line(message.into()));
    }

    /// Resolve after every queued line has been appended.
    async fn finish(self) {
        let (done_tx, done_rx) = oneshot::channel();
        let _ = self.tx.send(LogCommand::Flush(done_tx));
        let _ = done_rx.await;
        drop(self.tx);
        let _ = self.handle.await;
    }
}

// ---------------------------------------------------------------------------
// Result materialization.
// ---------------------------------------------------------------------------

/// A completed asset file waiting for its final `<index>.<ext>` name.
struct MaterializedAsset {
    temp_path: PathBuf,
    mime_type: String,
    kind: GenerationResultKind,
    size: u64,
}

/// Outcome of one captured result's materialization task. `asset: None` means
/// the inline fallback (if any) must be used; `log` carries a failure reason
/// for native `/view` captures (inline failures are silent, like the origin).
struct MaterializedResult {
    asset: Option<MaterializedAsset>,
    log: Option<String>,
}

impl MaterializedResult {
    fn none() -> Self {
        Self {
            asset: None,
            log: None,
        }
    }
}

/// One captured result before its asset write completes.
struct PendingResult {
    /// Original filename (used by native capture log lines; `''` otherwise).
    filename: String,
    /// Producing node id (native / inline result metadata).
    node_id: String,
    /// Inline fallback item (kept only for preview / server_client_data
    /// captures: a failed write must leave the `data:` payload servable,
    /// exactly like `persistResultAssets`).
    fallback: Option<GenerationResultItem>,
    /// The materialization task.
    handle: JoinHandle<MaterializedResult>,
    /// True for a native `executed` /view capture; drives capture log lines and
    /// omission on failure.
    view: bool,
}

/// Process-unique suffix for temporary asset names, so concurrent trackers can
/// never collide on a `.part` file.
static TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

fn next_nonce() -> String {
    format!(
        "{}-{}",
        std::process::id(),
        TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}

/// Create the assets folder on first use, refusing to revive a deleted
/// generation (deviation 2).
///
/// `OnceCell` makes concurrent materialization tasks agree on one attempt; a
/// failed attempt is remembered so every task falls back instead of retrying.
async fn ensure_assets_dir(
    ready: &OnceCell<bool>,
    record_present: &AtomicBool,
    json_path: &Path,
    assets_dir: &Path,
    created: &AtomicBool,
) -> bool {
    *ready
        .get_or_init(|| async {
            if !record_present.load(Ordering::Relaxed) {
                return false;
            }
            // A generation deleted since the last check must not have its
            // asset folder resurrected by a late write.
            if fs::metadata(json_path).await.is_err() {
                record_present.store(false, Ordering::Relaxed);
                return false;
            }
            match fs::create_dir_all(assets_dir).await {
                Ok(()) => {
                    created.store(true, Ordering::Relaxed);
                    true
                }
                Err(_) => false,
            }
        })
        .await
}

/// Decode a base64 payload, offloading large ones to the blocking pool so a
/// multi-megabyte chunk cannot stall the tracker's async worker. The decoder is
/// the ONE shared Node-parity implementation from `crate::base64_node`.
async fn decode_payload(payload: String) -> Vec<u8> {
    if payload.len() < BASE64_DECODE_OFFLOAD_THRESHOLD {
        return decode_base64_node(&payload);
    }
    tokio::task::spawn_blocking(move || decode_base64_node(&payload))
        .await
        .unwrap_or_default()
}

/// MIME resolved from a `/view` response. The response header wins when it is a
/// media type; otherwise the filename extension (then a descriptor format hint)
/// decides. Unknown/non-media -> `None` so the descriptor is skipped.
fn resolve_view_mime(
    content_type: Option<&str>,
    filename: &str,
    format_hint: Option<&str>,
) -> Option<String> {
    if let Some(content_type) = content_type {
        let header = content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if is_media_mime(&header) {
            return Some(header);
        }
    }
    if let Some(mime) = format_mime(&extension_of(filename)) {
        return Some(mime.to_string());
    }
    if let Some(hint) = format_hint {
        let lowered = hint.to_ascii_lowercase();
        if let Some(mime) = format_mime(&lowered) {
            return Some(mime.to_string());
        }
        if is_media_mime(&lowered) {
            return Some(lowered);
        }
    }
    None
}

/// Stream a ComfyUI `/view` response into `temp_path` (a hidden `.part` file in
/// the assets folder), returning the MIME + exact byte count.
///
/// The body is never buffered whole and never base64-encoded: reqwest's byte
/// stream goes straight to disk. The caller renames the completed temp file to
/// its final `<index>.<ext>` name, so a concurrent viewer never sees a partial
/// asset.
async fn download_view_asset(
    http: &reqwest::Client,
    url: &str,
    filename: &str,
    format_hint: Option<&str>,
    authorization: Option<&str>,
    temp_path: &Path,
) -> Result<MaterializedAsset, String> {
    let mut request = http.get(url);
    if let Some(authorization) = authorization {
        request = request.header(reqwest::header::AUTHORIZATION, authorization);
    }
    let response = request
        .send()
        .await
        .map_err(|error| format!("request failed: {error}"))?;
    if !response.status().is_success() {
        return Err(format!("HTTP {}", response.status().as_u16()));
    }

    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let mime_type =
        resolve_view_mime(content_type.as_deref(), filename, format_hint).ok_or_else(|| {
            format!(
                "response is not viewable media (content-type {})",
                content_type.as_deref().unwrap_or("missing")
            )
        })?;

    let write = async {
        let mut file = fs::File::create(temp_path)
            .await
            .map_err(|error| format!("cannot create asset file: {error}"))?;
        let mut size = 0u64;
        let mut stream = response.bytes_stream();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|error| format!("download interrupted: {error}"))?;
            file.write_all(&chunk)
                .await
                .map_err(|error| format!("cannot write asset file: {error}"))?;
            size += chunk.len() as u64;
        }
        file.flush()
            .await
            .map_err(|error| format!("cannot flush asset file: {error}"))?;
        Ok::<u64, String>(size)
    }
    .await;

    match write {
        Ok(size) => Ok(MaterializedAsset {
            temp_path: temp_path.to_path_buf(),
            kind: kind_from_mime(&mime_type),
            mime_type,
            size,
        }),
        Err(reason) => {
            let _ = fs::remove_file(temp_path).await;
            Err(reason)
        }
    }
}

/// Atomically publish a fully written temp file under its final asset name.
///
/// The store's per-asset lock serializes this with `persistResultAssets` and
/// with a concurrent viewer's expectation of whole files; the lock covers only
/// the local rename, never network I/O.
async fn publish_asset(store: &ComfyStore, temp: &Path, final_path: &Path) -> bool {
    let _guard = store.lock_path(final_path).await;
    let renamed = fs::rename(temp, final_path).await;
    // Windows refuses rename-over-existing; the store's atomic_write uses the
    // same unlink-then-rename fallback there.
    #[cfg(windows)]
    let renamed = match renamed {
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::AlreadyExists
            ) =>
        {
            let _ = fs::remove_file(final_path).await;
            fs::rename(temp, final_path).await
        }
        other => other,
    };
    renamed.is_ok()
}

// ---------------------------------------------------------------------------
// Tracker.
// ---------------------------------------------------------------------------

/// The live tracker state for one generation.
struct Tracker {
    store: Arc<ComfyStore>,
    http: reqwest::Client,
    config: TrackingConfig,
    paths: Option<GenerationPaths>,
    started: DateTime<Local>,
    logs: LogSink,
    results: Vec<PendingResult>,
    chunk_assembler: ChunkAssembler,
    event_count: u64,
    finished: bool,
    record_present: Arc<AtomicBool>,
    assets_ready: Arc<OnceCell<bool>>,
    created_assets_dir: Arc<AtomicBool>,
    captured_filenames: HashSet<String>,
    semaphore: Arc<Semaphore>,
    nonce: String,
}

/// Internal step result of one routed event.
enum EventOutcome {
    Continue,
    Terminal(Option<String>),
    Missing,
}

impl Tracker {
    /// Consume events until a terminal (or the record disappears).
    async fn consume<S, E>(&mut self, events: S) -> TrackingOutcome
    where
        S: Stream<Item = E> + Send,
        E: Into<TrackingEvent> + Send,
    {
        futures_util::pin_mut!(events);
        while let Some(raw) = events.next().await {
            match self.handle_event(raw.into()).await {
                EventOutcome::Continue => {}
                EventOutcome::Terminal(failure) => return self.finalize(failure).await,
                EventOutcome::Missing => return self.finalize_missing().await,
            }
        }

        // A subscriber stream that closes without a terminal is the registry's
        // socket-death case (deviation 3). Synthesizing the same event keeps a
        // run manager from unregistering a run that never finished.
        let synthetic = TrackingEvent::new(
            "prompt_error",
            serde_json::json!({ "error": STREAM_CLOSED_ERROR }),
        );
        match self.handle_event(synthetic).await {
            EventOutcome::Terminal(failure) => self.finalize(failure).await,
            EventOutcome::Missing => self.finalize_missing().await,
            EventOutcome::Continue => self.finalize_missing().await,
        }
    }

    /// Route one event through capture + terminal handling, exactly in the
    /// origin's order (capture first, then terminal).
    async fn handle_event(&mut self, event: TrackingEvent) -> EventOutcome {
        if !event_matches(&self.config.prompt_id, &event) {
            return EventOutcome::Continue;
        }
        // Every routed event re-checks the record. This is the mid-run
        // deletion guard (deviation 2); a stat is cheap compared to the event's
        // media work and stops the trail from resurrecting a deleted record.
        if !self.record_present().await {
            return EventOutcome::Missing;
        }

        self.event_count += 1;
        self.logs.line(format!(
            "Event: {} {}",
            event.kind,
            summarize_event_data(&event.data)
        ));

        // Capture order is the persisted result order. Preview first, then the
        // legacy complete-file shape, then chunked frames, then native
        // `executed` outputs — the same precedence the origin's one capture
        // path had, extended with the native protocol.
        self.capture_preview(&event);
        self.capture_client_data(&event);
        self.capture_chunks(&event);
        self.capture_executed(&event);

        match event.kind.as_str() {
            "execution_error" | "prompt_error" => {
                let message = failure_message(&event);
                self.logs
                    .line(format!("Terminal error ({}): {message}", event.kind));
                EventOutcome::Terminal(Some(message))
            }
            "execution_success" | "execution_interrupted" => EventOutcome::Terminal(None),
            _ => EventOutcome::Continue,
        }
    }

    /// Whether the generation JSON still exists. Once it is gone, remember that
    /// so subsequent checks/log appends are cheap no-ops.
    async fn record_present(&self) -> bool {
        if !self.record_present.load(Ordering::Relaxed) {
            return false;
        }
        let Some(paths) = self.paths.as_ref() else {
            return false;
        };
        if fs::metadata(&paths.json).await.is_ok() {
            true
        } else {
            self.record_present.store(false, Ordering::Relaxed);
            false
        }
    }

    /// Capture an `imagepreview.update` frame.
    fn capture_preview(&mut self, event: &TrackingEvent) {
        let Some(capture) = parse_preview_event(event) else {
            return;
        };
        let log = format!(
            "Captured preview image from node {} ({}, {} bytes)",
            capture.item.node_id, capture.item.mime_type, capture.item.size
        );
        self.push_inline(capture.item, capture.payload, log);
    }

    /// Capture the legacy `server_client_data` complete-file shape.
    fn capture_client_data(&mut self, event: &TrackingEvent) {
        for file in extract_server_client_data_files(event) {
            if !file.filename.is_empty() && !self.captured_filenames.insert(file.filename.clone()) {
                continue;
            }
            let log = format!(
                "Captured server_client_data file '{}' ({}, {} bytes)",
                display_filename(&file.filename),
                file.mime_type,
                file.size
            );
            self.push_client_data(file, log);
        }
    }

    /// Capture chunk frames and fold completed transfers through the SAME
    /// single-file converter the legacy path uses.
    ///
    /// The origin only runs the stale sweep when a chunk frame arrives (it
    /// returns before `assembler.push` for other event types); preserving that
    /// keeps the assembly side-effect-free for unrelated events.
    fn capture_chunks(&mut self, event: &TrackingEvent) {
        let Some(frame) = extract_server_client_data_chunk(event) else {
            return;
        };
        for completed in self.chunk_assembler.push(Some(frame)) {
            let Some(file) = parse_client_data_file(
                &completed.filename,
                &completed.data,
                &completed.format,
                // The chunk protocol carries no node id; the origin degrades
                // nodeId to ''.
                "",
            ) else {
                continue;
            };
            if !file.filename.is_empty() && !self.captured_filenames.insert(file.filename.clone()) {
                continue;
            }
            let log = format!(
                "Captured server_client_data file '{}' (assembled from {} chunk frames) ({}, {} bytes)",
                display_filename(&file.filename),
                completed.total_chunks,
                file.mime_type,
                file.size
            );
            self.push_client_data(file, log);
        }
    }

    /// Capture native `executed` `/view` descriptors (additive; see deviation
    /// 1). The bytes are downloaded without any intermediate base64.
    fn capture_executed(&mut self, event: &TrackingEvent) {
        for descriptor in extract_executed_view_descriptors(event) {
            if !self.captured_filenames.insert(descriptor.filename.clone()) {
                continue;
            }
            let Some((paths, record_present, assets_ready, created, semaphore)) =
                self.materialization_context()
            else {
                return;
            };
            let url = descriptor.view_url(&self.config.pod_url);
            let http = self.http.clone();
            let authorization = self.config.authorization.clone();
            let slot = self.results.len();
            let temp_path = paths.assets.join(format!(".{}-{slot}.part", self.nonce));
            let filename = descriptor.filename.clone();
            let format_hint = descriptor.format.clone();
            let handle = tokio::spawn(async move {
                // The semaphore is never closed by this module; treating an
                // unexpected closure as "no asset" keeps the fallback rules
                // (inline payload / omission) intact instead of bypassing the
                // concurrency bound.
                let Ok(_permit) = semaphore.acquire_owned().await else {
                    return MaterializedResult {
                        asset: None,
                        log: Some("concurrency limiter closed".to_string()),
                    };
                };
                if ensure_assets_dir(
                    &assets_ready,
                    &record_present,
                    &paths.json,
                    &paths.assets,
                    &created,
                )
                .await
                {
                    match download_view_asset(
                        &http,
                        &url,
                        &filename,
                        format_hint.as_deref(),
                        authorization.as_deref(),
                        &temp_path,
                    )
                    .await
                    {
                        Ok(asset) => {
                            return MaterializedResult {
                                asset: Some(asset),
                                log: None,
                            };
                        }
                        Err(reason) => {
                            return MaterializedResult {
                                asset: None,
                                log: Some(reason),
                            };
                        }
                    }
                }
                MaterializedResult {
                    asset: None,
                    log: Some("asset directory unavailable".to_string()),
                }
            });
            self.results.push(PendingResult {
                filename: descriptor.filename,
                node_id: descriptor.node_id,
                // Native captures have no inline fallback: a failed download is
                // omitted (and logged) rather than pointing at a pod-local
                // `/view` URL that may already be gone.
                fallback: None,
                handle,
                view: true,
            });
        }
    }

    /// Capture one inline payload (preview or server_client_data) and spawn its
    /// asset materialization.
    fn push_client_data(&mut self, file: ClientDataFileResult, log: String) {
        // Keep the raw payload from the parse: re-splitting the canonical
        // `data:` URL would work but needlessly copies the megabytes again.
        let payload = file.payload.clone();
        self.push_inline(file.into_item(), payload, log);
    }

    /// Capture one inline payload from an already-built result item.
    fn push_inline(&mut self, item: GenerationResultItem, payload: String, log: String) {
        self.logs.line(log);
        let Some((paths, record_present, assets_ready, created, semaphore)) =
            self.materialization_context()
        else {
            return;
        };
        let slot = self.results.len();
        let temp_path = paths.assets.join(format!(".{}-{slot}.part", self.nonce));
        let mime_type = item.mime_type.clone();
        let kind = item.kind;
        let fallback = Some(item.clone());
        let node_id = item.node_id.clone();
        let handle = tokio::spawn(async move {
            // A closed limiter degrades to the inline fallback, never to an
            // unbounded write.
            let Ok(_permit) = semaphore.acquire_owned().await else {
                return MaterializedResult::none();
            };
            if !ensure_assets_dir(
                &assets_ready,
                &record_present,
                &paths.json,
                &paths.assets,
                &created,
            )
            .await
            {
                return MaterializedResult::none();
            }
            // Node's Buffer.from is infallible: malformed payloads decode to a
            // (possibly empty) byte sequence, so every inline payload can be
            // materialized and the json never has to keep the base64 fallback.
            let bytes = decode_payload(payload).await;
            match fs::write(&temp_path, &bytes).await {
                Ok(()) => MaterializedResult {
                    asset: Some(MaterializedAsset {
                        temp_path,
                        mime_type,
                        kind,
                        size: bytes.len() as u64,
                    }),
                    log: None,
                },
                Err(_) => {
                    // Best-effort per item, exactly like persistResultAssets:
                    // the inline fallback stays servable.
                    MaterializedResult::none()
                }
            }
        });
        self.results.push(PendingResult {
            filename: String::new(),
            node_id,
            fallback,
            handle,
            view: false,
        });
    }

    /// Clone the handles shared by every materialization task. `None` only for
    /// an invalid generation id (the tracker has already aborted before any
    /// capture can run).
    #[allow(clippy::type_complexity)]
    fn materialization_context(
        &self,
    ) -> Option<(
        GenerationPaths,
        Arc<AtomicBool>,
        Arc<OnceCell<bool>>,
        Arc<AtomicBool>,
        Arc<Semaphore>,
    )> {
        let paths = self.paths.clone()?;
        Some((
            paths,
            self.record_present.clone(),
            self.assets_ready.clone(),
            self.created_assets_dir.clone(),
            self.semaphore.clone(),
        ))
    }

    /// Persist the terminal state. Never rejects; failures land in the log
    /// trail and the outcome.
    async fn finalize(&mut self, failure: Option<String>) -> TrackingOutcome {
        if self.finished {
            return TrackingOutcome {
                status: TrackingStatus::Aborted,
                error: None,
                event_count: self.event_count,
                result_count: 0,
                generated_time: None,
                completed_date: None,
                persisted: false,
            };
        }
        self.finished = true;

        let now = self.store.now_local();
        let completed_date = iso_millis(&now);
        let elapsed_ms = (now - self.started).num_milliseconds().max(0) as u64;
        let generated_time = format_elapsed_millis(elapsed_ms);

        // The record may have vanished while the terminal event was in flight.
        if !self.record_present().await {
            self.abort_pending().await;
            return self.aborted_outcome();
        }

        // Await every materialization in capture order. A task panic degrades
        // to "no asset" (inline fallback / omission), never a crash.
        let pending = std::mem::take(&mut self.results);
        let mut materialized = Vec::with_capacity(pending.len());
        for item in pending {
            let PendingResult {
                filename,
                node_id,
                fallback,
                handle,
                view,
            } = item;
            let result = match handle.await {
                Ok(result) => result,
                Err(_) => MaterializedResult {
                    asset: None,
                    log: view.then(|| "result task failed".to_string()),
                },
            };
            materialized.push((filename, node_id, fallback, result, view));
        }

        // A deletion during the downloads must also stop everything.
        if !self.record_present().await {
            for (_, _, _, result, _) in &materialized {
                if let Some(asset) = &result.asset {
                    let _ = fs::remove_file(&asset.temp_path).await;
                }
            }
            self.cleanup_temp_files().await;
            return self.aborted_outcome();
        }

        // Publish assets under their FINAL array index. Processing in capture
        // order and using `final_items.len()` as the candidate index means a
        // dropped native result compacts the list without ever leaving a gap:
        // later items' `file:` names still equal their `/result/{index}`.
        let mut final_items: Vec<GenerationResultItem> = Vec::with_capacity(materialized.len());
        let mut any_file_backed = false;
        // Files this tracker published, so a record that vanished during the
        // patch window can be cleaned up instead of leaving orphan assets.
        let mut published_paths: Vec<PathBuf> = Vec::new();
        for (filename, node_id, fallback, result, view) in materialized {
            let index = final_items.len();
            if let Some(asset) = result.asset {
                let extension = result_mime_extension(&asset.mime_type);
                let final_path = match self.paths.as_ref() {
                    Some(paths) => paths.assets.join(format!("{index}{extension}")),
                    None => PathBuf::new(),
                };
                if !final_path.as_os_str().is_empty()
                    && publish_asset(&self.store, &asset.temp_path, &final_path).await
                {
                    any_file_backed = true;
                    published_paths.push(final_path);
                    let item = GenerationResultItem {
                        kind: asset.kind,
                        url: format!("{FILE_URL_PREFIX}{index}{extension}"),
                        mime_type: asset.mime_type,
                        size: asset.size,
                        node_id,
                        tags: Vec::new(),
                        extra: Map::new(),
                    };
                    if view {
                        self.logs.line(format!(
                            "Captured executed output '{}' from node {} ({}, {} bytes)",
                            display_filename(&filename),
                            item.node_id,
                            item.mime_type,
                            item.size
                        ));
                    }
                    final_items.push(item);
                } else {
                    // A failed publish keeps the inline payload when one
                    // exists (origin parity); native results are omitted.
                    let _ = fs::remove_file(&asset.temp_path).await;
                    if let Some(fallback) = fallback {
                        final_items.push(fallback);
                    } else if view {
                        self.logs.line(format!(
                            "Failed to capture executed output '{}' from node {}: asset write failed",
                            display_filename(&filename),
                            node_id
                        ));
                    }
                }
            } else if let Some(fallback) = fallback {
                final_items.push(fallback);
            } else if view {
                let reason = result.log.unwrap_or_else(|| "download failed".to_string());
                self.logs.line(format!(
                    "Failed to capture executed output '{}' from node {}: {reason}",
                    display_filename(&filename),
                    node_id
                ));
            }
        }

        // The record could still have been deleted between the last check and
        // the renames. Do not write a terminal state into a missing record.
        if !self.record_present().await {
            for path in &published_paths {
                let _ = fs::remove_file(path).await;
            }
            self.cleanup_temp_files().await;
            return self.aborted_outcome();
        }

        // The origin logs this once, when at least one inline payload became a
        // real asset file. Our renames already did; a store-side fallback
        // persistence is detected from the patched entry below.
        let persisted_line = format!(
            "Persisted result payload(s) to asset files under generation/{}/",
            self.config.generation_id
        );
        if any_file_backed {
            self.logs.line(persisted_line.clone());
        }

        let status = if failure.is_some() {
            GenerationStatus::Failed
        } else {
            GenerationStatus::Completed
        };
        let phase = if failure.is_some() {
            GenerationPhase::Failed
        } else {
            GenerationPhase::Completed
        };
        let patch = GenerationPatch {
            status: Field::Value(status),
            phase: Field::Value(phase),
            error: match failure.as_ref() {
                Some(message) => Field::Value(message.clone()),
                // The origin writes an explicit null on success.
                None => Field::Null,
            },
            result: Field::Value(final_items.clone()),
            generated_time: Field::Value(generated_time.clone()),
            completed_date: Field::Value(completed_date.clone()),
            ..GenerationPatch::default()
        };

        let patched = self
            .store
            .patch_generation(&self.config.workflow_id, &self.config.generation_id, patch)
            .await;

        match patched {
            Ok(Some(entry)) => {
                // Inline fallbacks that survived materialization are persisted
                // by the store inside patch_generation; log the same "Persisted"
                // notice the origin emits when any URL changed.
                if !any_file_backed
                    && entry
                        .result
                        .iter()
                        .zip(final_items.iter())
                        .any(|(after, before)| after.url != before.url)
                {
                    self.logs.line(persisted_line);
                }
                let count = entry.result.len();
                if let Some(message) = failure.as_ref() {
                    self.logs.line(format!(
                        "Generation FAILED in {generated_time}: {message} ({} event(s), {count} result(s))",
                        self.event_count
                    ));
                    tracing::warn!(
                        target: "typecrate_comfy::tracking",
                        generation = %self.config.generation_id,
                        workflow = %self.config.workflow_id,
                        "generation failed in {generated_time}: {message}"
                    );
                } else {
                    self.logs.line(format!(
                        "Generation COMPLETED in {generated_time} — {} event(s), {count} result(s)",
                        self.event_count
                    ));
                    tracing::info!(
                        target: "typecrate_comfy::tracking",
                        generation = %self.config.generation_id,
                        workflow = %self.config.workflow_id,
                        "generation completed in {generated_time} — {} event(s), {count} result(s)",
                        self.event_count
                    );
                }
                self.cleanup_temp_files().await;
                TrackingOutcome {
                    status: if failure.is_some() {
                        TrackingStatus::Failed
                    } else {
                        TrackingStatus::Completed
                    },
                    error: failure,
                    event_count: self.event_count,
                    result_count: count,
                    generated_time: Some(generated_time),
                    completed_date: Some(completed_date),
                    persisted: true,
                }
            }
            Ok(None) => {
                // Deleted during the patch window. Nothing was persisted;
                // never log a terminal line for a record that is gone. Remove
                // the files this tracker just published so no orphan assets
                // remain under the deleted generation.
                for path in &published_paths {
                    let _ = fs::remove_file(path).await;
                }
                self.cleanup_temp_files().await;
                self.aborted_outcome()
            }
            Err(error) => {
                // Origin parity: trace the persistence failure and leave the
                // record at its last known state. No terminal summary line is
                // written in this branch.
                self.logs
                    .line(format!("Failed to persist final generation state: {error}"));
                self.cleanup_temp_files().await;
                TrackingOutcome {
                    status: if failure.is_some() {
                        TrackingStatus::Failed
                    } else {
                        TrackingStatus::Completed
                    },
                    error: failure,
                    event_count: self.event_count,
                    result_count: final_items.len(),
                    generated_time: Some(generated_time),
                    completed_date: Some(completed_date),
                    persisted: false,
                }
            }
        }
    }

    /// Abort without writing a terminal state (missing/deleted record).
    async fn finalize_missing(&mut self) -> TrackingOutcome {
        self.finished = true;
        self.abort_pending().await;
        self.aborted_outcome()
    }

    fn aborted_outcome(&self) -> TrackingOutcome {
        TrackingOutcome {
            status: TrackingStatus::Aborted,
            error: None,
            event_count: self.event_count,
            result_count: 0,
            generated_time: None,
            completed_date: None,
            persisted: false,
        }
    }

    /// Drop every in-flight materialization and remove this tracker's temp
    /// files. Used when the record vanished; never used on the normal path
    /// (there the tasks are awaited so their results can be persisted).
    async fn abort_pending(&mut self) {
        let pending = std::mem::take(&mut self.results);
        for item in &pending {
            item.handle.abort();
        }
        for item in pending {
            let _ = item.handle.await;
        }
        self.cleanup_temp_files().await;
    }

    /// Remove the `.part` files this tracker created. Best-effort.
    async fn cleanup_temp_files(&self) {
        let Some(paths) = self.paths.as_ref() else {
            return;
        };
        let prefix = format!(".{}-", self.nonce);
        if let Ok(mut entries) = fs::read_dir(&paths.assets).await {
            while let Ok(Some(entry)) = entries.next_entry().await {
                let is_ours = entry
                    .file_name()
                    .to_str()
                    .is_some_and(|name| name.starts_with(&prefix));
                if is_ours {
                    let _ = fs::remove_file(entry.path()).await;
                }
            }
        }
        self.cleanup_empty_assets_dir().await;
    }

    /// Remove the assets folder only when this tracker created it and it is
    /// still empty. A zero-result run never creates it at all.
    async fn cleanup_empty_assets_dir(&self) {
        if !self.created_assets_dir.load(Ordering::Relaxed) {
            return;
        }
        if let Some(paths) = self.paths.as_ref() {
            let _ = fs::remove_dir(&paths.assets).await;
        }
    }
}

/// Failure text from a terminal error event, matching the origin:
/// `exception_message ?? error ?? "Generation failed (<type>)"`.
///
/// Only JSON strings are accepted (see deviation 5); a non-string value falls
/// through to the next candidate.
fn failure_message(event: &TrackingEvent) -> String {
    let data = event.data.as_object();
    data.and_then(|data| data.get("exception_message"))
        .and_then(Value::as_str)
        .or_else(|| {
            data.and_then(|data| data.get("error"))
                .and_then(Value::as_str)
        })
        .map(str::to_string)
        .unwrap_or_else(|| format!("Generation failed ({})", event.kind))
}

/// Whether a submission's `node_errors` value is non-empty in the origin's
/// sense (`Object.keys(value).length > 0`, arrays included).
///
/// Shared with [`crate::run::RunService::start_generation_on_pod`], which must
/// take the origin's no-subscribe release path for exactly these acks.
pub(crate) fn node_errors_present(node_errors: &Value) -> bool {
    match node_errors {
        Value::Object(object) => !object.is_empty(),
        Value::Array(items) => !items.is_empty(),
        _ => false,
    }
}

/// Submit-validation failure text: `Prompt validation failed: <JSON>`.
fn validation_failure_message(node_errors: &Value) -> String {
    format!(
        "Prompt validation failed: {}",
        serde_json::to_string(node_errors).unwrap_or_default()
    )
}

/// Track one generation to its terminal state.
///
/// The future resolves AFTER the terminal state (or the missing-record abort)
/// has been persisted and the `.log` trail flushed, so the run manager can
/// unregister its active-run entry at exactly that moment.
///
/// The caller owns the event stream: typically a pod-socket subscription
/// filtered to `config.prompt_id`. Dropping the returned future drops the
/// stream (and the subscription with it).
///
/// Never returns an error: every failure is recorded in the generation record
/// and/or `.log`, exactly like the origin, which must never crash the server
/// from a background consumer.
pub async fn track_generation<S, E>(
    store: Arc<ComfyStore>,
    http: reqwest::Client,
    config: TrackingConfig,
    events: S,
) -> TrackingOutcome
where
    S: Stream<Item = E> + Send + 'static,
    E: Into<TrackingEvent> + Send + 'static,
{
    let started = store.now_local();
    let paths = store
        .generation_paths(&config.workflow_id, &config.generation_id)
        .ok();
    let record_present = Arc::new(AtomicBool::new(false));
    let logs = LogSink::new(
        store.clone(),
        config.workflow_id.clone(),
        config.generation_id.clone(),
        paths.as_ref().map(|paths| paths.json.clone()),
        record_present.clone(),
    );

    // The start summary is always the first line, even when the record is
    // already gone (the origin's trail explains the no-op).
    logs.line(format!(
        "Generation started — submitting to {} (ComfyUI shared websocket, client_id: {}, prompt_id: {})",
        config.pod_url,
        config.client_id,
        if config.prompt_id.is_empty() {
            "n/a"
        } else {
            config.prompt_id.as_str()
        }
    ));

    // An invalid generation id can never be persisted; abort before touching
    // anything (the store refuses id-traversal paths outright).
    let Some(paths) = paths else {
        logs.line(format!(
            "Generation '{}' not found — aborting background processing",
            config.generation_id
        ));
        logs.finish().await;
        return TrackingOutcome {
            status: TrackingStatus::Aborted,
            error: None,
            event_count: 0,
            result_count: 0,
            generated_time: None,
            completed_date: None,
            persisted: false,
        };
    };

    // Submission validation failure: ComfyUI will never execute the prompt, so
    // finalize directly (the origin does this before marking 'processing').
    if let Some(node_errors) = config.node_errors.as_ref()
        && node_errors_present(node_errors)
    {
        let message = validation_failure_message(node_errors);
        logs.line(message.clone());
        let present = fs::metadata(&paths.json).await.is_ok();
        record_present.store(present, Ordering::Relaxed);
        if !present {
            logs.finish().await;
            return TrackingOutcome {
                status: TrackingStatus::Aborted,
                error: None,
                event_count: 0,
                result_count: 0,
                generated_time: None,
                completed_date: None,
                persisted: false,
            };
        }
        let mut tracker = Tracker {
            store,
            http,
            config,
            paths: Some(paths),
            started,
            logs,
            results: Vec::new(),
            chunk_assembler: ChunkAssembler::new(),
            event_count: 0,
            finished: false,
            record_present,
            assets_ready: Arc::new(OnceCell::new()),
            created_assets_dir: Arc::new(AtomicBool::new(false)),
            captured_filenames: HashSet::new(),
            semaphore: Arc::new(Semaphore::new(RESULT_DOWNLOAD_CONCURRENCY)),
            nonce: next_nonce(),
        };
        let outcome = tracker.finalize(Some(message)).await;
        tracker.logs.finish().await;
        return outcome;
    }

    // Mark the generation as picked up so pollers see live progress. The
    // origin only patches `status` here (phase stays whatever the submission
    // path wrote, normally 'running').
    let initial = store
        .patch_generation(
            &config.workflow_id,
            &config.generation_id,
            GenerationPatch {
                status: Field::Value(GenerationStatus::Processing),
                ..GenerationPatch::default()
            },
        )
        .await;

    match initial {
        Ok(Some(_)) => {
            record_present.store(true, Ordering::Relaxed);
        }
        Ok(None) => {
            logs.line(format!(
                "Generation '{}' not found — aborting background processing",
                config.generation_id
            ));
            logs.finish().await;
            return TrackingOutcome {
                status: TrackingStatus::Aborted,
                error: None,
                event_count: 0,
                result_count: 0,
                generated_time: None,
                completed_date: None,
                persisted: false,
            };
        }
        Err(error) => {
            // The origin logs and keeps tracking; a transient patch failure
            // must not drop a live run. If the record is actually gone, the
            // metadata check below turns the run into the safe abort.
            logs.line(format!("Failed to mark generation as processing: {error}"));
            if fs::metadata(&paths.json).await.is_ok() {
                record_present.store(true, Ordering::Relaxed);
            } else {
                logs.line(format!(
                    "Generation '{}' not found — aborting background processing",
                    config.generation_id
                ));
                logs.finish().await;
                return TrackingOutcome {
                    status: TrackingStatus::Aborted,
                    error: None,
                    event_count: 0,
                    result_count: 0,
                    generated_time: None,
                    completed_date: None,
                    persisted: false,
                };
            }
        }
    }

    let mut tracker = Tracker {
        store,
        http,
        config,
        paths: Some(paths),
        started,
        logs,
        results: Vec::new(),
        chunk_assembler: ChunkAssembler::new(),
        event_count: 0,
        finished: false,
        record_present,
        assets_ready: Arc::new(OnceCell::new()),
        created_assets_dir: Arc::new(AtomicBool::new(false)),
        captured_filenames: HashSet::new(),
        semaphore: Arc::new(Semaphore::new(RESULT_DOWNLOAD_CONCURRENCY)),
        nonce: next_nonce(),
    };
    let outcome = tracker.consume(events).await;
    tracker.logs.finish().await;
    outcome
}

// Contract tests for the extraction helpers and the terminal tracker. They live
// in `src/tracking/tests.rs` so they are compiled only when this module is part
// of the crate (and so the isolated T10 harness, which path-includes this file,
// runs the exact same tests without needing a not-yet-exported public module).
#[cfg(test)]
#[path = "tracking/tests.rs"]
mod tests;
