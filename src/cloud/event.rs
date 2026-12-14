//! Pod websocket event model plus the pure helpers the shared-socket router
//! needs: prompt-id extraction, terminal classification, binary preview-frame
//! decoding (with the >128 KiB base64 offload), and the chunked
//! `server_client_data_chunk` reassembler.
//!
//! TypeScript origins:
//!   * `endpoints/cloud/pod-socket.ts:96-103, 1018-1068, 1174-1240` - the wire
//!     event shape (`{type, data}`), the prompt_id routing key, the terminal
//!     set, and the 200-event ack-race buffer;
//!   * `endpoints/cloud/pod-socket.ts:1335-1395` - text parsing + `executing`
//!     attribution and the 8-byte big-endian binary preview header;
//!   * `endpoints/cloud/pod-base64-pool.ts:33-170` - the 128 KiB
//!     offload threshold; Rust's equivalent is `tokio::task::spawn_blocking`;
//!   * `presource/comfy/src/node/stream-results.ts:158-340` - the chunk frame
//!     extractor + assembler used by direct NDJSON mode. Numeric fields use the
//!     same `Number.isInteger` coercion as `tracking.rs`, slot storage is
//!     arrival-sized (never `total_chunks`-sized), and the declared slot/transfer
//!     counts are capped (`MAX_TRANSFER_CHUNKS` / `MAX_PENDING_TRANSFERS`).
//!
//! Everything here is transport-only. Attaching chunk frames to a specific
//! subscriber stream is T10's job: this module exposes the raw subscriber
//! events and the pure assembler, never generation persistence.

use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

/// The event name one chunk frame arrives under (`streaming.py` EVENT_NAME).
pub const CLIENT_DATA_CHUNK_EVENT: &str = "server_client_data_chunk";
/// The legacy complete-file event a reassembled chunk transfer becomes.
pub const SERVER_CLIENT_DATA_EVENT: &str = "server_client_data";
/// How long an incomplete transfer may run without a NEW frame before the
/// assembler sweeps it (activity-based; mirrors `TRANSFER_STALE_MS` in the
/// CloudClient `js/server_client_data.js` receiver and
/// `CHUNK_TRANSFER_STALE_MS` in `stream-results.ts`).
pub const CHUNK_TRANSFER_STALE_MS: u64 = 10 * 60 * 1000;
/// Cap on buffered events held for a prompt_id with no subscriber yet. The
/// buffer only absorbs the POST ack -> subscribe race; oldest lines drop first.
pub const MAX_BUFFERED_EVENTS_PER_PROMPT: usize = 200;

/// ComfyUI binary preview image kind: JPEG (`server.py send_image` header).
pub const PREVIEW_IMAGE_JPEG: u32 = 1;
/// ComfyUI binary preview image kind: PNG.
pub const PREVIEW_IMAGE_PNG: u32 = 2;
/// `uint32 kind + uint32 padding`, big-endian, before the raw image bytes.
pub const PREVIEW_FRAME_HEADER_LEN: usize = 8;
/// Payloads at or above this size encode base64 on the blocking thread pool;
/// smaller ones encode inline (a worker round-trip costs more at that size).
pub const PREVIEW_BASE64_OFFLOAD_THRESHOLD: usize = 128 * 1024;

/// One websocket event in the shape the registry routes and direct NDJSON
/// consumes: `{"type": "<EventType>", "data": {...}}`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PodEvent {
    /// Native ComfyUI event type, `raw` for a typeless frame, or a registry
    /// envelope (`prompt_error`, `imagepreview.update`, ...).
    #[serde(rename = "type")]
    pub kind: String,
    /// Event payload. Always an object for events this crate synthesises;
    /// native frames keep whatever object/array `data` delivered.
    pub data: Value,
}

impl PodEvent {
    /// Construct an event from a type + JSON payload.
    pub fn new(kind: impl Into<String>, data: Value) -> Self {
        Self {
            kind: kind.into(),
            data,
        }
    }

    /// Parse one text frame the way `handleTextArrival` did.
    ///
    /// Returns `None` only for malformed JSON (the frame is dropped). A
    /// non-object document still yields `{type: "raw", data: {}}`, matching
    /// the origin's optional-chaining fallback; `data` is preserved when it is
    /// an object OR an array (JavaScript's `typeof x === "object"` accepts
    /// arrays), else replaced with `{}`.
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
    /// An absent, non-string, or empty value is unattributed; the origin's
    /// `if (pid)` falsiness check broadcast those to every subscriber.
    pub fn prompt_id(&self) -> Option<&str> {
        self.data
            .get("prompt_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
    }

    /// Whether this event ends a prompt's life on the pod.
    pub fn is_terminal(&self) -> bool {
        is_terminal_event(&self.kind)
    }

    /// Serialize as one NDJSON line (includes the trailing `\n`). `None` only
    /// if the event cannot serialize (never for values built from JSON).
    pub fn to_ndjson_line(&self) -> Option<String> {
        serde_json::to_string(self).ok().map(|mut line| {
            line.push('\n');
            line
        })
    }
}

/// The event types that end a prompt's life on the pod: the same set
/// `deliverEvent` uses to drain the queue registry.
pub fn is_terminal_event(kind: &str) -> bool {
    matches!(
        kind,
        "execution_success" | "execution_interrupted" | "execution_error" | "prompt_error"
    )
}

/// A `prompt_error` envelope carrying the registry's termination reason.
pub fn prompt_error_event(message: impl Into<String>) -> PodEvent {
    PodEvent::new("prompt_error", json!({ "error": message.into() }))
}

// ── Binary preview frames ─────────────────────────────────────────────────

/// One decoded ComfyUI binary preview frame.
#[derive(Clone, Debug, PartialEq)]
pub struct PreviewFrame {
    /// Raw kind from the header (`1` JPEG, `2` PNG).
    pub kind: u32,
    /// MIME matched to the kind.
    pub mime: &'static str,
    /// Image bytes after the 8-byte header (zero-copy slice of the frame).
    pub payload: Bytes,
}

/// Decode ComfyUI's `send_image` binary frame, or `None` when the frame is
/// too short, uses an unknown image kind, or carries no image payload. All
/// three cases were silent drops in the origin.
pub fn parse_preview_frame(frame: Bytes) -> Option<PreviewFrame> {
    if frame.len() < PREVIEW_FRAME_HEADER_LEN {
        return None;
    }
    // Big-endian uint32 at offset 0 - the image kind.
    let kind = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]);
    let mime = match kind {
        PREVIEW_IMAGE_JPEG => "image/jpeg",
        PREVIEW_IMAGE_PNG => "image/png",
        _ => return None,
    };
    let payload = frame.slice(PREVIEW_FRAME_HEADER_LEN..);
    if payload.is_empty() {
        return None;
    }
    Some(PreviewFrame {
        kind,
        mime,
        payload,
    })
}

/// Base64-encode preview bytes, offloading payloads >= 128 KiB to
/// `tokio::task::spawn_blocking` so a multi-megabyte KSampler preview cannot
/// stall the socket runtime (the Rust equivalent of the worker-thread pool).
/// Never fails: a join error falls back to an inline encode.
pub async fn encode_preview_payload(payload: Bytes) -> String {
    if payload.len() < PREVIEW_BASE64_OFFLOAD_THRESHOLD {
        return BASE64.encode(&payload);
    }
    // Keep a cheap refcount clone so a blocking-pool shutdown (the only
    // JoinError this can produce) can still complete inline.
    let fallback = payload.clone();
    match tokio::task::spawn_blocking(move || BASE64.encode(&payload)).await {
        Ok(encoded) => encoded,
        Err(_) => BASE64.encode(&fallback),
    }
}

/// Build the `imagepreview.update` event attributed to the last executing
/// node/prompt. The origin omitted `prompt_id` entirely when the attribution
/// had no prompt (the event then broadcasts).
pub fn preview_event(node_id: &str, prompt_id: Option<&str>, mime: &str, base64: &str) -> PodEvent {
    let mut data = Map::new();
    data.insert("node_id".to_string(), Value::String(node_id.to_string()));
    if let Some(prompt_id) = prompt_id {
        data.insert(
            "prompt_id".to_string(),
            Value::String(prompt_id.to_string()),
        );
    }
    data.insert(
        "image".to_string(),
        Value::String(format!("data:{mime};base64,{base64}")),
    );
    PodEvent::new("imagepreview.update", Value::Object(data))
}

// ── Chunked transfers (`server_client_data_chunk`) ───────────────────────

/// Hard protocol ceiling for one transfer's declared slot count.
///
/// streaming.py (`repository/ComfyUI-CloudClient/utils/streaming.py:22`) slices
/// 384 KiB of raw bytes per frame, i.e. 512 KiB of base64, so 65,536 slots is
/// ~32 GiB of encoded payload - far beyond any real ComfyUI result. A frame
/// declaring more (e.g. the adversarial `total_chunks = 2^32`) is malformed and
/// ignored, so a hostile total can never size an allocation, pin assembly
/// state for billions of slots, or abort the process.
pub const MAX_TRANSFER_CHUNKS: u64 = 65_536;

/// Maximum incomplete transfers one assembler buffers before refusing to open
/// more. A real direct stream sees one transfer per output file, with at most a
/// handful of prompts interleaved on the shared pod socket; 64 is generous
/// while bounding per-stream assembly state if a pod keeps announcing new
/// transfer ids whose transfer never completes.
pub const MAX_PENDING_TRANSFERS: usize = 64;

/// One validated chunk frame - the shape
/// `extractServerClientDataChunk` normalized.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChunkFrame {
    /// Transfer key (frames are never mixed across transfers).
    pub transfer_id: String,
    /// Final filename (echoed by every frame).
    pub filename: String,
    /// Lowercased format label.
    pub format: String,
    /// Zero-based slot index (`0 <= chunk_index < total_chunks`).
    pub chunk_index: usize,
    /// Number of slots in the transfer (bounded by `MAX_TRANSFER_CHUNKS`).
    pub total_chunks: usize,
    /// This frame's raw base64 payload (no `data:` prefix).
    pub data: String,
    /// Optional prompt attribution echoed by the sender.
    pub prompt_id: Option<String>,
}

/// One fully assembled transfer, equivalent to a legacy
/// `server_client_data` file entry.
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
    /// Number of frames the file was assembled from.
    pub total_chunks: usize,
}

/// Coerce one chunk-protocol number the way the TypeScript receiver's
/// `Number.isInteger` check does: an unsigned integer, a non-negative signed
/// integer, or a FINITE non-negative float with no fractional part (`3.0` is a
/// valid slot count). Strings, booleans, negatives, NaN and infinities are not
/// numbers on the wire and are rejected.
///
/// This mirrors `tracking.rs::json_integer` deliberately instead of importing
/// it: `tracking` depends on the foundation/store modules, which `cloud` must
/// not depend on (cloud is a self-contained transport tree).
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

/// Extract + validate one chunk frame from an event.
///
/// A malformed frame is a no-op for the assembler, exactly like the origin:
/// missing/empty `transfer_id`, a non-integer or out-of-range index, a
/// non-positive or above-`MAX_TRANSFER_CHUNKS` total, or an empty payload all
/// return `None`. Huge adversarial totals are therefore ignored at the edge
/// (never allowed to size state); they are not a process error.
pub fn extract_chunk_frame(event: &PodEvent) -> Option<ChunkFrame> {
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
    // Both values are now <= MAX_TRANSFER_CHUNKS (65,536), so the narrowing
    // conversion to `usize` succeeds on every supported target; keep the
    // original public field types (`usize`) for API compatibility.
    let chunk_index = usize::try_from(chunk_index).ok()?;
    let total_chunks = usize::try_from(total_chunks).ok()?;
    let payload = data.get("data").and_then(Value::as_str)?;
    if payload.is_empty() {
        return None;
    }
    Some(ChunkFrame {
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

/// Turn a completed transfer into the legacy complete-file event shape
/// (`{"type": "server_client_data", "data": {"files": [{...}]}}`).
pub fn legacy_client_data_event(file: CompletedChunkFile) -> PodEvent {
    PodEvent::new(
        SERVER_CLIENT_DATA_EVENT,
        json!({
            "files": [{
                "filename": file.filename,
                "data": file.data,
                "format": file.format,
            }]
        }),
    )
}

/// Stateful, per-consumer reassembler for chunked transfers.
///
/// Assembly is by SLOT, not arrival order; duplicate frames are ignored
/// (first base64 wins); an incomplete transfer is swept after `stale` of
/// SILENCE since its last frame. One assembler per direct NDJSON stream (or
/// per generation tracker) - transfer slots are per-consumer and must never
/// cross streams.
///
/// MEMORY SAFETY: slots live in a `HashMap<usize, String>` sized by ARRIVALS,
/// not by the frame's declared `total_chunks` (the T14 finding: a pod frame with
/// `total_chunks = 2^32` made the old `vec![None; total]` abort the process).
/// The extractor additionally caps a transfer at `MAX_TRANSFER_CHUNKS`, and
/// the assembler refuses to open more than `MAX_PENDING_TRANSFERS` incomplete
/// transfers, so no hostile header can force an eager allocation or an
/// unbounded slot map. `push_at` re-validates the frame's own bounds as well,
/// because `ChunkFrame` is public and may be constructed without the extractor.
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
    /// Slot count declared by the OPENING frame; later frames cannot grow it
    /// (the origin sized its slot array once, from the opener).
    expected_total: usize,
    /// Only slots that actually arrived; bounded by `expected_total` and the
    /// protocol cap, never pre-filled with nulls.
    slots: HashMap<usize, String>,
    last_seen: Instant,
}

impl ChunkAssembler {
    /// New assembler with a custom stale window (production: 10 minutes).
    pub fn new(stale: Duration) -> Self {
        Self {
            stale,
            transfers: HashMap::new(),
        }
    }

    /// Feed one extracted frame (or `None` for a non-chunk/malformed frame).
    /// Returns the files that just completed, in completion order.
    pub fn push(&mut self, frame: Option<ChunkFrame>) -> Vec<CompletedChunkFile> {
        self.push_at(frame, Instant::now())
    }

    /// Testable variant: `now` drives staleness.
    pub fn push_at(&mut self, frame: Option<ChunkFrame>, now: Instant) -> Vec<CompletedChunkFile> {
        self.prune_at(now);
        let Some(frame) = frame else {
            return Vec::new();
        };

        // Defence in depth for directly-constructed frames: an impossible
        // total (zero, above the protocol ceiling) or an index outside the
        // declared range can never assemble and must not open state.
        if !(1..=MAX_TRANSFER_CHUNKS as usize).contains(&frame.total_chunks)
            || frame.chunk_index >= frame.total_chunks
        {
            return Vec::new();
        }

        // Bound the number of concurrent incomplete transfers. A frame for an
        // ALREADY-BUFFERED transfer is still accepted (it may complete one);
        // only opening a NEW transfer id is refused while the cap is reached.
        // Existing transfers are always swept by `prune_at` above, so a stream
        // that keeps making progress is never starved by this cap.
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

        // Out-of-range (vs the opener's declared total) or duplicate slot:
        // ignore (first base64 wins, exactly like the origin).
        if frame.chunk_index >= transfer.expected_total
            || transfer.slots.contains_key(&frame.chunk_index)
        {
            return Vec::new();
        }
        transfer.slots.insert(frame.chunk_index, frame.data);
        if transfer.slots.len() != transfer.expected_total {
            return Vec::new();
        }

        // Complete: concatenate IN SLOT ORDER and drop the transfer. Each
        // chunk was encoded on a multiple-of-3 byte boundary upstream, so
        // plain concatenation reconstructs the original bytes exactly.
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

/// Convenience used by the direct-stream assembly loop: feed an event and
/// return zero or more legacy complete-file events (non-chunk events pass
/// through untouched, so one helper can drive the whole NDJSON forwarding
/// loop without losing terminals).
pub fn forward_event_with_chunk_assembly(
    assembler: &mut ChunkAssembler,
    event: PodEvent,
) -> Vec<PodEvent> {
    if event.kind != CLIENT_DATA_CHUNK_EVENT {
        return vec![event];
    }
    let Some(frame) = extract_chunk_frame(&event) else {
        // Malformed chunk frames never assemble into anything complete and
        // would only leak protocol internals downstream - drop them.
        return Vec::new();
    };
    assembler
        .push(Some(frame))
        .into_iter()
        .map(legacy_client_data_event)
        .collect()
}

/// Drain a per-prompt buffer into an ordered event vector. Kept here so the
/// buffering policy (drop-oldest at 200) lives with its constant.
pub(crate) fn push_buffered(
    buffered: &mut HashMap<String, VecDeque<PodEvent>>,
    prompt_id: &str,
    event: PodEvent,
) {
    let queue = buffered.entry(prompt_id.to_string()).or_default();
    if queue.len() >= MAX_BUFFERED_EVENTS_PER_PROMPT {
        queue.pop_front();
    }
    queue.push_back(event);
}
