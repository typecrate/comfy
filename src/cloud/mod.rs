//! Cloud pod spawner + persistent-socket subsystem (Rust port of
//! `packages/underload/comfy/src/server/endpoints/cloud/**`).
//!
//! This is a standalone transport subsystem: it owns spawning, the ONE
//! persistent ComfyUI websocket per pod, event demultiplexing, the per-pod
//! queue registry, reliable prompt submission and health probing. It owns NO
//! Axum routes, NO generation JSON/files and NO prompt conversion - later
//! workers (T9 HTTP, T10 run/persistence) wire those on top of this API.
//!
//! # Public integration contract (T9/T10)
//!
//! Construction / configuration
//!   * [`SpawnerRegistry`] - ordered GPU -> `[(server, spawnerUrl)]` input;
//!     [`SpawnerRegistry::from_json`] accepts the exported vault shape.
//!   * [`CloudTimings`] - every pod timing knob; [`CloudTimings::from_env`]
//!     resolves `COMFY_DASHBOARD_POD_IDLE_TIMEOUT_MS` (finite positive wins,
//!     else 120 s); `idle_timeout_ms <= 0` disables idle termination.
//!     [`CloudTimings::production_defaults`] is the env-free constant set.
//!   * [`CloudClock`] / [`SystemCloudClock`] - injectable UTC ISO-millis
//!     timestamps (tests pin exact `connectedAt`/`queuedAt`/`startedAt`).
//!   * [`PodRegistryOptions`] + [`PodRegistry::with_options`] - inject a
//!     connector/clock/spawner override; [`PodRegistry::new`] is the common
//!     path. ONE registry instance must be shared (cloned) process-wide by the
//!     gateway 9000, cloud 9300 and workflows 9350 listeners: every clone
//!     addresses the same sockets, client ids and queues.
//!
//! Registry reads/writes
//!   * [`PodRegistry::available_gpus`] - ordered keys for `available_gpus`.
//!   * [`PodRegistry::connect`] / [`PodRegistry::connect_str`] - status-mode
//!     adopt-or-connect (single-flight). Returns [`PodConnection`] or
//!     [`PodConnectError`] (message is the last handshake error).
//!   * [`PodRegistry::spawn`] - GPU validation + ordered spawner fallback +
//!     blocking websocket handshake. Returns [`SpawnedPod`] or [`SpawnError`]
//!     (`kind`: MissingGpu/UnknownGpu/SpawnFailed/SocketRefused, plus
//!     `message`, `gpu`, `available_gpus`, `attempts`, `location`).
//!   * [`PodRegistry::get`] / [`PodRegistry::get_by_str`] - live registered
//!     connection, or `None`; never opens a socket.
//!   * [`PodRegistry::list`] - `GET /v1/comfy/cloud` snapshot (pure, no pod
//!     contact): [`PodSocketInfo`] entries with `pod_url`, `gpu`, `name`,
//!     `client_id`, `active`, `prompts`, insertion-ordered [`PodQueueEntry`]
//!     queue, `connectedAt`.
//!   * [`PodRegistry::probe_health`] - [`PodStatusDocument`] (`health` with
//!     `checked` + optional `system_stats`, empty `models_dir`/`models`) for a
//!     pod whose socket is already held.
//!   * [`PodRegistry::close_all`] - server teardown (no subscriber events).
//!
//! Connection lifecycle / events
//!   * [`PodConnection::terminate`] - server decision: deregisters + terminates
//!     the socket + emits `prompt_error` to every subscriber.
//!   * [`PodConnection::subscribe`] - bounded, arrival-ordered
//!     [`Subscription`] of [`PodEvent`] (`{type, data}`). Drop = unsubscribe;
//!     the pod keeps executing and the queue entry survives until the pod's
//!     terminal event. A terminal pod yields one `prompt_error`.
//!   * [`PodConnection::release_submission`] - balance a submission that will
//!     never be subscribed (validation-error ack, dead socket).
//!   * [`PodConnection::snapshot`], `is_active`/`is_reconnecting`/`is_closed`,
//!     `client_id`, `key`, `pod_url`, `gpu`, `name`, `connected_at`.
//!
//! Submissions
//!   * [`PromptPayload`] - already-converted flat API prompt + optional
//!     `extra_data`/`front`/`number`; the pod's shared `client_id` is injected
//!     by this subsystem, `Authorization` is forwarded.
//!   * [`PodConnection::submit_prompt`] - ONE attempt. `Ok` even for non-2xx
//!     ([`PromptSubmission`] carries the raw [`PodHttpResponse`] + optional
//!     [`PromptAck`]); only transport / 2xx-non-JSON is an error
//!     ([`PodSubmissionError`]).
//!   * [`PodConnection::recover_prompt_id`] - queue/history probe by
//!     `extra_data` ids (bounded window/cadence/per-probe timeout).
//!   * [`PodConnection::submit_prompt_reliably`] - first attempt + bounded
//!     30 s retry / 2 s pause, 4xx relayed, 5xx/transport probed before every
//!     re-submit. Returns [`SubmitOutcome`]:
//!     `Accepted { ack, recovered, attempts }`,
//!     `Rejected { response, attempts }`,
//!     `GaveUp { message, attempts }`.
//!
//! Event/preview helpers
//!   * [`PodEvent`] (`from_json_text`, `prompt_id`, `is_terminal`,
//!     `to_ndjson_line`) - raw subscriber events are directly suitable for
//!     NDJSON direct mode and generation tracking.
//!   * [`parse_preview_frame`] / [`encode_preview_payload`] / [`preview_event`]:
//!     binary preview frames (8-byte BE header, kinds 1/2), base64 data URL,
//!     and node/prompt attribution; payloads >=128 KiB use `spawn_blocking`.
//!   * [`ChunkAssembler`] / [`extract_chunk_frame`] /
//!     [`forward_event_with_chunk_assembly`] / [`legacy_client_data_event`] -
//!     `server_client_data_chunk` -> legacy `server_client_data` reassembly
//!     for the direct NDJSON stream (one assembler per stream).
//!   * [`server_route`] / [`websocket_url`] / [`normalize_pod_url`] /
//!     [`pod_key`] / [`new_client_id`] - URL + client-id rules shared by all
//!     callers.
//!
//! # Ownership / wiring notes
//! * This module imports nothing from `crate::prompt`, `crate::store`,
//!   `crate::config`, `crate::run` or `crate::http`; later workers add
//!   `pub mod cloud;` to `src/lib.rs` and integrate.
//! * Each pod has exactly ONE socket + client id; events are demultiplexed by
//!   `data.prompt_id`, no-prompt-id frames broadcast, arrival order is
//!   preserved per subscriber, and the 200-event ack-race buffer is flushed
//!   in order at subscribe.
//! * TLS: `tokio-tungstenite` is pinned with `rustls-tls-webpki-roots`, so
//!   `wss://` pods negotiate TLS through the same rustls/WebPKI stack reqwest
//!   uses; no cloud-code change is required for a TLS pod.

mod config;
mod connection;
mod event;
mod health;
mod registry;
mod snapshot;
mod socket;
mod spawner;
mod submission;
mod url;

pub use config::{
    CloudClock, CloudTimings, DIRECT_STATS_PROBE_TIMEOUT_MS, POD_IDLE_TIMEOUT_DEFAULT_MS,
    POD_IDLE_TIMEOUT_ENV, POD_PROMPT_RECOVERY_PROBE_MS, POD_PROMPT_RECOVERY_PROBE_TIMEOUT_MS,
    POD_PROMPT_RECOVERY_WINDOW_MS, POD_PROMPT_SUBMIT_RETRY_PAUSE_MS,
    POD_PROMPT_SUBMIT_RETRY_WINDOW_MS, POD_WS_CONNECT_RETRY_MS, POD_WS_HEARTBEAT_MS,
    POD_WS_OPEN_TIMEOUT_MS, POD_WS_RECONNECT_RETRY_MS, POD_WS_RECONNECT_TIMEOUT_MS,
    SpawnerRegistry, SystemCloudClock,
};
pub use connection::{PodConnection, Subscription};
pub use event::{
    CHUNK_TRANSFER_STALE_MS, CLIENT_DATA_CHUNK_EVENT, ChunkAssembler, ChunkFrame,
    CompletedChunkFile, MAX_BUFFERED_EVENTS_PER_PROMPT, PREVIEW_BASE64_OFFLOAD_THRESHOLD,
    PREVIEW_FRAME_HEADER_LEN, PREVIEW_IMAGE_JPEG, PREVIEW_IMAGE_PNG, PodEvent, PreviewFrame,
    SERVER_CLIENT_DATA_EVENT, encode_preview_payload, extract_chunk_frame,
    forward_event_with_chunk_assembly, is_terminal_event, legacy_client_data_event,
    parse_preview_frame, preview_event, prompt_error_event,
};
pub use health::{
    HealthChecked, ModelsListing, PodHealth, PodStatusDocument, empty_models_value,
    probe_pod_health,
};
pub use registry::{
    PodConnectError, PodMeta, PodRegistry, PodRegistryOptions, SPAWNER_OVERRIDE_NAME, SpawnError,
    SpawnErrorKind, SpawnOptions, SpawnedPod,
};
pub use snapshot::{PodQueueEntry, PodQueueStatus, PodSocketInfo};
pub use socket::{DefaultPodSocketConnector, PodSocketConnector, PodSocketStream};
pub use spawner::{
    RequestSpawnError, SpawnAttempt, SpawnCandidate, SpawnResult, request_spawn,
    spawn_from_candidates,
};
pub use submission::{
    PodHttpResponse, PodPromptRecoveryMatch, PodSubmissionError, PromptAck, PromptPayload,
    PromptSubmission, RecoveredPrompt, SubmitOutcome,
};
// Crate-internal only: `run` reuses the same RAII pending-count guard for the
// accepted-but-not-yet-subscribed window so a failed accepted-state patch (or
// a cancelled future) releases the hold exactly once.
pub(crate) use submission::PendingSubmissionGuard;
pub use url::{
    PodUrlError, new_client_id, normalize_pod_url, pod_key, server_route, websocket_url,
};

#[cfg(test)]
mod tests;
