//! The Axum surface for the cloud worker (port 9300): pod management, status
//! and prompt submission.
//!
//! TypeScript origins (the specification this module reproduces):
//!   * `packages/underload/comfy/src/server/endpoints/cloud/service-route.ts` +
//!     `service-route-prompt.ts` - `/v1/comfy/cloud` GET/POST and
//!     `/v1/comfy/cloud/prompt` POST on one listener.
//!   * `endpoints/cloud/cloud.ts` - list, status/adopt, create (spawner
//!     fallback + blocking websocket handshake) and the historical status/body
//!     mapping.
//!   * `endpoints/cloud/cloud-prompt.ts` - the two prompt modes:
//!     server-side processing (202 + tracker) and direct NDJSON streaming.
//!   * `endpoints/cloud/generation-runner.ts` - the submission phases and pod
//!     status relays, implemented by T11's `crate::run`.
//!
//! # Layering
//!
//! Everything transport-shaped lives in T8 (`crate::cloud`); persistence and
//! submission phases live in T11 (`crate::run`); generation tracking lives in
//! T10 (`crate::tracking`). This module is only the HTTP decision table:
//! validation order/copy, exact statuses/bodies, response headers and the
//! direct-stream assembly. It never opens sockets on its own: status mode uses
//! `PodRegistry::connect` (adopt), while prompt mode requires a registered pod
//! (`PodRegistry::get`) and NEVER reconnects.
//!
//! # Direct stream
//!
//! The direct branch returns `application/x-ndjson` with a per-request stream:
//!   * one `prompt_queued` envelope first (the POST ack);
//!   * every subscribed native event (including unattributed broadcasts) in
//!     arrival order;
//!   * chunk frames reassembled into complete legacy `server_client_data`
//!     events by one per-stream `ChunkAssembler` (a malformed frame is dropped,
//!     never forwarded);
//!   * `prompt_done` after `execution_success` / `execution_interrupted`;
//!   * `execution_error` / `prompt_error` as the terminal line with no
//!     `prompt_done`.
//!
//! The stream is produced lazily from the subscription; there is no
//! unbounded buffering. Dropping the HTTP body drops the subscription (T8's
//! `SubscriptionGuard`), which unregisters this consumer but leaves the pod
//! executing and its queue entry intact.

use std::collections::VecDeque;
use std::convert::Infallible;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{DefaultBodyLimit, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use axum::routing::{get, post};
use bytes::Bytes;
use futures_util::stream;
use serde_json::{Map, Value, json};
use url::Url;

use crate::cloud::{
    ChunkAssembler, PodConnection, PodEvent, PodRegistry, PodStatusDocument, PromptAck,
    PromptPayload, SpawnError, SpawnErrorKind, Subscription, forward_event_with_chunk_assembly,
};
use crate::model::{js_string, js_truthy};
use crate::prompt::workflow_to_api_prompt;
use crate::run::{RunError, RunService, StartGenerationOnPodOptions, StartGenerationOnPodResult};
use crate::tracking::STREAM_CLOSED_ERROR;

// ---------------------------------------------------------------------------
// Route strings (public so the composer can assert/log the same table).
// ---------------------------------------------------------------------------

/// `GET` (snapshot) + `POST` (create/status) pod route.
pub const CLOUD_ROUTE: &str = "/v1/comfy/cloud";
/// `POST` prompt route (server-side 202 or direct NDJSON).
pub const CLOUD_PROMPT_ROUTE: &str = "/v1/comfy/cloud/prompt";

// ---------------------------------------------------------------------------
// Product copy constants (origin-verbatim).
// ---------------------------------------------------------------------------

/// Missing `gpu` in create mode (`cloud.ts:206`).
pub const MISSING_GPU_ERROR: &str = "Missing gpu — specify which GPU to spawn the pod on";
/// Missing `pod_url` in prompt mode (`cloud-prompt.ts:76`).
pub const POD_URL_REQUIRED_ERROR: &str = "pod_url is required";
/// Missing/non-object `prompt` (`cloud-prompt.ts:80`).
pub const PROMPT_REQUIRED_ERROR: &str = "prompt object is required";
/// Server-side mode without a project root (`cloud-prompt.ts:100`).
pub const MISSING_PROJECT_ROOT_ERROR: &str = "Server misconfigured: missing project root";
/// Direct-mode transport failure prefix (`cloud-prompt.ts:221`).
pub const FAILED_TO_REACH_POD_PREFIX: &str = "Failed to reach pod: ";
/// Health enrichment failure prefix (`cloud.ts:105,165`).
pub const HEALTH_PROBE_FAILED_PREFIX: &str = "Direct ComfyUI health probe failed: ";
/// Spawn-time stats enrichment failure prefix (`cloud.ts:166`).
pub const STATUS_PROBE_FAILED_PREFIX: &str = "Status probe failed: ";

// ---------------------------------------------------------------------------
// Router composition.
// ---------------------------------------------------------------------------

/// The pod-management route only (`/v1/comfy/cloud`), cloud worker 9300.
pub fn cloud_pod_routes(service: RunService) -> Router {
    Router::new()
        .route(
            CLOUD_ROUTE,
            get(handle_list_cloud_pods)
                .post(handle_create_cloud_pod)
                .head(method_not_found)
                .fallback(method_not_found),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(service)
}

/// The prompt route only (`/v1/comfy/cloud/prompt`), cloud worker 9300.
pub fn cloud_prompt_routes(service: RunService) -> Router {
    Router::new()
        .route(
            CLOUD_PROMPT_ROUTE,
            post(handle_cloud_prompt)
                .head(method_not_found)
                .fallback(method_not_found),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(service)
}

/// The complete cloud surface on one listener (pod + prompt routes).
///
/// The production cloud worker (9300) serves exactly this router. The gateway
/// (9000) deliberately does NOT expose it.
pub fn cloud_router(service: RunService) -> Router {
    cloud_pod_routes(service.clone()).merge(cloud_prompt_routes(service))
}

/// Alias for callers that name routers by route group.
pub fn cloud_routes(service: RunService) -> Router {
    cloud_router(service)
}

// ---------------------------------------------------------------------------
// GET /v1/comfy/cloud
// ---------------------------------------------------------------------------

/// Pure registry snapshot: configured GPU keys + every held pod with its
/// authoritative queue. No pod is contacted, so the answer is instant.
pub async fn handle_list_cloud_pods(State(service): State<RunService>) -> Response {
    let pods = service.pods().list();
    json_response(
        StatusCode::OK,
        json!({
            "available_gpus": service.pods().available_gpus(),
            "pods": pods,
        }),
    )
}

// ---------------------------------------------------------------------------
// POST /v1/comfy/cloud
// ---------------------------------------------------------------------------

/// Dual-purpose pod endpoint: status/adopt when `pod_url` is present, spawn
/// otherwise.
pub async fn handle_create_cloud_pod(
    State(service): State<RunService>,
    request: Request,
) -> Response {
    let body = request_json_body(request).await;

    // `if (body.pod_url)`: JS truthiness, not merely presence. An empty string
    // falls through to create mode exactly like the origin.
    if let Some(pod_url_value) = body.get("pod_url").filter(|value| js_truthy(value)) {
        let raw = js_string(pod_url_value);

        // `new URL(body.pod_url)`; the invalid-URL copy interpolates the raw
        // value (`null`, `[object Object]`, ... included).
        let Ok(pod_url) = Url::parse(&raw) else {
            return error_response(StatusCode::BAD_REQUEST, format!("Invalid pod_url: {raw}"));
        };

        // Reuse the existing persistent socket or open/register it. The status
        // path passes no spawn metadata: adoption never invents a GPU/name.
        if let Err(error) = service.pods().connect(&pod_url, None).await {
            tracing::error!(
                pod = %raw,
                error = %error.message,
                "Direct ComfyUI connect failed"
            );
            return error_response(
                StatusCode::BAD_GATEWAY,
                format!(
                    "Pod refused the direct ComfyUI websocket: {}",
                    error.message
                ),
            );
        }

        // The socket is authoritative; the HTTP probe only enriches. T8's
        // probe swallows both HTTP failures into `http_ok`/missing
        // `system_stats`, so a hard failure is currently unreachable. The
        // guard preserves the swagger's documented 502 if a future hard probe
        // error is introduced.
        return match probe_status(service.pods(), &pod_url).await {
            Ok(document) => json_response(StatusCode::OK, status_document_json(&document)),
            Err(message) => {
                tracing::error!(pod = %raw, error = %message, "Direct ComfyUI health probe failed");
                error_response(
                    StatusCode::BAD_GATEWAY,
                    format!("{HEALTH_PROBE_FAILED_PREFIX}{message}"),
                )
            }
        };
    }

    // Create mode. GPU/name are extracted with JS truthiness: a missing, empty
    // or null GPU becomes `None` so `PodRegistry::spawn` answers MissingGpu.
    let gpu = body
        .get("gpu")
        .filter(|value| js_truthy(value))
        .map(js_string);
    let name = body
        .get("name")
        .filter(|value| js_truthy(value))
        .map(js_string);

    // The operator override (`variables.spawnerUrl`) is passed explicitly;
    // the registry-level fallback remains authoritative when this service was
    // not configured with one.
    let spawn = service
        .pods()
        .spawn(crate::cloud::SpawnOptions {
            gpu,
            name,
            spawner_url: service.spawner_override().map(str::to_string),
        })
        .await;

    let spawned = match spawn {
        Ok(spawned) => spawned,
        Err(error) => return spawn_error_response(error),
    };

    // Best-effort enrichment AFTER the socket is held. A failure keeps the pod
    // (it is already registered) and adds a top-level `error`, exactly like
    // the origin's statusData spread.
    let mut response = Map::new();
    response.insert(
        "pod_url".to_string(),
        Value::String(spawned.location.clone()),
    );
    if let Some(gpu) = spawned.gpu.as_ref() {
        response.insert("gpu".to_string(), Value::String(gpu.clone()));
    }
    if let Some(server) = spawned.server.as_ref() {
        response.insert("spawner".to_string(), Value::String(server.clone()));
    }
    match probe_spawned_status(service.pods(), &spawned.location).await {
        Ok(document) => {
            if let Value::Object(document) = status_document_json(&document) {
                response.extend(document);
            }
        }
        Err(message) => {
            tracing::error!(
                location = %spawned.location,
                error = %message,
                "Initial direct ComfyUI health probe failed"
            );
            response.insert(
                "error".to_string(),
                Value::String(format!("{STATUS_PROBE_FAILED_PREFIX}{message}")),
            );
        }
    }
    tracing::info!(location = %spawned.location, "spawn status success");
    json_response(StatusCode::OK, Value::Object(response))
}

/// Map a typed spawn failure to the historical status/body.
fn spawn_error_response(error: SpawnError) -> Response {
    let SpawnError {
        kind,
        message,
        gpu: _gpu,
        available_gpus,
        attempts,
        location: _location,
    } = error;
    match kind {
        SpawnErrorKind::MissingGpu | SpawnErrorKind::UnknownGpu => json_response(
            StatusCode::BAD_REQUEST,
            json!({
                "error": message,
                "available_gpus": available_gpus,
            }),
        ),
        SpawnErrorKind::SocketRefused => error_response(StatusCode::BAD_GATEWAY, message),
        SpawnErrorKind::SpawnFailed => json_response(
            StatusCode::SERVICE_UNAVAILABLE,
            json!({
                "error": message,
                "attempts": attempts,
            }),
        ),
    }
}

// ---------------------------------------------------------------------------
// POST /v1/comfy/cloud/prompt
// ---------------------------------------------------------------------------

/// The two-mode prompt endpoint.
pub async fn handle_cloud_prompt(State(service): State<RunService>, request: Request) -> Response {
    let authorization = authorization_header(&request);
    let body = request_json_body(request).await;

    // (1) `if (!body?.pod_url)`.
    let Some(pod_url_value) = body.get("pod_url").filter(|value| js_truthy(value)) else {
        return error_response(StatusCode::BAD_REQUEST, POD_URL_REQUIRED_ERROR);
    };
    let raw_pod_url = js_string(pod_url_value);

    // (2) `if (!body?.prompt || typeof body.prompt !== 'object')`. The
    // documented contract (and T11's record model) is a JSON OBJECT; the
    // origin's `typeof [] === 'object'` array passthrough is not representable
    // as a generation prompt, so arrays are refused here with the same copy.
    let Some(prompt) = body.get("prompt").filter(|value| value.is_object()) else {
        return error_response(StatusCode::BAD_REQUEST, PROMPT_REQUIRED_ERROR);
    };
    // `!body.prompt` also rejects an object only when it is null; a `{}` object
    // is truthy in JS and passes the origin check. `is_object` already
    // excludes null.

    // (3) `new URL(body.pod_url)`.
    let Ok(pod_url) = Url::parse(&raw_pod_url) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            format!("Invalid pod_url: {raw_pod_url}"),
        );
    };

    // Truthy string fields, preserving JS semantics: empty/absent/null/false/0
    // do not select server-side mode; whitespace is truthy and kept verbatim.
    let workflow_id = body
        .get("workflow_id")
        .filter(|value| js_truthy(value))
        .map(js_string);
    let generation_id = body
        .get("generation_id")
        .filter(|value| js_truthy(value))
        .map(js_string);

    // Server-side mode needs BOTH ids (the origin's `Boolean(a && b)`).
    if let (Some(workflow_id), Some(generation_id)) = (workflow_id, generation_id) {
        return cloud_prompt_server_side(
            &service,
            &body,
            prompt,
            pod_url,
            workflow_id,
            generation_id,
            authorization,
        )
        .await;
    }

    cloud_prompt_direct(&service, &body, prompt, raw_pod_url, pod_url, authorization).await
}

/// Server-side processing: submit to the registered pod, answer 202, then let
/// the REAL tracker consume the subscription to a persisted terminal state.
#[allow(clippy::too_many_arguments)]
async fn cloud_prompt_server_side(
    service: &RunService,
    body: &Value,
    prompt: &Value,
    pod_url: Url,
    workflow_id: String,
    generation_id: String,
    authorization: Option<String>,
) -> Response {
    // The storage root must exist before the prompt leaves: a submission the
    // server cannot track must never execute on the pod.
    if service.store().data_root().as_os_str().is_empty() {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            MISSING_PROJECT_ROOT_ERROR,
        );
    }

    let prompt_map = prompt.as_object().cloned().unwrap_or_default();
    let mut options = StartGenerationOnPodOptions::new(
        workflow_id.clone(),
        generation_id.clone(),
        prompt_map,
        // The origin passes the parsed URL and the runner stringifies it, so
        // lookup, `podUrl` persistence and the unavailable copy all use
        // `URL.toString()` (normalized) rather than the raw request spelling.
        pod_url.to_string(),
    );
    if let Some(authorization) = authorization.as_ref() {
        options = options.with_authorization(authorization.clone());
    }
    // `extra_data` is passed through VERBATIM: the caller's ids are the
    // recovery key, and this endpoint must never inject its own.
    if let Some(extra_data) = body.get("extra_data") {
        options = options.with_extra_data(extra_data.clone());
    }
    if let Some(Value::Bool(front)) = body.get("front") {
        options = options.with_front(*front);
    }
    if let Some(number) = body.get("number") {
        options = options.with_number(number.clone());
    }

    match service.start_generation_on_pod(options).await {
        Ok(StartGenerationOnPodResult::Accepted(started)) => {
            // Read the response identifiers BEFORE the tracker takes ownership.
            let client_id = started.client_id.clone();
            let prompt_id = started.prompt_id.clone();
            let response = json_response(
                StatusCode::ACCEPTED,
                json!({
                    "accepted": true,
                    "workflow_id": workflow_id,
                    "generation_id": generation_id,
                    "client_id": client_id,
                    "prompt_id": prompt_id,
                }),
            );
            // The pod accepted; the server owns the stream from here. Detached
            // by design: `spawn_tracking` persists a terminal failure even if
            // the tracker itself cannot run.
            drop(service.spawn_tracking(started));
            response
        }
        Ok(StartGenerationOnPodResult::Rejected { status, body }) => {
            json_response(status_code(status), body)
        }
        Ok(StartGenerationOnPodResult::GaveUp { status, body }) => {
            json_response(status_code(status), body)
        }
        // Relay every typed [`RunError`] losslessly. The origin only had a
        // special case for `GenerationPodUnavailableError` because every other
        // failure escaped as an uncaught exception to the global 500 guard;
        // this typed port has no exceptions crossing the boundary, so the
        // status/body pair IS the endpoint contract (missing-project-root and
        // conversion failures keep their exact 500 body instead of being
        // flattened to `Internal Server Error`). `status_code` keeps the
        // generic 500 only for a status that cannot be an HTTP code.
        Err(error) => {
            tracing::error!(
                workflow = %workflow_id,
                generation = %generation_id,
                status = error.status,
                error = %error,
                "cloud prompt submission failed"
            );
            json_response(status_code(error.status), error.body)
        }
    }
}

/// Direct mode: ONE submit attempt, then an NDJSON event stream.
async fn cloud_prompt_direct(
    service: &RunService,
    body: &Value,
    prompt: &Value,
    raw_pod_url: String,
    pod_url: Url,
    authorization: Option<String>,
) -> Response {
    // Gate on the registry: this endpoint NEVER opens a socket. The copy uses
    // the RAW request spelling, exactly like `cloud-prompt.ts`.
    let Some(connection) = service.pods().get(&pod_url) else {
        return json_response(
            StatusCode::BAD_GATEWAY,
            RunError::pod_unavailable(&raw_pod_url).body,
        );
    };

    // Convert the ORIGINAL document once, immediately before submission.
    let api_prompt = match workflow_to_api_prompt(prompt) {
        Ok(prompt) => prompt,
        Err(error) => {
            // The origin lets this throw into the service-wide 500 guard.
            tracing::error!(pod = %raw_pod_url, error = %error, "prompt conversion failed");
            return internal_error_response();
        }
    };

    let mut payload = PromptPayload::new(api_prompt);
    if let Some(extra_data) = body.get("extra_data") {
        payload = payload.with_extra_data(extra_data.clone());
    }
    if let Some(Value::Bool(front)) = body.get("front") {
        payload = payload.with_front(*front);
    }
    if let Some(number) = body.get("number") {
        payload = payload.with_number(number.clone());
    }

    // ONE attempt; a transport failure is this endpoint's 502. Non-2xx is a
    // normal submission result and relays the pod's own status/body.
    let submission = match connection
        .submit_prompt(payload, authorization.as_deref())
        .await
    {
        Ok(submission) => submission,
        Err(error) => {
            tracing::error!(pod = %raw_pod_url, error = %error, "cloud prompt submission failed");
            return error_response(
                StatusCode::BAD_GATEWAY,
                format!("{FAILED_TO_REACH_POD_PREFIX}{error}"),
            );
        }
    };

    let upstream_status = submission.response.status.as_u16();
    // A 2xx without a parsed ack is still unusable; the origin maps that to
    // 502. Non-2xx relays the pod's status and body untouched.
    if !submission.response.status.is_success() || submission.ack.is_none() {
        let body = submission
            .response
            .json()
            .unwrap_or_else(|| json!({ "error": format!("Pod returned HTTP {upstream_status}") }));
        let status = if submission.response.status.is_success() {
            StatusCode::BAD_GATEWAY
        } else {
            status_code(upstream_status)
        };
        return json_response(status, body);
    }

    // `ack.is_none()` was excluded above; this projection cannot fail.
    let ack = submission
        .ack
        .expect("a successful parsed submission carries an acknowledgement");
    direct_stream_response(&connection, ack)
}

/// Build the exact `application/x-ndjson` response for one accepted ack.
fn direct_stream_response(connection: &PodConnection, ack: PromptAck) -> Response {
    let queued = PodEventLine::new(
        "prompt_queued",
        json!({
            // `ack.prompt_id ?? null`, `ack.number ?? null`,
            // `ack.node_errors ?? {}` - the origin's exact envelope.
            "prompt_id": ack.prompt_id.clone(),
            "number": ack.number,
            "node_errors": ack.node_errors_or_empty(),
        }),
    );

    // Validation-time rejection: the pod will never execute, so no subscriber
    // is registered; release the pending submission count exactly once.
    if let Some(node_errors) = ack.node_errors.as_ref()
        && node_errors_present(node_errors)
    {
        connection.release_submission(ack.prompt_id.as_deref());
        let terminal = PodEventLine::new(
            "execution_error",
            json!({
                "prompt_id": ack.prompt_id,
                "error": format!(
                    "Prompt validation failed: {}",
                    serde_json::to_string(node_errors).unwrap_or_default()
                ),
                "node_errors": node_errors,
            }),
        );
        return ndjson_response(prebuilt_stream(vec![queued, terminal]));
    }

    // A pod whose socket died before subscription has nothing to read; the
    // origin releases the pending count and synthesizes the registry's
    // socket-death terminal.
    if connection.is_closed() {
        connection.release_submission(ack.prompt_id.as_deref());
        let terminal = PodEventLine::new("prompt_error", json!({ "error": STREAM_CLOSED_ERROR }));
        return ndjson_response(prebuilt_stream(vec![queued, terminal]));
    }

    // The ONE subscription for this prompt. It transfers the held pending
    // count into the pod's queue entry; subscribing twice would corrupt the
    // accounting.
    let subscription = connection.subscribe(ack.prompt_id.as_deref().unwrap_or(""));
    ndjson_response(subscription_stream(subscription, queued))
}

/// One already-serialized NDJSON line.
struct PodEventLine(Bytes);

impl PodEventLine {
    /// Serialize `{type, data}` with the trailing newline. `Value` serialization
    /// is infallible for the JSON data model; the fallback cannot fire.
    fn new(kind: &str, data: Value) -> Self {
        let event = PodEvent::new(kind, data);
        let line = event
            .to_ndjson_line()
            .unwrap_or_else(|| format!("{{\"type\":{kind:?},\"data\":{{}}}}\n"));
        Self(Bytes::from(line))
    }
}

/// A finite stream: the queued envelope plus optional terminal line(s).
fn prebuilt_stream(lines: Vec<PodEventLine>) -> Body {
    let chunks: Vec<Result<Bytes, Infallible>> = lines.into_iter().map(|line| Ok(line.0)).collect();
    Body::from_stream(stream::iter(chunks))
}

/// Streaming state for one direct-mode response.
struct DirectStreamState {
    /// The prompt's only subscription; `None` once a terminal was seen or the
    /// stream is finite.
    subscription: Option<Subscription>,
    /// Per-request chunk reassembler (transfer slots cannot cross streams).
    assembler: ChunkAssembler,
    /// Lines ready to send (queued envelope, reassembled files, terminal).
    prefix: VecDeque<Bytes>,
    /// No more events will be produced; drain `prefix`, then end.
    finished: bool,
}

/// Build the lazy NDJSON body from a live subscription.
fn subscription_stream(subscription: Subscription, queued: PodEventLine) -> Body {
    let mut prefix = VecDeque::new();
    prefix.push_back(queued.0);
    let state = DirectStreamState {
        subscription: Some(subscription),
        assembler: ChunkAssembler::new(std::time::Duration::from_millis(
            crate::cloud::CHUNK_TRANSFER_STALE_MS,
        )),
        prefix,
        finished: false,
    };
    Body::from_stream(stream::unfold(state, next_stream_chunk))
}

/// Produce the next NDJSON line.
///
/// Chunk frames never reach the wire; their completed legacy-shaped
/// `server_client_data` events do. After a terminal event the success variants
/// append `prompt_done`, the failure variants do not, and the subscription is
/// dropped (unsubscribe only; the pod keeps executing).
async fn next_stream_chunk(
    mut state: DirectStreamState,
) -> Option<(Result<Bytes, Infallible>, DirectStreamState)> {
    loop {
        if let Some(line) = state.prefix.pop_front() {
            return Some((Ok(line), state));
        }
        if state.finished {
            return None;
        }
        let Some(mut subscription) = state.subscription.take() else {
            state.finished = true;
            continue;
        };
        let event = subscription.recv().await;
        state.subscription = Some(subscription);
        let Some(event) = event else {
            // The registry normally delivers a terminal `prompt_error` before
            // closing the channel; an already-closed subscription ends the
            // stream without inventing an extra event.
            state.finished = true;
            continue;
        };

        let kind = event.kind.clone();
        for forwarded in forward_event_with_chunk_assembly(&mut state.assembler, event) {
            if let Some(line) = forwarded.to_ndjson_line() {
                state.prefix.push_back(Bytes::from(line));
            }
        }
        match kind.as_str() {
            "execution_success" | "execution_interrupted" => {
                state
                    .prefix
                    .push_back(PodEventLine::new("prompt_done", json!({})).0);
                state.finished = true;
                state.subscription = None;
            }
            // `prompt_error` covers the registry's socket-death terminal: no
            // final writes are possible after it.
            "execution_error" | "prompt_error" => {
                state.finished = true;
                state.subscription = None;
            }
            _ => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Shared helpers
// ---------------------------------------------------------------------------

/// Read the incoming `Authorization` header (raw, first value).
fn authorization_header(request: &Request) -> Option<String> {
    request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

/// Parse the body like the origin's transport: only a `Content-Type`
/// containing `json` is parsed; absent/malformed/non-JSON bodies and every
/// other content type become `{}`. This mirrors `workflow_http`'s registrar
/// gate, so `text/plain` JSON is NOT accepted here either.
async fn request_json_body(request: Request) -> Value {
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !content_type.to_ascii_lowercase().contains("json") {
        return json!({});
    }
    let bytes = match to_bytes(request.into_body(), usize::MAX).await {
        Ok(bytes) => bytes,
        Err(_) => return json!({}),
    };
    serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}))
}

/// T8 health document -> response value.
fn status_document_json(document: &PodStatusDocument) -> Value {
    serde_json::to_value(document).unwrap_or_else(|_| json!({}))
}

/// Probe a status-mode pod. T8's probe is diagnostic-only (both HTTP failures
/// are fields, not errors), so this returns `Ok` today; the `Result` keeps the
/// swagger's 502 mapping explicit for a future hard-probe failure.
async fn probe_status(registry: &PodRegistry, pod_url: &Url) -> Result<PodStatusDocument, String> {
    Ok(registry.probe_health(pod_url).await)
}

/// Parse the spawner's raw `Location` for the best-effort status probe.
///
/// The origin throws `new URL(location)` inside its enrichment `try`, which
/// becomes the top-level `error` field; no pod is lost.
async fn probe_spawned_status(
    registry: &PodRegistry,
    location: &str,
) -> Result<PodStatusDocument, String> {
    let pod_url = Url::parse(location).map_err(|error| error.to_string())?;
    Ok(registry.probe_health(&pod_url).await)
}

/// Non-empty `node_errors` (object or array), the origin's
/// `typeof === 'object' && Object.keys(...).length > 0`.
fn node_errors_present(node_errors: &Value) -> bool {
    match node_errors {
        Value::Object(object) => !object.is_empty(),
        Value::Array(items) => !items.is_empty(),
        _ => false,
    }
}

/// Map a raw upstream status to Axum's status (unknown codes become 500).
fn status_code(status: u16) -> StatusCode {
    StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
}

/// JSON response with `application/json`.
fn json_response(status: StatusCode, value: Value) -> Response {
    let bytes = serde_json::to_vec(&value)
        .unwrap_or_else(|_| br#"{"error":"Internal Server Error"}"#.to_vec());
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

/// `{"error": message}` response.
fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    json_response(status, json!({ "error": message.into() }))
}

/// The service-wide catch-all 500 (the origin's transport guard).
fn internal_error_response() -> Response {
    error_response(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
}

/// `application/x-ndjson` stream response with the exact origin headers.
fn ndjson_response(body: Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::OK;
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-ndjson"),
    );
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers.insert(header::CONNECTION, HeaderValue::from_static("keep-alive"));
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    response
}

/// `asServiceHandler`'s unregistered-method answer.
async fn method_not_found() -> Response {
    error_response(StatusCode::BAD_REQUEST, "handler not found")
}
