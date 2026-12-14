//! Cloud subsystem tests.
//!
//! Strategy (T8 acceptance): drive the REAL subsystem against a REAL local
//! ComfyUI fake - an Axum HTTP server on 127.0.0.1 with a real
//! `tokio-tungstenite` websocket endpoint - plus a few pure unit tests. No
//! cloud network, spawner, or secret is contacted, and no production policy is
//! mocked away: connect, demux, queue lifecycle, heartbeat/reconnect,
//! termination, idle shutdown, submission retries and chunk reassembly all run
//! through the same code paths production uses.
//!
//! Determinism: a fixed [`CloudClock`] pins every timestamp string
//! (`connectedAt`, `queuedAt`, `startedAt`), so snapshots are asserted with
//! exact values instead of "any string". Concurrency/timing tests use real
//! short millisecond budgets and poll observables with a generous deadline.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use ::url::Url;
use axum::extract::ws::{Message as AxumMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::header::{AUTHORIZATION, LOCATION};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use base64::Engine as _;
use bytes::Bytes;
use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::connection::{SUBSCRIBER_CAPACITY_FOR_TEST, SubmissionMeta};
use super::event::{MAX_PENDING_TRANSFERS, MAX_TRANSFER_CHUNKS};
use super::*;

const FIXED_NOW: &str = "2026-08-05T10:15:30.000Z";

// ── Fixed clock ──────────────────────────────────────────────────────────

struct FixedClock(&'static str);

impl CloudClock for FixedClock {
    fn now_iso(&self) -> String {
        self.0.to_string()
    }
}

// ── Local ComfyUI fake ───────────────────────────────────────────────────

type Shared = Arc<Mutex<FakeState>>;

fn state_lock(shared: &Shared) -> MutexGuard<'_, FakeState> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One scripted HTTP response.
#[derive(Clone, Debug)]
enum FakeReply {
    Json {
        status: u16,
        body: Value,
    },
    Text {
        status: u16,
        body: String,
    },
    Redirect {
        status: u16,
        location: Option<String>,
    },
    Status(u16),
    /// Accept the request and never respond: the client future stays pending
    /// until the test drops/aborts it (cancellation regression).
    Hang,
}

impl FakeReply {
    fn into_response(self) -> Response {
        match self {
            Self::Json { status, body } => (
                StatusCode::from_u16(status).expect("valid status"),
                Json(body),
            )
                .into_response(),
            Self::Text { status, body } => {
                (StatusCode::from_u16(status).expect("valid status"), body).into_response()
            }
            Self::Redirect { status, location } => {
                let mut response = StatusCode::from_u16(status)
                    .expect("valid status")
                    .into_response();
                if let Some(location) = location {
                    response.headers_mut().insert(
                        LOCATION,
                        axum::http::HeaderValue::from_str(&location)
                            .expect("valid location header"),
                    );
                }
                response
            }
            Self::Status(status) => StatusCode::from_u16(status)
                .expect("valid status")
                .into_response(),
            // Unreachable: `prompt_handler` awaits forever before converting a
            // Hang reply. Kept total so the enum stays exhaustive.
            Self::Hang => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
        }
    }
}

/// One captured `POST /prompt`.
#[derive(Clone, Debug)]
struct CapturedPrompt {
    authorization: Option<String>,
    body: Value,
}

struct FakeState {
    ws_txs: Vec<mpsc::UnboundedSender<AxumMessage>>,
    ws_client_ids: Vec<String>,
    ws_requests: usize,
    ws_refuse: bool,
    prompt_requests: Vec<CapturedPrompt>,
    prompt_responses: VecDeque<FakeReply>,
    queue_body: Value,
    queue_hang: bool,
    history_body: Value,
    system_stats: Option<Value>,
    root_status: u16,
    http_requests: Vec<String>,
    spawn_replies: HashMap<String, FakeReply>,
    spawn_default_location: Option<String>,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            ws_txs: Vec::new(),
            ws_client_ids: Vec::new(),
            ws_requests: 0,
            ws_refuse: false,
            prompt_requests: Vec::new(),
            prompt_responses: VecDeque::new(),
            queue_body: json!({ "queue_running": [], "queue_pending": [] }),
            queue_hang: false,
            history_body: json!({}),
            system_stats: None,
            root_status: 200,
            http_requests: Vec::new(),
            spawn_replies: HashMap::new(),
            spawn_default_location: None,
        }
    }
}

/// A running local ComfyUI fake. Dropping it aborts the server task.
struct FakeComfy {
    shared: Shared,
    base: Url,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for FakeComfy {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl FakeComfy {
    async fn start() -> Self {
        let shared: Shared = Arc::new(Mutex::new(FakeState::default()));
        let app = Router::new()
            .route("/", get(root_handler))
            .route("/pod", get(root_handler))
            .route("/ws", get(ws_handler))
            .route("/prompt", post(prompt_handler))
            .route("/queue", get(queue_handler))
            .route("/history", get(history_handler))
            .route("/system_stats", get(stats_handler))
            .route("/spawn", get(spawn_handler))
            .route("/spawn-ok", get(spawn_handler))
            .route("/spawn-fail", get(spawn_handler))
            .with_state(shared.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake server");
        let address = listener.local_addr().expect("fake address");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base = Url::parse(&format!("http://{address}/")).expect("fake base url");
        Self {
            shared,
            base,
            server,
        }
    }

    fn base(&self) -> &Url {
        &self.base
    }

    fn url(&self, path: &str) -> String {
        self.base
            .join(path.trim_start_matches('/'))
            .expect("join url")
            .to_string()
    }

    fn set_refuse_ws(&self, refuse: bool) {
        state_lock(&self.shared).ws_refuse = refuse;
    }

    fn ws_requests(&self) -> usize {
        state_lock(&self.shared).ws_requests
    }

    fn ws_client_ids(&self) -> Vec<String> {
        state_lock(&self.shared).ws_client_ids.clone()
    }

    fn http_requests(&self) -> Vec<String> {
        state_lock(&self.shared).http_requests.clone()
    }

    fn prompt_requests(&self) -> Vec<CapturedPrompt> {
        state_lock(&self.shared).prompt_requests.clone()
    }

    fn push_prompt_reply(&self, reply: FakeReply) {
        state_lock(&self.shared).prompt_responses.push_back(reply);
    }

    fn set_queue(&self, body: Value) {
        state_lock(&self.shared).queue_body = body;
    }

    /// Hold every `/queue` probe open (recovery-cancellation regression).
    fn set_queue_hang(&self, hang: bool) {
        state_lock(&self.shared).queue_hang = hang;
    }

    fn set_history(&self, body: Value) {
        state_lock(&self.shared).history_body = body;
    }

    fn set_system_stats(&self, body: Option<Value>) {
        state_lock(&self.shared).system_stats = body;
    }

    fn set_root_status(&self, status: u16) {
        state_lock(&self.shared).root_status = status;
    }

    fn set_spawn_reply(&self, path: &str, reply: FakeReply) {
        state_lock(&self.shared)
            .spawn_replies
            .insert(path.to_string(), reply);
    }

    fn set_spawn_default_location(&self, location: Option<String>) {
        state_lock(&self.shared).spawn_default_location = location;
    }

    fn send_text(&self, value: Value) {
        self.send_text_raw(&value.to_string());
    }

    fn send_text_raw(&self, text: &str) {
        let senders = state_lock(&self.shared).ws_txs.clone();
        for sender in senders {
            let _ = sender.send(AxumMessage::Text(text.to_string().into()));
        }
    }

    fn send_binary(&self, bytes: Vec<u8>) {
        let senders = state_lock(&self.shared).ws_txs.clone();
        for sender in senders {
            let _ = sender.send(AxumMessage::Binary(Bytes::from(bytes.clone())));
        }
    }

    /// Drop every live websocket sender: each pumping task ends and its socket
    /// closes (graceful close frame on the way out).
    fn close_all(&self) {
        state_lock(&self.shared).ws_txs.clear();
    }
}

// ── Fake handlers ────────────────────────────────────────────────────────

fn record(state: &Shared, entry: String) {
    state_lock(state).http_requests.push(entry);
}

async fn root_handler(State(state): State<Shared>, uri: Uri) -> Response {
    record(&state, format!("GET {}", uri.path()));
    let status = state_lock(&state).root_status;
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::OK);
    (status, "<!doctype html><html>ComfyUI</html>").into_response()
}

async fn queue_handler(State(state): State<Shared>, uri: Uri) -> Response {
    record(
        &state,
        format!(
            "GET {}",
            uri.path_and_query().map(|q| q.as_str()).unwrap_or("/queue")
        ),
    );
    if state_lock(&state).queue_hang {
        // Keep the recovery probe pending so the test can cancel it.
        std::future::pending::<Response>().await;
    }
    Json(state_lock(&state).queue_body.clone()).into_response()
}

async fn history_handler(State(state): State<Shared>, uri: Uri) -> Response {
    record(
        &state,
        format!(
            "GET {}",
            uri.path_and_query()
                .map(|q| q.as_str())
                .unwrap_or("/history")
        ),
    );
    Json(state_lock(&state).history_body.clone()).into_response()
}

async fn stats_handler(State(state): State<Shared>, uri: Uri) -> Response {
    record(&state, format!("GET {}", uri.path()));
    let stats = state_lock(&state).system_stats.clone();
    match stats {
        Some(stats) => Json(stats).into_response(),
        None => StatusCode::SERVICE_UNAVAILABLE.into_response(),
    }
}

async fn prompt_handler(
    State(state): State<Shared>,
    uri: Uri,
    headers: HeaderMap,
    body: String,
) -> Response {
    record(&state, format!("POST {}", uri.path()));
    let parsed = serde_json::from_str::<Value>(&body).unwrap_or(Value::Null);
    let authorization = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let reply = {
        let mut locked = state_lock(&state);
        locked.prompt_requests.push(CapturedPrompt {
            authorization,
            body: parsed,
        });
        locked.prompt_responses.pop_front()
    };
    match reply {
        // Cancellation regression: hold the request open forever. The client
        // future is dropped/aborted by the test; this handler task is dropped
        // when the fake server is torn down.
        Some(FakeReply::Hang) => std::future::pending::<Response>().await,
        Some(reply) => reply.into_response(),
        None => Json(json!({
            "prompt_id": "prompt-default",
            "number": 1,
            "node_errors": {},
        }))
        .into_response(),
    }
}

async fn spawn_handler(State(state): State<Shared>, uri: Uri) -> Response {
    record(
        &state,
        format!(
            "GET {}",
            uri.path_and_query().map(|q| q.as_str()).unwrap_or("/spawn")
        ),
    );
    let (reply, default_location) = {
        let locked = state_lock(&state);
        (
            locked.spawn_replies.get(uri.path()).cloned(),
            locked.spawn_default_location.clone(),
        )
    };
    if let Some(reply) = reply {
        return reply.into_response();
    }
    match default_location {
        Some(location) => FakeReply::Redirect {
            status: 302,
            location: Some(location),
        }
        .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn ws_handler(
    State(state): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let receiver = {
        let mut locked = state_lock(&state);
        locked.ws_requests += 1;
        locked
            .ws_client_ids
            .push(query.get("clientId").cloned().unwrap_or_default());
        if locked.ws_refuse {
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        let (sender, receiver) = mpsc::unbounded_channel();
        locked.ws_txs.push(sender);
        receiver
    };
    upgrade.on_upgrade(move |socket| pump_socket(socket, receiver))
}

async fn pump_socket(mut socket: WebSocket, mut receiver: mpsc::UnboundedReceiver<AxumMessage>) {
    loop {
        tokio::select! {
            outgoing = receiver.recv() => match outgoing {
                Some(message) => {
                    if socket.send(message).await.is_err() {
                        break;
                    }
                }
                None => break,
            },
            incoming = socket.recv() => match incoming {
                Some(Ok(AxumMessage::Close(_))) | None | Some(Err(_)) => break,
                Some(Ok(_)) => {}
            },
        }
    }
    let _ = socket.send(AxumMessage::Close(None)).await;
}

// ── Helpers ──────────────────────────────────────────────────────────────

fn test_registry(timings: CloudTimings) -> PodRegistry {
    PodRegistry::with_options(PodRegistryOptions {
        spawners: SpawnerRegistry::default(),
        timings,
        spawner_url_override: None,
        connector: None,
        clock: Some(Arc::new(FixedClock(FIXED_NOW))),
    })
}

async fn connect_fake(registry: &PodRegistry, fake: &FakeComfy) -> PodConnection {
    registry
        .connect(fake.base(), None)
        .await
        .expect("fake pod connects")
}

async fn next_event(subscription: &mut Subscription) -> PodEvent {
    tokio::time::timeout(Duration::from_secs(3), subscription.recv())
        .await
        .expect("event timed out")
        .expect("subscription ended")
}

async fn expect_no_event(subscription: &mut Subscription) {
    match tokio::time::timeout(Duration::from_millis(150), subscription.recv()).await {
        // Timed out: no event was produced.
        Err(_) => {}
        // Stream ended without producing an event (quiet server teardown).
        Ok(None) => {}
        Ok(Some(event)) => panic!("expected no event, got {event:?}"),
    }
}

async fn wait_for(mut predicate: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !predicate() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn wait_for_ws(fake: &FakeComfy, count: usize) {
    wait_for(
        || fake.ws_requests() >= count,
        &format!("{count} websocket handshake(s)"),
    )
    .await;
}

fn snapshot_json(info: &PodSocketInfo) -> Value {
    serde_json::to_value(info).expect("snapshot serializes")
}

fn preview_frame(kind: u32, payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(&kind.to_be_bytes());
    frame.extend_from_slice(&0u32.to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

fn chunk_event(
    transfer_id: &str,
    filename: &str,
    format: &str,
    chunk_index: usize,
    total_chunks: usize,
    data: &str,
) -> PodEvent {
    PodEvent::new(
        CLIENT_DATA_CHUNK_EVENT,
        json!({
            "transfer_id": transfer_id,
            "filename": filename,
            "format": format,
            "chunk_index": chunk_index,
            "total_chunks": total_chunks,
            "data": data,
            "prompt_id": "prompt-chunk",
        }),
    )
}

// ── Pure unit tests ──────────────────────────────────────────────────────

#[test]
fn url_rules_match_the_typescript_origin() {
    let bare = normalize_pod_url("https://pod-a.example").expect("bare url");
    assert_eq!(pod_key(&bare), "https://pod-a.example/");

    let prefixed = normalize_pod_url("https://gw.example/comfy/?token=x").expect("prefixed url");
    assert_eq!(pod_key(&prefixed), "https://gw.example/comfy/?token=x");
    assert_eq!(
        server_route(&prefixed, "/prompt").as_str(),
        "https://gw.example/comfy/prompt?token=x"
    );
    assert_eq!(
        server_route(&prefixed, "/").as_str(),
        "https://gw.example/comfy/?token=x"
    );

    assert_eq!(
        websocket_url(&bare, "abc123"),
        "wss://pod-a.example/ws?clientId=abc123"
    );
    assert_eq!(
        websocket_url(&prefixed, "abc123"),
        "wss://gw.example/comfy/ws?token=x&clientId=abc123"
    );
    // http pod -> ws, not wss.
    let local = normalize_pod_url("http://127.0.0.1:8188").expect("http url");
    assert_eq!(
        websocket_url(&local, "id"),
        "ws://127.0.0.1:8188/ws?clientId=id"
    );
    // URLSearchParams.set replaces an existing clientId.
    let with_id = normalize_pod_url("http://127.0.0.1:8188/base?clientId=old&z=1").expect("url");
    assert_eq!(
        websocket_url(&with_id, "new"),
        "ws://127.0.0.1:8188/base/ws?z=1&clientId=new"
    );

    // Prefix paths with percent escapes survive (no double-encoding).
    let escaped = normalize_pod_url("https://gw.example/comfy%20two/").expect("escaped url");
    assert_eq!(
        server_route(&escaped, "/prompt").as_str(),
        "https://gw.example/comfy%20two/prompt"
    );

    assert_eq!(
        normalize_pod_url("not a url").unwrap_err().to_string(),
        "Invalid pod_url: not a url"
    );

    let id = new_client_id();
    assert_eq!(id.len(), 32);
    assert!(
        id.chars()
            .all(|ch| ch.is_ascii_hexdigit() && !ch.is_ascii_uppercase())
    );
    assert_ne!(new_client_id(), id);
}

#[test]
fn timings_env_parse_and_production_defaults() {
    assert_eq!(CloudTimings::parse_idle_timeout(None), 120_000);
    assert_eq!(CloudTimings::parse_idle_timeout(Some("2500")), 2_500);
    assert_eq!(CloudTimings::parse_idle_timeout(Some(" 2500 ")), 2_500);
    assert_eq!(CloudTimings::parse_idle_timeout(Some("0")), 120_000);
    assert_eq!(CloudTimings::parse_idle_timeout(Some("-5")), 120_000);
    assert_eq!(CloudTimings::parse_idle_timeout(Some("NaN")), 120_000);
    assert_eq!(CloudTimings::parse_idle_timeout(Some("inf")), 120_000);
    assert_eq!(CloudTimings::parse_idle_timeout(Some("0.4")), 1);
    assert_eq!(CloudTimings::parse_idle_timeout(Some("")), 120_000);

    let defaults = CloudTimings::production_defaults();
    assert_eq!(defaults.connect_timeout_ms, 60_000);
    assert_eq!(defaults.connect_retry_ms, 2_000);
    assert_eq!(defaults.heartbeat_ms, 10_000);
    assert_eq!(defaults.reconnect_timeout_ms, 30_000);
    assert_eq!(defaults.reconnect_retry_ms, 2_000);
    assert_eq!(defaults.recovery_window_ms, 10_000);
    assert_eq!(defaults.recovery_probe_ms, 1_000);
    assert_eq!(defaults.recovery_probe_timeout_ms, 3_000);
    assert_eq!(defaults.submit_retry_window_ms, 30_000);
    assert_eq!(defaults.submit_retry_pause_ms, 2_000);
    assert_eq!(defaults.idle_timeout_ms, 120_000);
    assert_eq!(defaults.health_probe_timeout_ms, 10_000);
}

#[test]
fn spawner_registry_preserves_declaration_order_and_filters_malformed() {
    let registry = SpawnerRegistry::from_json(&json!({
        "6000": { "second": "https://spawner-2.example", "first": "https://spawner-1.example" },
        "4090": { "only": "https://spawner-3.example" },
        "broken": "not-an-object",
        "partial": { "good": "https://spawner-4.example", "bad": 42 }
    }));

    assert_eq!(
        registry.available_gpus(),
        vec![
            "6000".to_string(),
            "4090".to_string(),
            "partial".to_string()
        ]
    );
    assert_eq!(
        registry.spawners("6000"),
        Some(
            [
                (
                    "second".to_string(),
                    "https://spawner-2.example".to_string()
                ),
                ("first".to_string(), "https://spawner-1.example".to_string()),
            ]
            .as_slice()
        )
    );
    assert_eq!(
        registry.spawners("partial"),
        Some([("good".to_string(), "https://spawner-4.example".to_string())].as_slice())
    );
    assert_eq!(registry.spawners("broken"), None);
    assert_eq!(registry.spawners("no-such-gpu"), None);
    assert!(!registry.is_empty());
}

#[test]
fn event_parsing_and_terminal_classification() {
    let progress = PodEvent::from_json_text(
        r#"{"type":"progress","data":{"value":1,"max":20,"prompt_id":"p1"}}"#,
    )
    .expect("valid json");
    assert_eq!(
        progress,
        PodEvent::new(
            "progress",
            json!({"value": 1, "max": 20, "prompt_id": "p1"})
        )
    );
    assert_eq!(progress.prompt_id(), Some("p1"));

    // Typeless / non-object / missing data all degrade to raw + {}.
    // A typeless frame still keeps an object/array `data` payload.
    assert_eq!(
        PodEvent::from_json_text(r#"{"data":{"x":1}}"#).unwrap(),
        PodEvent::new("raw", json!({"x": 1}))
    );
    assert_eq!(
        PodEvent::from_json_text("null").unwrap(),
        PodEvent::new("raw", json!({}))
    );
    assert_eq!(
        PodEvent::from_json_text(r#"{"type":7,"data":[1,2]}"#).unwrap(),
        PodEvent::new("raw", json!([1, 2]))
    );
    assert_eq!(
        PodEvent::from_json_text(r#"{"type":"x","data":"str"}"#).unwrap(),
        PodEvent::new("x", json!({}))
    );
    assert!(PodEvent::from_json_text("{not json").is_none());

    // Empty prompt_id is unattributed (broadcast), not a routing key.
    assert_eq!(
        PodEvent::new("x", json!({"prompt_id": ""})).prompt_id(),
        None
    );
    assert_eq!(
        PodEvent::new("x", json!({"prompt_id": 4})).prompt_id(),
        None
    );

    for kind in [
        "execution_success",
        "execution_interrupted",
        "execution_error",
        "prompt_error",
    ] {
        assert!(is_terminal_event(kind), "{kind} is terminal");
    }
    for kind in [
        "execution_start",
        "executing",
        "progress",
        "status",
        "executed",
        "execution_cached",
    ] {
        assert!(!is_terminal_event(kind), "{kind} is not terminal");
    }

    let line = PodEvent::new("status", json!({"ok": true}))
        .to_ndjson_line()
        .unwrap();
    assert_eq!(line, "{\"type\":\"status\",\"data\":{\"ok\":true}}\n");
}

#[test]
fn preview_frame_headers_and_unknown_kinds() {
    let jpeg = parse_preview_frame(Bytes::from(preview_frame(1, &[1, 2, 3]))).expect("jpeg");
    assert_eq!(jpeg.kind, PREVIEW_IMAGE_JPEG);
    assert_eq!(jpeg.mime, "image/jpeg");
    assert_eq!(jpeg.payload, Bytes::from_static(&[1, 2, 3]));

    let png = parse_preview_frame(Bytes::from(preview_frame(2, &[137, 80, 78, 71]))).expect("png");
    assert_eq!(png.mime, "image/png");

    assert!(parse_preview_frame(Bytes::from(vec![0u8; 7])).is_none());
    assert!(parse_preview_frame(Bytes::from(preview_frame(3, &[1]))).is_none());
    assert!(parse_preview_frame(Bytes::from(preview_frame(2, &[]))).is_none());

    let event = preview_event("9", Some("p1"), "image/png", "QUJD");
    assert_eq!(
        event,
        PodEvent::new(
            "imagepreview.update",
            json!({"node_id": "9", "prompt_id": "p1", "image": "data:image/png;base64,QUJD"})
        )
    );
    // No attribution prompt -> the prompt_id key is absent (broadcast).
    let unattributed = preview_event("", None, "image/jpeg", "QQ==");
    assert_eq!(
        unattributed.data,
        json!({"node_id": "", "image": "data:image/jpeg;base64,QQ=="})
    );
}

#[test]
fn chunk_assembler_reassembles_out_of_order_and_ignores_duplicates() {
    let mut assembler = ChunkAssembler::new(Duration::from_secs(600));
    let start = Instant::now();

    assert!(
        assembler
            .push_at(
                Some(
                    extract_chunk_frame(&chunk_event("t1", "out.png", "PNG", 2, 3, "CCC")).unwrap()
                ),
                start
            )
            .is_empty()
    );
    assert!(
        assembler
            .push_at(
                Some(
                    extract_chunk_frame(&chunk_event("t1", "out.png", "PNG", 0, 3, "AAA")).unwrap()
                ),
                start
            )
            .is_empty()
    );
    // Duplicate slot: first base64 wins, no completion.
    assert!(
        assembler
            .push_at(
                Some(
                    extract_chunk_frame(&chunk_event("t1", "out.png", "PNG", 0, 3, "ZZZ")).unwrap()
                ),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), 1);
    let completed = assembler.push_at(
        Some(extract_chunk_frame(&chunk_event("t1", "out.png", "PNG", 1, 3, "BBB")).unwrap()),
        start,
    );
    assert_eq!(
        completed,
        vec![CompletedChunkFile {
            filename: "out.png".to_string(),
            format: "png".to_string(),
            prompt_id: Some("prompt-chunk".to_string()),
            data: "AAABBBCCC".to_string(),
            total_chunks: 3,
        }]
    );
    assert_eq!(assembler.pending_transfers(), 0);

    // Staleness is activity-based: 601 s after the last frame sweeps it.
    assert!(
        assembler
            .push_at(
                Some(extract_chunk_frame(&chunk_event("t2", "b.mp4", "MP4", 0, 2, "AA")).unwrap()),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), 1);
    assembler.prune_at(start + Duration::from_secs(601));
    assert_eq!(assembler.pending_transfers(), 0);

    // Malformed frames are rejected by the extractor (no-op for the assembler).
    assert!(extract_chunk_frame(&PodEvent::new("progress", json!({}))).is_none());
    assert!(extract_chunk_frame(&chunk_event("", "f", "png", 0, 1, "AA")).is_none());
    assert!(extract_chunk_frame(&chunk_event("t", "f", "png", 1, 1, "AA")).is_none());
    assert!(extract_chunk_frame(&chunk_event("t", "f", "png", 0, 0, "AA")).is_none());
    assert!(extract_chunk_frame(&chunk_event("t", "f", "png", 0, 1, "")).is_none());

    // Non-chunk events pass through; a complete transfer becomes the legacy
    // single-file event, and a malformed chunk frame is dropped.
    let mut stream_assembler = ChunkAssembler::new(Duration::from_secs(600));
    let passthrough = PodEvent::new("prompt_done", json!({}));
    assert_eq!(
        forward_event_with_chunk_assembly(&mut stream_assembler, passthrough.clone()),
        vec![passthrough]
    );
    assert!(
        forward_event_with_chunk_assembly(
            &mut stream_assembler,
            PodEvent::new(CLIENT_DATA_CHUNK_EVENT, json!({"transfer_id": ""}))
        )
        .is_empty()
    );
    // A single-chunk transfer completes immediately into the legacy event.
    let legacy = forward_event_with_chunk_assembly(
        &mut stream_assembler,
        chunk_event("s1", "a.png", "PNG", 0, 1, "QUJD"),
    );
    assert_eq!(legacy.len(), 1);
    assert_eq!(legacy[0].kind, SERVER_CLIENT_DATA_EVENT);
    assert_eq!(
        legacy[0].data,
        json!({"files": [{"filename": "a.png", "data": "QUJD", "format": "png"}]})
    );
    // A second transfer with a different id never inherits its slots.
    let legacy = forward_event_with_chunk_assembly(
        &mut stream_assembler,
        chunk_event("s2", "b.png", "PNG", 0, 1, "QUJD"),
    );
    assert_eq!(legacy.len(), 1);
    assert_eq!(
        legacy[0].data,
        json!({"files": [{"filename": "b.png", "data": "QUJD", "format": "png"}]})
    );
}

#[test]
fn chunk_numbers_accept_integer_valued_floats_and_reject_absurd_totals() {
    // The TypeScript receiver checks `Number.isInteger`, so `3.0` is a valid
    // slot count on the wire. Tracking already accepts it; direct mode must
    // produce the identical frame and the same assembled file.
    let mut assembler = ChunkAssembler::new(Duration::from_secs(600));
    let start = Instant::now();
    let float_frame = |chunk_index: f64, total_chunks: f64, data: &str| {
        PodEvent::new(
            CLIENT_DATA_CHUNK_EVENT,
            json!({
                "transfer_id": "float-transfer",
                "filename": "clip.mp4",
                "format": "MP4",
                "chunk_index": chunk_index,
                "total_chunks": total_chunks,
                "data": data,
                "prompt_id": "prompt-float",
            }),
        )
    };

    let opening = extract_chunk_frame(&float_frame(0.0, 3.0, "AAA"))
        .expect("integer-valued floats are valid protocol numbers");
    assert_eq!(
        opening,
        ChunkFrame {
            transfer_id: "float-transfer".to_string(),
            filename: "clip.mp4".to_string(),
            format: "mp4".to_string(),
            chunk_index: 0,
            total_chunks: 3,
            data: "AAA".to_string(),
            prompt_id: Some("prompt-float".to_string()),
        }
    );
    // Middle chunk first, opener second, final chunk last: completes by slot.
    assert!(
        assembler
            .push_at(
                Some(extract_chunk_frame(&float_frame(2.0, 3.0, "CCC")).unwrap()),
                start
            )
            .is_empty()
    );
    assert!(
        assembler
            .push_at(
                Some(extract_chunk_frame(&float_frame(0.0, 3.0, "AAA")).unwrap()),
                start
            )
            .is_empty()
    );
    assert_eq!(
        assembler.push_at(
            Some(extract_chunk_frame(&float_frame(1.0, 3.0, "BBB")).unwrap()),
            start
        ),
        vec![CompletedChunkFile {
            filename: "clip.mp4".to_string(),
            format: "mp4".to_string(),
            prompt_id: Some("prompt-float".to_string()),
            data: "AAABBBCCC".to_string(),
            total_chunks: 3,
        }]
    );
    assert_eq!(assembler.pending_transfers(), 0);

    // The T14 hostile total: 2^32 slots is far above the documented protocol
    // ceiling. The extractor rejects the frame without touching any state.
    let absurd_total = PodEvent::new(
        CLIENT_DATA_CHUNK_EVENT,
        json!({
            "transfer_id": "absurd-total",
            "chunk_index": 0,
            "total_chunks": 4_294_967_296u64,
            "data": "AA",
        }),
    );
    assert_eq!(extract_chunk_frame(&absurd_total), None);
    // The ceiling is inclusive: exactly MAX_TRANSFER_CHUNKS is valid, one slot
    // beyond it is malformed.
    let boundary_frame = |total_chunks: u64| {
        PodEvent::new(
            CLIENT_DATA_CHUNK_EVENT,
            json!({
                "transfer_id": "boundary",
                "chunk_index": 0,
                "total_chunks": total_chunks,
                "data": "AA",
            }),
        )
    };
    assert_eq!(
        extract_chunk_frame(&boundary_frame(MAX_TRANSFER_CHUNKS)).map(|frame| frame.total_chunks),
        Some(MAX_TRANSFER_CHUNKS as usize)
    );
    assert_eq!(
        extract_chunk_frame(&boundary_frame(MAX_TRANSFER_CHUNKS + 1)),
        None
    );

    // Even a hand-built ChunkFrame cannot make the assembler pre-size state:
    // `push_at` re-validates and returns without opening a transfer.
    assert!(
        assembler
            .push_at(
                Some(ChunkFrame {
                    transfer_id: "absurd-direct".to_string(),
                    filename: "x.bin".to_string(),
                    format: "bin".to_string(),
                    chunk_index: 0,
                    total_chunks: usize::MAX,
                    data: "AA".to_string(),
                    prompt_id: None,
                }),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), 0);

    // Huge indexes (with a legal total), fractional/negative/string values and
    // missing numbers are malformed -> ignored, never fatal.
    for malformed in [
        json!({"transfer_id": "huge-index", "chunk_index": 4_294_967_296u64, "total_chunks": 3u64, "data": "AA"}),
        json!({"transfer_id": "max-index", "chunk_index": u64::MAX, "total_chunks": 3u64, "data": "AA"}),
        json!({"transfer_id": "fractional", "chunk_index": 0.5, "total_chunks": 3.0, "data": "AA"}),
        json!({"transfer_id": "negative", "chunk_index": -1.0, "total_chunks": 3.0, "data": "AA"}),
        json!({"transfer_id": "string", "chunk_index": "0", "total_chunks": 3, "data": "AA"}),
        json!({"transfer_id": "null-total", "chunk_index": 0, "total_chunks": null, "data": "AA"}),
        json!({"transfer_id": "zero-total", "chunk_index": 0, "total_chunks": 0.0, "data": "AA"}),
    ] {
        assert_eq!(
            extract_chunk_frame(&PodEvent::new(CLIENT_DATA_CHUNK_EVENT, malformed.clone())),
            None,
            "frame must be rejected: {malformed}"
        );
    }
}

#[test]
fn chunk_assembler_keeps_interleaved_transfers_isolated_and_bounds_pending_state() {
    let mut assembler = ChunkAssembler::new(Duration::from_secs(600));
    let start = Instant::now();

    // Two transfers interleaved on one stream never share slots; each one
    // completes with its own chunks concatenated in slot order.
    assert!(
        assembler
            .push_at(
                Some(
                    extract_chunk_frame(&chunk_event("file-a", "a.png", "PNG", 0, 2, "A1"))
                        .unwrap()
                ),
                start
            )
            .is_empty()
    );
    assert!(
        assembler
            .push_at(
                Some(
                    extract_chunk_frame(&chunk_event("file-b", "b.png", "PNG", 1, 2, "B2"))
                        .unwrap()
                ),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), 2);
    assert_eq!(
        assembler.push_at(
            Some(extract_chunk_frame(&chunk_event("file-b", "b.png", "PNG", 0, 2, "B1")).unwrap()),
            start
        ),
        vec![CompletedChunkFile {
            filename: "b.png".to_string(),
            format: "png".to_string(),
            prompt_id: Some("prompt-chunk".to_string()),
            data: "B1B2".to_string(),
            total_chunks: 2,
        }]
    );
    assert_eq!(assembler.pending_transfers(), 1);
    assert_eq!(
        assembler.push_at(
            Some(extract_chunk_frame(&chunk_event("file-a", "a.png", "PNG", 1, 2, "A2")).unwrap()),
            start
        ),
        vec![CompletedChunkFile {
            filename: "a.png".to_string(),
            format: "png".to_string(),
            prompt_id: Some("prompt-chunk".to_string()),
            data: "A1A2".to_string(),
            total_chunks: 2,
        }]
    );
    assert_eq!(assembler.pending_transfers(), 0);

    // Fill the pending-transfer cap with opener-only transfers...
    for index in 0..MAX_PENDING_TRANSFERS {
        let transfer_id = format!("incomplete-{index}");
        assert!(
            assembler
                .push_at(
                    Some(
                        extract_chunk_frame(&chunk_event(&transfer_id, "x.bin", "BIN", 0, 2, "AA"))
                            .unwrap()
                    ),
                    start
                )
                .is_empty()
        );
    }
    assert_eq!(assembler.pending_transfers(), MAX_PENDING_TRANSFERS);

    // A NEW transfer id beyond the cap is ignored...
    assert!(
        assembler
            .push_at(
                Some(
                    extract_chunk_frame(&chunk_event("overflow", "x.bin", "BIN", 0, 2, "AA"))
                        .unwrap()
                ),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), MAX_PENDING_TRANSFERS);

    // ...while an already-buffered transfer keeps progressing and completes.
    assert_eq!(
        assembler.push_at(
            Some(
                extract_chunk_frame(&chunk_event("incomplete-0", "x.bin", "BIN", 1, 2, "BB"))
                    .unwrap()
            ),
            start
        ),
        vec![CompletedChunkFile {
            filename: "x.bin".to_string(),
            format: "bin".to_string(),
            prompt_id: Some("prompt-chunk".to_string()),
            data: "AABB".to_string(),
            total_chunks: 2,
        }]
    );
    assert_eq!(assembler.pending_transfers(), MAX_PENDING_TRANSFERS - 1);

    // The freed slot lets a new transfer open again.
    assert!(
        assembler
            .push_at(
                Some(
                    extract_chunk_frame(&chunk_event("after-cap", "x.bin", "BIN", 0, 2, "CC"))
                        .unwrap()
                ),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), MAX_PENDING_TRANSFERS);

    // A stale sweep empties the map (all openers share the same `start`
    // activity) so the assembler can never stay pinned forever.
    assembler.prune_at(start + Duration::from_secs(601));
    assert_eq!(assembler.pending_transfers(), 0);
}

// ── Real websocket tests: connect / adopt / single flight ────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_opens_one_socket_and_reuses_it_for_normalized_urls() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));

    let connection = connect_fake(&registry, &fake).await;
    assert_eq!(fake.ws_requests(), 1);
    assert_eq!(connection.key(), fake.base().as_str());
    assert_eq!(connection.client_id().len(), 32);
    assert_eq!(
        fake.ws_client_ids(),
        vec![connection.client_id().to_string()]
    );
    assert!(connection.is_active());
    assert!(!connection.is_closed());

    assert_eq!(
        snapshot_json(&connection.snapshot().unwrap()),
        json!({
            "pod_url": fake.base().as_str(),
            "client_id": connection.client_id(),
            "active": true,
            "prompts": 0,
            "queue": [],
            "connectedAt": FIXED_NOW,
        })
    );
    assert_eq!(
        snapshot_json(&registry.list()[0]),
        snapshot_json(&connection.snapshot().unwrap())
    );

    // Same pod spelled without the trailing slash -> same connection, no
    // additional websocket.
    let bare = normalize_pod_url(fake.base().as_str().trim_end_matches('/')).unwrap();
    let second = registry.connect(&bare, None).await.expect("reuse");
    assert_eq!(second.id(), connection.id());
    assert_eq!(fake.ws_requests(), 1);
    assert_eq!(registry.get_by_str("not a url").map(|c| c.id()), None);
    assert_eq!(registry.get(&bare).map(|c| c.id()), Some(connection.id()));
    registry.close_all();
    assert!(registry.list().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_connect_is_single_flight() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));

    let (first, second) = tokio::join!(
        registry.connect(fake.base(), None),
        registry.connect(fake.base(), None)
    );
    let first = first.expect("first connect");
    let second = second.expect("second connect");
    assert_eq!(first.id(), second.id());
    assert_eq!(fake.ws_requests(), 1);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_fails_and_registers_nothing_when_refused() {
    let fake = FakeComfy::start().await;
    fake.set_refuse_ws(true);
    let registry = test_registry(CloudTimings::production_defaults().with_connect(200, 20));

    let error = registry
        .connect(fake.base(), None)
        .await
        .expect_err("refused");
    assert_eq!(error.key, fake.base().as_str());
    assert!(error.attempts >= 1, "retried at least once");
    assert!(!error.message.is_empty());
    assert!(registry.list().is_empty());
    assert!(registry.get(fake.base()).is_none());
    assert!(fake.ws_requests() >= 2, "the handshake is retried");
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_retries_until_a_booting_pod_answers() {
    let fake = FakeComfy::start().await;
    fake.set_refuse_ws(true);
    let registry = test_registry(CloudTimings::production_defaults().with_connect(3_000, 20));

    let boot = fake.shared.clone();
    let boot_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(60)).await;
        state_lock(&boot).ws_refuse = false;
    });

    let connection = registry
        .connect(fake.base(), None)
        .await
        .expect("pod boots");
    boot_task.await.expect("boot task");
    assert!(fake.ws_requests() >= 2);
    assert_eq!(registry.list().len(), 1);
    assert!(connection.is_active());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn connect_refreshes_spawn_metadata_on_reuse() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;

    let meta = PodMeta::new().with_gpu("4090").with_name("dev pod");
    let reused = registry
        .connect(fake.base(), Some(meta))
        .await
        .expect("reuse");
    assert_eq!(reused.id(), connection.id());
    // An explicit subsequent update replaces only provided values.
    registry
        .connect(fake.base(), Some(PodMeta::new().with_name("renamed")))
        .await
        .expect("reuse");
    assert_eq!(
        snapshot_json(&registry.list()[0]),
        json!({
            "pod_url": fake.base().as_str(),
            "gpu": "4090",
            "name": "renamed",
            "client_id": connection.client_id(),
            "active": true,
            "prompts": 0,
            "queue": [],
            "connectedAt": FIXED_NOW,
        })
    );
    registry.close_all();
}

// ── Real websocket tests: demux / buffer / previews ──────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn events_demux_by_prompt_id_and_broadcast_unattributed() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;

    let mut seen_a = connection.subscribe("prompt-a");
    let mut seen_b = connection.subscribe("prompt-b");

    fake.send_text(
        json!({"type": "progress", "data": {"value": 1, "max": 20, "prompt_id": "prompt-a"}}),
    );
    fake.send_text(
        json!({"type": "progress", "data": {"value": 3, "max": 20, "prompt_id": "prompt-b"}}),
    );
    // A third job's event matches NO subscriber - buffered, not delivered.
    fake.send_text(
        json!({"type": "progress", "data": {"value": 9, "max": 20, "prompt_id": "prompt-x"}}),
    );
    // Unattributed broadcast -> every subscriber.
    fake.send_text(json!({"type": "status", "data": {"status": {"queue_running": []}}}));

    assert_eq!(
        next_event(&mut seen_a).await,
        PodEvent::new(
            "progress",
            json!({"value": 1, "max": 20, "prompt_id": "prompt-a"})
        )
    );
    assert_eq!(
        next_event(&mut seen_a).await,
        PodEvent::new("status", json!({"status": {"queue_running": []}}))
    );
    assert_eq!(
        next_event(&mut seen_b).await,
        PodEvent::new(
            "progress",
            json!({"value": 3, "max": 20, "prompt_id": "prompt-b"})
        )
    );
    assert_eq!(
        next_event(&mut seen_b).await,
        PodEvent::new("status", json!({"status": {"queue_running": []}}))
    );
    expect_no_event(&mut seen_a).await;
    expect_no_event(&mut seen_b).await;

    // The buffered orphan flushes in arrival order at subscribe.
    let mut seen_x = connection.subscribe("prompt-x");
    assert_eq!(
        next_event(&mut seen_x).await,
        PodEvent::new(
            "progress",
            json!({"value": 9, "max": 20, "prompt_id": "prompt-x"})
        )
    );
    // Three subscriptions created three pod queue entries (no ack metadata).
    assert_eq!(registry.list()[0].prompts, 3);

    // Dropping a subscription stops delivery to it; the queue entry survives.
    drop(seen_a);
    fake.send_text(
        json!({"type": "progress", "data": {"value": 2, "max": 20, "prompt_id": "prompt-a"}}),
    );
    fake.send_text(json!({"type": "status", "data": {"tick": 1}}));
    assert_eq!(
        next_event(&mut seen_b).await,
        PodEvent::new("status", json!({"tick": 1}))
    );
    assert_eq!(registry.list()[0].prompts, 3);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_preview_frames_are_attributed_and_routed() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    let mut seen_a = connection.subscribe("prompt-a");
    let mut seen_b = connection.subscribe("prompt-b");

    fake.send_text(json!({"type": "executing", "data": {"node": "9", "prompt_id": "prompt-a"}}));
    fake.send_binary(preview_frame(2, &[137, 80, 78, 71]));
    // Unknown kind and empty payload frames are silently dropped.
    fake.send_binary(preview_frame(3, &[1, 2]));
    fake.send_binary(preview_frame(2, &[]));
    fake.send_text(json!({"type": "executed", "data": {"node": "9", "prompt_id": "prompt-a"}}));

    assert_eq!(
        next_event(&mut seen_a).await,
        PodEvent::new("executing", json!({"node": "9", "prompt_id": "prompt-a"}))
    );
    assert_eq!(
        next_event(&mut seen_a).await,
        PodEvent::new(
            "imagepreview.update",
            json!({
                "node_id": "9",
                "prompt_id": "prompt-a",
                "image": format!(
                    "data:image/png;base64,{}",
                    base64::engine::general_purpose::STANDARD.encode([137u8, 80, 78, 71])
                ),
            })
        )
    );
    assert_eq!(
        next_event(&mut seen_a).await,
        PodEvent::new("executed", json!({"node": "9", "prompt_id": "prompt-a"}))
    );
    expect_no_event(&mut seen_a).await;
    expect_no_event(&mut seen_b).await;
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_preview_frames_offload_and_encode_exactly() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    let mut seen = connection.subscribe("prompt-big");

    let payload = vec![0xABu8; PREVIEW_BASE64_OFFLOAD_THRESHOLD + 17];
    let expected = base64::engine::general_purpose::STANDARD.encode(&payload);
    fake.send_text(json!({"type": "executing", "data": {"node": "12", "prompt_id": "prompt-big"}}));
    fake.send_binary(preview_frame(1, &payload));

    assert_eq!(
        next_event(&mut seen).await,
        PodEvent::new(
            "executing",
            json!({"node": "12", "prompt_id": "prompt-big"})
        )
    );
    let preview = next_event(&mut seen).await;
    assert_eq!(preview.kind, "imagepreview.update");
    assert_eq!(
        preview.data,
        json!({
            "node_id": "12",
            "prompt_id": "prompt-big",
            "image": format!("data:image/jpeg;base64,{expected}"),
        })
    );
    registry.close_all();
}

// ── Real websocket tests: queue lifecycle / ghost prevention ─────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn queue_lifecycle_follows_the_pod_not_the_consumer() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "prompt-q1", "number": 7, "node_errors": {}}),
    });

    let payload = PromptPayload::new(json!({"3": {"class_type": "KSampler", "inputs": {}}}))
        .with_extra_data(json!({"workflow_id": "wf-9", "generation_id": "gen-9"}));
    let submission = connection
        .submit_prompt(payload, None)
        .await
        .expect("submission");
    assert_eq!(submission.response.status, StatusCode::OK);
    assert_eq!(
        submission.ack,
        Some(PromptAck {
            prompt_id: Some("prompt-q1".to_string()),
            number: Some(7),
            node_errors: Some(json!({})),
            raw: json!({"prompt_id": "prompt-q1", "number": 7, "node_errors": {}}),
        })
    );
    // Submitted-but-not-subscribed counts as pending.
    assert_eq!(registry.list()[0].prompts, 1);
    assert!(registry.list()[0].queue.is_empty());

    let subscription = connection.subscribe("prompt-q1");
    assert_eq!(
        snapshot_json(&registry.list()[0]),
        json!({
            "pod_url": fake.base().as_str(),
            "client_id": connection.client_id(),
            "active": true,
            "prompts": 1,
            "queue": [{
                "prompt_id": "prompt-q1",
                "number": 7,
                "status": "queued",
                "workflow_id": "wf-9",
                "generation_id": "gen-9",
                "queuedAt": FIXED_NOW,
                "startedAt": null,
            }],
            "connectedAt": FIXED_NOW,
        })
    );

    // A canceled consumer leaves the prompt queued on the pod.
    drop(subscription);
    assert_eq!(registry.list()[0].prompts, 1);

    fake.send_text(json!({"type": "execution_start", "data": {"prompt_id": "prompt-q1"}}));
    wait_for(
        || {
            registry
                .list()
                .first()
                .and_then(|pod| pod.queue.first())
                .map(|entry| entry.status == PodQueueStatus::Running)
                .unwrap_or(false)
        },
        "execution_start flip",
    )
    .await;
    assert_eq!(
        snapshot_json(&registry.list()[0]),
        json!({
            "pod_url": fake.base().as_str(),
            "client_id": connection.client_id(),
            "active": true,
            "prompts": 1,
            "queue": [{
                "prompt_id": "prompt-q1",
                "number": 7,
                "status": "running",
                "workflow_id": "wf-9",
                "generation_id": "gen-9",
                "queuedAt": FIXED_NOW,
                "startedAt": FIXED_NOW,
            }],
            "connectedAt": FIXED_NOW,
        })
    );

    fake.send_text(json!({"type": "execution_success", "data": {"prompt_id": "prompt-q1"}}));
    wait_for(|| registry.list()[0].prompts == 0, "queue drain").await;
    assert!(registry.list()[0].queue.is_empty());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_terminal_buffered_before_subscribe_drains_the_created_queue_entry() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "prompt-fast", "number": 1, "node_errors": {}}),
    });

    connection
        .submit_prompt(PromptPayload::new(json!({})), None)
        .await
        .expect("submission");
    fake.send_text(json!({"type": "execution_success", "data": {"prompt_id": "prompt-fast"}}));
    // Give the route a moment to buffer the terminal (nothing is subscribed).
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut subscription = connection.subscribe("prompt-fast");
    assert_eq!(
        next_event(&mut subscription).await,
        PodEvent::new("execution_success", json!({"prompt_id": "prompt-fast"}))
    );
    // The flushed terminal scored the queue entry that subscribe created -
    // a finished run must not pin the pod's queue (and idle countdown).
    assert_eq!(registry.list()[0].prompts, 0);
    assert!(registry.list()[0].queue.is_empty());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn subscribing_to_a_terminated_pod_yields_prompt_error() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;

    connection.terminate("pod terminated for the test");
    assert!(registry.list().is_empty());
    assert!(registry.get(fake.base()).is_none());
    assert!(connection.is_closed());

    let mut subscription = connection.subscribe("prompt-dead");
    assert_eq!(
        next_event(&mut subscription).await,
        PodEvent::new(
            "prompt_error",
            json!({"error": format!(
                "ComfyUI websocket for {} is closed — the pod can no longer deliver this prompt's events",
                fake.base().as_str()
            )})
        )
    );
    registry.close_all();
}

// ── Real websocket tests: reconnect / terminate / idle ───────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn remote_close_reconnects_same_client_id_and_resumes_routing() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    let mut seen = connection.subscribe("prompt-a");

    fake.close_all();
    wait_for_ws(&fake, 2).await;
    wait_for(
        || {
            registry
                .list()
                .first()
                .map(|pod| pod.active)
                .unwrap_or(false)
        },
        "reconnected active",
    )
    .await;

    let ids = fake.ws_client_ids();
    assert_eq!(ids.len(), 2);
    assert_eq!(ids[0], connection.client_id());
    assert_eq!(
        ids[1],
        connection.client_id(),
        "same client id on reconnect"
    );
    assert_eq!(registry.list()[0].client_id, connection.client_id());

    // The still-subscribed run resumes on the fresh socket.
    fake.send_text(json!({"type": "execution_success", "data": {"prompt_id": "prompt-a"}}));
    assert_eq!(
        next_event(&mut seen).await,
        PodEvent::new("execution_success", json!({"prompt_id": "prompt-a"}))
    );
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_exhaustion_terminates_every_prompt_and_deregisters() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_reconnect(80, 10),
    );
    let connection = connect_fake(&registry, &fake).await;
    let mut seen = connection.subscribe("prompt-a");

    // A dead pod refuses every re-handshake, so the small budget exhausts fast.
    fake.set_refuse_ws(true);
    fake.close_all();

    let terminal = next_event(&mut seen).await;
    assert_eq!(terminal.kind, "prompt_error");
    let message = terminal.data.get("error").and_then(Value::as_str).unwrap();
    assert!(
        message.contains("ComfyUI websocket closed by the cloud server"),
        "{message}"
    );
    assert!(message.contains("never came back within"), "{message}");
    wait_for(|| registry.list().is_empty(), "deregistration").await;
    assert!(registry.get(fake.base()).is_none());
    assert!(connection.is_closed());
    // No HTTP probe is used to verify liveness - the handshake is the probe.
    assert!(fake.http_requests().is_empty());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_timeout_terminates_an_empty_pod() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_idle_timeout(60),
    );
    let connection = connect_fake(&registry, &fake).await;
    assert!(connection.is_active());

    wait_for(|| registry.list().is_empty(), "idle termination").await;
    assert!(connection.is_closed());
    assert!(registry.get(fake.base()).is_none());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_queue_suspends_idle_and_the_drain_restarts_the_countdown() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_idle_timeout(80),
    );
    let connection = connect_fake(&registry, &fake).await;
    let mut seen = connection.subscribe("prompt-busy");

    // Well past the idle timeout with a queue entry: the pod stays.
    tokio::time::sleep(Duration::from_millis(240)).await;
    assert!(connection.is_active(), "busy pod must not idle out");

    fake.send_text(json!({"type": "execution_success", "data": {"prompt_id": "prompt-busy"}}));
    assert_eq!(
        next_event(&mut seen).await,
        PodEvent::new("execution_success", json!({"prompt_id": "prompt-busy"}))
    );
    // The drained queue restarts the countdown -> terminal prompt_error with
    // the exact origin-formatted idle reason.
    assert_eq!(
        next_event(&mut seen).await,
        PodEvent::new(
            "prompt_error",
            json!({"error": "Pod idle — no queued prompts for 0s (COMFY_DASHBOARD_POD_IDLE_TIMEOUT_MS)"})
        )
    );
    wait_for(|| registry.list().is_empty(), "idle deregistration").await;
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn non_positive_idle_timeout_disables_termination_and_close_all_is_quiet() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_idle_timeout(0),
    );
    let connection = connect_fake(&registry, &fake).await;
    let mut seen = connection.subscribe("prompt-quiet");

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(connection.is_active(), "idle termination is disabled");

    // Server-level teardown is NOT a pod failure: no event reaches the
    // subscriber, but the registry empties.
    registry.close_all();
    assert!(registry.list().is_empty());
    expect_no_event(&mut seen).await;
}

// ── Real HTTP+WS tests: submission / ack loss ────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn submit_binds_the_shared_client_id_and_forwards_envelope_fields() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "prompt-001", "number": 5, "node_errors": {}}),
    });

    let payload = PromptPayload::new(json!({"3": {"class_type": "KSampler", "inputs": {}}}))
        .with_extra_data(json!({"workflow_id": "wf", "generation_id": "gen"}))
        .with_front(true)
        .with_number(json!(3));
    let submission = connection
        .submit_prompt(payload, Some("Bearer secret"))
        .await
        .expect("submission");
    assert_eq!(submission.response.status, StatusCode::OK);
    assert_eq!(
        submission.response.json(),
        Some(json!({"prompt_id": "prompt-001", "number": 5, "node_errors": {}}))
    );
    let ack = submission.ack.expect("ack");
    assert_eq!(ack.prompt_id.as_deref(), Some("prompt-001"));
    assert_eq!(ack.number, Some(5));
    assert_eq!(ack.node_errors_or_empty(), json!({}));

    let requests = fake.prompt_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].authorization.as_deref(), Some("Bearer secret"));
    assert_eq!(
        requests[0].body,
        json!({
            "prompt": {"3": {"class_type": "KSampler", "inputs": {}}},
            "extra_data": {"workflow_id": "wf", "generation_id": "gen"},
            "front": true,
            "number": 3,
            "client_id": connection.client_id(),
        })
    );
    // Still exactly ONE websocket - submission never opens its own.
    assert_eq!(fake.ws_requests(), 1);
    assert_eq!(registry.list()[0].prompts, 1);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_non_success_submission_relays_the_body_and_releases_pending() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Text {
        status: 400,
        body: "{\"error\":\"Prompt has no outputs\"}".to_string(),
    });

    let submission = connection
        .submit_prompt(PromptPayload::new(json!({})), None)
        .await
        .expect("relayed");
    assert_eq!(submission.response.status, StatusCode::BAD_REQUEST);
    assert_eq!(
        submission.response.json(),
        Some(json!({"error": "Prompt has no outputs"}))
    );
    assert!(submission.ack.is_none());
    assert_eq!(registry.list()[0].prompts, 0);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reliable_submission_resubmits_until_the_pod_accepts() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_recovery(20, 5, 200)
            .with_submit_retry(2_000, 10),
    );
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Status(500));
    fake.push_prompt_reply(FakeReply::Text {
        status: 502,
        body: "bad gateway".to_string(),
    });
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "prompt-ok", "number": 2, "node_errors": {}}),
    });

    let outcome = connection
        .submit_prompt_reliably(
            PromptPayload::new(json!({})),
            None,
            &PodPromptRecoveryMatch::new("wf-1", "gen-1"),
            |_| {},
        )
        .await;
    assert_eq!(
        outcome,
        SubmitOutcome::Accepted {
            ack: PromptAck {
                prompt_id: Some("prompt-ok".to_string()),
                number: Some(2),
                node_errors: Some(json!({})),
                raw: json!({"prompt_id": "prompt-ok", "number": 2, "node_errors": {}}),
            },
            recovered: false,
            attempts: 3,
        }
    );
    assert_eq!(fake.prompt_requests().len(), 3);
    // Probes ran between retries (queue + history each cycle).
    let requests = fake.http_requests();
    assert!(
        requests
            .iter()
            .filter(|entry| entry.as_str() == "GET /queue")
            .count()
            >= 2
    );
    assert_eq!(registry.list()[0].prompts, 1);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reliable_submission_recovers_a_dispatched_prompt_instead_of_double_queueing() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_recovery(20, 5, 200)
            .with_submit_retry(2_000, 10),
    );
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Status(500));
    fake.set_queue(json!({
        "queue_running": [
            // [number, prompt_id, prompt, extra_data, outputs_to_execute]
            [4, "prompt-live", {}, {"workflow_id": "wf-1", "generation_id": "gen-1"}, null],
            [5, "prompt-other", {}, {"workflow_id": "wf-1", "generation_id": "gen-x"}, null],
        ],
        "queue_pending": []
    }));

    let outcome = connection
        .submit_prompt_reliably(
            PromptPayload::new(json!({})),
            None,
            &PodPromptRecoveryMatch::new("wf-1", "gen-1"),
            |_| {},
        )
        .await;
    assert_eq!(
        outcome,
        SubmitOutcome::Accepted {
            ack: PromptAck::recovered("prompt-live"),
            recovered: true,
            attempts: 1,
        }
    );
    // The failed attempt actually dispatched: it was NEVER re-submitted.
    assert_eq!(fake.prompt_requests().len(), 1);

    // The recovered queue number + ids are lifted into the queue entry that
    // the caller's subscribe creates.
    let _subscription = connection.subscribe("prompt-live");
    assert_eq!(
        snapshot_json(&registry.list()[0]),
        json!({
            "pod_url": fake.base().as_str(),
            "client_id": connection.client_id(),
            "active": true,
            "prompts": 1,
            "queue": [{
                "prompt_id": "prompt-live",
                "number": 4,
                "status": "queued",
                "workflow_id": "wf-1",
                "generation_id": "gen-1",
                "queuedAt": FIXED_NOW,
                "startedAt": null,
            }],
            "connectedAt": FIXED_NOW,
        })
    );
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reliable_submission_finds_a_finished_prompt_in_history() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_recovery(20, 5, 200)
            .with_submit_retry(2_000, 10),
    );
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Status(500));
    fake.set_history(json!({
        "prompt-done": {
            "prompt": [1, "prompt-done", {}, {"workflow_id": "wf-1", "generation_id": "gen-1"}, null],
            "outputs": {},
            "status": {"completed": true}
        }
    }));

    let outcome = connection
        .submit_prompt_reliably(
            PromptPayload::new(json!({})),
            None,
            &PodPromptRecoveryMatch::new("wf-1", "gen-1"),
            |_| {},
        )
        .await;
    assert_eq!(
        outcome,
        SubmitOutcome::Accepted {
            ack: PromptAck::recovered("prompt-done"),
            recovered: true,
            attempts: 1,
        }
    );
    assert_eq!(fake.prompt_requests().len(), 1);
    let requests = fake.http_requests();
    assert!(requests.contains(&"GET /queue".to_string()));
    assert!(requests.contains(&"GET /history?max_items=64".to_string()));
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reliable_submission_relays_4xx_without_probing_or_retrying() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_recovery(20, 5, 200)
            .with_submit_retry(2_000, 10),
    );
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Text {
        status: 400,
        body: "{\"error\":\"Prompt has no outputs\"}".to_string(),
    });

    let outcome = connection
        .submit_prompt_reliably(
            PromptPayload::new(json!({})),
            None,
            &PodPromptRecoveryMatch::new("wf-1", "gen-1"),
            |_| {},
        )
        .await;
    assert_eq!(
        outcome,
        SubmitOutcome::Rejected {
            response: PodHttpResponse {
                status: StatusCode::BAD_REQUEST,
                body: Bytes::from_static(b"{\"error\":\"Prompt has no outputs\"}"),
            },
            attempts: 1,
        }
    );
    assert_eq!(fake.prompt_requests().len(), 1);
    // ONLY the prompt POST: no /queue, no /history.
    assert_eq!(fake.http_requests(), vec!["POST /prompt".to_string()]);
    assert_eq!(registry.list()[0].prompts, 0);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reliable_submission_gives_up_and_releases_every_pending_hold() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_recovery(15, 5, 200)
            .with_submit_retry(120, 10),
    );
    let connection = connect_fake(&registry, &fake).await;
    // Every submission is a retryable 5xx; nothing is ever on the pod.
    for _ in 0..20 {
        fake.push_prompt_reply(FakeReply::Status(500));
    }

    let attempts = std::sync::Arc::new(Mutex::new(Vec::<String>::new()));
    let attempts_for_log = Arc::clone(&attempts);
    let outcome = connection
        .submit_prompt_reliably(
            PromptPayload::new(json!({})),
            None,
            &PodPromptRecoveryMatch::new("wf-1", "gen-1"),
            move |line| {
                attempts_for_log
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .push(line.to_string())
            },
        )
        .await;

    let SubmitOutcome::GaveUp {
        message,
        attempts: made,
    } = outcome
    else {
        panic!("expected gave-up, got {outcome:?}");
    };
    assert!(message.contains("never accepted"), "{message}");
    assert!(message.contains("pod returned HTTP 500"), "{message}");
    assert!(made >= 2, "the failure path retried at least once");
    let requests = fake.prompt_requests().len();
    assert_eq!(requests, made, "one POST per attempt");
    // The failed recovery holds were released: the count is honest.
    assert_eq!(registry.list()[0].prompts, 0);
    // The .log trail reports every failed attempt.
    let lines = attempts.lock().unwrap();
    assert_eq!(lines.len(), made);
    assert_eq!(
        lines[0],
        "Submission attempt 1 failed (pod returned HTTP 500) — probing the pod's queue/history before re-submitting"
    );
    drop(lines);
    registry.close_all();
}

#[test]
fn prompt_ack_null_node_errors_are_the_empty_object() {
    // `node_errors ?? {}`: a missing OR explicit null becomes `{}`; any actual
    // value (object or otherwise) is preserved verbatim.
    let missing = PromptAck::from_value(json!({"prompt_id": "p-missing", "number": 1}));
    assert_eq!(missing.node_errors, None);
    assert_eq!(missing.node_errors_or_empty(), json!({}));

    let null = PromptAck::from_value(json!({
        "prompt_id": "p-null",
        "number": 2,
        "node_errors": null,
    }));
    assert_eq!(null.node_errors, Some(Value::Null));
    assert_eq!(null.node_errors_or_empty(), json!({}));

    let object = json!({"3": {"errors": ["value not in list"]}});
    let with_object = PromptAck::from_value(json!({"node_errors": object.clone()}));
    assert_eq!(with_object.node_errors_or_empty(), object);

    let array = json!([{"node": "3"}]);
    let with_array = PromptAck::from_value(json!({"node_errors": array.clone()}));
    assert_eq!(with_array.node_errors_or_empty(), array);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_submission_future_releases_its_pending_hold() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            // No background idle timer: the final verdict is driven below so
            // the "idle can arm again" assertion has no timing race.
            .with_idle_timeout(0),
    );
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Hang);

    // Run the real ONE-attempt submission against a request the fake never
    // answers, then abort it exactly like a disconnected client / shutdown.
    let submission = tokio::spawn({
        let connection = connection.clone();
        async move {
            connection
                .submit_prompt(PromptPayload::new(json!({})), None)
                .await
        }
    });
    wait_for(
        || fake.prompt_requests().len() == 1,
        "the fake accepted the POST /prompt",
    )
    .await;
    assert_eq!(registry.list()[0].prompts, 1);

    submission.abort();
    assert!(
        submission.await.expect_err("aborted").is_cancelled(),
        "the submission task must be cancelled"
    );

    // Drop released the count: no prompts, no queue entry / stashed metadata.
    wait_for(
        || registry.list()[0].prompts == 0,
        "cancelled submission released its pending hold",
    )
    .await;
    let snapshot = connection.snapshot().expect("pod still registered");
    assert_eq!(snapshot.prompts, 0);
    assert!(snapshot.queue.is_empty());

    // The countdown can take the now-truly-idle pod (the leak this guards).
    let epoch = connection.idle_epoch_for_test();
    assert!(connection.terminate_if_idle_for_test(epoch, "Pod idle — cancelled submission"));
    assert!(connection.is_closed());
    assert!(registry.list().is_empty());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_recovery_future_releases_its_pending_hold() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            // A long window and per-probe timeout: the fake hangs /queue, so
            // only the abort can end the probe.
            .with_recovery(60_000, 5, 60_000)
            .with_idle_timeout(0),
    );
    let connection = connect_fake(&registry, &fake).await;
    fake.set_queue_hang(true);

    let recovery = tokio::spawn({
        let connection = connection.clone();
        async move {
            connection
                .recover_prompt_id(
                    &PodPromptRecoveryMatch::new("wf-cancel", "gen-cancel"),
                    None,
                )
                .await
        }
    });
    wait_for(
        || {
            fake.http_requests()
                .iter()
                .any(|entry| entry == "GET /queue")
        },
        "the recovery probe reached /queue",
    )
    .await;
    assert_eq!(registry.list()[0].prompts, 1);

    recovery.abort();
    assert!(
        recovery.await.expect_err("aborted").is_cancelled(),
        "the recovery task must be cancelled"
    );
    wait_for(
        || registry.list()[0].prompts == 0,
        "cancelled recovery released its pending hold",
    )
    .await;
    let snapshot = connection.snapshot().expect("pod still registered");
    assert_eq!(snapshot.prompts, 0);
    assert!(snapshot.queue.is_empty());

    let epoch = connection.idle_epoch_for_test();
    assert!(connection.terminate_if_idle_for_test(epoch, "Pod idle — cancelled recovery"));
    assert!(connection.is_closed());
    assert!(registry.list().is_empty());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelled_reliable_retry_loop_does_not_accumulate_pending_holds() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_recovery(10, 5, 100)
            // A long retry budget leaves the loop sleeping after attempt 1;
            // the test aborts exactly there.
            .with_submit_retry(60_000, 60_000)
            .with_idle_timeout(0),
    );
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Status(500));

    let reliable = tokio::spawn({
        let connection = connection.clone();
        async move {
            connection
                .submit_prompt_reliably(
                    PromptPayload::new(json!({})),
                    None,
                    &PodPromptRecoveryMatch::new("wf-loop", "gen-loop"),
                    |_| {},
                )
                .await
        }
    });
    // Wait until the failed attempt and its recovery probe both completed and
    // the loop is sleeping: every hold from that attempt is already released.
    wait_for(
        || {
            fake.http_requests()
                .iter()
                .any(|entry| entry == "GET /history?max_items=64")
        },
        "the retry loop probed /queue and /history",
    )
    .await;
    wait_for(
        || registry.list()[0].prompts == 0,
        "failed attempt + recovery released their holds",
    )
    .await;
    assert_eq!(fake.prompt_requests().len(), 1);

    reliable.abort();
    assert!(
        reliable.await.expect_err("aborted").is_cancelled(),
        "the retry loop must be cancelled"
    );
    // The cancellation happened while sleeping, so no guard exists to leak.
    assert_eq!(registry.list()[0].prompts, 0);
    let snapshot = connection.snapshot().expect("pod still registered");
    assert!(snapshot.queue.is_empty());

    let epoch = connection.idle_epoch_for_test();
    assert!(connection.terminate_if_idle_for_test(epoch, "Pod idle — cancelled retry loop"));
    assert!(connection.is_closed());
    assert!(registry.list().is_empty());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_guard_drop_releases_the_hold_and_its_stashed_metadata() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_idle_timeout(0),
    );
    let connection = connect_fake(&registry, &fake).await;

    // Drop path: the held count AND the metadata stashed for its later
    // subscribe are both released exactly once.
    connection.pending_begin();
    connection.stash_submission_meta(
        "guard-drop".to_string(),
        SubmissionMeta {
            number: Some(7),
            workflow_id: Some("wf-guard".to_string()),
            generation_id: Some("gen-guard".to_string()),
        },
    );
    assert_eq!(registry.list()[0].prompts, 1);
    assert_eq!(connection.submission_meta_len_for_test(), 1);
    drop(PendingSubmissionGuard::adopt(
        &connection,
        Some("guard-drop".to_string()),
    ));
    assert_eq!(registry.list()[0].prompts, 0);
    assert_eq!(connection.submission_meta_len_for_test(), 0);
    assert!(connection.snapshot().expect("pod").queue.is_empty());

    // Disarm path: ownership transfers to `subscribe`, which consumes the
    // count and lifts the metadata into the queue entry.
    connection.pending_begin();
    connection.stash_submission_meta(
        "guard-transfer".to_string(),
        SubmissionMeta {
            number: Some(9),
            workflow_id: None,
            generation_id: None,
        },
    );
    {
        let mut guard =
            PendingSubmissionGuard::adopt(&connection, Some("guard-transfer".to_string()));
        guard.disarm();
    }
    assert_eq!(registry.list()[0].prompts, 1);
    assert_eq!(connection.submission_meta_len_for_test(), 1);
    let subscription = connection.subscribe("guard-transfer");
    assert_eq!(registry.list()[0].prompts, 1);
    assert_eq!(connection.submission_meta_len_for_test(), 0);
    let snapshot = connection.snapshot().expect("pod");
    assert_eq!(snapshot.queue.len(), 1);
    assert_eq!(snapshot.queue[0].prompt_id, "guard-transfer");
    assert_eq!(snapshot.queue[0].number, Some(9));
    drop(subscription);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_submissions_stay_isolated_on_the_shared_socket() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "prompt-a", "number": 1, "node_errors": {}}),
    });
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "prompt-b", "number": 2, "node_errors": {}}),
    });

    let payload_a = PromptPayload::new(json!({"a": 1}))
        .with_extra_data(json!({"workflow_id": "wf-a", "generation_id": "gen-a"}));
    let payload_b = PromptPayload::new(json!({"b": 2}))
        .with_extra_data(json!({"workflow_id": "wf-b", "generation_id": "gen-b"}));
    let (submission_a, submission_b) = tokio::join!(
        connection.submit_prompt(payload_a, None),
        connection.submit_prompt(payload_b, None)
    );
    // The two HTTP POSTs race at the fake; which ack each request receives is
    // not part of the contract. The SET of accepted prompt ids is.
    let mut ack_ids = vec![
        submission_a
            .expect("a accepted")
            .ack
            .unwrap()
            .prompt_id
            .unwrap(),
        submission_b
            .expect("b accepted")
            .ack
            .unwrap()
            .prompt_id
            .unwrap(),
    ];
    ack_ids.sort();
    assert_eq!(
        ack_ids,
        vec!["prompt-a".to_string(), "prompt-b".to_string()]
    );

    let mut seen_a = connection.subscribe("prompt-a");
    let mut seen_b = connection.subscribe("prompt-b");
    let queue = registry.list()[0].queue.clone();
    assert_eq!(queue.len(), 2);
    assert_eq!(queue[0].prompt_id, "prompt-a");
    assert_eq!(queue[1].prompt_id, "prompt-b");

    // Interleaved events never cross the prompt boundary; broadcasts reach both.
    fake.send_text(json!({"type": "progress", "data": {"value": 1, "prompt_id": "prompt-a"}}));
    fake.send_text(json!({"type": "progress", "data": {"value": 2, "prompt_id": "prompt-b"}}));
    fake.send_text(json!({"type": "status", "data": {"busy": true}}));
    assert_eq!(
        next_event(&mut seen_a).await,
        PodEvent::new("progress", json!({"value": 1, "prompt_id": "prompt-a"}))
    );
    assert_eq!(
        next_event(&mut seen_a).await,
        PodEvent::new("status", json!({"busy": true}))
    );
    assert_eq!(
        next_event(&mut seen_b).await,
        PodEvent::new("progress", json!({"value": 2, "prompt_id": "prompt-b"}))
    );
    assert_eq!(
        next_event(&mut seen_b).await,
        PodEvent::new("status", json!({"busy": true}))
    );

    // prompt-a finishes first; prompt-b's entry is untouched.
    fake.send_text(json!({"type": "execution_success", "data": {"prompt_id": "prompt-a"}}));
    assert_eq!(
        next_event(&mut seen_a).await,
        PodEvent::new("execution_success", json!({"prompt_id": "prompt-a"}))
    );
    wait_for(
        || registry.list()[0].prompts == 1,
        "one queue entry drained",
    )
    .await;
    assert_eq!(registry.list()[0].queue[0].prompt_id, "prompt-b");

    fake.send_text(json!({"type": "execution_error", "data": {"prompt_id": "prompt-b"}}));
    assert_eq!(
        next_event(&mut seen_b).await,
        PodEvent::new("execution_error", json!({"prompt_id": "prompt-b"}))
    );
    wait_for(|| registry.list()[0].prompts == 0, "queue drained").await;
    registry.close_all();
}

// ── Real HTTP tests: spawner selection / health ──────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn request_spawn_manual_redirect_location_and_name() {
    let fake = FakeComfy::start().await;
    fake.set_spawn_default_location(Some(fake.base().as_str().to_string()));
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("client");

    let location = request_spawn(&http, &fake.url("spawn"), None)
        .await
        .expect("redirect");
    assert_eq!(location, fake.base().as_str());
    assert_eq!(fake.http_requests(), vec!["GET /spawn".to_string()]);

    let location = request_spawn(&http, &fake.url("spawn"), Some("dev machine"))
        .await
        .expect("redirect with name");
    assert_eq!(location, fake.base().as_str());
    assert_eq!(
        fake.http_requests(),
        vec![
            "GET /spawn".to_string(),
            "GET /spawn?name=dev+machine".to_string()
        ]
    );

    // URLSearchParams.set semantics: replace an existing `name`, keep others.
    let with_existing = format!("{}?name=old&x=1", fake.url("spawn"));
    request_spawn(&http, &with_existing, Some("new"))
        .await
        .expect("redirect replacing name");
    assert_eq!(
        fake.http_requests().last().map(String::as_str),
        Some("GET /spawn?x=1&name=new")
    );

    // 301 is accepted too; 302 without Location / other statuses are errors.
    fake.set_spawn_reply(
        "/spawn-ok",
        FakeReply::Redirect {
            status: 301,
            location: Some(fake.base().as_str().to_string()),
        },
    );
    assert_eq!(
        request_spawn(&http, &fake.url("spawn-ok"), None)
            .await
            .unwrap(),
        fake.base().as_str()
    );
    fake.set_spawn_reply(
        "/spawn-fail",
        FakeReply::Redirect {
            status: 302,
            location: None,
        },
    );
    assert_eq!(
        request_spawn(&http, &fake.url("spawn-fail"), None)
            .await
            .unwrap_err(),
        RequestSpawnError::RedirectWithoutLocation(302)
    );
    fake.set_spawn_reply(
        "/spawn-fail",
        FakeReply::Text {
            status: 500,
            body: "out of capacity".to_string(),
        },
    );
    assert_eq!(
        request_spawn(&http, &fake.url("spawn-fail"), None)
            .await
            .unwrap_err()
            .to_string(),
        "Spawner returned HTTP 500 (expected 302 redirect): out of capacity"
    );
    assert_eq!(
        request_spawn(&http, "not a url", None).await.unwrap_err(),
        RequestSpawnError::InvalidUrl("not a url".to_string())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawn_from_candidates_falls_through_in_order_and_records_attempts() {
    let fake = FakeComfy::start().await;
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("client");
    fake.set_spawn_reply(
        "/spawn-fail",
        FakeReply::Text {
            status: 503,
            body: "overloaded".to_string(),
        },
    );
    fake.set_spawn_reply(
        "/spawn-ok",
        FakeReply::Redirect {
            status: 302,
            location: Some(fake.base().as_str().to_string()),
        },
    );
    let candidates = vec![
        SpawnCandidate {
            server: "first".to_string(),
            url: fake.url("spawn-fail"),
        },
        SpawnCandidate {
            server: "second".to_string(),
            url: fake.url("spawn-ok"),
        },
    ];

    let result = spawn_from_candidates(&http, &candidates, None).await;
    assert_eq!(
        result,
        SpawnResult {
            location: Some(fake.base().as_str().to_string()),
            server: Some("second".to_string()),
            attempts: vec![SpawnAttempt {
                server: "first".to_string(),
                error: "Spawner returned HTTP 503 (expected 302 redirect): overloaded".to_string(),
            }],
        }
    );

    // Exhaustion keeps every attempt in order.
    let candidates = vec![
        SpawnCandidate {
            server: "first".to_string(),
            url: fake.url("spawn-fail"),
        },
        SpawnCandidate {
            server: "second".to_string(),
            url: fake.url("spawn-fail"),
        },
    ];
    let result = spawn_from_candidates(&http, &candidates, None).await;
    assert_eq!(result.location, None);
    assert_eq!(result.server, None);
    assert_eq!(
        result.attempts,
        vec![
            SpawnAttempt {
                server: "first".to_string(),
                error: "Spawner returned HTTP 503 (expected 302 redirect): overloaded".to_string(),
            },
            SpawnAttempt {
                server: "second".to_string(),
                error: "Spawner returned HTTP 503 (expected 302 redirect): overloaded".to_string(),
            },
        ]
    );
    assert_eq!(
        fake.http_requests(),
        vec![
            "GET /spawn-fail".to_string(),
            "GET /spawn-ok".to_string(),
            "GET /spawn-fail".to_string(),
            "GET /spawn-fail".to_string(),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_spawn_validates_gpus_and_holds_the_socket() {
    let fake = FakeComfy::start().await;
    fake.set_spawn_default_location(Some(fake.base().as_str().to_string()));
    let spawners = SpawnerRegistry::new([
        (
            "6000".to_string(),
            vec![("only".to_string(), fake.url("spawn"))],
        ),
        (
            "4090".to_string(),
            vec![("first".to_string(), fake.url("spawn-fail"))],
        ),
    ]);
    let registry = PodRegistry::with_options(PodRegistryOptions {
        spawners,
        timings: CloudTimings::production_defaults().with_connect(2_000, 25),
        spawner_url_override: None,
        connector: None,
        clock: Some(Arc::new(FixedClock(FIXED_NOW))),
    });
    assert_eq!(
        registry.available_gpus(),
        vec!["6000".to_string(), "4090".to_string()]
    );

    // Missing gpu -> typed 400 kind + the ordered GPU list; nothing contacted.
    let error = registry
        .spawn(SpawnOptions::default())
        .await
        .expect_err("missing gpu");
    assert_eq!(error.kind, SpawnErrorKind::MissingGpu);
    assert_eq!(
        error.message,
        "Missing gpu — specify which GPU to spawn the pod on"
    );
    assert_eq!(
        error.available_gpus,
        vec!["6000".to_string(), "4090".to_string()]
    );
    assert!(error.attempts.is_empty());
    assert!(fake.http_requests().is_empty());

    // Unknown gpu.
    let error = registry
        .spawn(SpawnOptions {
            gpu: Some("NO-SUCH-GPU".to_string()),
            ..SpawnOptions::default()
        })
        .await
        .expect_err("unknown gpu");
    assert_eq!(error.kind, SpawnErrorKind::UnknownGpu);
    assert_eq!(error.message, "Unknown gpu: NO-SUCH-GPU");

    // Spawn through the GPU's chain; the connection is already held.
    let spawned = registry
        .spawn(SpawnOptions {
            gpu: Some("6000".to_string()),
            name: Some("dev pod".to_string()),
            spawner_url: None,
        })
        .await
        .expect("spawn");
    assert_eq!(spawned.location, fake.base().as_str());
    assert_eq!(spawned.server.as_deref(), Some("only"));
    assert_eq!(spawned.gpu.as_deref(), Some("6000"));
    assert!(spawned.attempts.is_empty());
    assert!(spawned.connection.is_active());
    assert_eq!(fake.ws_requests(), 1);
    // The pod name reached the spawner as ?name= (space encoded as +).
    assert_eq!(
        fake.http_requests().last().map(String::as_str),
        Some("GET /spawn?name=dev+pod")
    );
    assert_eq!(
        snapshot_json(&registry.list()[0]),
        json!({
            "pod_url": fake.base().as_str(),
            "gpu": "6000",
            "name": "dev pod",
            "client_id": spawned.connection.client_id(),
            "active": true,
            "prompts": 0,
            "queue": [],
            "connectedAt": FIXED_NOW,
        })
    );

    // Every spawner failing -> typed 503 with the ordered attempts trail.
    fake.set_spawn_reply("/spawn-fail", FakeReply::Status(404));
    let error = registry
        .spawn(SpawnOptions {
            gpu: Some("4090".to_string()),
            ..SpawnOptions::default()
        })
        .await
        .expect_err("all failed");
    assert_eq!(error.kind, SpawnErrorKind::SpawnFailed);
    assert_eq!(
        error.message,
        "No server available to spawn gpu=4090 — every spawner failed"
    );
    assert_eq!(
        error.attempts,
        vec![SpawnAttempt {
            server: "first".to_string(),
            error: "Spawner returned HTTP 404 (expected 302 redirect)".to_string(),
        }]
    );
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_spawn_override_and_socket_refusal_register_nothing() {
    let fake = FakeComfy::start().await;
    fake.set_spawn_default_location(Some(fake.base().as_str().to_string()));
    let registry = PodRegistry::with_options(PodRegistryOptions {
        spawners: SpawnerRegistry::default(),
        timings: CloudTimings::production_defaults().with_connect(150, 20),
        spawner_url_override: None,
        connector: None,
        clock: Some(Arc::new(FixedClock(FIXED_NOW))),
    });

    // A fresh pod that refuses its websocket is NOT handed out.
    fake.set_refuse_ws(true);
    let error = registry
        .spawn(SpawnOptions {
            spawner_url: Some(fake.url("spawn")),
            ..SpawnOptions::default()
        })
        .await
        .expect_err("socket refused");
    assert_eq!(error.kind, SpawnErrorKind::SocketRefused);
    assert!(
        error
            .message
            .starts_with("Spawned pod refused the direct ComfyUI websocket: "),
        "{}",
        error.message
    );
    assert_eq!(error.attempts.len(), 0);
    assert_eq!(error.location.as_deref(), Some(fake.base().as_str()));
    assert!(registry.list().is_empty());

    // The same override succeeds once the pod's socket answers; the server
    // name echoes "override" and `gpu` is absent.
    fake.set_refuse_ws(false);
    let spawned = registry
        .spawn(SpawnOptions {
            spawner_url: Some(fake.url("spawn")),
            ..SpawnOptions::default()
        })
        .await
        .expect("override spawn");
    assert_eq!(spawned.server.as_deref(), Some(SPAWNER_OVERRIDE_NAME));
    assert_eq!(spawned.gpu, None);
    assert_eq!(
        snapshot_json(&registry.list()[0]),
        json!({
            "pod_url": fake.base().as_str(),
            "client_id": spawned.connection.client_id(),
            "active": true,
            "prompts": 0,
            "queue": [],
            "connectedAt": FIXED_NOW,
        })
    );
    registry.close_all();

    // The registry-level operator override is used when a call carries no
    // per-call override or GPU.
    let override_registry = PodRegistry::with_options(PodRegistryOptions {
        spawners: SpawnerRegistry::default(),
        timings: CloudTimings::production_defaults().with_connect(2_000, 25),
        spawner_url_override: Some(fake.url("spawn")),
        connector: None,
        clock: Some(Arc::new(FixedClock(FIXED_NOW))),
    });
    let spawned = override_registry
        .spawn(SpawnOptions::default())
        .await
        .expect("registry override spawn");
    assert_eq!(spawned.server.as_deref(), Some(SPAWNER_OVERRIDE_NAME));
    assert_eq!(spawned.gpu, None);
    override_registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn health_probe_reports_root_and_system_stats_verbatim() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    fake.set_root_status(200);
    let stats = json!({
        "system": {"os": "linux", "comfyui_version": "0.3.40"},
        "devices": [{"name": "RTX", "index": 0}]
    });
    fake.set_system_stats(Some(stats.clone()));

    let document = registry.probe_health(fake.base()).await;
    assert_eq!(
        serde_json::to_value(&document).unwrap(),
        json!({
            "health": {
                "healthy": true,
                "checked": {"http_ok": true, "websocket": true},
                "system_stats": stats,
            },
            "models_dir": "",
            "models": {},
        })
    );
    assert_eq!(
        fake.http_requests(),
        vec!["GET /".to_string(), "GET /system_stats".to_string()]
    );

    // Root failure + stats failure are diagnostics only: healthy stays true.
    fake.set_root_status(500);
    fake.set_system_stats(None);
    let document = registry.probe_health(fake.base()).await;
    assert_eq!(
        serde_json::to_value(&document).unwrap(),
        json!({
            "health": {
                "healthy": true,
                "checked": {"http_ok": false, "websocket": true},
            },
            "models_dir": "",
            "models": {},
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_is_a_pure_registry_snapshot_with_no_pod_contact() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    connect_fake(&registry, &fake).await;
    let http_before = fake.http_requests().len();
    let ws_before = fake.ws_requests();

    let first = registry.list();
    let second = registry.list();
    assert_eq!(first, second);
    assert_eq!(fake.http_requests().len(), http_before);
    assert_eq!(fake.ws_requests(), ws_before);
    registry.close_all();
}

// ── Additional concurrency / lifecycle coverage ──────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reconnect_retains_queue_and_resumes_execution() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_reconnect(2_000, 20),
    );
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "prompt-live", "number": 3, "node_errors": {}}),
    });
    connection
        .submit_prompt(PromptPayload::new(json!({})), None)
        .await
        .expect("submission");
    let mut seen = connection.subscribe("prompt-live");
    assert_eq!(registry.list()[0].queue.len(), 1);

    fake.close_all();
    wait_for_ws(&fake, 2).await;
    // The registry entry, queue and subscription all survived the drop.
    wait_for(
        || {
            registry
                .list()
                .first()
                .map(|pod| pod.active)
                .unwrap_or(false)
        },
        "reconnected active",
    )
    .await;
    assert_eq!(registry.list()[0].queue[0].prompt_id, "prompt-live");
    assert_eq!(registry.list()[0].queue[0].status, PodQueueStatus::Queued);
    assert_eq!(registry.list()[0].prompts, 1);

    fake.send_text(json!({"type": "execution_start", "data": {"prompt_id": "prompt-live"}}));
    assert_eq!(
        next_event(&mut seen).await,
        PodEvent::new("execution_start", json!({"prompt_id": "prompt-live"}))
    );
    assert_eq!(registry.list()[0].queue[0].status, PodQueueStatus::Running);
    fake.send_text(json!({"type": "execution_success", "data": {"prompt_id": "prompt-live"}}));
    assert_eq!(
        next_event(&mut seen).await,
        PodEvent::new("execution_success", json!({"prompt_id": "prompt-live"}))
    );
    wait_for(|| registry.list()[0].prompts == 0, "queue drained").await;
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reconnecting_pod_reports_inactive_and_connect_rides_the_loop_out() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 20)
            .with_reconnect(2_000, 20),
    );
    let connection = connect_fake(&registry, &fake).await;

    // Drop the socket AND refuse re-handshakes so the pod stays mid-reconnect
    // long enough to observe active:false while still registered.
    fake.set_refuse_ws(true);
    fake.close_all();
    wait_for(
        || {
            registry
                .list()
                .first()
                .map(|pod| !pod.active && pod.client_id == connection.client_id())
                .unwrap_or(false)
        },
        "reconnecting snapshot (active:false, registered)",
    )
    .await;
    assert_eq!(registry.list().len(), 1);
    assert_eq!(registry.list()[0].client_id, connection.client_id());

    // A concurrent adapt/status call must ride the reconnect loop out (same
    // connection object + client id), not open a competing socket.
    let flip = async {
        tokio::time::sleep(Duration::from_millis(80)).await;
        fake.set_refuse_ws(false);
    };
    let (resumed, ()) = tokio::join!(registry.connect(fake.base(), None), flip);
    let resumed = resumed.expect("connect rides reconnect out");
    assert_eq!(resumed.id(), connection.id());
    assert!(resumed.is_active());
    assert!(
        fake.ws_client_ids()
            .iter()
            .all(|id| id == connection.client_id())
    );
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_previews_without_attribution_broadcast_to_every_subscriber() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    let mut seen_a = connection.subscribe("prompt-a");
    let mut seen_b = connection.subscribe("prompt-b");

    // No `executing` frame yet: no node/prompt attribution -> broadcast.
    fake.send_binary(preview_frame(2, &[1, 2, 3]));
    let expected = PodEvent::new(
        "imagepreview.update",
        json!({
            "node_id": "",
            "image": format!(
                "data:image/png;base64,{}",
                base64::engine::general_purpose::STANDARD.encode([1u8, 2, 3])
            ),
        }),
    );
    assert_eq!(next_event(&mut seen_a).await, expected);
    assert_eq!(next_event(&mut seen_b).await, expected);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_ack_race_buffer_caps_at_200_events_dropping_the_oldest() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    let mut sentinel = connection.subscribe("sentinel");

    for value in 1..=205 {
        fake.send_text(
            json!({"type": "progress", "data": {"value": value, "prompt_id": "orphan"}}),
        );
    }
    // Arrival-ordered routing: once the sentinel broadcast lands, every
    // orphan frame above has been buffered.
    fake.send_text(json!({"type": "status", "data": {"drained": true}}));
    assert_eq!(
        next_event(&mut sentinel).await,
        PodEvent::new("status", json!({"drained": true}))
    );

    let mut orphan = connection.subscribe("orphan");
    let mut values = Vec::new();
    for _ in 0..MAX_BUFFERED_EVENTS_PER_PROMPT {
        let event = next_event(&mut orphan).await;
        values.push(event.data.get("value").and_then(Value::as_i64).unwrap());
    }
    // Exactly 200 survive: the oldest five (1..=5) were dropped.
    assert_eq!(values.len(), 200);
    assert_eq!(values.first(), Some(&6));
    assert_eq!(values.last(), Some(&205));
    expect_no_event(&mut orphan).await;
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn heartbeat_pings_keep_a_quiet_pod_connected() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_heartbeat(15)
            .with_idle_timeout(0),
    );
    let connection = connect_fake(&registry, &fake).await;

    // Several ping writes cross a real websocket; none may disturb the pod.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(connection.is_active());
    assert!(!connection.is_reconnecting());
    assert_eq!(fake.ws_requests(), 1);
    assert_eq!(registry.list().len(), 1);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_2xx_non_json_ack_is_an_error_and_releases_pending() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    fake.push_prompt_reply(FakeReply::Text {
        status: 200,
        body: "not json".to_string(),
    });

    let error = connection
        .submit_prompt(PromptPayload::new(json!({})), None)
        .await
        .expect_err("malformed ack");
    assert_eq!(error, PodSubmissionError::MalformedAck { status: 200 });
    assert_eq!(registry.list()[0].prompts, 0);
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reliable_submission_on_a_terminated_pod_fails_fast_as_unreachable() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(CloudTimings::production_defaults().with_connect(2_000, 25));
    let connection = connect_fake(&registry, &fake).await;
    connection.terminate("pod died before the retry started");

    let outcome = connection
        .submit_prompt_reliably(
            PromptPayload::new(json!({})),
            None,
            &PodPromptRecoveryMatch::new("wf-1", "gen-1"),
            |_| {},
        )
        .await;
    let SubmitOutcome::GaveUp { message, attempts } = outcome else {
        panic!("expected gave-up, got {outcome:?}");
    };
    assert_eq!(attempts, 0);
    assert!(message.contains("unreachable"), "{message}");
    assert!(message.contains("pod died before the retry started") || message.contains("closed"));
    assert!(fake.prompt_requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pending_submissions_suspend_idle_termination() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_idle_timeout(50),
    );
    let connection = connect_fake(&registry, &fake).await;

    // A pending submission (the window between POST /prompt and subscribe)
    // is not idle time.
    connection.pending_begin();
    tokio::time::sleep(Duration::from_millis(180)).await;
    assert!(connection.is_active(), "pending hold must suspend idle");

    connection.pending_release(None);
    wait_for(
        || registry.list().is_empty(),
        "idle termination after release",
    )
    .await;
    registry.close_all();
}

// ── Regression: per-subscriber backpressure isolation ────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_subscriber_is_closed_without_stalling_the_shared_pod_reader() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_idle_timeout(0),
    );
    let connection = connect_fake(&registry, &fake).await;
    let mut stalled = connection.subscribe("prompt-stalled");
    let mut healthy = connection.subscribe("prompt-healthy");
    assert_eq!(connection.subscriber_count_for_test(), 2);
    assert_eq!(registry.list()[0].prompts, 2);

    // Fill ONLY the stalled subscription to its bounded capacity (the 200-event
    // ack-race buffer + 64 headroom); this consumer never reads, so every
    // queued event stays queued.
    for value in 0..SUBSCRIBER_CAPACITY_FOR_TEST {
        fake.send_text(
            json!({"type": "progress", "data": {"value": value, "prompt_id": "prompt-stalled"}}),
        );
    }
    // One event beyond capacity: the old `tx.send(...).await` router parked the
    // pod's SOLE reader here forever, freezing every prompt on the pod. The
    // bounded design must instead close only this subscription.
    fake.send_text(json!({
        "type": "progress",
        "data": {"value": SUBSCRIBER_CAPACITY_FOR_TEST, "prompt_id": "prompt-stalled"},
    }));
    wait_for(
        || connection.subscriber_count_for_test() == 1,
        "stalled subscription removal",
    )
    .await;

    // Route-level removal is NOT pod completion: the shared queue still carries
    // both prompts until the pod itself sends their terminal events.
    assert_eq!(registry.list()[0].prompts, 2);
    assert_eq!(
        registry.list()[0]
            .queue
            .iter()
            .map(|entry| entry.prompt_id.as_str())
            .collect::<Vec<_>>(),
        vec!["prompt-stalled", "prompt-healthy"]
    );

    // The closed stream drains exactly the events that were accepted, then ends
    // locally: the tracking consumer synthesizes its failure on stream end and
    // the direct NDJSON response simply finishes.
    let mut drained = 0usize;
    loop {
        match stalled.try_recv() {
            Ok(event) => {
                assert_eq!(event.kind, "progress");
                assert_eq!(
                    event.data,
                    json!({"value": drained, "prompt_id": "prompt-stalled"})
                );
                drained += 1;
            }
            Err(mpsc::error::TryRecvError::Disconnected) => break,
            Err(mpsc::error::TryRecvError::Empty) => {
                panic!("stalled stream must be closed, not open/idle")
            }
        }
    }
    assert_eq!(drained, SUBSCRIBER_CAPACITY_FOR_TEST);

    // Many subsequent text AND binary broadcasts keep reaching the healthy peer
    // in arrival order. Under the old await-based router none of these would
    // arrive after the stalled channel filled.
    for sequence in 0..20 {
        fake.send_text(json!({"type": "status", "data": {"sequence": sequence}}));
    }
    for index in 0..5u8 {
        fake.send_binary(preview_frame(PREVIEW_IMAGE_PNG, &[index]));
    }
    for sequence in 0..20 {
        assert_eq!(
            next_event(&mut healthy).await,
            PodEvent::new("status", json!({"sequence": sequence}))
        );
    }
    for index in 0..5u8 {
        assert_eq!(
            next_event(&mut healthy).await,
            PodEvent::new(
                "imagepreview.update",
                json!({
                    "node_id": "",
                    "image": format!(
                        "data:image/png;base64,{}",
                        base64::engine::general_purpose::STANDARD.encode([index])
                    ),
                })
            )
        );
    }
    expect_no_event(&mut healthy).await;

    // The pod's execution still owns the stalled prompt's queue entry: it flips
    // to running and only the POD's terminal removes it.
    fake.send_text(json!({"type": "execution_start", "data": {"prompt_id": "prompt-stalled"}}));
    wait_for(
        || registry.list()[0].queue[0].status == PodQueueStatus::Running,
        "stalled prompt execution_start",
    )
    .await;
    assert_eq!(registry.list()[0].prompts, 2);
    fake.send_text(json!({"type": "execution_success", "data": {"prompt_id": "prompt-stalled"}}));
    wait_for(
        || registry.list()[0].prompts == 1,
        "stalled prompt terminal",
    )
    .await;
    assert_eq!(
        registry.list()[0]
            .queue
            .iter()
            .map(|entry| entry.prompt_id.as_str())
            .collect::<Vec<_>>(),
        vec!["prompt-healthy"]
    );
    registry.close_all();
}

// ── Regression: idle check -> terminate race ─────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_final_transition_revalidates_a_stale_epoch_and_rearms_after_work() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_idle_timeout(400),
    );
    let connection = connect_fake(&registry, &fake).await;

    // Model the real race deterministically: the timer snapshotted this epoch
    // when it armed, then work arrived before the final transition acquired the
    // state lock. `terminate_if_idle_for_test` is the exact function `run_idle`
    // invokes at its fire branch.
    let stale_epoch = connection.idle_epoch_for_test();
    let mut seen = connection.subscribe("prompt-race");
    assert_ne!(connection.idle_epoch_for_test(), stale_epoch);

    // A transition decided from the stale snapshot must abort, leaving the
    // newly queued prompt alive...
    assert!(!connection.terminate_if_idle_for_test(stale_epoch, "stale idle verdict"));
    assert!(!connection.is_closed());
    assert!(connection.is_active());
    // ...and even the CURRENT epoch cannot idle out while the queue is
    // non-empty: the final guard revalidates the queue, not just the epoch.
    assert!(
        !connection
            .terminate_if_idle_for_test(connection.idle_epoch_for_test(), "busy idle verdict")
    );
    assert!(!connection.is_closed());

    // The pod terminal drains the queue; the idle task must re-arm from the
    // drained state and then genuinely terminate the now-empty pod.
    fake.send_text(json!({"type": "execution_success", "data": {"prompt_id": "prompt-race"}}));
    assert_eq!(
        next_event(&mut seen).await,
        PodEvent::new("execution_success", json!({"prompt_id": "prompt-race"}))
    );
    wait_for(
        || registry.list().is_empty(),
        "idle re-arm after last-instant work",
    )
    .await;
    assert!(connection.is_closed());
    registry.close_all();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_final_transition_still_terminates_a_truly_idle_pod() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            // No background timer: this test drives the exact final verdict so
            // "truly idle terminates" is asserted without a timing race.
            .with_idle_timeout(0),
    );
    let connection = connect_fake(&registry, &fake).await;

    let epoch = connection.idle_epoch_for_test();
    assert!(connection.terminate_if_idle_for_test(epoch, "Pod idle — truly idle"));
    assert!(connection.is_closed());
    assert!(registry.list().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn idle_final_transition_cannot_kill_a_pending_submission() {
    let fake = FakeComfy::start().await;
    let registry = test_registry(
        CloudTimings::production_defaults()
            .with_connect(2_000, 25)
            .with_idle_timeout(400),
    );
    let connection = connect_fake(&registry, &fake).await;

    let stale_epoch = connection.idle_epoch_for_test();
    connection.pending_begin();
    let pending_epoch = connection.idle_epoch_for_test();
    assert_ne!(pending_epoch, stale_epoch);

    // Stale snapshot AND current-epoch verdicts both abort while a POST /prompt
    // is in flight.
    assert!(!connection.terminate_if_idle_for_test(stale_epoch, "stale idle"));
    assert!(!connection.terminate_if_idle_for_test(pending_epoch, "pending idle"));
    assert!(!connection.is_closed());
    assert_eq!(registry.list()[0].prompts, 1);

    // Hold past the idle timeout: the real idle task must stay suspended too.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(connection.is_active());

    // Releasing the submission re-arms the countdown and the now-idle pod goes.
    connection.pending_release(None);
    wait_for(
        || registry.list().is_empty(),
        "idle termination after pending release",
    )
    .await;
    assert!(connection.is_closed());
    registry.close_all();
}
