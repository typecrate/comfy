//! Shared fixtures for the T13 cloud/run HTTP integration tests.
//!
//! Everything is real: an Axum listener serving the production router, a real
//! `reqwest` client across a loopback socket, T8's production websocket
//! registry/connector/submission code, T10's production tracker and T11's
//! production run orchestrator. Only the ComfyUI pod and spawner are fakes.
//!
//! Scratch roots live under `<repo>/Temp/typecrate-comfy-t13/` (the repository
//! scratch rule; never OS temp), keyed by pid + a process counter, and are
//! deleted on drop. A fixed clock pins every persisted timestamp and generated
//! id so assertions can be exact. No external network/secret is used.

#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::ws::{Message as AxumMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::header::LOCATION;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router as AxumRouter};
use base64::Engine as _;
use chrono::{DateTime, Local, LocalResult, TimeZone};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use typecrate_comfy::cloud::{
    CloudClock, CloudTimings, PodConnection, PodRegistry, PodRegistryOptions, SpawnerRegistry,
};
use typecrate_comfy::native_tracker::NativeRunTracker;
use typecrate_comfy::run::RunService;
use typecrate_comfy::store::ComfyStore;
use typecrate_comfy::time::{Clock, FixedClock, iso_millis};

// ---------------------------------------------------------------------------
// Scratch root + pinned clock
// ---------------------------------------------------------------------------

static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

/// One disposable database root under `Temp/typecrate-comfy-t13/`.
pub struct TempRoot {
    path: PathBuf,
}

impl TempRoot {
    pub fn new(label: &str) -> Self {
        let sequence = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/typecrate-comfy-t13")
            .join(format!("{}-{sequence}-{label}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("the Temp fixture root is creatable");
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Local wall-clock instant (id components are LOCAL).
pub fn local_time(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> DateTime<Local> {
    match Local.with_ymd_and_hms(year, month, day, hour, minute, second) {
        LocalResult::Single(value) => value,
        LocalResult::Ambiguous(earlier, _) => earlier,
        LocalResult::None => panic!("the pinned local test instant does not exist"),
    }
}

/// The suite's fixed instant: local 2026-08-06 12:34:56.
pub fn fixed_local() -> DateTime<Local> {
    local_time(2026, 8, 6, 12, 34, 56)
}

/// The fixed clock used by every store in this suite.
pub fn fixed_clock() -> FixedClock {
    FixedClock::new(fixed_local())
}

/// The fixed instant as `toISOString()` milliseconds.
pub fn now_iso() -> String {
    iso_millis(&fixed_clock().now())
}

// ---------------------------------------------------------------------------
// Filesystem helpers
// ---------------------------------------------------------------------------

pub fn write_json(path: &Path, value: &Value) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("fixture directory is creatable");
    }
    std::fs::write(
        path,
        serde_json::to_vec(value).expect("fixture value serializes"),
    )
    .expect("fixture json is writable");
}

/// Seed `workflow.json` + `meta.json` for one workflow id.
pub fn seed_workflow(root: &Path, workflow_id: &str, document: &Value) {
    let directory = root.join("comfy-workflows").join(workflow_id);
    write_json(&directory.join("workflow.json"), document);
    write_json(
        &directory.join("meta.json"),
        &json!({
            "id": workflow_id,
            "modifiedDate": "2026-08-01T00:00:00.000Z",
        }),
    );
}

/// Seed one generation record.
pub fn seed_generation(root: &Path, workflow_id: &str, generation_id: &str, prompt: &Value) {
    let path = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("generation")
        .join(format!("{generation_id}.json"));
    write_json(
        &path,
        &json!({
            "id": generation_id,
            "status": "pending",
            "createdDate": now_iso(),
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": prompt,
            "result": [],
            "runRequested": true,
            "phase": "preparing",
        }),
    );
}

pub fn generation_path(root: &Path, workflow_id: &str, generation_id: &str) -> PathBuf {
    root.join("comfy-workflows")
        .join(workflow_id)
        .join("generation")
        .join(format!("{generation_id}.json"))
}

pub fn read_generation(root: &Path, workflow_id: &str, generation_id: &str) -> Value {
    let bytes = std::fs::read(generation_path(root, workflow_id, generation_id))
        .expect("generation json must exist");
    serde_json::from_slice(&bytes).expect("generation json must parse")
}

pub fn read_log(root: &Path, workflow_id: &str, generation_id: &str) -> String {
    let path = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("generation")
        .join(format!("{generation_id}.log"));
    std::fs::read_to_string(path).unwrap_or_default()
}

pub fn read_meta(root: &Path, workflow_id: &str) -> Value {
    let path = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("meta.json");
    serde_json::from_slice(&std::fs::read(path).expect("meta.json must exist")).expect("meta json")
}

// ---------------------------------------------------------------------------
// Store / registry / service construction
// ---------------------------------------------------------------------------

/// Test-sized budgets; idle termination disabled so a pod never dies mid-test.
pub fn fast_timings() -> CloudTimings {
    CloudTimings::production_defaults()
        .with_connect(1_500, 25)
        .with_reconnect(1_500, 25)
        .with_heartbeat(60_000)
        .with_recovery(200, 5, 200)
        .with_submit_retry(1_000, 10)
        .with_idle_timeout(-1)
        .with_health_probe_timeout(500)
}

/// A cloud clock pinned to the suite's fixed instant (queue/connected
/// timestamps become deterministic).
#[derive(Clone, Copy, Debug)]
pub struct FixedCloudClock;

impl CloudClock for FixedCloudClock {
    fn now_iso(&self) -> String {
        now_iso()
    }
}

pub fn cloud_clock() -> Arc<dyn CloudClock> {
    Arc::new(FixedCloudClock)
}

pub fn registry_with(
    timings: CloudTimings,
    spawners: SpawnerRegistry,
    spawner_override: Option<String>,
) -> PodRegistry {
    PodRegistry::with_options(PodRegistryOptions {
        spawners,
        timings,
        spawner_url_override: spawner_override,
        connector: None,
        clock: None,
    })
}

/// A production service over a fresh store/registry and the real tracker.
pub fn build_service(
    root: &Path,
    registry: PodRegistry,
    http: reqwest::Client,
) -> (Arc<ComfyStore>, RunService) {
    let store = Arc::new(ComfyStore::with_clock(
        root.to_path_buf(),
        Arc::new(fixed_clock()),
    ));
    let tracker = Arc::new(NativeRunTracker::with_http_client(http));
    let service = RunService::new(Arc::clone(&store), registry).with_tracker(tracker);
    (store, service)
}

// ---------------------------------------------------------------------------
// Production-router test server
// ---------------------------------------------------------------------------

/// A live Axum listener over a production router + a no-redirect client.
pub struct TestServer {
    pub address: std::net::SocketAddr,
    pub store: Arc<ComfyStore>,
    pub service: RunService,
    pub root: TempRoot,
    pub client: reqwest::Client,
    _server: tokio::task::JoinHandle<()>,
}

impl TestServer {
    pub async fn start<F>(label: &str, build: F, registry: PodRegistry) -> Self
    where
        F: FnOnce(RunService) -> Router,
    {
        let root = TempRoot::new(label);
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .expect("test client builds");
        let (store, service) = build_service(root.path(), registry, client.clone());
        let app = build(service.clone());
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("ephemeral port binds");
        let address = listener.local_addr().expect("listener address");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            address,
            store,
            service,
            root,
            client,
            _server: server,
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    pub async fn get(&self, path: &str) -> reqwest::Response {
        self.client
            .get(self.url(path))
            .send()
            .await
            .expect("GET reaches the server")
    }

    pub async fn post_json(&self, path: &str, body: &Value) -> reqwest::Response {
        self.client
            .post(self.url(path))
            .json(body)
            .send()
            .await
            .expect("POST reaches the server")
    }

    pub async fn post_json_with_auth(
        &self,
        path: &str,
        body: &Value,
        authorization: &str,
    ) -> reqwest::Response {
        self.client
            .post(self.url(path))
            .header(reqwest::header::AUTHORIZATION, authorization)
            .json(body)
            .send()
            .await
            .expect("POST reaches the server")
    }
}

// ---------------------------------------------------------------------------
// Local ComfyUI + spawner fake
// ---------------------------------------------------------------------------

type Shared = Arc<Mutex<FakeState>>;

fn lock(shared: &Shared) -> MutexGuard<'_, FakeState> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One captured `POST /prompt`.
#[derive(Clone, Debug)]
pub struct CapturedPrompt {
    pub authorization: Option<String>,
    pub body: Value,
}

/// Scripted `POST /prompt` reply.
#[derive(Clone, Debug)]
pub enum FakeReply {
    Json { status: u16, body: Value },
    Status(u16),
    Text { status: u16, body: String },
}

pub struct FakeState {
    ws_txs: Vec<mpsc::UnboundedSender<AxumMessage>>,
    ws_client_ids: Vec<String>,
    ws_requests: usize,
    ws_refuse: bool,
    ws_delay_ms: u64,
    prompt_requests: Vec<CapturedPrompt>,
    prompt_replies: VecDeque<FakeReply>,
    queue_body: Value,
    history_body: Value,
    spawn_requests: Vec<String>,
    spawn_location: Option<String>,
    root_status: u16,
    stats_status: u16,
    system_stats: Option<Value>,
    stats_requests: usize,
    view_requests: Vec<(String, Option<String>)>,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            ws_txs: Vec::new(),
            ws_client_ids: Vec::new(),
            ws_requests: 0,
            ws_refuse: false,
            ws_delay_ms: 0,
            prompt_requests: Vec::new(),
            prompt_replies: VecDeque::new(),
            queue_body: json!({"queue_running": [], "queue_pending": []}),
            history_body: json!({}),
            spawn_requests: Vec::new(),
            spawn_location: None,
            root_status: 200,
            stats_status: 200,
            system_stats: Some(json!({"system": {"os": "linux"}})),
            stats_requests: 0,
            view_requests: Vec::new(),
        }
    }
}

/// A running fake pod + spawner routes.
pub struct FakePod {
    shared: Shared,
    base: url::Url,
    _server: tokio::task::JoinHandle<()>,
}

impl FakePod {
    pub async fn start() -> Self {
        let shared: Shared = Arc::new(Mutex::new(FakeState::default()));
        let app = AxumRouter::new()
            .route("/", get(root_handler))
            .route("/system_stats", get(stats_handler))
            .route("/ws", get(ws_handler))
            .route("/prompt", post(prompt_handler))
            .route("/queue", get(queue_handler))
            .route("/history", get(history_handler))
            .route("/view", get(view_handler))
            .route("/spawn-ok", get(spawn_ok_handler))
            .route("/spawn-fail", get(spawn_fail_handler))
            .with_state(Arc::clone(&shared));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("fake pod binds");
        let address = listener.local_addr().expect("fake pod address");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base = url::Url::parse(&format!("http://{address}/")).expect("fake base url");
        Self {
            shared,
            base,
            _server: server,
        }
    }

    pub fn base(&self) -> &url::Url {
        &self.base
    }

    pub fn pod_url(&self) -> String {
        self.base.as_str().to_string()
    }

    pub fn url(&self, path: &str) -> String {
        self.base
            .join(path.trim_start_matches('/'))
            .expect("join url")
            .to_string()
    }

    pub fn set_refuse_ws(&self, refuse: bool) {
        lock(&self.shared).ws_refuse = refuse;
    }

    pub fn set_ws_delay_ms(&self, delay_ms: u64) {
        lock(&self.shared).ws_delay_ms = delay_ms;
    }

    pub fn ws_requests(&self) -> usize {
        lock(&self.shared).ws_requests
    }

    pub fn ws_client_ids(&self) -> Vec<String> {
        lock(&self.shared).ws_client_ids.clone()
    }

    pub fn prompt_requests(&self) -> Vec<CapturedPrompt> {
        lock(&self.shared).prompt_requests.clone()
    }

    pub fn push_prompt_reply(&self, reply: FakeReply) {
        lock(&self.shared).prompt_replies.push_back(reply);
    }

    pub fn set_queue(&self, body: Value) {
        lock(&self.shared).queue_body = body;
    }

    pub fn set_history(&self, body: Value) {
        lock(&self.shared).history_body = body;
    }

    pub fn set_spawn_location(&self, location: Option<String>) {
        lock(&self.shared).spawn_location = location;
    }

    pub fn spawn_requests(&self) -> Vec<String> {
        lock(&self.shared).spawn_requests.clone()
    }

    pub fn set_health(&self, root_status: u16, stats_status: u16, stats: Option<Value>) {
        let mut state = lock(&self.shared);
        state.root_status = root_status;
        state.stats_status = stats_status;
        state.system_stats = stats;
    }

    pub fn stats_requests(&self) -> usize {
        lock(&self.shared).stats_requests
    }

    /// Captured `/view` requests as `(path?query, Authorization)`.
    pub fn view_requests(&self) -> Vec<(String, Option<String>)> {
        lock(&self.shared).view_requests.clone()
    }

    pub fn send_text(&self, value: Value) {
        let senders = lock(&self.shared).ws_txs.clone();
        for sender in senders {
            let _ = sender.send(AxumMessage::Text(value.to_string().into()));
        }
    }

    pub fn close_all(&self) {
        lock(&self.shared).ws_txs.clear();
    }

    /// Stop the fake listener (simulates a vanished pod for transport tests).
    pub fn stop(&self) {
        self._server.abort();
    }
}

async fn root_handler(State(state): State<Shared>) -> Response {
    let status = lock(&state).root_status;
    let text = if status == 200 { "ok" } else { "down" };
    (
        StatusCode::from_u16(status).expect("valid status"),
        [("content-type", "text/html")],
        text,
    )
        .into_response()
}

async fn stats_handler(State(state): State<Shared>) -> Response {
    let (status, body) = {
        let mut locked = lock(&state);
        locked.stats_requests += 1;
        (locked.stats_status, locked.system_stats.clone())
    };
    match (status, body) {
        (200, Some(value)) => Json(value).into_response(),
        (200, None) => StatusCode::NO_CONTENT.into_response(),
        (status, _) => StatusCode::from_u16(status)
            .expect("valid stats status")
            .into_response(),
    }
}

async fn view_handler(State(state): State<Shared>, headers: HeaderMap, uri: Uri) -> Response {
    let authorization = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let path = uri
        .path_and_query()
        .map(|value| value.as_str().to_string())
        .unwrap_or_else(|| uri.path().to_string());
    lock(&state).view_requests.push((path, authorization));
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(TINY_PNG_BASE64)
        .expect("fixture png decodes");
    ([(axum::http::header::CONTENT_TYPE, "image/png")], bytes).into_response()
}

async fn spawn_ok_handler(State(state): State<Shared>, uri: Uri) -> Response {
    let mut locked = lock(&state);
    locked.spawn_requests.push(
        uri.path_and_query()
            .map(|value| value.as_str().to_string())
            .unwrap_or_else(|| uri.path().to_string()),
    );
    match locked.spawn_location.clone() {
        Some(location) => {
            let mut response = StatusCode::FOUND.into_response();
            response.headers_mut().insert(
                LOCATION,
                axum::http::HeaderValue::from_str(&location).expect("valid location"),
            );
            response
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn spawn_fail_handler(State(state): State<Shared>, uri: Uri) -> Response {
    lock(&state).spawn_requests.push(
        uri.path_and_query()
            .map(|value| value.as_str().to_string())
            .unwrap_or_else(|| uri.path().to_string()),
    );
    StatusCode::SERVICE_UNAVAILABLE.into_response()
}

async fn queue_handler(State(state): State<Shared>) -> Response {
    Json(lock(&state).queue_body.clone()).into_response()
}

async fn history_handler(State(state): State<Shared>) -> Response {
    Json(lock(&state).history_body.clone()).into_response()
}

async fn prompt_handler(State(state): State<Shared>, headers: HeaderMap, body: String) -> Response {
    let parsed = serde_json::from_str::<Value>(&body).unwrap_or(Value::Null);
    let authorization = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let reply = {
        let mut locked = lock(&state);
        locked.prompt_requests.push(CapturedPrompt {
            authorization,
            body: parsed,
        });
        locked.prompt_replies.pop_front()
    };
    match reply {
        Some(FakeReply::Json { status, body }) => (
            StatusCode::from_u16(status).expect("valid status"),
            Json(body),
        )
            .into_response(),
        Some(FakeReply::Status(status)) => StatusCode::from_u16(status)
            .expect("valid status")
            .into_response(),
        Some(FakeReply::Text { status, body }) => {
            (StatusCode::from_u16(status).expect("valid status"), body).into_response()
        }
        None => Json(json!({
            "prompt_id": "prompt-default",
            "number": 1,
            "node_errors": {},
        }))
        .into_response(),
    }
}

async fn ws_handler(
    State(state): State<Shared>,
    Query(query): Query<HashMap<String, String>>,
    upgrade: WebSocketUpgrade,
) -> Response {
    let (refuse, delay_ms) = {
        let mut locked = lock(&state);
        locked.ws_requests += 1;
        locked
            .ws_client_ids
            .push(query.get("clientId").cloned().unwrap_or_default());
        (locked.ws_refuse, locked.ws_delay_ms)
    };
    // A deliberately slow handshake makes the run router's immediate 202
    // observable while placement is still blocked in the background.
    if delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
    }
    if refuse {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
    let receiver = {
        let mut locked = lock(&state);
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

// ---------------------------------------------------------------------------
// Convenience
// ---------------------------------------------------------------------------

pub async fn connect_pod(registry: &PodRegistry, fake: &FakePod) -> PodConnection {
    registry
        .connect(fake.base(), None)
        .await
        .expect("fake pod connects")
}

/// Poll a synchronous predicate (5 s ceiling).
pub async fn wait_until(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !predicate() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the test condition"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Poll an async predicate (5 s ceiling).
pub async fn wait_until_async<F, Fut>(mut predicate: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if predicate().await {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for the async test condition"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// The flat API prompt every fake submission accepts.
pub fn api_prompt() -> Value {
    json!({
        "3": {"class_type": "KSampler", "inputs": {"seed": 1, "steps": 2}},
    })
}

/// One 1x1 transparent PNG (70 bytes) as base64.
pub const TINY_PNG_BASE64: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAFgwJ/l0n2GQAAAABJRU5ErkJggg==";
