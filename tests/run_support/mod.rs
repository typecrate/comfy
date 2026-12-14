// Shared fixtures for the run-orchestrator integration tests (T11).
//
// Strategy: REAL local fakes - an Axum HTTP server exposing ComfyUI's
// `POST /prompt`, `/queue`, `/history`, a REAL tokio-tungstenite websocket at
// `/ws`, and redirect/no-redirect spawner routes - so connect, demux,
// submission retries, ack handling and queue accounting all run through T8's
// production code. The store and prompt conversion are the production files
// too (T5/T6). Only the generation tracker is a controllable fake, because
// T10's real tracker is still being written.
//
// Determinism: a FixedClock pins every persisted timestamp; fixture roots live
// under the repo-root `Temp/` (never OS temp, per AGENTS.md) and are removed by
// the fixture guard. No cloud network, spawner or secret is contacted.

#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use axum::extract::ws::{Message as AxumMessage, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::header::{AUTHORIZATION, LOCATION};
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Local, TimeZone};
use serde_json::{Value, json};
use tokio::sync::mpsc;

use typecrate_comfy::cloud::{
    CloudTimings, PodConnection, PodRegistry, PodRegistryOptions, SpawnerRegistry,
};
use typecrate_comfy::model::{Field, GenerationPatch, GenerationPhase, GenerationStatus};
use typecrate_comfy::run::{RunTracker, StartedGeneration, TrackerFuture};
use typecrate_comfy::store::ComfyStore;
use typecrate_comfy::time::{Clock, FixedClock, iso_millis};

// ---------------------------------------------------------------------------
// Fixture roots + clock
// ---------------------------------------------------------------------------

/// The repository root, found by walking up from the test target's manifest
/// directory (works both in the real crate and in the Temp path-import
/// harness: both live inside the repo).
pub fn repo_root() -> PathBuf {
    let mut directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    loop {
        if directory.join("Temp").is_dir()
            && directory
                .join("packages/typecrate/comfy/src/run.rs")
                .is_file()
        {
            return directory;
        }
        assert!(directory.pop(), "repository root not found");
    }
}

/// One isolated database root for a test, removed on drop.
pub struct Fixture {
    /// `<repo>/Temp/typecrate-comfy-t11/fixtures/<pid>-<n>`.
    pub root: PathBuf,
}

impl Fixture {
    /// Create a fresh fixture root.
    pub fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let root = repo_root()
            .join("Temp/typecrate-comfy-t11/fixtures")
            .join(format!(
                "{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).expect("fixture root must be creatable");
        Self { root }
    }

    /// A store over this fixture with the fixed clock.
    pub fn store(&self) -> Arc<ComfyStore> {
        Arc::new(ComfyStore::with_clock(
            self.root.clone(),
            Arc::new(fixed_clock()),
        ))
    }

    /// `<root>/comfy-workflows/<workflowId>`.
    pub fn workflow_dir(&self, workflow_id: &str) -> PathBuf {
        self.root.join("comfy-workflows").join(workflow_id)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// The pinned local instant (`vi.setSystemTime(new Date(2026, 7, 6, 12, 34,
/// 56))` in the origin tests): local workflow id stamp `20260806-123456`
/// (generation fallback ids use the short `DDHHMMSS` stamp `06123456`).
pub fn fixed_clock() -> FixedClock {
    FixedClock::new(
        Local
            .with_ymd_and_hms(2026, 8, 6, 12, 34, 56)
            .single()
            .expect("valid fixed instant"),
    )
}

/// The fixed instant, for helpers that need the bare `DateTime<Local>`.
pub fn fixed_local() -> DateTime<Local> {
    *fixed_clock().instant()
}

/// The fixed instant as `toISOString()` - exactly what the store persists.
pub fn now_iso() -> String {
    iso_millis(&fixed_clock().now())
}

// ---------------------------------------------------------------------------
// Filesystem helpers
// ---------------------------------------------------------------------------

/// Write `workflow.json` (+ `meta.json`) for one workflow id.
pub fn seed_workflow(root: &Path, workflow_id: &str, document: &Value, meta_name: Option<&str>) {
    let directory = root.join("comfy-workflows").join(workflow_id);
    std::fs::create_dir_all(&directory).expect("workflow dir");
    std::fs::write(
        directory.join("workflow.json"),
        serde_json::to_vec(document).expect("workflow json"),
    )
    .expect("workflow.json write");
    write_meta(root, workflow_id, meta_name);
}

/// Write (or overwrite) the workflow `meta.json`.
pub fn write_meta(root: &Path, workflow_id: &str, meta_name: Option<&str>) {
    let directory = root.join("comfy-workflows").join(workflow_id);
    std::fs::create_dir_all(&directory).expect("workflow dir");
    let mut meta = json!({
        "id": workflow_id,
        "modifiedDate": "2026-08-01T00:00:00.000Z",
    });
    if let Some(name) = meta_name {
        meta["name"] = json!(name);
    }
    std::fs::write(
        directory.join("meta.json"),
        serde_json::to_vec(&meta).expect("meta json"),
    )
    .expect("meta.json write");
}

/// Persist one preference profile (`preferences/variables/<profile>.json`).
pub fn seed_preferences(root: &Path, profile: &str, variables: &Value) {
    let directory = root.join("preferences/variables");
    std::fs::create_dir_all(&directory).expect("preferences dir");
    std::fs::write(
        directory.join(format!("{profile}.json")),
        serde_json::to_vec(variables).expect("preferences json"),
    )
    .expect("preferences write");
}

/// Seed one generation record with the exact shape
/// `createGenerationEntry({runRequested: true})` produces.
pub fn seed_run_generation(root: &Path, workflow_id: &str, generation_id: &str, prompt: &Value) {
    write_generation(
        root,
        workflow_id,
        generation_id,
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

/// Seed one generation record with arbitrary content.
pub fn write_generation(root: &Path, workflow_id: &str, generation_id: &str, entry: &Value) {
    let directory = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("generation");
    std::fs::create_dir_all(&directory).expect("generation dir");
    std::fs::write(
        directory.join(format!("{generation_id}.json")),
        serde_json::to_vec(entry).expect("generation json"),
    )
    .expect("generation json write");
}

/// Read one generation record, exactly as stored.
pub fn read_generation(root: &Path, workflow_id: &str, generation_id: &str) -> Value {
    let path = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("generation")
        .join(format!("{generation_id}.json"));
    let bytes = std::fs::read(&path).expect("generation json must exist");
    serde_json::from_slice(&bytes).expect("generation json must parse")
}

// ---------------------------------------------------------------------------
// Expected generation records (composed from the model contract, NOT from the
// implementation's output: every test asserts these full documents).
// ---------------------------------------------------------------------------

/// A freshly created server-owned run record.
pub fn run_record(generation_id: &str, prompt: &Value) -> Value {
    json!({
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
    })
}

/// A run record after the pod accepted the prompt.
pub fn accepted_run_record(
    generation_id: &str,
    prompt: &Value,
    pod_url: &str,
    prompt_id: Option<&str>,
    attempts: u64,
) -> Value {
    let mut record = run_record(generation_id, prompt);
    record["status"] = json!("processing");
    record["phase"] = json!("running");
    record["podUrl"] = json!(pod_url);
    if let Some(prompt_id) = prompt_id {
        record["promptId"] = json!(prompt_id);
    }
    record["startedDate"] = json!(now_iso());
    record["attempts"] = json!(attempts);
    record
}

/// A run record after the tracker persisted a successful terminal state.
pub fn completed_run_record(
    generation_id: &str,
    prompt: &Value,
    pod_url: &str,
    prompt_id: Option<&str>,
    attempts: u64,
) -> Value {
    let mut record = accepted_run_record(generation_id, prompt, pod_url, prompt_id, attempts);
    record["status"] = json!("completed");
    record["phase"] = json!("completed");
    record["completedDate"] = json!(now_iso());
    record["generatedTime"] = json!("1.0s");
    record
}

/// A run record failed AFTER the pod accepted it (tracker/wiring failure):
/// the accepted metadata survives, the terminal failure overwrites the state.
pub fn failed_accepted_run_record(
    generation_id: &str,
    prompt: &Value,
    pod_url: &str,
    prompt_id: Option<&str>,
    attempts: u64,
    error: &str,
) -> Value {
    let mut record = accepted_run_record(generation_id, prompt, pod_url, prompt_id, attempts);
    record["status"] = json!("failed");
    record["phase"] = json!("failed");
    record["error"] = json!(error);
    record["completedDate"] = json!(now_iso());
    record["generatedTime"] = Value::Null;
    record["result"] = json!([]);
    record
}

/// A run record failed before/at submission (`attempts` only when a
/// submission outcome carried one).
pub fn failed_run_record(
    generation_id: &str,
    prompt: &Value,
    error: &str,
    attempts: Option<u64>,
) -> Value {
    let mut record = run_record(generation_id, prompt);
    record["status"] = json!("failed");
    record["phase"] = json!("failed");
    record["error"] = json!(error);
    record["completedDate"] = json!(now_iso());
    if let Some(attempts) = attempts {
        record["attempts"] = json!(attempts);
    }
    record
}

/// Whether a generation json exists.
pub fn generation_exists(root: &Path, workflow_id: &str, generation_id: &str) -> bool {
    root.join("comfy-workflows")
        .join(workflow_id)
        .join("generation")
        .join(format!("{generation_id}.json"))
        .is_file()
}

/// Read one generation's `.log` trail (`''` when absent).
pub fn read_log(root: &Path, workflow_id: &str, generation_id: &str) -> String {
    let path = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("generation")
        .join(format!("{generation_id}.log"));
    std::fs::read_to_string(path).unwrap_or_default()
}

/// Read one workflow `meta.json`.
pub fn read_meta(root: &Path, workflow_id: &str) -> Value {
    let path = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("meta.json");
    serde_json::from_slice(&std::fs::read(path).expect("meta.json must exist")).expect("meta json")
}

/// Read the current `phase` off a generation json, or `"missing"`.
pub fn stored_phase(root: &Path, workflow_id: &str, generation_id: &str) -> String {
    if !generation_exists(root, workflow_id, generation_id) {
        return "missing".to_string();
    }
    read_generation(root, workflow_id, generation_id)["phase"]
        .as_str()
        .unwrap_or("none")
        .to_string()
}

/// Read one golden prompt-conversion case from T6's fixture directory.
pub fn golden_case(name: &str) -> (Value, Value) {
    let path = repo_root().join("packages/typecrate/comfy/src/prompt/testdata/golden.json");
    let suite: Value = serde_json::from_slice(&std::fs::read(&path).expect("golden.json readable"))
        .expect("golden.json parses");
    let case = suite
        .as_array()
        .expect("golden cases")
        .iter()
        .find(|case| case["name"] == json!(name))
        .expect("golden case present");
    (case["input"].clone(), case["expected"].clone())
}

// ---------------------------------------------------------------------------
// Registry helpers
// ---------------------------------------------------------------------------

/// Production defaults with test-sized budgets and the idle countdown
/// disabled (an idle pod must never terminate mid-test).
pub fn fast_timings() -> CloudTimings {
    CloudTimings::production_defaults()
        .with_connect(2_000, 25)
        .with_reconnect(2_000, 25)
        .with_heartbeat(60_000)
        .with_recovery(200, 5, 200)
        .with_submit_retry(2_000, 10)
        .with_idle_timeout(-1)
        .with_health_probe_timeout(500)
}

/// A submit-retry budget of zero: the first failed attempt gives up
/// deterministically (the retry budget only bounds retries).
pub fn fail_fast_timings() -> CloudTimings {
    fast_timings()
        .with_submit_retry(0, 0)
        .with_recovery(1, 1, 50)
}

/// A registry with only the system clock default (no spawners configured).
pub fn registry() -> PodRegistry {
    registry_with(fast_timings(), SpawnerRegistry::default())
}

/// A registry from timings + spawner entries.
pub fn registry_with(timings: CloudTimings, spawners: SpawnerRegistry) -> PodRegistry {
    PodRegistry::with_options(PodRegistryOptions {
        spawners,
        timings,
        spawner_url_override: None,
        connector: None,
        clock: None,
    })
}

/// A spawner registry mapping one GPU to one spawner URL.
pub fn single_spawner(gpu: &str, server: &str, spawner_url: &str) -> SpawnerRegistry {
    SpawnerRegistry::new([(
        gpu.to_string(),
        vec![(server.to_string(), spawner_url.to_string())],
    )])
}

/// A spawner registry mapping one GPU to several ordered spawner URLs.
pub fn spawner_chain(gpu: &str, servers: &[(&str, String)]) -> SpawnerRegistry {
    SpawnerRegistry::new([(
        gpu.to_string(),
        servers
            .iter()
            .map(|(server, url)| (server.to_string(), url.clone()))
            .collect::<Vec<_>>(),
    )])
}

// ---------------------------------------------------------------------------
// Local ComfyUI fake (HTTP + websocket + spawner)
// ---------------------------------------------------------------------------

type Shared = Arc<Mutex<FakeState>>;

fn state_lock(shared: &Shared) -> MutexGuard<'_, FakeState> {
    shared
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// One scripted HTTP response.
#[derive(Clone, Debug)]
pub enum FakeReply {
    /// JSON body with the given status.
    Json {
        /// Status code.
        status: u16,
        /// Body.
        body: Value,
    },
    /// Status only (empty body).
    Status(u16),
    /// Redirect with an optional `Location`.
    Redirect {
        /// Status code (301/302).
        status: u16,
        /// Raw `Location` header.
        location: Option<String>,
    },
}

impl FakeReply {
    fn into_response(self) -> Response {
        match self {
            Self::Json { status, body } => (
                StatusCode::from_u16(status).expect("valid status"),
                Json(body),
            )
                .into_response(),
            Self::Status(status) => StatusCode::from_u16(status)
                .expect("valid status")
                .into_response(),
            Self::Redirect { status, location } => {
                let mut response = StatusCode::from_u16(status)
                    .expect("valid status")
                    .into_response();
                if let Some(location) = location {
                    response.headers_mut().insert(
                        LOCATION,
                        axum::http::HeaderValue::from_str(&location).expect("valid location"),
                    );
                }
                response
            }
        }
    }
}

/// One captured `POST /prompt`.
#[derive(Clone, Debug)]
pub struct CapturedPrompt {
    /// Forwarded `Authorization` header.
    pub authorization: Option<String>,
    /// Parsed request body.
    pub body: Value,
}

/// Mutable state of one fake pod.
pub struct FakeState {
    ws_txs: Vec<mpsc::UnboundedSender<AxumMessage>>,
    ws_client_ids: Vec<String>,
    ws_requests: usize,
    ws_refuse: bool,
    prompt_requests: Vec<CapturedPrompt>,
    prompt_replies: VecDeque<FakeReply>,
    queue_body: Value,
    history_body: Value,
    spawn_requests: Vec<String>,
    spawn_location: Option<String>,
    spawn_probe: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
    spawn_probes: Vec<bool>,
    prompt_observer: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Default for FakeState {
    fn default() -> Self {
        Self {
            ws_txs: Vec::new(),
            ws_client_ids: Vec::new(),
            ws_requests: 0,
            ws_refuse: false,
            prompt_requests: Vec::new(),
            prompt_replies: VecDeque::new(),
            queue_body: json!({ "queue_running": [], "queue_pending": [] }),
            history_body: json!({}),
            spawn_requests: Vec::new(),
            spawn_location: None,
            spawn_probe: None,
            spawn_probes: Vec::new(),
            prompt_observer: None,
        }
    }
}

/// A running local ComfyUI + spawner fake. Dropping it aborts the server task.
pub struct FakeComfy {
    shared: Shared,
    base: ::url::Url,
    server: tokio::task::JoinHandle<()>,
}

impl Drop for FakeComfy {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl FakeComfy {
    /// Start the fake on an ephemeral loopback port.
    pub async fn start() -> Self {
        let shared: Shared = Arc::new(Mutex::new(FakeState::default()));
        let app = Router::new()
            .route("/ws", get(ws_handler))
            .route("/prompt", post(prompt_handler))
            .route("/queue", get(queue_handler))
            .route("/history", get(history_handler))
            .route("/spawn-ok", get(spawn_ok_handler))
            .route("/spawn-fail", get(spawn_fail_handler))
            .with_state(shared.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake server");
        let address = listener.local_addr().expect("fake address");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let base = ::url::Url::parse(&format!("http://{address}/")).expect("fake base url");
        Self {
            shared,
            base,
            server,
        }
    }

    /// The fake's base URL (`http://127.0.0.1:<port>/`).
    pub fn base(&self) -> &::url::Url {
        &self.base
    }

    /// The normalized pod URL string (`Url::to_string()` form).
    pub fn pod_url(&self) -> String {
        self.base.as_str().to_string()
    }

    /// A joined URL string for one route path.
    pub fn url(&self, path: &str) -> String {
        self.base
            .join(path.trim_start_matches('/'))
            .expect("join url")
            .to_string()
    }

    /// Refuse every new websocket handshake (HTTP 503 on `/ws`).
    pub fn set_refuse_ws(&self, refuse: bool) {
        state_lock(&self.shared).ws_refuse = refuse;
    }

    /// Number of websocket handshakes so far.
    pub fn ws_requests(&self) -> usize {
        state_lock(&self.shared).ws_requests
    }

    /// Client ids of every accepted handshake.
    pub fn ws_client_ids(&self) -> Vec<String> {
        state_lock(&self.shared).ws_client_ids.clone()
    }

    /// Captured `POST /prompt` requests, in arrival order.
    pub fn prompt_requests(&self) -> Vec<CapturedPrompt> {
        state_lock(&self.shared).prompt_requests.clone()
    }

    /// Script the next `POST /prompt` reply (FIFO; default is a fresh ack).
    pub fn push_prompt_reply(&self, reply: FakeReply) {
        state_lock(&self.shared).prompt_replies.push_back(reply);
    }

    /// Script the `/queue` body (ack-loss recovery probe).
    pub fn set_queue(&self, body: Value) {
        state_lock(&self.shared).queue_body = body;
    }

    /// Script the `/history` body (ack-loss recovery probe).
    pub fn set_history(&self, body: Value) {
        state_lock(&self.shared).history_body = body;
    }

    /// The redirect target `/spawn-ok` answers.
    pub fn set_spawn_location(&self, location: Option<String>) {
        state_lock(&self.shared).spawn_location = location;
    }

    /// Install a callback invoked INSIDE a spawner request; its boolean is
    /// recorded per request (ordering proofs).
    pub fn set_spawn_probe(&self, probe: Option<Arc<dyn Fn() -> bool + Send + Sync>>) {
        state_lock(&self.shared).spawn_probe = probe;
    }

    /// Probe results recorded per `/spawn-*` request, in arrival order.
    pub fn spawn_probes(&self) -> Vec<bool> {
        state_lock(&self.shared).spawn_probes.clone()
    }

    /// Spawner requests recorded as `"<path>[?query]"`, in arrival order.
    pub fn spawn_requests(&self) -> Vec<String> {
        state_lock(&self.shared).spawn_requests.clone()
    }

    /// Install a callback invoked INSIDE a `POST /prompt` request, BEFORE the
    /// reply is produced (used to observe the persisted phase before the HTTP
    /// leg).
    pub fn set_prompt_observer(&self, observer: Option<Arc<dyn Fn() + Send + Sync>>) {
        state_lock(&self.shared).prompt_observer = observer;
    }

    /// Push one text event to every live websocket.
    pub fn send_text(&self, value: Value) {
        let senders = state_lock(&self.shared).ws_txs.clone();
        for sender in senders {
            let _ = sender.send(AxumMessage::Text(value.to_string().into()));
        }
    }

    /// Drop every live websocket sender (pods close gracefully).
    pub fn close_all(&self) {
        state_lock(&self.shared).ws_txs.clear();
    }
}

fn record_spawn(state: &Shared, uri: &Uri, probe: Option<Arc<dyn Fn() -> bool + Send + Sync>>) {
    let mut locked = state_lock(state);
    locked.spawn_requests.push(
        uri.path_and_query()
            .map(|value| value.as_str().to_string())
            .unwrap_or_else(|| uri.path().to_string()),
    );
    if let Some(probe) = probe {
        let result = probe();
        locked.spawn_probes.push(result);
    }
}

async fn spawn_ok_handler(State(state): State<Shared>, uri: Uri) -> Response {
    let probe = state_lock(&state).spawn_probe.clone();
    record_spawn(&state, &uri, probe);
    match state_lock(&state).spawn_location.clone() {
        Some(location) => FakeReply::Redirect {
            status: 302,
            location: Some(location),
        }
        .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn spawn_fail_handler(State(state): State<Shared>, uri: Uri) -> Response {
    let probe = state_lock(&state).spawn_probe.clone();
    record_spawn(&state, &uri, probe);
    // Empty body: the attempts trail error is then exactly
    // "Spawner returned HTTP 503 (expected 302 redirect)".
    StatusCode::SERVICE_UNAVAILABLE.into_response()
}

async fn queue_handler(State(state): State<Shared>) -> Response {
    Json(state_lock(&state).queue_body.clone()).into_response()
}

async fn history_handler(State(state): State<Shared>) -> Response {
    Json(state_lock(&state).history_body.clone()).into_response()
}

async fn prompt_handler(State(state): State<Shared>, headers: HeaderMap, body: String) -> Response {
    let parsed = serde_json::from_str::<Value>(&body).unwrap_or(Value::Null);
    let authorization = headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let (observer, reply) = {
        let mut locked = state_lock(&state);
        locked.prompt_requests.push(CapturedPrompt {
            authorization,
            body: parsed,
        });
        (
            locked.prompt_observer.clone(),
            locked.prompt_replies.pop_front(),
        )
    };
    if let Some(observer) = observer {
        observer();
    }
    match reply {
        Some(reply) => reply.into_response(),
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

/// Connect one fake pod into a registry (returns the registered connection).
pub async fn connect_pod(registry: &PodRegistry, fake: &FakeComfy) -> PodConnection {
    registry
        .connect(fake.base(), None)
        .await
        .expect("fake pod connects")
}

// ---------------------------------------------------------------------------
// Controllable fake tracker (T10 boundary)
// ---------------------------------------------------------------------------

/// The observable snapshot of one [`StartedGeneration`] the tracker received.
#[derive(Clone, Debug, PartialEq)]
pub struct TrackedRun {
    /// Dashboard workflow id.
    pub workflow_id: String,
    /// Dashboard generation id.
    pub generation_id: String,
    /// ComfyUI prompt id.
    pub prompt_id: Option<String>,
    /// The pod's shared client id.
    pub client_id: String,
    /// Normalized pod URL.
    pub pod_url: String,
    /// Persisted `startedDate`.
    pub started_date: String,
    /// Submission attempts before acceptance.
    pub attempts: u64,
    /// Ack-loss recovery flag.
    pub recovered: bool,
    /// Raw ack document.
    pub ack_raw: Value,
    /// Whether the handed-out subscription is still registered on the socket.
    pub subscription_registered: bool,
    /// The store root the run belongs to.
    pub root: PathBuf,
    /// The connection key (normalized pod URL).
    pub connection_key: String,
}

impl TrackedRun {
    fn from_started(started: &StartedGeneration) -> Self {
        Self {
            workflow_id: started.workflow_id.clone(),
            generation_id: started.generation_id.clone(),
            prompt_id: started.prompt_id.clone(),
            client_id: started.client_id.clone(),
            pod_url: started.pod_url.clone(),
            started_date: started.started_date.clone(),
            attempts: started.attempts,
            recovered: started.recovered,
            ack_raw: started.ack.raw.clone(),
            subscription_registered: started.subscription.is_registered(),
            root: started.store.data_root().to_path_buf(),
            connection_key: started.connection.key().to_string(),
        }
    }
}

/// A fake tracker: records the [`StartedGeneration`] it was handed, waits for
/// an explicit gate (gated variant) and then persists the terminal completed
/// state - the contract the real T10 tracker must fulfil.
pub struct TestTracker {
    gate: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    started: Arc<Mutex<Option<StartedGeneration>>>,
    observed: Arc<Mutex<Vec<TrackedRun>>>,
    terminal_writes: Arc<Mutex<Vec<String>>>,
}

/// The test's handles into one [`TestTracker`].
pub struct TrackerHandle {
    /// The live [`StartedGeneration`] (available until the tracker finishes).
    pub started: Arc<Mutex<Option<StartedGeneration>>>,
    /// One entry per `track` call.
    pub observed: Arc<Mutex<Vec<TrackedRun>>>,
    /// Generation ids whose terminal state the tracker persisted.
    pub terminal_writes: Arc<Mutex<Vec<String>>>,
    finish: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl TrackerHandle {
    /// Release a gated tracker so it persists the terminal state and returns.
    /// Idempotent; an immediate tracker has no gate and this is a no-op.
    pub fn finish(&self) {
        if let Some(sender) = self
            .finish
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take()
        {
            let _ = sender.send(());
        }
    }
}

/// A tracker that blocks until [`TrackerHandle::finish`].
pub fn gated_tracker() -> (Arc<TestTracker>, TrackerHandle) {
    build_tracker(true)
}

/// A tracker that persists the terminal state immediately.
pub fn immediate_tracker() -> (Arc<TestTracker>, TrackerHandle) {
    build_tracker(false)
}

fn build_tracker(gated: bool) -> (Arc<TestTracker>, TrackerHandle) {
    let started = Arc::new(Mutex::new(None));
    let observed = Arc::new(Mutex::new(Vec::new()));
    let terminal_writes = Arc::new(Mutex::new(Vec::new()));
    // Gated: the tracker waits for the test's `finish` signal before writing
    // its terminal state; immediate: no gate at all.
    let (gate, finish) = if gated {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        (Some(receiver), Some(sender))
    } else {
        (None, None)
    };
    let tracker = Arc::new(TestTracker {
        gate: Mutex::new(gate),
        started: Arc::clone(&started),
        observed: Arc::clone(&observed),
        terminal_writes: Arc::clone(&terminal_writes),
    });
    (
        tracker,
        TrackerHandle {
            started,
            observed,
            terminal_writes,
            finish: Mutex::new(finish),
        },
    )
}

impl RunTracker for TestTracker {
    fn track(&self, started: StartedGeneration) -> TrackerFuture {
        let slot = Arc::clone(&self.started);
        let observed = Arc::clone(&self.observed);
        let terminal_writes = Arc::clone(&self.terminal_writes);
        let gate = self
            .gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .take();
        Box::pin(async move {
            observed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(TrackedRun::from_started(&started));
            *slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(started);

            if let Some(gate) = gate {
                let _ = gate.await;
            }

            // Take the run back out: the tracker owns persistence in this
            // fake exactly like the real tracker does.
            let Some(run) = slot
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .take()
            else {
                return;
            };
            let patch = GenerationPatch {
                status: Field::Value(GenerationStatus::Completed),
                phase: Field::Value(GenerationPhase::Completed),
                completed_date: Field::Value(run.store.now_iso()),
                generated_time: Field::Value("1.0s".to_string()),
                ..GenerationPatch::default()
            };
            let _ = run
                .store
                .patch_generation(&run.workflow_id, &run.generation_id, patch)
                .await;
            terminal_writes
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(run.generation_id.clone());
            // Dropping the StartedGeneration drops the subscription.
        })
    }
}

// ---------------------------------------------------------------------------
// Polling helpers
// ---------------------------------------------------------------------------

/// Poll a synchronous predicate until it holds (5 s ceiling).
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

/// Normalize bytes for readable assertion output in panics.
pub fn pretty(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}
