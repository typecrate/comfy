//! Shared fixtures for the T9 Axum/socket integration tests.
//!
//! Fixtures live under the repo-root `Temp/typecrate-comfy-t9/` directory (the
//! repository scratch rule: never OS temp), keyed by pid + a per-process
//! counter so concurrently running test binaries cannot collide. Each
//! [`TempRoot`] deletes itself on drop.
//!
//! Every server is a REAL Axum listener on an ephemeral 127.0.0.1 port with a
//! no-redirect `reqwest` client, so status codes, headers, streamed bodies and
//! the raw media path all cross a real socket exactly like the dashboard.

#![allow(dead_code)]

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::Router;
use chrono::{DateTime, Local, LocalResult, TimeZone, Utc};
use reqwest::Response;
use reqwest::redirect::Policy;
use serde_json::Value;
use typecrate_comfy::store::ComfyStore;
use typecrate_comfy::time::{Clock, FixedClock};
use typecrate_comfy::workflow_http::workflow_router;

static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

/// A disposable directory below `<repo>/Temp/typecrate-comfy-t9/`.
pub struct TempRoot {
    path: PathBuf,
}

impl TempRoot {
    pub fn new(label: &str) -> Self {
        let sequence = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/typecrate-comfy-t9")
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

/// Build a local wall-clock instant (the id's LOCAL components are contractual).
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

/// UTC ISO-millis for the local instant (computed independently of production).
pub fn iso_of(local: &DateTime<Local>) -> String {
    local
        .with_timezone(&Utc)
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

/// The historical LOCAL `YYYYMMDD-HHMMSS` id shape.
pub fn stamp_of(local: &DateTime<Local>) -> String {
    local.format("%Y%m%d-%H%M%S").to_string()
}

/// A `FixedClock` pinned to local 2026-08-06 12:34:56 (the suite's default).
pub fn pinned_clock() -> (DateTime<Local>, Arc<dyn Clock>) {
    let local = local_time(2026, 8, 6, 12, 34, 56);
    (local, Arc::new(FixedClock::new(local)))
}

/// The default pinned instant's ISO string and local id stamp.
pub fn default_iso() -> String {
    iso_of(&local_time(2026, 8, 6, 12, 34, 56))
}

pub fn default_stamp() -> String {
    stamp_of(&local_time(2026, 8, 6, 12, 34, 56))
}

/// The short LOCAL `DDHHMMSS` generation fallback stamp at the pinned instant
/// (`06123456`), computed independently of the production formatter.
pub fn default_generation_stamp() -> String {
    local_time(2026, 8, 6, 12, 34, 56)
        .format("%d%H%M%S")
        .to_string()
}

/// Write a JSON document (fixtures need no canonical pretty form).
pub fn write_json(path: &Path, value: &Value) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("fixture directory is creatable");
    }
    std::fs::write(
        path,
        serde_json::to_vec_pretty(value).expect("fixture value serializes"),
    )
    .expect("fixture json is writable");
}

pub fn write_bytes(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("fixture directory is creatable");
    }
    std::fs::write(path, bytes).expect("fixture bytes are writable");
}

pub fn write_text(path: &Path, text: &str) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("fixture directory is creatable");
    }
    std::fs::write(path, text).expect("fixture text is writable");
}

pub fn read_json(path: &Path) -> Value {
    let bytes = std::fs::read(path).expect("fixture json exists");
    serde_json::from_slice(&bytes).expect("fixture json parses")
}

/// A live Axum server + its store + a no-redirect client.
pub struct TestServer {
    pub address: SocketAddr,
    pub store: Arc<ComfyStore>,
    pub root: TempRoot,
    pub client: reqwest::Client,
    server: tokio::task::JoinHandle<()>,
}

impl TestServer {
    /// Start the full non-cloud/non-run router (`workflow_router`).
    pub async fn start(label: &str, clock: Arc<dyn Clock>) -> Self {
        Self::start_with(label, clock, workflow_router).await
    }

    /// Start a caller-chosen router over a fresh store (composition tests).
    pub async fn start_with<F>(label: &str, clock: Arc<dyn Clock>, build: F) -> Self
    where
        F: FnOnce(Arc<ComfyStore>) -> Router,
    {
        let root = TempRoot::new(label);
        let store = Arc::new(ComfyStore::with_clock(root.path(), clock));
        let app = build(Arc::clone(&store));
        let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("an ephemeral localhost port is bindable");
        let address = listener.local_addr().expect("the listener has an address");
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let client = reqwest::Client::builder()
            .redirect(Policy::none())
            .no_proxy()
            .build()
            .expect("the test client builds");
        Self {
            address,
            store,
            root,
            client,
            server,
        }
    }

    pub fn url(&self, path: &str) -> String {
        format!("http://{}{path}", self.address)
    }

    pub async fn get(&self, path: &str) -> Response {
        self.client
            .get(self.url(path))
            .send()
            .await
            .expect("GET reaches the server")
    }

    pub async fn head(&self, path: &str) -> Response {
        self.client
            .head(self.url(path))
            .send()
            .await
            .expect("HEAD reaches the server")
    }

    pub async fn post_json(&self, path: &str, body: &Value) -> Response {
        self.client
            .post(self.url(path))
            .json(body)
            .send()
            .await
            .expect("POST reaches the server")
    }

    pub async fn patch_json(&self, path: &str, body: &Value) -> Response {
        self.client
            .patch(self.url(path))
            .json(body)
            .send()
            .await
            .expect("PATCH reaches the server")
    }

    pub async fn put_json(&self, path: &str, body: &Value) -> Response {
        self.client
            .put(self.url(path))
            .json(body)
            .send()
            .await
            .expect("PUT reaches the server")
    }

    pub async fn send_json(&self, method: reqwest::Method, path: &str, body: &Value) -> Response {
        self.client
            .request(method, self.url(path))
            .json(body)
            .send()
            .await
            .expect("JSON request reaches the server")
    }

    pub async fn send_raw(
        &self,
        method: reqwest::Method,
        path: &str,
        content_type: &str,
        body: Vec<u8>,
    ) -> Response {
        self.client
            .request(method, self.url(path))
            .header(reqwest::header::CONTENT_TYPE, content_type)
            .body(body)
            .send()
            .await
            .expect("raw request reaches the server")
    }

    pub async fn delete(&self, path: &str) -> Response {
        self.client
            .delete(self.url(path))
            .send()
            .await
            .expect("DELETE reaches the server")
    }

    pub async fn get_with_range(&self, path: &str, range: &str) -> Response {
        self.client
            .get(self.url(path))
            .header(reqwest::header::RANGE, range)
            .send()
            .await
            .expect("ranged GET reaches the server")
    }

    /// Root of one workflow folder.
    pub fn workflow_dir(&self, workflow_id: &str) -> PathBuf {
        self.root.path().join("comfy-workflows").join(workflow_id)
    }

    pub fn generation_dir(&self, workflow_id: &str) -> PathBuf {
        self.workflow_dir(workflow_id).join("generation")
    }

    pub fn preference_file(&self, profile: &str) -> PathBuf {
        self.root
            .path()
            .join("preferences")
            .join("variables")
            .join(format!("{profile}.json"))
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// Assert a JSON response status AND full body (exact, no subset matching).
pub async fn expect_json(response: Response, expected_status: u16, expected_body: Value) {
    let status = response.status().as_u16();
    let content_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned();
    let text = response
        .text()
        .await
        .expect("the response body is readable");
    assert_eq!(
        content_type, "application/json",
        "unexpected content type for status {status}; body {text}"
    );
    let body: Value =
        serde_json::from_str(&text).unwrap_or_else(|_| panic!("expected JSON, got {text}"));
    assert_eq!(status, expected_status, "unexpected status; body {body}");
    assert_eq!(body, expected_body);
}

/// Assert a JSON error envelope (status + exact `error` string).
pub async fn expect_error(response: Response, expected_status: u16, expected_message: &str) {
    expect_json(
        response,
        expected_status,
        serde_json::json!({ "error": expected_message }),
    )
    .await;
}

/// Header lookup as an owned string (empty when absent).
pub fn header(response: &Response, name: &str) -> String {
    response
        .headers()
        .get(name)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned()
}

/// Seed a workflow folder with a raw `meta.json` and `workflow.json`.
pub fn seed_workflow(root: &Path, workflow_id: &str, meta: &Value, document: &Value) {
    let dir = root.join("comfy-workflows").join(workflow_id);
    write_json(&dir.join("meta.json"), meta);
    write_json(&dir.join("workflow.json"), document);
}

/// A minimal dashboard metadata document.
pub fn workflow_meta(
    workflow_id: &str,
    name: &str,
    description: Option<&str>,
    modified: &str,
    tags: &[&str],
) -> Value {
    let mut meta = serde_json::json!({
        "id": workflow_id,
        "name": name,
        "nodeCount": 0,
        "createdDate": "2026-08-01T00:00:00.000Z",
        "modifiedDate": modified,
        "tags": tags,
        "inputFields": []
    });
    if let Some(description) = description {
        meta["description"] = Value::String(description.to_string());
    }
    meta
}

/// Seed one generation json (and optional log) below a workflow folder.
pub fn seed_generation(root: &Path, workflow_id: &str, generation_id: &str, entry: &Value) {
    let dir = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("generation");
    write_json(&dir.join(format!("{generation_id}.json")), entry);
}
