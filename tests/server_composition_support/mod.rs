//! Shared fixtures for the T16 composition tests.
//!
//! Everything here is the production path plus deterministic injections:
//! `server::bind_with` builds the real runtime (one store/pod registry/run
//! service), binds three real ephemeral loopback listeners and serves the
//! production router tree. The fixture only replaces the wall clock (exact ids
//! and timestamps), the cloud timing knobs (no pod exists, so placement fails
//! immediately) and the HTTP clients (`no_proxy`, so the host environment
//! cannot change routing).
//!
//! Scratch roots live under `<repo>/Temp/typecrate-comfy-t16/` (the repository
//! scratch rule; never OS temp), keyed by pid + a process counter, and are
//! deleted on drop.

#![allow(dead_code)]

use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use chrono::{DateTime, Local, LocalResult, TimeZone, Utc};
use serde_json::{Value, json};

use typecrate_comfy::cloud::CloudTimings;
use typecrate_comfy::config::{ComfyConfig, ComfyVault};
use typecrate_comfy::run::RunService;
use typecrate_comfy::server::{self, RuntimeOptions};
use typecrate_comfy::store::ComfyStore;
use typecrate_comfy::time::{Clock, FixedClock};
use typecrate_comfy::transport::Shutdown;

/// Base64 encoder used by the result-asset fixture (same crate the server uses).
pub use base64::engine::general_purpose::STANDARD as BASE64;

static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

/// One disposable database root below `<repo>/Temp/typecrate-comfy-t16/`.
pub struct TempRoot {
    path: PathBuf,
}

impl TempRoot {
    /// Create the root directory, replacing any stale directory from a crashed
    /// earlier run with the same pid+sequence (impossible within one process,
    /// possible after pid reuse).
    pub fn new(label: &str) -> Self {
        let sequence = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/typecrate-comfy-t16")
            .join(format!("{}-{sequence}-{label}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("the Temp fixture root is creatable");
        Self { path }
    }

    /// The disposable database root.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// Local 2026-08-06 12:34:56, the suite's pinned instant.
pub fn fixed_local() -> DateTime<Local> {
    match Local.with_ymd_and_hms(2026, 8, 6, 12, 34, 56) {
        LocalResult::Single(value) => value,
        LocalResult::Ambiguous(earlier, _) => earlier,
        LocalResult::None => panic!("the pinned local test instant does not exist"),
    }
}

/// The pinned instant as `toISOString()` milliseconds.
pub fn fixed_iso() -> String {
    fixed_local()
        .with_timezone(&Utc)
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

/// A clock pinned to [`fixed_local`].
fn fixed_clock() -> Arc<dyn Clock> {
    Arc::new(FixedClock::new(fixed_local()))
}

/// Production timings compressed to the values the T13 suites use, so the
/// no-pod placement failure (and any future fast-fail probe) settles quickly.
fn fast_timings() -> CloudTimings {
    CloudTimings::production_defaults()
        .with_connect(1_500, 25)
        .with_reconnect(1_500, 25)
        .with_heartbeat(60_000)
        .with_recovery(200, 5, 200)
        .with_submit_retry(1_000, 10)
        .with_idle_timeout(-1)
        .with_health_probe_timeout(500)
}

/// Two GPUs in declaration order, so `available_gpus` proves the runtime was
/// built from THIS config's vault (not the exported default artifact).
fn test_config(root: &Path) -> ComfyConfig {
    ComfyConfig::new(root)
        .with_host("127.0.0.1")
        .with_ports(0, 0, 0)
        .with_vault(ComfyVault {
            cloud_service_endpoints: vec![
                (
                    "TestGPU".to_string(),
                    vec![(
                        "spawner-a".to_string(),
                        "http://127.0.0.1:9/spawn-a".to_string(),
                    )],
                ),
                (
                    "SecondGPU".to_string(),
                    vec![(
                        "spawner-b".to_string(),
                        "http://127.0.0.1:9/spawn-b".to_string(),
                    )],
                ),
            ],
        })
}

/// The dashboard-shaped ComfyUI document used by both scenarios.
///
/// `nodes` gives `nodeCount = 2`; the two types become the tags in first-seen
/// lowercase order; `extra.inputFields` keeps only its string members.
pub fn document() -> Value {
    json!({
        "nodes": [
            {"id": 1, "type": "LoadImage", "inputs": []},
            {"id": 2, "type": "SaveImage", "inputs": []}
        ],
        "links": [],
        "extra": {"inputFields": ["seed", 42, "steps"]}
    })
}

/// Exact workflow metadata for [`document`] at the pinned instant.
pub fn workflow_meta(name: &str, description: &str, id: &str) -> Value {
    json!({
        "id": id,
        "name": name,
        "description": description,
        "nodeCount": 2,
        "createdDate": fixed_iso(),
        "modifiedDate": fixed_iso(),
        "tags": ["loadimage", "saveimage"],
        "inputFields": ["seed", "steps"],
    })
}

/// Raw bytes behind the `data:image/png` result fixture.
///
/// The server never parses PNG structure; it only decodes the base64 body,
/// writes `0.png` and serves the bytes back byte-for-byte (including ranges).
pub fn asset_bytes() -> &'static [u8] {
    b"\x89PNG\r\n\x1a\ncompose-range-body"
}

/// A client that never follows redirects (every hop is asserted explicitly).
pub fn no_redirect_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("the no-redirect test client builds")
}

/// An ordinary dashboard-shaped client: follows up to ten redirects, including
/// the gateway's 307s (method + body replayed) and the result route's 302.
pub fn following_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::limited(10))
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("the redirect-following test client builds")
}

/// One response header as a string (panics when absent, so a missing header is
/// a test failure rather than a skipped assertion).
pub fn header(response: &reqwest::Response, name: &str) -> String {
    response
        .headers()
        .get(name)
        .unwrap_or_else(|| panic!("missing header {name}"))
        .to_str()
        .expect("header is ASCII")
        .to_string()
}

/// A running production server on three ephemeral ports.
pub struct RunningServer {
    /// Keeps the disposable database root alive for the test's lifetime.
    _root: TempRoot,
    /// Gateway listener address.
    pub gateway: SocketAddr,
    /// Cloud worker listener address.
    pub cloud: SocketAddr,
    /// Workflows collection worker listener address.
    pub workflows: SocketAddr,
    store: Arc<ComfyStore>,
    service: RunService,
    shutdown: Shutdown,
    task: tokio::task::JoinHandle<io::Result<()>>,
}

impl RunningServer {
    /// Build the runtime and bind/serve all three listeners.
    pub async fn start(label: &str) -> Self {
        let root = TempRoot::new(label);
        let config = test_config(root.path());
        let options = RuntimeOptions::new(fast_timings())
            .with_store_clock(fixed_clock())
            .with_tracker_http_client(no_redirect_client());
        let bound = server::bind_with(&config, options)
            .await
            .expect("three ephemeral listeners bind");
        let gateway = bound.gateway_addr();
        let cloud = bound.cloud_addr();
        let workflows = bound.workflows_addr();
        let store = Arc::clone(bound.store());
        let service = bound.service().clone();

        let shutdown = Shutdown::new();
        let task = tokio::spawn(bound.serve(shutdown.clone()));
        Self {
            _root: root,
            gateway,
            cloud,
            workflows,
            store,
            service,
            shutdown,
            task,
        }
    }

    /// Absolute URL for a path on one listener.
    pub fn url(&self, address: SocketAddr, path: &str) -> String {
        format!("http://{address}{path}")
    }

    /// The runtime's shared store.
    pub fn store(&self) -> &Arc<ComfyStore> {
        &self.store
    }

    /// The runtime's shared run service.
    pub fn service(&self) -> &RunService {
        &self.service
    }

    /// Trigger a graceful shutdown and require all three listeners to drain.
    pub async fn stop(self) {
        self.shutdown.trigger();
        let joined = tokio::time::timeout(Duration::from_secs(5), self.task)
            .await
            .expect("all listeners stop after shutdown")
            .expect("the serve task joins");
        joined.expect("the listener shutdown is clean");
    }
}

/// Poll the gateway generation route until the background run persists its
/// terminal failure, returning the final JSON body.
pub async fn wait_for_generation_failure(client: &reqwest::Client, url: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let response = client
            .get(url)
            .send()
            .await
            .expect("the generation read reaches the gateway");
        assert_eq!(response.status().as_u16(), 200);
        let body = response.json::<Value>().await.expect("generation json");
        if body["generation"]["status"] == "failed" {
            return body;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the background run never persisted a failure: {body}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Wait until `execute_run` released its active registration (the patch to
/// `failed` and the unregister are separate steps, so the poll above can see
/// the terminal record first).
pub async fn wait_for_run_release(service: &RunService, workflow_id: &str, generation_id: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while service.is_run_active(workflow_id, generation_id) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the finished run stayed registered as active"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}
