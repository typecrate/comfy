//! The process-wide pod registry: ONE persistent connection per normalized
//! pod URL, single-flight connect/adopt, spawner selection, and the pure
//! `GET /v1/comfy/cloud` snapshot read.
//!
//! TypeScript origins:
//!   * `endpoints/cloud/cloud.ts` - `spawnCloudPod`, `spawnFromCandidates`,
//!     `availableGpus`, `listCloudPods` and the `SpawnCloudPodError` kinds;
//!   * `endpoints/cloud/pod-socket.ts:471-626` - the `podSockets` map,
//!     `podKey`, `connectPodSocket` (adopt-or-connect), `getPodSocket`,
//!     `listPodSockets`, `closeAllPodSockets`.
//!
//! PROCESS-WIDE SHARING (accepted discovery): exactly one [`PodRegistry`] is
//! constructed for the whole server process and cloned into the gateway 9000,
//! cloud 9300 and workflows 9350 listener states. `PodRegistry` is `Clone` over
//! an `Arc`; every clone addresses the same connections, client ids and
//! queues. There is deliberately no global singleton - the orchestrator owns
//! the instance, which keeps tests isolated and parallel.
//!
//! SINGLE FLIGHT: each registry slot owns a `tokio::sync::Mutex` serializing
//! connect/adopt for that key. It is held across the handshake awaits (the
//! ONE awaited lock per pod, never the registry map lock), so concurrent
//! status/run/submit adoption can never open a second socket with a different
//! client id. The registry map lock is only held for in-memory map lookups and
//! is never held across an await.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Instant;

use url::Url;

use super::config::{CloudClock, CloudTimings, SpawnerRegistry, SystemCloudClock};
use super::connection::{ConnectionRegistry, PodConnection, lock};
use super::health::{PodStatusDocument, probe_pod_health};
use super::snapshot::PodSocketInfo;
use super::socket::{DefaultPodSocketConnector, PodSocketConnector};
use super::spawner::{SpawnAttempt, SpawnCandidate, SpawnResult, spawn_from_candidates};
use super::url::{new_client_id, normalize_pod_url, pod_key, websocket_url};

/// Server name echoed for an operator spawner-URL override
/// (`cloud.ts:254`).
pub const SPAWNER_OVERRIDE_NAME: &str = "override";

// ── Public option/data types ──────────────────────────────────────────────

/// Construction options for [`PodRegistry::with_options`].
///
/// `Default` uses [`CloudTimings::production_defaults`] (NOT the environment)
/// so test builds are deterministic; production wiring should pass
/// [`CloudTimings::from_env`].
pub struct PodRegistryOptions {
    /// Ordered GPU -> spawner registry.
    pub spawners: SpawnerRegistry,
    /// Timing knobs for every pod connection.
    pub timings: CloudTimings,
    /// Operator spawner override: one candidate independent of GPU
    /// (`variables.spawnerUrl` in the origin).
    pub spawner_url_override: Option<String>,
    /// Custom websocket connector (default: plain `tokio-tungstenite`).
    pub connector: Option<Arc<dyn PodSocketConnector>>,
    /// Injectable timestamp clock (default: UTC system clock).
    pub clock: Option<Arc<dyn CloudClock>>,
}

impl Default for PodRegistryOptions {
    fn default() -> Self {
        Self {
            spawners: SpawnerRegistry::default(),
            timings: CloudTimings::production_defaults(),
            spawner_url_override: None,
            connector: None,
            clock: None,
        }
    }
}

impl std::fmt::Debug for PodRegistryOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PodRegistryOptions")
            .field("spawners", &self.spawners)
            .field("timings", &self.timings)
            .field("spawner_url_override", &self.spawner_url_override)
            .field("connector", &self.connector.as_ref().map(|_| "<connector>"))
            .field("clock", &self.clock.as_ref().map(|_| "<clock>"))
            .finish()
    }
}

/// Optional spawn/adopt metadata echoed by the GET list.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PodMeta {
    /// GPU the pod was spawned on.
    pub gpu: Option<String>,
    /// Spawn-time pod name.
    pub name: Option<String>,
}

impl PodMeta {
    /// Empty metadata.
    pub fn new() -> Self {
        Self::default()
    }

    /// Builder: GPU echo.
    pub fn with_gpu(mut self, gpu: impl Into<String>) -> Self {
        self.gpu = Some(gpu.into());
        self
    }

    /// Builder: pod name.
    pub fn with_name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }
}

/// Create-mode options (the origin's `SpawnCloudPodOptions`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpawnOptions {
    /// GPU key to spawn on. Ignored when a spawner override runs.
    pub gpu: Option<String>,
    /// Optional pod name passed to the spawner as `?name=`.
    pub name: Option<String>,
    /// Per-call spawner override (operator/test) - a single candidate instead
    /// of the GPU registry. The registry-level override is the fallback.
    pub spawner_url: Option<String>,
}

/// A spawned pod whose persistent websocket is ALREADY connected and held.
#[derive(Clone, Debug)]
pub struct SpawnedPod {
    /// Public native ComfyUI URL from the spawner's redirect `Location`
    /// (raw header value, exactly as the origin returned it).
    pub location: String,
    /// The registered, websocket-connected pod connection.
    pub connection: PodConnection,
    /// Echo of the requested GPU (`None` for an override-only spawn).
    pub gpu: Option<String>,
    /// Winning registry server name (`"override"` for an override).
    pub server: Option<String>,
    /// Earlier per-server failures, in order.
    pub attempts: Vec<SpawnAttempt>,
}

/// Why a fresh connect/adopt failed. The message is the origin's
/// `error.message` (the last handshake error, or the reconnect-timeout text);
/// T9 wraps it in the endpoint's 502 body.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct PodConnectError {
    /// Normalized pod URL key.
    pub key: String,
    /// Handshake attempts made before giving up (0 for reconnect waits).
    pub attempts: usize,
    /// Human-readable failure.
    pub message: String,
}

/// The four typed spawn failures the create endpoint maps to 400/502/503
/// (`cloud.ts:203-238`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpawnErrorKind {
    /// No `gpu` and no spawner override -> 400.
    MissingGpu,
    /// GPU absent from the registry -> 400.
    UnknownGpu,
    /// Every configured spawner failed -> 503.
    SpawnFailed,
    /// The spawner produced a pod whose websocket refused -> 502.
    SocketRefused,
}

/// Typed spawn failure carrying everything an endpoint response needs.
#[derive(Clone, Debug)]
pub struct SpawnError {
    /// Endpoint mapping discriminator.
    pub kind: SpawnErrorKind,
    /// Human-readable message (the origin's `error.message`).
    pub message: String,
    /// Requested GPU, when one was requested.
    pub gpu: Option<String>,
    /// Available GPU keys at failure time (400 responses expose these).
    pub available_gpus: Vec<String>,
    /// Per-server spawner failures, in order.
    pub attempts: Vec<SpawnAttempt>,
    /// The spawned pod URL when the socket refused it.
    pub location: Option<String>,
}

impl std::fmt::Display for SpawnError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for SpawnError {}

// ── Registry internals ────────────────────────────────────────────────────

/// One registry slot per normalized key. The slot outlives its connection so
/// the per-key connect lock stays a stable single-flight gate; an empty slot
/// is invisible to `get`/`list`.
pub(crate) struct PodSlot {
    connect_lock: tokio::sync::Mutex<()>,
    connection: Mutex<Option<PodConnection>>,
}

impl Default for PodSlot {
    fn default() -> Self {
        Self {
            connect_lock: tokio::sync::Mutex::new(()),
            connection: Mutex::new(None),
        }
    }
}

impl PodSlot {
    fn current(&self) -> Option<PodConnection> {
        lock(&self.connection).clone()
    }

    fn replace(&self, connection: Option<PodConnection>) {
        *lock(&self.connection) = connection;
    }
}

/// Shared registry state behind every [`PodRegistry`] clone.
pub(crate) struct RegistryInner {
    spawners: SpawnerRegistry,
    timings: CloudTimings,
    spawner_url_override: Option<String>,
    connector: Arc<dyn PodSocketConnector>,
    clock: Arc<dyn CloudClock>,
    http: reqwest::Client,
    spawner_http: reqwest::Client,
    slots: Mutex<BTreeMap<String, Arc<PodSlot>>>,
    next_connection_id: AtomicU64,
}

impl RegistryInner {
    fn slot_for(&self, key: &str) -> Arc<PodSlot> {
        Arc::clone(
            lock(&self.slots)
                .entry(key.to_string())
                .or_insert_with(|| Arc::new(PodSlot::default())),
        )
    }

    fn next_connection_id(&self) -> u64 {
        self.next_connection_id.fetch_add(1, Ordering::Relaxed)
    }

    fn registry_weak(self: &Arc<Self>) -> Weak<dyn ConnectionRegistry> {
        // Coerce to the trait object first so the Weak does not keep the
        // registry alive through the connection (no Arc cycle).
        let shared: Arc<dyn ConnectionRegistry> = self.clone();
        Arc::downgrade(&shared)
    }

    /// Await the next reconnect/termination state transition. Callers pair
    /// this with a bounded sleep, so a missed notification only costs one
    /// cadence tick.
    async fn wait_for_reconnect(&self, connection: &PodConnection) -> Result<(), PodConnectError> {
        let deadline = Instant::now() + CloudTimings::duration(self.timings.connect_timeout_ms);
        loop {
            if connection.is_closed() || Instant::now() >= deadline {
                return Err(PodConnectError {
                    key: connection.key().to_string(),
                    attempts: 0,
                    message: format!(
                        "Pod {} never reconnected its ComfyUI websocket",
                        connection.key()
                    ),
                });
            }
            if connection.is_active() {
                return Ok(());
            }
            let now = Instant::now();
            if now >= deadline {
                continue;
            }
            let wait = deadline
                .saturating_duration_since(now)
                .min(CloudTimings::duration(self.timings.connect_retry_ms));
            tokio::select! {
                _ = connection.wait_state_changed() => {}
                _ = tokio::time::sleep(wait) => {}
            }
        }
    }
}

impl ConnectionRegistry for RegistryInner {
    fn remove_connection(&self, key: &str, connection_id: u64) {
        let Some(slot) = lock(&self.slots).get(key).cloned() else {
            return;
        };
        let mut current = lock(&slot.connection);
        if current.as_ref().map(PodConnection::id) == Some(connection_id) {
            *current = None;
        }
    }
}

/// Build the HTTP clients: pod traffic uses a plain client; spawner traffic
/// MUST NOT follow redirects (the Location is the pod URL). `.no_proxy()`
/// keeps loopback tests and direct cloud URLs deterministic even when the
/// developer shell exports proxy variables.
fn build_http_clients() -> (reqwest::Client, reqwest::Client) {
    let http = reqwest::Client::builder()
        .no_proxy()
        .build()
        .unwrap_or_else(|error| {
            tracing::error!(%error, "Failed to build the pod HTTP client");
            reqwest::Client::new()
        });
    let spawner_http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .unwrap_or_else(|error| {
            tracing::error!(%error, "Failed to build the spawner HTTP client");
            reqwest::Client::new()
        });
    (http, spawner_http)
}

// ── The public registry handle ────────────────────────────────────────────

/// Cloneable handle to the process-wide pod registry. See the module docs for
/// sharing/single-flight guarantees.
#[derive(Clone)]
pub struct PodRegistry {
    inner: Arc<RegistryInner>,
}

impl std::fmt::Debug for PodRegistry {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PodRegistry")
            .field("available_gpus", &self.available_gpus())
            .field("pods", &self.list().len())
            .finish()
    }
}

impl PodRegistry {
    /// Construct a registry from an ordered spawner registry + timings.
    /// Uses the default plain websocket connector and the system clock.
    pub fn new(spawners: SpawnerRegistry, timings: CloudTimings) -> Self {
        Self::with_options(PodRegistryOptions {
            spawners,
            timings,
            ..PodRegistryOptions::default()
        })
    }

    /// Construct a registry from full options (connector/clock injection).
    pub fn with_options(options: PodRegistryOptions) -> Self {
        let (http, spawner_http) = build_http_clients();
        Self {
            inner: Arc::new(RegistryInner {
                spawners: options.spawners,
                timings: options.timings,
                spawner_url_override: options.spawner_url_override,
                connector: options
                    .connector
                    .unwrap_or_else(|| Arc::new(DefaultPodSocketConnector)),
                clock: options.clock.unwrap_or_else(|| Arc::new(SystemCloudClock)),
                http,
                spawner_http,
                slots: Mutex::new(BTreeMap::new()),
                next_connection_id: AtomicU64::new(1),
            }),
        }
    }

    /// The configured spawner registry.
    pub fn spawners(&self) -> &SpawnerRegistry {
        &self.inner.spawners
    }

    /// The active timing knobs.
    pub fn timings(&self) -> &CloudTimings {
        &self.inner.timings
    }

    /// The shared pod HTTP client (health probes by T9 use this).
    pub fn http_client(&self) -> &reqwest::Client {
        &self.inner.http
    }

    /// The configured GPU keys, in declaration order (`available_gpus`).
    pub fn available_gpus(&self) -> Vec<String> {
        self.inner.spawners.available_gpus()
    }

    // ── connect / adopt / spawn ────────────────────────────────────────

    /// Connect (or reuse) the pod's ONE persistent websocket.
    ///
    /// * A healthy existing connection is returned as-is, refreshing spawn
    ///   metadata when provided (`status` adoption).
    /// * A pod mid-reconnect is AWAITED (up to the connect budget) instead of
    ///   replaced: the reconnect loop holds the registry entry and the SAME
    ///   client id, so adopting a fresh socket here would orphan every
    ///   in-flight prompt. A terminal pod fails the await.
    /// * Otherwise the handshake is retried on the connect cadence until the
    ///   connect budget is spent (fresh pods boot for a few seconds after the
    ///   spawner's 302). Only success registers anything: a failed fresh
    ///   connect leaves `list`/`get` empty for the key.
    ///
    /// The per-key flight lock makes concurrent connect/adopt single-flight.
    pub async fn connect(
        &self,
        pod_url: &Url,
        meta: Option<PodMeta>,
    ) -> Result<PodConnection, PodConnectError> {
        let key = pod_key(pod_url);
        let slot = self.inner.slot_for(&key);
        // Single-flight for this key. This async lock is held across socket
        // awaits BY DESIGN; the registry map lock is not.
        let _flight = slot.connect_lock.lock().await;

        if let Some(existing) = slot.current() {
            if !existing.is_closed() {
                if existing.is_active() {
                    if let Some(meta) = meta.as_ref() {
                        existing.refresh_meta(meta.gpu.as_deref(), meta.name.as_deref());
                    }
                    return Ok(existing);
                }
                if existing.is_reconnecting() {
                    if let Some(meta) = meta.as_ref() {
                        existing.refresh_meta(meta.gpu.as_deref(), meta.name.as_deref());
                    }
                    self.inner.wait_for_reconnect(&existing).await?;
                    return Ok(existing);
                }
                // Registered but neither active nor reconnecting: a transient
                // decayed entry (the origin deleted it and reconnected too).
            }
            slot.replace(None);
        }

        let client_id = new_client_id();
        let websocket = websocket_url(pod_url, &client_id);
        let gpu = meta.as_ref().and_then(|meta| meta.gpu.clone());
        let name = meta.as_ref().and_then(|meta| meta.name.clone());
        let deadline =
            Instant::now() + CloudTimings::duration(self.inner.timings.connect_timeout_ms);
        let mut attempts = 0usize;
        let mut last_error = String::from("Timed out connecting to ComfyUI websocket");

        loop {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            attempts += 1;
            // Per-attempt budget mirrors waitForSocketOpen's min(retry,
            // remaining) window; a slow handshake still consumes one cadence.
            let attempt_budget = deadline
                .saturating_duration_since(now)
                .min(CloudTimings::duration(self.inner.timings.connect_retry_ms));
            match tokio::time::timeout(attempt_budget, self.inner.connector.connect(&websocket))
                .await
            {
                Ok(Ok(socket)) => {
                    let connection = PodConnection::spawn_live(
                        self.inner.registry_weak(),
                        self.inner.next_connection_id(),
                        pod_url.clone(),
                        client_id.clone(),
                        gpu,
                        name,
                        self.inner.timings.clone(),
                        Arc::clone(&self.inner.clock),
                        self.inner.http.clone(),
                        Arc::clone(&self.inner.connector),
                        socket,
                    );
                    // Register only AFTER the handshake: list/get can never
                    // observe a socket-less "connecting" pod.
                    slot.replace(Some(connection.clone()));
                    return Ok(connection);
                }
                Ok(Err(error)) => last_error = error,
                Err(_) => {
                    last_error = String::from("Timed out connecting to ComfyUI websocket");
                }
            }
            if Instant::now() >= deadline {
                break;
            }
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            tokio::time::sleep(
                deadline
                    .saturating_duration_since(now)
                    .min(CloudTimings::duration(self.inner.timings.connect_retry_ms)),
            )
            .await;
        }

        // A failed fresh connect registers NOTHING (the origin throws before
        // setting the map entry). Keeping the empty slot preserves the stable
        // per-key flight lock; list/get skip it.
        Err(PodConnectError {
            key,
            attempts,
            message: last_error,
        })
    }

    /// Convenience [`Self::connect`] for a raw URL string; an invalid URL is
    /// reported with the origin's `Invalid pod_url` text.
    pub async fn connect_str(
        &self,
        pod_url: &str,
        meta: Option<PodMeta>,
    ) -> Result<PodConnection, PodConnectError> {
        let url = normalize_pod_url(pod_url).map_err(|error| PodConnectError {
            key: pod_url.to_string(),
            attempts: 0,
            message: error.to_string(),
        })?;
        self.connect(&url, meta).await
    }

    /// Spawn one pod through the configured spawner chain and hold its
    /// persistent websocket, or return a typed failure.
    ///
    /// Transport-only: no HTTP status mapping, no health probe (the create
    /// endpoint enriches the returned connection; the run orchestrator only
    /// needs it).
    // The error intentionally carries every field the create endpoint's
    // 400/502/503 bodies need (message, GPU list, attempts, location); boxing
    // it would only push a second allocation onto that rare path.
    #[allow(clippy::result_large_err)]
    pub async fn spawn(&self, options: SpawnOptions) -> Result<SpawnedPod, SpawnError> {
        let available_gpus = self.available_gpus();
        let candidates = if let Some(override_url) = options
            .spawner_url
            .as_ref()
            .or(self.inner.spawner_url_override.as_ref())
        {
            vec![SpawnCandidate {
                server: SPAWNER_OVERRIDE_NAME.to_string(),
                url: override_url.clone(),
            }]
        } else {
            let Some(gpu) = options.gpu.as_deref() else {
                return Err(SpawnError {
                    kind: SpawnErrorKind::MissingGpu,
                    message: "Missing gpu — specify which GPU to spawn the pod on".to_string(),
                    gpu: None,
                    available_gpus,
                    attempts: Vec::new(),
                    location: None,
                });
            };
            match self.inner.spawners.spawners(gpu) {
                Some(chain) if !chain.is_empty() => chain
                    .iter()
                    .map(|(server, url)| SpawnCandidate {
                        server: server.clone(),
                        url: url.clone(),
                    })
                    .collect(),
                _ => {
                    return Err(SpawnError {
                        kind: SpawnErrorKind::UnknownGpu,
                        message: format!("Unknown gpu: {gpu}"),
                        gpu: options.gpu.clone(),
                        available_gpus,
                        attempts: Vec::new(),
                        location: None,
                    });
                }
            }
        };

        let result: SpawnResult = spawn_from_candidates(
            &self.inner.spawner_http,
            &candidates,
            options.name.as_deref(),
        )
        .await;

        let Some(location) = result.location else {
            let gpu_label = options.gpu.as_deref().unwrap_or(SPAWNER_OVERRIDE_NAME);
            return Err(SpawnError {
                kind: SpawnErrorKind::SpawnFailed,
                message: format!(
                    "No server available to spawn gpu={gpu_label} — every spawner failed"
                ),
                gpu: options.gpu,
                available_gpus,
                attempts: result.attempts,
                location: None,
            });
        };

        let pod_url = match Url::parse(&location) {
            Ok(url) => url,
            Err(error) => {
                return Err(SpawnError {
                    kind: SpawnErrorKind::SocketRefused,
                    message: format!("Spawned pod refused the direct ComfyUI websocket: {error}"),
                    gpu: options.gpu,
                    available_gpus,
                    attempts: result.attempts,
                    location: Some(location),
                });
            }
        };
        let meta = PodMeta {
            gpu: options.gpu.clone(),
            name: options.name.clone(),
        };
        match self.connect(&pod_url, Some(meta)).await {
            Ok(connection) => Ok(SpawnedPod {
                location,
                connection,
                gpu: options.gpu,
                server: result.server,
                attempts: result.attempts,
            }),
            Err(error) => Err(SpawnError {
                kind: SpawnErrorKind::SocketRefused,
                message: format!(
                    "Spawned pod refused the direct ComfyUI websocket: {}",
                    error.message
                ),
                gpu: options.gpu,
                available_gpus,
                attempts: result.attempts,
                location: Some(location),
            }),
        }
    }

    // ── reads ──────────────────────────────────────────────────────────

    /// The pod's live connection, or `None` for unknown/terminated pods.
    /// A pod mid-reconnect counts as live: its registry entry and client id
    /// survive and the reconnect loop may restore the socket at any moment.
    /// Submission paths gate on this; unknown pods are never reconnected here
    /// (only connect/spawn/status adoption calls [`Self::connect`]).
    pub fn get(&self, pod_url: &Url) -> Option<PodConnection> {
        let key = pod_key(pod_url);
        self.get_key(&key)
    }

    /// [`Self::get`] for a raw URL string; invalid URLs are simply unknown.
    pub fn get_by_str(&self, pod_url: &str) -> Option<PodConnection> {
        let url = normalize_pod_url(pod_url).ok()?;
        self.get(&url)
    }

    fn get_key(&self, key: &str) -> Option<PodConnection> {
        let slot = lock(&self.inner.slots).get(key).cloned()?;
        let connection = slot.current()?;
        if connection.is_usable() {
            Some(connection)
        } else {
            None
        }
    }

    /// `GET /v1/comfy/cloud` payload: every registered pod with its queue.
    /// PURE registry read - no pod is contacted. Slots are stepped outside the
    /// registry map lock, so a connection lock can never deadlock the map.
    pub fn list(&self) -> Vec<PodSocketInfo> {
        let connections: Vec<PodConnection> = {
            let slots = lock(&self.inner.slots);
            slots.values().filter_map(|slot| slot.current()).collect()
        };
        connections
            .iter()
            .filter_map(PodConnection::snapshot)
            .collect()
    }

    /// Health/status document for an already-connected pod (the create
    /// endpoint's enrichment and the status response body). Never errors;
    /// HTTP failures are diagnostic fields, not failures.
    pub async fn probe_health(&self, pod_url: &Url) -> PodStatusDocument {
        probe_pod_health(&self.inner.http, pod_url, &self.inner.timings).await
    }

    // ── teardown ───────────────────────────────────────────────────────

    /// Terminate every registered pod (process teardown / tests). Subscribers
    /// are NOT evented - this is server-level shutdown, not a pod failure
    /// (the origin's `closeAllPodSockets`).
    pub fn close_all(&self) {
        let connections: Vec<PodConnection> = {
            let slots = lock(&self.inner.slots);
            slots.values().filter_map(|slot| slot.current()).collect()
        };
        for connection in connections {
            connection.close_quietly();
        }
        lock(&self.inner.slots).clear();
    }
}
