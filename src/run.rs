//! The server-owned run orchestrator: validation, prompt resolution, durable
//! 202 record, background placement/submission/tracking.
//!
//! TypeScript origin (the specification this module reproduces):
//!   * `packages/underload/comfy/src/server/jobs/workflow-run.ts` - validation
//!     order/messages, document source precedence, the durable -> registered ->
//!     meta-touch window, post-durable cleanup, the deferred background job;
//!   * `packages/underload/comfy/src/server/jobs/pod-placement.ts` - explicit
//!     adopt, `new`/`reuse`/`auto` policy, least-loaded scoring, typed
//!     placement error carrying the spawner attempts;
//!   * `packages/underload/comfy/src/server/jobs/active-runs.ts` + the store's
//!     reconciliation rule - see [`crate::active_runs`];
//!   * `packages/underload/comfy/src/server/endpoints/cloud/generation-runner.ts`
//!     - the shared pod-accepted contract (`start_generation_on_pod`);
//!   * `packages/underload/comfy/src/server/endpoints/cloud/generation-tracking.ts`
//!     - `failGenerationSubmission` and the tracker boundary this module
//!       defines as [`RunTracker`] (T10's `tracking` module implements it).
//!
//! # Two entry points, one submission path
//!
//! ```text
//! POST /v1/comfy/workflows/{id}/run
//!   RunService::start_run        validation + prompt + durable record + 202
//!   RunService::execute_run      background: placement -> submit -> track
//!                                (scheduled by the caller AFTER the response)
//! POST /v1/comfy/cloud/prompt (server-side branch)
//!   RunService::start_generation_on_pod
//!                                caller knows the generation + pod; convert,
//!                                submit, patch accepted state, hand out the
//!                                Subscription for tracking
//! ```
//!
//! # Durable ordering (the invariant reconciliation depends on)
//!
//! [`crate::store::generation::ComfyStore::create_generation`] writes the
//! generation json, then runs the synchronous `on_durable` callback, then
//! touches `meta.json`. [`RunService::start_run`] registers the active run in
//! that callback (and captures the durable entry), so the observable states
//! are only (a) durable + registered or (b) terminal failed - never durable +
//! unregistered + non-terminal. If the meta touch fails, the record is
//! terminalized FIRST and unregistered SECOND, then the request answers 500
//! `Failed to create the run record: <reason>`; pre-durable failures answer the
//! origin's global `Internal Server Error` 500 and leave no file behind.
//!
//! # Background contract
//!
//! [`RunService::execute_run`] never returns an error and never rejects:
//! every placement/spawn/submission failure persists a terminal `failed`
//! record (status + phase + error + completedDate, `result: []`,
//! `generatedTime: null`, `attempts` only when a submission outcome carried
//! them). Rejected/gave-up submissions are already terminal inside
//! [`RunService::start_generation_on_pod`]. An accepted submission keeps the
//! active registration until the injected [`RunTracker`] future resolves (i.e.
//! until the tracker persisted its terminal state), then unregisters. A
//! background failure is NEVER turned into a late HTTP error.
//!
//! # Ownership boundaries
//!
//! This module owns no Axum route and no concrete tracker. It returns
//! [`RunError`] (status + JSON body) so the transport layer maps responses
//! losslessly, and [`StartedGeneration`] so the tracker adapter (T10) gets the
//! real [`PodConnection`] + [`Subscription`] plus every id/time/store the
//! `.log` trail needs. `RunService::start_generation_on_pod` is the reusable
//! cloud-prompt submission: it preserves the caller's `extra_data` verbatim,
//! while the run path adds `workflow_id`/`generation_id` as the pod-side
//! recovery key.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};

use serde_json::{Map, Value, json};
use url::Url;

use crate::cloud::{
    PendingSubmissionGuard, PodConnection, PodMeta, PodPromptRecoveryMatch, PodRegistry,
    PodSocketInfo, PromptAck, PromptPayload, SpawnAttempt, SpawnOptions, SubmitOutcome,
    Subscription,
};
use crate::model::{
    Field, GenerationEntry, GenerationPatch, GenerationPhase, GenerationStatus, js_string, js_trim,
};
use crate::preferences::{DEFAULT_PREFERENCE_PROFILE, is_preference_profile_value};
use crate::prompt::workflow_to_api_prompt;
use crate::store::generation::CreateGenerationInput;
use crate::store::{ComfyStore, WorkflowPaths};

// ---------------------------------------------------------------------------
// Public literals / small domain types
// ---------------------------------------------------------------------------

/// The placement policies accepted by `POST .../run`, in contract order.
pub const ALLOWED_PLACEMENTS: [&str; 3] = ["auto", "new", "reuse"];

/// Validation copy for `placement: 'new'` without a GPU (origin-verbatim).
pub const MISSING_GPU_ERROR: &str = "Missing gpu — specify which GPU to spawn the pod on";

/// Where the background run may place its pod (`PodPlacement` in the origin).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum RunPlacement {
    /// Reuse the least-loaded ready pod; spawn only when no pod exists and a
    /// GPU was supplied.
    #[default]
    Auto,
    /// Always spawn on `gpu` (or the operator spawner override).
    New,
    /// Only reuse a ready pod (optionally GPU-filtered).
    Reuse,
}

impl RunPlacement {
    /// The lowercase wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::New => "new",
            Self::Reuse => "reuse",
        }
    }

    /// Parse the wire value; unknown spellings are `None` (the caller answers
    /// 400 with the verbatim `Invalid placement: <value>` body).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "auto" => Some(Self::Auto),
            "new" => Some(Self::New),
            "reuse" => Some(Self::Reuse),
            _ => None,
        }
    }
}

/// A transport-neutral failure: the exact HTTP status plus the JSON body the
/// origin answered. The transport layer relays both unchanged, so no product
/// copy is lost in translation.
///
/// Constructors correspond to the origin's response literals:
///   * [`RunError::message`] -> `{ "error": <message> }` (with any status);
///   * [`RunError::new`] -> an arbitrary body (e.g. `available_gpus`);
///   * [`RunError::pod_unavailable`] -> the historical 502 body.
#[derive(Clone, Debug, PartialEq)]
pub struct RunError {
    /// HTTP status the endpoint must answer.
    pub status: u16,
    /// Response body (`Value::Object` for every error this module produces).
    pub body: Value,
}

impl RunError {
    /// A status + raw body pair (used for the bodies carrying extras such as
    /// `allowed_placements` / `available_gpus`).
    pub fn new(status: u16, body: Value) -> Self {
        Self { status, body }
    }

    /// A `{ "error": <message> }` body.
    pub fn message(status: u16, message: impl Into<String>) -> Self {
        Self {
            status,
            body: json!({ "error": message.into() }),
        }
    }

    /// `GenerationPodUnavailableError`: 502 with the historical body
    /// (`generation-runner.ts:77-89`).
    pub fn pod_unavailable(pod_url: &str) -> Self {
        Self::message(
            502,
            format!(
                "Pod is not connected — no active websocket for {pod_url} \
                 (spawn or verify it via POST /v1/comfy/cloud first)"
            ),
        )
    }

    /// The human-readable message this error carries (`body.error`, or an
    /// `HTTP <status>` stand-in for a body without one).
    pub fn error_text(&self) -> String {
        self.body
            .get("error")
            .and_then(Value::as_str)
            .map(str::to_string)
            .unwrap_or_else(|| format!("HTTP {}", self.status))
    }

    /// Split into the pieces a transport handler needs.
    pub fn into_parts(self) -> (u16, Value) {
        (self.status, self.body)
    }
}

impl std::fmt::Display for RunError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.error_text())
    }
}

impl std::error::Error for RunError {}

// ---------------------------------------------------------------------------
// The tracker boundary (T10 implements this)
// ---------------------------------------------------------------------------

/// The future a tracker returns. It must resolve only AFTER the tracker has
/// persisted the generation's terminal state (success, interruption or
/// failure), because the run orchestrator releases the active registration on
/// exactly that edge (`GenerationRunStarted.done`).
pub type TrackerFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

/// Everything a tracker adapter needs to consume one accepted prompt.
///
/// Field roles (mirrors `trackGenerationOnPod(root, workflowId, generationId,
/// connection, ack)`):
///   * [`Self::store`], [`Self::workflow_id`], [`Self::generation_id`] - the
///     record + `.log` target;
///   * [`Self::connection`] - the pod that runs the prompt (shared `client_id`);
///   * [`Self::subscription`] - the ONE registered event stream for the
///     prompt; dropping it unsubscribes but never cancels the pod's execution;
///   * [`Self::ack`] / [`Self::prompt_id`] - the routing key and the raw ack;
///   * [`Self::pod_url`] / [`Self::started_date`] / [`Self::attempts`] /
///     [`Self::recovered`] - the accepted metadata already persisted into the
///     generation json (the tracker only logs them).
///
/// The submission's pending count was transferred into this subscription by
/// [`PodConnection::subscribe`] for a normal ack; a validation-failed ack
/// releases it via `release_submission` and uses an inert empty-id placeholder
/// instead (no queue entry). A tracker that drops the subscription without
/// consuming events still leaves the pod's queue entry intact - except for that
/// placeholder, which never creates one.
pub struct StartedGeneration {
    /// The store that owns the generation record and the active-run registry.
    pub store: Arc<ComfyStore>,
    /// Dashboard workflow id.
    pub workflow_id: String,
    /// Dashboard generation id (also the record/log base name).
    pub generation_id: String,
    /// ComfyUI prompt id from the ack (`None` when the pod omitted one).
    pub prompt_id: Option<String>,
    /// The pod's shared websocket client id.
    pub client_id: String,
    /// Normalized pod URL (the same string persisted as `podUrl`).
    pub pod_url: String,
    /// UTC ISO-millis timestamp persisted as `startedDate`.
    pub started_date: String,
    /// `POST /prompt` attempts made before acceptance (>= 1).
    pub attempts: u64,
    /// True when the HTTP ack was lost and the prompt was found on the pod.
    pub recovered: bool,
    /// Raw `Authorization` forwarded on the accepted submission.
    ///
    /// The tracker adapter needs it for `/view` result downloads on
    /// authenticated pods. T13 added this field: the origin's
    /// `trackGenerationOnPod` received the request authorization through its
    /// submission options, and the run orchestrator's `RunJob` already carries
    /// the same header, so this is the minimal carry-through (no algorithm
    /// change).
    pub authorization: Option<String>,
    /// The native acknowledgement (recovered acks carry only `prompt_id`).
    pub ack: PromptAck,
    /// The pod connection (shared socket; never re-connected here).
    pub connection: PodConnection,
    /// The only event stream for this prompt on that socket.
    ///
    /// For a normal accepted ack this is the subscription registered under the
    /// ack's `prompt_id`. For a validation-failed ack (`node_errors` nonempty)
    /// it is an inert placeholder registered under `''`: the origin releases
    /// the pending count and never subscribes, so no queue entry may be
    /// created. The tracker still receives the ORIGINAL prompt id through the
    /// ack/config and fails the generation without reading events.
    pub subscription: Subscription,
}

impl std::fmt::Debug for StartedGeneration {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("StartedGeneration")
            .field("workflow_id", &self.workflow_id)
            .field("generation_id", &self.generation_id)
            .field("prompt_id", &self.prompt_id)
            .field("client_id", &self.client_id)
            .field("pod_url", &self.pod_url)
            .field("started_date", &self.started_date)
            .field("attempts", &self.attempts)
            .field("recovered", &self.recovered)
            .field(
                "authorization",
                &self.authorization.as_ref().map(|_| "<redacted>"),
            )
            .finish_non_exhaustive()
    }
}

impl StartedGeneration {
    /// The value the subscription was registered under (`''` when the ack
    /// omitted `prompt_id`, exactly like the origin's `promptId || ''`).
    pub fn subscription_prompt_id(&self) -> &str {
        self.prompt_id.as_deref().unwrap_or("")
    }
}

/// The tracker port T10's `tracking` module implements.
///
/// A blanket implementation covers plain async closures
/// `Fn(StartedGeneration) -> Future<Output = ()>`, which keeps tests and
/// alternative adapters allocation-free of a struct. The contract:
///   * consume [`StartedGeneration::subscription`] until a terminal event (or
///     the pod's terminal `prompt_error`);
///   * persist results/status/phase/error/timing into the generation record;
///   * return only after that terminal write completed.
///
/// The orchestrator owns the active-run registration, not the tracker; a
/// tracker must never call `fail_generation_submission` for a run-level
/// failure after it returned, because the orchestrator unregisters at that
/// point.
pub trait RunTracker: Send + Sync {
    /// Track one accepted prompt to its terminal persisted state.
    fn track(&self, started: StartedGeneration) -> TrackerFuture;
}

impl<F, Fut> RunTracker for F
where
    F: Fn(StartedGeneration) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    fn track(&self, started: StartedGeneration) -> TrackerFuture {
        Box::pin(self(started))
    }
}

// ---------------------------------------------------------------------------
// Placement
// ---------------------------------------------------------------------------

/// A typed placement failure. `message` is the run record's `error` text;
/// `attempts` keeps the spawner trail for diagnostics (the origin persisted
/// only the message, and this module does the same).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct PodPlacementError {
    /// Human-readable failure (origin-verbatim copy).
    pub message: String,
    /// Per-server spawner failures, in try order (empty when none spawned).
    pub attempts: Vec<SpawnAttempt>,
}

impl PodPlacementError {
    /// A failure without a spawner trail.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            attempts: Vec::new(),
        }
    }
}

/// Input of [`resolve_pod_for_run`] (the origin's `ResolvePodForRunOptions`).
///
/// `pod_url` wins over the policy; `spawner_url` is the operator override that
/// replaces the GPU spawner registry (one candidate, independent of GPU).
#[derive(Clone, Copy, Debug, Default)]
pub struct ResolvePodForRunOptions<'a> {
    /// Placement policy.
    pub placement: RunPlacement,
    /// GPU to spawn on and/or to filter reusable pods by.
    pub gpu: Option<&'a str>,
    /// Explicit pod to adopt/reuse.
    pub pod_url: Option<&'a str>,
    /// Operator spawner override (per-call; the run service supplies its own).
    pub spawner_url: Option<&'a str>,
}

/// The future the "persist phase: spawning before the blocking spawn" hook
/// returns. `Err(message)` aborts placement with that message.
pub type SpawnPhaseFuture = Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;

/// The hook itself: called once, immediately before a spawn starts (never on
/// the reuse/adopt paths).
pub type SpawnPhaseHook = Box<dyn FnOnce() -> SpawnPhaseFuture + Send + 'static>;

/// One resolved pod for a run (the origin's `ResolvedRunPod`).
#[derive(Clone, Debug)]
pub struct ResolvedRunPod {
    /// The registered, websocket-connected pod.
    pub connection: PodConnection,
    /// The run URL, always the connection's normalized `Url::to_string()`
    /// form: the persisted `podUrl`, the registry key and the value the
    /// submission path is given are therefore one spelling per pod.
    pub pod_url: String,
    /// GPU echo (`connection.gpu` when known).
    pub gpu: Option<String>,
    /// True only when this resolution created the pod.
    pub spawned: bool,
}

/// Pick the least-loaded active pod, optionally restricted to one GPU.
///
/// Lower `prompts` wins (queue length + in-flight submissions); ties prefer the
/// shorter queue, then the older `connectedAt`, then the lexicographically
/// smaller normalized URL. The last two tie-breaks keep the choice stable
/// across two `list` reads. `localeCompare` on ISO timestamps / ASCII URLs and
/// Rust's byte-wise `str` ordering agree for every value this subsystem
/// produces, so the port keeps `cmp` (documented deviation for exotic
/// non-ASCII URLs).
pub fn pick_least_loaded_pod(pods: &[PodSocketInfo], gpu: Option<&str>) -> Option<PodSocketInfo> {
    let mut candidates: Vec<PodSocketInfo> = pods
        .iter()
        .filter(|pod| pod.active)
        .filter(|pod| gpu.is_none_or(|gpu| pod.gpu.as_deref() == Some(gpu)))
        .cloned()
        .collect();
    // `sort_by` is stable; the four keys already decide every pair the origin
    // distinguishes.
    candidates.sort_by(|left, right| {
        left.prompts
            .cmp(&right.prompts)
            .then_with(|| left.queue.len().cmp(&right.queue.len()))
            .then_with(|| left.connected_at.cmp(&right.connected_at))
            .then_with(|| left.pod_url.cmp(&right.pod_url))
    });
    candidates.into_iter().next()
}

/// Resolve one pod connection for a run according to its placement policy.
///
/// Precedence and copy are origin-verbatim
/// (`pod-placement.ts:99-176`):
///   * explicit `pod_url` -> adopt/connect exactly it (policy ignored);
///   * `new` -> spawn on `gpu` / the spawner override (`before_spawn` first);
///   * `reuse` -> least-loaded ready pod (optional GPU filter), else fail;
///   * `auto` -> reuse when possible, else spawn when a GPU was supplied, else
///     fail with the explicit-podUrl hint.
pub async fn resolve_pod_for_run(
    registry: &PodRegistry,
    options: ResolvePodForRunOptions<'_>,
    before_spawn: Option<SpawnPhaseHook>,
) -> Result<ResolvedRunPod, PodPlacementError> {
    // Explicit pod: the caller asked to adopt that exact instance. The URL was
    // validated synchronously by start_run; direct callers get the same copy.
    if let Some(pod_url) = options.pod_url {
        let parsed = Url::parse(pod_url)
            .map_err(|_| PodPlacementError::new(format!("Invalid podUrl: {pod_url}")))?;
        let meta = PodMeta {
            gpu: options.gpu.map(str::to_string),
            name: None,
        };
        let connection = registry
            .connect(&parsed, Some(meta))
            .await
            .map_err(|error| {
                PodPlacementError::new(format!(
                    "Pod refused the direct ComfyUI websocket: {}",
                    error.message
                ))
            })?;
        return Ok(ResolvedRunPod {
            pod_url: connection.pod_url().to_string(),
            gpu: connection.gpu().or_else(|| options.gpu.map(str::to_string)),
            connection,
            spawned: false,
        });
    }

    match options.placement {
        RunPlacement::New => {
            // start_run validates this synchronously (400); the guard keeps
            // direct callers safe with the origin's long form (GPU list).
            if options.gpu.is_none() && options.spawner_url.is_none() {
                return Err(PodPlacementError::new(format!(
                    "{MISSING_GPU_ERROR} (available: {})",
                    registry.available_gpus().join(", ")
                )));
            }
            spawn_run_pod(registry, &options, before_spawn).await
        }
        RunPlacement::Reuse => {
            let Some(picked) = pick_least_loaded_pod(&registry.list(), options.gpu) else {
                return Err(PodPlacementError::new(match options.gpu {
                    Some(gpu) => format!(
                        "No ready pod available on gpu={gpu} — spawn one first or use placement 'new'"
                    ),
                    None => "No ready pod available — spawn one first or use placement 'new'"
                        .to_string(),
                }));
            };
            let Some(connection) = registry.get_by_str(&picked.pod_url) else {
                return Err(PodPlacementError::new(format!(
                    "No ready pod available — pod {} left the registry before it could be reused",
                    picked.pod_url
                )));
            };
            Ok(ResolvedRunPod {
                pod_url: connection.pod_url().to_string(),
                gpu: connection.gpu().or_else(|| options.gpu.map(str::to_string)),
                connection,
                spawned: false,
            })
        }
        RunPlacement::Auto => {
            // Reuse first; `before_spawn` is NOT called on this path, so a ready
            // pod never reports the spawning phase.
            if let Some(picked) = pick_least_loaded_pod(&registry.list(), options.gpu)
                && let Some(connection) = registry.get_by_str(&picked.pod_url)
            {
                return Ok(ResolvedRunPod {
                    pod_url: connection.pod_url().to_string(),
                    gpu: connection.gpu().or_else(|| options.gpu.map(str::to_string)),
                    connection,
                    spawned: false,
                });
            }
            if options.gpu.is_some() {
                return spawn_run_pod(registry, &options, before_spawn).await;
            }
            Err(PodPlacementError::new(
                "No ready pod available — supply a gpu for placement 'auto' to spawn one, or use an explicit podUrl",
            ))
        }
    }
}

/// Spawn one pod (after persisting the spawning phase) and normalize a typed
/// spawn failure into [`PodPlacementError`] carrying the attempts trail.
async fn spawn_run_pod(
    registry: &PodRegistry,
    options: &ResolvePodForRunOptions<'_>,
    before_spawn: Option<SpawnPhaseHook>,
) -> Result<ResolvedRunPod, PodPlacementError> {
    if let Some(before_spawn) = before_spawn {
        before_spawn().await.map_err(PodPlacementError::new)?;
    }
    registry
        .spawn(SpawnOptions {
            gpu: options.gpu.map(str::to_string),
            name: None,
            spawner_url: options.spawner_url.map(str::to_string),
        })
        .await
        .map(|spawned| ResolvedRunPod {
            // Normalize the spawner's raw Location through the parsed
            // connection URL (one spelling per pod for the registry key, the
            // generation's podUrl and the submission path).
            pod_url: spawned.connection.pod_url().to_string(),
            gpu: spawned.gpu.or_else(|| options.gpu.map(str::to_string)),
            connection: spawned.connection,
            spawned: true,
        })
        .map_err(|error| PodPlacementError {
            message: error.message,
            attempts: error.attempts,
        })
}

// ---------------------------------------------------------------------------
// Shared submission
// ---------------------------------------------------------------------------

/// Input of [`RunService::start_generation_on_pod`]: the origin's
/// `StartGenerationOnPodOptions` minus `root` (the service owns the store).
pub struct StartGenerationOnPodOptions {
    /// Dashboard workflow id.
    pub workflow_id: String,
    /// Dashboard generation id (the record/log the state is persisted into).
    pub generation_id: String,
    /// The ORIGINAL workflow document (editor format or flat API prompt);
    /// conversion happens exactly once, immediately before submission.
    pub prompt: Map<String, Value>,
    /// Pod URL used for the registry lookup and the unavailable-pod copy.
    pub pod_url: String,
    /// Already-resolved registry connection (the run orchestrator passes the
    /// pod it just placed on; cloudPrompt omits it and the registry is read).
    pub connection: Option<PodConnection>,
    /// Forwarded `Authorization` header for authenticated pods.
    pub authorization: Option<String>,
    /// Passed through to ComfyUI's `POST /prompt` `extra_data` (`Some(Null)`
    /// sends an explicit null, mirroring `extra_data: null`).
    pub extra_data: Option<Value>,
    /// ComfyUI queue-front flag.
    pub front: Option<bool>,
    /// ComfyUI `number` field (kept as JSON so any literal survives).
    pub number: Option<Value>,
}

impl StartGenerationOnPodOptions {
    /// The four mandatory identifiers, in origin order.
    pub fn new(
        workflow_id: impl Into<String>,
        generation_id: impl Into<String>,
        prompt: Map<String, Value>,
        pod_url: impl Into<String>,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            generation_id: generation_id.into(),
            prompt,
            pod_url: pod_url.into(),
            connection: None,
            authorization: None,
            extra_data: None,
            front: None,
            number: None,
        }
    }

    /// Builder: reuse an already-resolved connection.
    pub fn with_connection(mut self, connection: PodConnection) -> Self {
        self.connection = Some(connection);
        self
    }

    /// Builder: forward an `Authorization` header.
    pub fn with_authorization(mut self, authorization: impl Into<String>) -> Self {
        self.authorization = Some(authorization.into());
        self
    }

    /// Builder: `extra_data` passthrough (verbatim; no ids are injected).
    pub fn with_extra_data(mut self, extra_data: Value) -> Self {
        self.extra_data = Some(extra_data);
        self
    }

    /// Builder: queue-front flag.
    pub fn with_front(mut self, front: bool) -> Self {
        self.front = Some(front);
        self
    }

    /// Builder: `number` passthrough.
    pub fn with_number(mut self, number: Value) -> Self {
        self.number = Some(number);
        self
    }
}

/// Discriminated result of [`RunService::start_generation_on_pod`]
/// (`StartGenerationOnPodResult`).
///
/// The accepted variant owns the whole [`StartedGeneration`] (connection +
/// subscription + store), which is much larger than a rejection. Boxing it
/// would add an allocation and one indirection on the hot accepted path for a
/// value that is returned exactly once per submission, so the size difference
/// is accepted deliberately (same rationale as the cloud crate's `SpawnError`).
#[allow(clippy::large_enum_variant)]
#[derive(Debug)]
pub enum StartGenerationOnPodResult {
    /// The pod accepted the prompt; the tracker now owns `started`.
    Accepted(StartedGeneration),
    /// The pod rejected the prompt (4xx relayed verbatim); the generation was
    /// failed with `attempts`.
    Rejected {
        /// Upstream status.
        status: u16,
        /// Upstream JSON body (or a synthesized `{error}` when non-JSON).
        body: Value,
    },
    /// The retry budget expired / the pod died before accepting; the generation
    /// was failed with `attempts`.
    GaveUp {
        /// Always 502.
        status: u16,
        /// `{ "error": <message> }`.
        body: Value,
    },
}

// ---------------------------------------------------------------------------
// Run request / result
// ---------------------------------------------------------------------------

/// One background run: everything [`RunService::execute_run`] needs, produced
/// by [`RunService::start_run`] only after the record is durable and
/// registered. The caller schedules it after building the 202 response.
#[derive(Clone, Debug)]
pub struct RunJob {
    /// Dashboard workflow id.
    pub workflow_id: String,
    /// Durable generation id.
    pub generation_id: String,
    /// The resolved prompt document stored on the generation.
    pub prompt: Map<String, Value>,
    /// Placement policy.
    pub placement: RunPlacement,
    /// GPU to spawn/filter on.
    pub gpu: Option<String>,
    /// Explicit pod to adopt.
    pub pod_url: Option<String>,
    /// Forwarded `Authorization` header.
    pub authorization: Option<String>,
}

/// The successful result of [`RunService::start_run`]: the exact 202 entry plus
/// the background job to schedule.
#[derive(Clone, Debug)]
pub struct CreatedRun {
    /// The in-memory generation record (identical to the durable json).
    pub generation: GenerationEntry,
    /// The background job - schedule it only AFTER the response is built.
    pub job: RunJob,
}

impl CreatedRun {
    /// `{ "generation": <entry> }` - the body of the 202 response.
    pub fn response_json(&self) -> Value {
        json!({ "generation": self.generation })
    }

    /// Split into the response entry and the schedulable job.
    pub fn into_parts(self) -> (GenerationEntry, RunJob) {
        (self.generation, self.job)
    }
}

// ---------------------------------------------------------------------------
// The service
// ---------------------------------------------------------------------------

/// Cheap-clone run orchestrator: the one shared [`ComfyStore`], the one shared
/// [`PodRegistry`], an optional tracker (T10) and the optional operator
/// spawner override.
///
/// All four live behind `Arc`/clones, so the gateway 9000, cloud 9300 and
/// workflows 9350 listeners can hold copies of one service. Construct it once
/// and clone it into each listener state.
#[derive(Clone)]
pub struct RunService {
    store: Arc<ComfyStore>,
    pods: PodRegistry,
    tracker: Option<Arc<dyn RunTracker>>,
    spawner_url: Option<String>,
}

impl std::fmt::Debug for RunService {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RunService")
            .field("root", &self.store.data_root())
            .field("has_tracker", &self.tracker.is_some())
            .field("spawner_url", &self.spawner_url)
            .finish_non_exhaustive()
    }
}

impl RunService {
    /// A service without a tracker (only valid for the cloud-prompt submission
    /// path; runs answered 202 need [`Self::with_tracker`] before they can be
    /// tracked).
    pub fn new(store: Arc<ComfyStore>, pods: PodRegistry) -> Self {
        Self {
            store,
            pods,
            tracker: None,
            spawner_url: None,
        }
    }

    /// Builder: install the generation tracker (T10's `tracking` adapter).
    pub fn with_tracker(mut self, tracker: Arc<dyn RunTracker>) -> Self {
        self.tracker = Some(tracker);
        self
    }

    /// Builder: the operator spawner override (`variables.spawnerUrl` in the
    /// origin). It makes `placement: 'new'` valid without a GPU and replaces
    /// the GPU spawner registry for spawns.
    ///
    /// The same override should be configured on the [`PodRegistry`]
    /// (registry-level fallback); the service keeps its own copy because the
    /// synchronous `new`-without-GPU validation must know whether one exists.
    pub fn with_spawner_override(mut self, spawner_url: Option<String>) -> Self {
        self.spawner_url = spawner_url;
        self
    }

    /// The shared store.
    pub fn store(&self) -> &Arc<ComfyStore> {
        &self.store
    }

    /// The shared pod registry.
    pub fn pods(&self) -> &PodRegistry {
        &self.pods
    }

    /// The configured operator spawner override.
    pub fn spawner_override(&self) -> Option<&str> {
        self.spawner_url.as_deref()
    }

    /// Whether a tracker adapter is installed (diagnostics/wiring guards).
    pub fn has_tracker(&self) -> bool {
        self.tracker.is_some()
    }

    /// Attach the tracker to an ACCEPTED submission handed out by
    /// [`Self::start_generation_on_pod`] - the cloud-prompt path, which owns
    /// no active-run registration but still must consume the prompt's events.
    ///
    /// The tracker runs on its own task (the caller has already answered 202
    /// and only keeps the handle for logging). A tracker failure/panic is
    /// persisted as a terminal failed record, so a cloud submission can never
    /// sit `processing` forever because of a tracker crash. A missing tracker
    /// is a wiring bug and fails the generation with an explicit message.
    pub fn spawn_tracking(&self, started: StartedGeneration) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        let workflow_id = started.workflow_id.clone();
        let generation_id = started.generation_id.clone();
        tokio::spawn(async move {
            if let Err(message) = service.track_to_terminal(started).await {
                fail_generation_submission(
                    &service.store,
                    &workflow_id,
                    &generation_id,
                    &message,
                    None,
                )
                .await;
            }
        })
    }

    /// Whether this process still owns the run (reconciliation keeps it).
    /// The transport layer's liveness checks use the same answer.
    pub fn is_run_active(&self, workflow_id: &str, generation_id: &str) -> bool {
        self.store
            .active_runs()
            .is_active(self.store.data_root(), workflow_id, generation_id)
    }

    // ── POST /v1/comfy/workflows/{id}/run ──────────────────────────────

    /// [`Self::start_run_with_authorization`] with no pod `Authorization`.
    pub async fn start_run(&self, workflow_id: &str, body: &Value) -> Result<CreatedRun, RunError> {
        self.start_run_with_authorization(workflow_id, body, None)
            .await
    }

    /// Validate, resolve the prompt, durably record the run, register it and
    /// return the 202 entry plus the background job.
    ///
    /// Validation ORDER and copy are the origin's
    /// (`workflow-run.ts:198-314`): root, id, placement, profile, gpu, podUrl,
    /// sourceGenerationId, prompt object, `new` missing GPU, workflow
    /// existence, source generation, stored `workflow.json` parse. Bodies are
    /// validated in the JSON domain (not through a typed DTO) because the
    /// origin's `undefined` checks distinguish absent from explicit `null`
    /// and interpolate the raw value into the product copy.
    pub async fn start_run_with_authorization(
        &self,
        workflow_id: &str,
        body: &Value,
        authorization: Option<&str>,
    ) -> Result<CreatedRun, RunError> {
        // (1) Root: the origin reads it from listener variables; the store
        // owns it here, but an empty path is still the same misconfiguration.
        if self.store.data_root().as_os_str().is_empty() {
            return Err(RunError::message(
                500,
                "Server misconfigured: missing project root",
            ));
        }
        // (2) Id.
        if workflow_id.is_empty() {
            return Err(RunError::message(400, "id is required"));
        }

        // A non-object body behaves like `{}`: property access on a number/
        // string/array yields `undefined` in the origin.
        let empty = Map::new();
        let body = body.as_object().unwrap_or(&empty);

        // (3) Placement.
        let placement = match body.get("placement") {
            None => RunPlacement::Auto,
            Some(Value::String(value)) => RunPlacement::parse(value).ok_or_else(|| {
                invalid_placement_error(&js_string(&Value::String(value.clone())))
            })?,
            Some(other) => {
                // `body.placement === undefined ? 'auto' : body.placement`
                // then `String(...)` in the copy (null -> "null", {...} ->
                // "[object Object]").
                return Err(invalid_placement_error(&js_string(other)));
            }
        };

        // (4) Preference profile: omitted/null/blank mean "default"; a
        // non-string or a path-like string is rejected before any file read.
        if let Some(profile) = body.get("profile")
            && !is_preference_profile_value(profile)
        {
            return Err(RunError::message(
                400,
                format!("Invalid preference profile: {}", js_string(profile)),
            ));
        }
        let profile = match body.get("profile") {
            Some(Value::String(text)) if !js_trim(text).is_empty() => js_trim(text).to_string(),
            _ => DEFAULT_PREFERENCE_PROFILE.to_string(),
        };

        // (5) GPU: any present non-string is rejected, even `null`.
        if let Some(gpu) = body.get("gpu")
            && !gpu.is_string()
        {
            return Err(RunError::message(400, "gpu must be a string"));
        }
        let gpu = body
            .get("gpu")
            .and_then(Value::as_str)
            .map(js_trim)
            .filter(|gpu| !gpu.is_empty())
            .map(str::to_string);

        // (6) podUrl: present means non-empty string + absolute URL; kept raw
        // (untrimmed) for adoption, exactly like the origin.
        let pod_url = match body.get("podUrl") {
            None => None,
            Some(Value::String(text)) => {
                if js_trim(text).is_empty() {
                    return Err(RunError::message(400, "podUrl must be a non-empty string"));
                }
                if Url::parse(text).is_err() {
                    return Err(RunError::message(400, format!("Invalid podUrl: {text}")));
                }
                Some(text.clone())
            }
            Some(_) => {
                return Err(RunError::message(400, "podUrl must be a non-empty string"));
            }
        };

        // (7) Source generation id: present means a non-empty string.
        let source_generation_id = match body.get("sourceGenerationId") {
            None => None,
            Some(Value::String(text)) if !text.is_empty() => Some(text.clone()),
            Some(_) => {
                return Err(RunError::message(
                    400,
                    "sourceGenerationId must be a non-empty string",
                ));
            }
        };

        // (8) Body prompt: only validated on the path that will use it (a
        // source generation takes precedence and ignores the body prompt).
        if source_generation_id.is_none()
            && let Some(prompt) = body.get("prompt")
            && !prompt.is_object()
        {
            return Err(RunError::message(400, "prompt must be an object"));
        }

        // (9) placement 'new' needs a GPU unless the operator override exists.
        if placement == RunPlacement::New && gpu.is_none() && self.spawner_url.is_none() {
            return Err(RunError::new(
                400,
                json!({
                    "error": MISSING_GPU_ERROR,
                    "available_gpus": self.pods.available_gpus(),
                }),
            ));
        }

        // (10) Workflow existence. An id the storage boundary refuses (path
        // traversal) is "no such workflow" here: the origin would have probed
        // a joined path, this port never traverses (documented deviation).
        let paths = match self.store.workflow_paths(workflow_id) {
            Ok(paths) => paths,
            Err(_) => return Err(workflow_not_found(workflow_id)),
        };
        if tokio::fs::metadata(&paths.document).await.is_err() {
            return Err(workflow_not_found(workflow_id));
        }

        // (11) Document source: source generation (verbatim) > body prompt >
        // stored workflow.json. Preferences are applied server-side exactly
        // once, except for a rerun (its stored prompt was already resolved).
        let prompt = if let Some(source_id) = source_generation_id.as_deref() {
            match self.store.read_generation(workflow_id, source_id).await {
                Ok(Some(source)) => source.prompt,
                // Missing, unreadable (the origin's catch -> null) or an id
                // the storage refuses: all the same 404.
                _ => {
                    return Err(RunError::message(
                        404,
                        format!("Generation '{source_id}' not found"),
                    ));
                }
            }
        } else if let Some(value) = body.get("prompt") {
            as_prompt_map(self.store.resolve_preferences(value, Some(&profile)).await)
        } else {
            let stored = self.read_stored_workflow_document(&paths).await?;
            as_prompt_map(
                self.store
                    .resolve_preferences(&stored, Some(&profile))
                    .await,
            )
        };

        // (12) Durable record -> active registration (inside on_durable) ->
        // parent meta touch -> 202 entry.
        //
        // Generation-id base precedence (request naming contract):
        //   (a) a nonblank body `name` = the COMPLETE id base (no timestamp);
        //   (b) a nonblank body `namePrefix` = `<sanitized prefix>_<stamp>`
        //       where stamp is the LOCAL `DDHHMMSS`
        //       (`time::generation_timestamp_id`; the dashboard sends `Default`
        //       for the Result Viewer's Default option, or the selected input
        //       workflow's name when the run is passed into another workflow —
        //       the server cannot infer either);
        //   (c) the workflow's own display name = the historical pre-uplift
        //       `<workflow name>_<stamp>` shape;
        //   (d) the bare-timestamp fallback.
        // Blank or non-string values count as absent for every field, and the
        // store's `sanitize_generation_name` + `generation_timestamp_id` +
        // `reserve_generation_record` still own sanitizing, stamping and
        // collision suffixes (`src/store/generation.rs`).
        let explicit_name = body
            .get("name")
            .and_then(Value::as_str)
            .filter(|name| !js_trim(name).is_empty())
            .map(str::to_string);
        // The prefix is only consulted without an explicit name: an explicit
        // name suppresses the timestamp, so a prefix could never reach the id.
        let name_prefix = if explicit_name.is_some() {
            None
        } else {
            // The request prefix wins over workflow metadata; a blank request
            // prefix falls through to the metadata read exactly as before.
            let request_prefix = body
                .get("namePrefix")
                .and_then(Value::as_str)
                .filter(|prefix| !js_trim(prefix).is_empty())
                .map(str::to_string);
            match request_prefix {
                Some(prefix) => Some(prefix),
                None => read_workflow_display_name(&paths).await,
            }
        };

        // The durable entry captured inside the callback. `Arc<StdMutex<..>>`
        // (not a channel) because the callback is synchronous by contract: no
        // yield may separate the json write from the registration.
        let durable: Arc<StdMutex<Option<GenerationEntry>>> = Arc::new(StdMutex::new(None));
        let mut input = CreateGenerationInput::new(prompt).server_owned();
        if let Some(name) = &explicit_name {
            input = input.with_name(name.clone());
        }
        if let Some(prefix) = &name_prefix {
            input = input.with_name_prefix(prefix.clone());
        }
        let callback_store = Arc::clone(&self.store);
        let callback_workflow = workflow_id.to_string();
        let callback_slot = Arc::clone(&durable);
        input = input.on_durable(move |entry: &GenerationEntry| {
            // Register FIRST (synchronously, inline with the durable write) so
            // a concurrent GET .../generate reconciling during the meta touch
            // sees a live run; then capture the entry for the cleanup path.
            callback_store.active_runs().register(
                callback_store.data_root(),
                &callback_workflow,
                &entry.id,
            );
            *lock_slot(&callback_slot) = Some(entry.clone());
        });

        match self.store.create_generation(workflow_id, input).await {
            Ok(generation) => {
                let job = RunJob {
                    workflow_id: workflow_id.to_string(),
                    generation_id: generation.id.clone(),
                    prompt: generation.prompt.clone(),
                    placement,
                    gpu,
                    pod_url,
                    authorization: authorization.map(str::to_string),
                };
                Ok(CreatedRun { generation, job })
            }
            Err(error) => {
                // Post-durable failure (on_durable ran, then the meta touch
                // threw): terminalize FIRST, unregister SECOND. Pre-durable
                // (mkdir/write) leaves no record and answers the origin's
                // global 500 guard.
                let Some(generation) = lock_slot(&durable).clone() else {
                    tracing::error!(
                        "[workflow/run] Failed to create generation for workflow \
                         {workflow_id}: {error}"
                    );
                    return Err(RunError::message(500, "Internal Server Error"));
                };
                let message = format!("Failed to create the run record: {error}");
                fail_generation_submission(
                    &self.store,
                    workflow_id,
                    &generation.id,
                    &message,
                    None,
                )
                .await;
                self.store.active_runs().unregister(
                    self.store.data_root(),
                    workflow_id,
                    &generation.id,
                );
                Err(RunError::message(500, message))
            }
        }
    }

    /// Read + parse the stored `workflow.json` for the fallback prompt path.
    ///
    /// A non-object document is refused with the same 500 the origin answers
    /// for an unreadable file: the generation model stores a prompt OBJECT
    /// (`CreateGenerationInput.prompt`), and the origin's array/scalar
    /// passthrough is not representable in this crate's record model
    /// (documented narrowing; ComfyUI documents are always objects).
    async fn read_stored_workflow_document(
        &self,
        paths: &WorkflowPaths,
    ) -> Result<Value, RunError> {
        let unreadable = || RunError::message(500, "Failed to read workflow.json");
        let bytes = tokio::fs::read(&paths.document)
            .await
            .map_err(|_| unreadable())?;
        let value: Value = serde_json::from_slice(&bytes).map_err(|_| unreadable())?;
        if !value.is_object() {
            return Err(unreadable());
        }
        Ok(value)
    }

    // ── Background half ────────────────────────────────────────────────

    /// Run one durable run in the background until its terminal state.
    ///
    /// Never returns an error and never panics on a failed placement /
    /// submission: every failure is persisted as a terminal failed record, and
    /// the active registration is released in all cases. Accepted runs keep the
    /// registration until the injected [`RunTracker`] future resolves.
    pub async fn execute_run(&self, job: RunJob) {
        // The outer guard owns the registration release, exactly like the
        // origin's `finally`: even a tracker panic or an unexpected early
        // return can never leak an active-run entry forever.
        let outcome = self.run_to_terminal(&job).await;
        if let Err(message) = outcome {
            fail_generation_submission(
                &self.store,
                &job.workflow_id,
                &job.generation_id,
                &message,
                None,
            )
            .await;
        }
        self.store.active_runs().unregister(
            self.store.data_root(),
            &job.workflow_id,
            &job.generation_id,
        );
    }

    /// [`Self::execute_run`] on a tokio task. The caller spawns this AFTER the
    /// 202 response was built from the in-memory record; the handle lets the
    /// listener log an impossible panic without turning it into an HTTP error.
    pub fn spawn_run(&self, job: RunJob) -> tokio::task::JoinHandle<()> {
        let service = self.clone();
        tokio::spawn(async move { service.execute_run(job).await })
    }

    /// Placement -> submit -> track. `Err(message)` means "persist this as the
    /// failed reason"; rejected/gave-up are already terminal and return `Ok`.
    async fn run_to_terminal(&self, job: &RunJob) -> Result<(), String> {
        let resolved = self
            .resolve_for_job(job)
            .await
            .map_err(|error| error.message)?;

        let mut options = StartGenerationOnPodOptions::new(
            job.workflow_id.clone(),
            job.generation_id.clone(),
            job.prompt.clone(),
            resolved.pod_url.clone(),
        )
        .with_connection(resolved.connection)
        // The recovery key on the pod's queue/history: a lost POST /prompt ack
        // is recovered by these ids instead of double-queuing the prompt.
        .with_extra_data(json!({
            "workflow_id": job.workflow_id,
            "generation_id": job.generation_id,
        }));
        if let Some(authorization) = &job.authorization {
            options = options.with_authorization(authorization.clone());
        }

        let started = self
            .start_generation_on_pod(options)
            .await
            .map_err(|error| error.error_text())?;
        match started {
            StartGenerationOnPodResult::Accepted(started) => self.track_to_terminal(started).await,
            // rejected / gave-up already failed the generation.
            StartGenerationOnPodResult::Rejected { .. }
            | StartGenerationOnPodResult::GaveUp { .. } => Ok(()),
        }
    }

    /// Resolve placement with the spawning-phase hook bound to this job.
    async fn resolve_for_job(&self, job: &RunJob) -> Result<ResolvedRunPod, PodPlacementError> {
        // Persist phase:'spawning' BEFORE the blocking spawner/websocket wait
        // (never on the reuse/adopt paths - that is the caller's policy).
        let store = Arc::clone(&self.store);
        let workflow_id = job.workflow_id.clone();
        let generation_id = job.generation_id.clone();
        let before_spawn: SpawnPhaseHook = Box::new(move || {
            Box::pin(async move {
                store
                    .patch_generation(
                        &workflow_id,
                        &generation_id,
                        GenerationPatch {
                            phase: Field::Value(GenerationPhase::Spawning),
                            ..GenerationPatch::default()
                        },
                    )
                    .await
                    .map(|_| ())
                    .map_err(|error| error.to_string())
            })
        });

        resolve_pod_for_run(
            &self.pods,
            ResolvePodForRunOptions {
                placement: job.placement,
                gpu: job.gpu.as_deref(),
                pod_url: job.pod_url.as_deref(),
                spawner_url: self.spawner_url.as_deref(),
            },
            Some(before_spawn),
        )
        .await
    }

    /// Wait for the injected tracker to persist the terminal state.
    ///
    /// The tracker future runs on its own tokio task so a tracker panic is
    /// observed as a `JoinError` instead of unwinding the run task and
    /// skipping the registration release. A missing tracker is a wiring bug:
    /// the prompt is already accepted by the pod and cannot be tracked, so the
    /// run is failed explicitly (never left pending forever).
    async fn track_to_terminal(&self, started: StartedGeneration) -> Result<(), String> {
        let Some(tracker) = self.tracker.clone() else {
            let workflow_id = started.workflow_id.clone();
            let generation_id = started.generation_id.clone();
            // Drop the subscription: the pod keeps executing; no tracker will
            // ever consume these events.
            drop(started);
            tracing::error!(
                "[workflow/run] Generation {generation_id} (workflow {workflow_id}) was \
                 accepted by the pod but no generation tracker is configured"
            );
            return Err(
                "No generation tracker is configured — the accepted run cannot be tracked"
                    .to_string(),
            );
        };
        let task = tokio::spawn(tracker.track(started));
        match task.await {
            Ok(()) => Ok(()),
            Err(error) => Err(format!("Generation tracking failed: {error}")),
        }
    }

    // ── Shared pod submission (cloud prompt + run) ────────────────────

    /// Convert + submit one generation to a pod, persist the accepted state and
    /// return the [`StartedGeneration`] the tracker attaches to.
    ///
    /// Contract (origin `generation-runner.ts:98-230`):
    ///   1. resolve/lookup the connection (never opens a socket);
    ///   2. convert the ORIGINAL document once (`workflow_to_api_prompt`);
    ///   3. persist `phase: submitting` BEFORE the HTTP leg;
    ///   4. submit through the bounded reliable loop (the `workflow_id` /
    ///      `generation_id` match is the ack-loss recovery key);
    ///   5. on acceptance persist `status: processing`, `phase: running`,
    ///      `podUrl`, `startedDate`, `attempts` and `promptId` (when present),
    ///      THEN subscribe exactly once and hand the subscription out. If that
    ///      accepted-state write fails (or this future is cancelled before
    ///      subscribing), the accepted pending count and stashed metadata are
    ///      released exactly once via the RAII guard - the pod is never left
    ///      with a pinned prompt or queue entry;
    ///   6. on rejection fail the generation and return the pod's status/body;
    ///      on give-up fail it and answer 502 `{error}`.
    ///
    /// Errors: [`RunError::pod_unavailable`] (502) before any submission, or
    /// 500 when conversion/persistence fails. The cloud route relays
    /// `(status, body)`; the run path uses the message.
    pub async fn start_generation_on_pod(
        &self,
        options: StartGenerationOnPodOptions,
    ) -> Result<StartGenerationOnPodResult, RunError> {
        let StartGenerationOnPodOptions {
            workflow_id,
            generation_id,
            prompt,
            pod_url,
            connection,
            authorization,
            extra_data,
            front,
            number,
        } = options;

        // (1) The connection is either supplied (run orchestrator) or read from
        // the registry (cloud prompt). An unknown/terminated pod is the typed
        // 502 before any conversion/submission work.
        let connection = match connection {
            Some(connection) => connection,
            None => self
                .pods
                .get_by_str(&pod_url)
                .ok_or_else(|| RunError::pod_unavailable(&pod_url))?,
        };

        // (2) Convert the original document exactly once. Preference
        // replacement already happened at run creation (or client-side for the
        // legacy prompt endpoint): this boundary only converts format.
        let document = Value::Object(prompt);
        let api_prompt = workflow_to_api_prompt(&document)
            .map_err(|error| RunError::message(500, error.to_string()))?;

        let mut payload = PromptPayload::new(api_prompt);
        if let Some(extra_data) = extra_data {
            payload = payload.with_extra_data(extra_data);
        }
        if let Some(front) = front {
            payload = payload.with_front(front);
        }
        if let Some(number) = number {
            payload = payload.with_number(number);
        }

        // (3) Persist the phase before the long HTTP retry leg so pollers can
        // tell "chosen a pod, submitting" from "choosing/spawning a pod". A
        // missing record is `Ok(None)` and lets the submission proceed (the
        // cloud prompt contract has no record requirement); only a real IO
        // failure aborts here.
        self.store
            .patch_generation(
                &workflow_id,
                &generation_id,
                GenerationPatch {
                    phase: Field::Value(GenerationPhase::Submitting),
                    ..GenerationPatch::default()
                },
            )
            .await
            .map_err(|error| RunError::message(500, error.to_string()))?;

        // (4) Bounded reliable submission. The per-attempt log lines are
        // buffered and flushed in order right after the call: the callback is
        // synchronous, and spawning a detached append per line would lose
        // ordering (the origin's per-file chain preserved it).
        let attempt_lines: Arc<StdMutex<Vec<String>>> = Arc::new(StdMutex::new(Vec::new()));
        let sink = Arc::clone(&attempt_lines);
        let match_spec = PodPromptRecoveryMatch::new(workflow_id.clone(), generation_id.clone());
        let outcome = connection
            .submit_prompt_reliably(
                payload,
                authorization.as_deref(),
                &match_spec,
                move |message| lock_lines(&sink).push(message.to_string()),
            )
            .await;
        // A successful submit/recovery leaves exactly ONE pending count held
        // for the subscribe below. Adopt it IMMEDIATELY, before the await that
        // flushes attempt log lines: an accepted outcome followed by any early
        // return or cancellation in this function must release that count and
        // its stashed metadata through the guard's Drop. Rejected/gave-up
        // outcomes carry no hold (their calls already released it).
        let mut accepted_pending = match &outcome {
            SubmitOutcome::Accepted { ack, .. } => Some(PendingSubmissionGuard::adopt(
                &connection,
                ack.prompt_id.clone(),
            )),
            SubmitOutcome::Rejected { .. } | SubmitOutcome::GaveUp { .. } => None,
        };
        // Drain the buffer into an owned vec first: holding the std mutex
        // guard across the awaits below would make this future non-`Send`.
        let lines: Vec<String> = {
            let mut buffer = lock_lines(&attempt_lines);
            std::mem::take(&mut *buffer)
        };
        for line in lines {
            self.store
                .append_generation_log(&workflow_id, &generation_id, &line)
                .await;
        }

        match outcome {
            SubmitOutcome::Accepted {
                ack,
                recovered,
                attempts,
            } => {
                let prompt_id = ack.prompt_id.clone();
                let attempts = attempts as u64;
                let started_date = self.store.now_iso();

                // The accepted hold adopted above is now owned by this arm; the
                // expect is structural (only Accepted creates the guard).
                let mut pending = accepted_pending
                    .take()
                    .expect("an accepted submission owns one pending guard");

                // (5) Persist the accepted state BEFORE subscribing, so a fast
                // terminal event can never race ahead of the running-phase
                // write. `promptId` is omitted when the pod ack omitted one.
                self.store
                    .patch_generation(
                        &workflow_id,
                        &generation_id,
                        GenerationPatch {
                            status: Field::Value(GenerationStatus::Processing),
                            phase: Field::Value(GenerationPhase::Running),
                            pod_url: Field::Value(connection.pod_url().to_string()),
                            started_date: Field::Value(started_date.clone()),
                            attempts: Field::Value(attempts),
                            prompt_id: match &prompt_id {
                                Some(prompt_id) => Field::Value(prompt_id.clone()),
                                None => Field::Absent,
                            },
                            ..GenerationPatch::default()
                        },
                    )
                    .await
                    .map_err(|error| RunError::message(500, error.to_string()))?;

                if recovered {
                    tracing::warn!(
                        "[cloud/prompt] Generation {generation_id}: lost POST /prompt ack \
                         recovered — prompt {} found on the pod's queue/history",
                        prompt_id.as_deref().unwrap_or("null")
                    );
                }

                // The ONE subscription for this prompt: it transfers the held
                // pending count into the pod's queue entry. Subscribing twice
                // (or releasing afterwards) would corrupt that accounting.
                //
                // EXCEPTION - validation failure: when the ack carries nonempty
                // `node_errors` ComfyUI will never execute the prompt. The
                // origin releases the pending count and NEVER subscribes, so no
                // queue entry is created (generation-tracking.ts:240-245). We
                // still need a `Subscription` value for `StartedGeneration`, so
                // the placeholder below uses an EMPTY prompt id: subscribe
                // creates no queue entry for it.
                //
                // Pending accounting must still decrement exactly once:
                // `pending.release()` balances the accepted submission and
                // discards its stashed metadata, then `pending_begin` re-holds
                // one slot for the synchronous placeholder handoff, which
                // `subscribe('')` consumes. There is no await between these
                // calls, so the placeholder can never consume another
                // submission's count. The final `disarm` then makes the guard's
                // Drop a no-op on the normal exit.
                let subscription = if ack
                    .node_errors
                    .as_ref()
                    .is_some_and(crate::tracking::node_errors_present)
                {
                    pending.release();
                    connection.pending_begin();
                    connection.subscribe("")
                } else {
                    connection.subscribe(prompt_id.as_deref().unwrap_or(""))
                };
                // Ownership transferred to the subscription (or the
                // release/re-hold/subscribe handoff): no Drop release now.
                pending.disarm();

                Ok(StartGenerationOnPodResult::Accepted(StartedGeneration {
                    store: Arc::clone(&self.store),
                    workflow_id,
                    generation_id,
                    prompt_id,
                    client_id: connection.client_id().to_string(),
                    pod_url: connection.pod_url().to_string(),
                    started_date,
                    attempts,
                    recovered,
                    // Forward the same header used on POST /prompt so the
                    // tracker can authenticate /view result downloads.
                    authorization,
                    ack,
                    connection,
                    subscription,
                }))
            }
            SubmitOutcome::Rejected { response, attempts } => {
                let status = response.status.as_u16();
                // Relay the pod's native validation body; a non-JSON body gets
                // the historical synthesized message.
                let body = response
                    .json()
                    .unwrap_or_else(|| json!({ "error": format!("Pod returned HTTP {status}") }));
                let message = rejection_message(status, &body);
                fail_generation_submission(
                    &self.store,
                    &workflow_id,
                    &generation_id,
                    &message,
                    Some(attempts as u64),
                )
                .await;
                Ok(StartGenerationOnPodResult::Rejected { status, body })
            }
            SubmitOutcome::GaveUp { message, attempts } => {
                // No accepted prompt, so the generation must not stay pending:
                // fail it with the retry loser's message and the attempt count.
                fail_generation_submission(
                    &self.store,
                    &workflow_id,
                    &generation_id,
                    &message,
                    Some(attempts as u64),
                )
                .await;
                tracing::error!(
                    "[cloud/prompt] Generation {generation_id} (workflow {workflow_id}) \
                     submission abandoned: {message}"
                );
                Ok(StartGenerationOnPodResult::GaveUp {
                    status: 502,
                    body: json!({ "error": message }),
                })
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Terminal-failure helper (shared with the tracker adapter)
// ---------------------------------------------------------------------------

/// Mark a generation failed when its prompt never reached tracked execution.
///
/// Origin-verbatim (`generation-tracking.ts:49-84`): append
/// `Generation FAILED at submission: <message>` to the `.log`, then patch
/// `status: failed`, `phase: failed`, the error, `result: []`,
/// `generatedTime: null`, `completedDate: now` and `attempts` when a submission
/// outcome supplied one.
///
/// Best-effort: no filesystem failure escapes (callers are already on an error
/// path), and both the success and failure console lines are reproduced through
/// `tracing`.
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
        // The origin clears results and the duration on a submission failure.
        result: Field::Value(Vec::new()),
        generated_time: Field::Null,
        completed_date: Field::Value(store.now_iso()),
        attempts: match attempts {
            Some(attempts) => Field::Value(attempts),
            None => Field::Absent,
        },
        ..GenerationPatch::default()
    };
    match store
        .patch_generation(workflow_id, generation_id, patch)
        .await
    {
        Ok(_) => {
            tracing::error!(
                "[cloud/prompt] Generation {generation_id} (workflow {workflow_id}) \
                 failed at submission: {message}"
            );
        }
        Err(error) => {
            tracing::error!(
                "[cloud/prompt] Failed to mark generation {generation_id} \
                 (workflow {workflow_id}) failed: {error}"
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// `400 {error: 'Invalid placement: <value>', allowed_placements: [...]}`.
fn invalid_placement_error(value: &str) -> RunError {
    RunError::new(
        400,
        json!({
            "error": format!("Invalid placement: {value}"),
            "allowed_placements": ALLOWED_PLACEMENTS,
        }),
    )
}

/// `404 {error: "Workflow '<id>' not found"}`.
fn workflow_not_found(workflow_id: &str) -> RunError {
    RunError::message(404, format!("Workflow '{workflow_id}' not found"))
}

/// A resolved preference document as the record's prompt map. Preference
/// replacement preserves the object shape, so this is a total projection.
fn as_prompt_map(value: Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

/// Best-effort workflow display name for the historical run-name default
/// (`<workflow name>_<timestamp>`). A missing/corrupt `meta.json` or a
/// non-string/blank name yields `None`; the store then keeps the bare-timestamp
/// fallback. The raw (untrimmed) name is returned: sanitization belongs to the
/// store's id sanitizer, exactly like the origin's `namePrefix`.
async fn read_workflow_display_name(paths: &WorkflowPaths) -> Option<String> {
    let bytes = tokio::fs::read(&paths.meta).await.ok()?;
    let meta: Value = serde_json::from_slice(&bytes).ok()?;
    let name = meta.get("name")?.as_str()?;
    (!js_trim(name).is_empty()).then(|| name.to_string())
}

/// Failure text for a definitive pod rejection (`POST /prompt` 4xx).
///
/// A string `error` is used verbatim - the origin's message for the common
/// `{ "error": "..." }` body. Any other non-null `error` falls back to the
/// WHOLE response body serialized as JSON: ComfyUI's validation rejection
/// carries `error: { type, message, details, extra_info }` plus `node_errors`,
/// and the JS template conversion (`String(value)`) would reduce all of that to
/// `[object Object]`, leaving the generation `.log` and `error` with no
/// diagnostic value.
fn rejection_message(status: u16, body: &Value) -> String {
    match body.get("error") {
        Some(Value::String(message)) => message.clone(),
        Some(error) if !error.is_null() => format!(
            "Pod returned HTTP {status}: {}",
            serde_json::to_string(body).unwrap_or_else(|_| js_string(error))
        ),
        _ => format!("Pod returned HTTP {status}"),
    }
}

/// Lock a slot, ignoring poisoning: every value stored through these locks is
/// a plain clone with no cross-field invariant a panic could break.
fn lock_slot<T>(slot: &StdMutex<T>) -> std::sync::MutexGuard<'_, T> {
    slot.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Lock the attempt-line buffer (same poisoning argument as [`lock_slot`]).
fn lock_lines(buffer: &StdMutex<Vec<String>>) -> std::sync::MutexGuard<'_, Vec<String>> {
    lock_slot(buffer)
}
