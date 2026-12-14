//! Prompt submission + ack-loss recovery against a pod's shared HTTP endpoint.
//!
//! TypeScript origins:
//!   * `endpoints/cloud/pod-socket.ts:651-831` - `submitPodPrompt`,
//!     `releasePodSubmission`, `PodPromptAck`;
//!   * `endpoints/cloud/pod-socket.ts:833-1016` - `recoverPodPromptId` and the
//!     queue/history tuple matching;
//!   * `endpoints/cloud/pod-socket.ts:1018-1167` - `submitPodPromptReliably`
//!     and `PodPromptSubmitOutcome`.
//!
//! The prompt PAYLOAD arrives already converted (T6 owns `workflowToApiPrompt`);
//! this module only injects the pod's shared `client_id`, forwards
//! `extra_data`/`front`/`number`/`Authorization`, and interprets the ack.
//!
//! Pending-count invariants (the GET list's `prompts = queue + pending`):
//!   * submit +1, released on transport failure / non-2xx / non-JSON success;
//!   * submit success keeps it for the caller's `subscribe`, which atomically
//!     transfers it into the queue entry;
//!   * recovery holds ONE count for its whole probe window - kept on success
//!     for the caller's subscribe, released when not found (or the pod died);
//!   * `release_submission` balances a submission that will never be
//!     subscribed (validation-error ack, dead socket).
//!
//! Every hold is owned by [`PendingSubmissionGuard`], whose synchronous Drop
//! performs the release. Cancelling a submission/recovery future at ANY await
//! therefore cannot leak a count; the guard is disarmed only on the success
//! return that intentionally hands the count to `subscribe`. No path can
//! underflow (saturating) or leak a held count.

use std::time::Instant;

use bytes::Bytes;
use reqwest::StatusCode;
use serde_json::{Map, Value, json};

use super::config::CloudTimings;
use super::connection::{PodConnection, SubmissionMeta};
use super::url::{server_route, set_query_param};

/// RAII holder for ONE held `pending_submissions` count.
///
/// `pending_begin` alone is not cancellation-safe: a client disconnect, a
/// dropped future, or server teardown can abandon the submission at any
/// `.await` and would leave the count held forever - pinning the GET list's
/// `prompts`, the idle countdown, and the stashed ack metadata. The guard's
/// synchronous `Drop` performs the single release instead, so every normal and
/// cancelled path balances exactly once.
///
/// `disarm` is called only where ownership of the count intentionally
/// transfers to an `Accepted` outcome / recovered prompt whose later
/// `subscribe` consumes it. Explicit `release` is for paths that must return
/// the count now (a validation-error ack handoff in the run layer); a plain
/// error/no-match return simply drops the guard.
pub(crate) struct PendingSubmissionGuard {
    /// `Some` while this guard owns one count; `None` after release/disarm.
    connection: Option<PodConnection>,
    /// Stashed-metadata key to drop with the count, when one is already known.
    prompt_id: Option<String>,
}

impl PendingSubmissionGuard {
    /// Count one in-flight submission and return the owning guard.
    pub(crate) fn begin(connection: &PodConnection, prompt_id: Option<String>) -> Self {
        connection.pending_begin();
        Self::adopt(connection, prompt_id)
    }

    /// Adopt a count that is ALREADY held for this prompt (the accepted
    /// submission/recovery handed it to the caller) without incrementing it
    /// again. Used by the run layer between acceptance and subscribe.
    pub(crate) fn adopt(connection: &PodConnection, prompt_id: Option<String>) -> Self {
        Self {
            connection: Some(connection.clone()),
            prompt_id,
        }
    }

    /// Release the held count (and stashed metadata) now; later Drop is a
    /// no-op. Used by the validation-error ack handoff before it re-holds a
    /// placeholder count for the empty-prompt-id subscription.
    pub(crate) fn release(&mut self) {
        self.release_inner();
    }

    /// Hand the held count to the caller's `subscribe`; Drop becomes a no-op.
    pub(crate) fn disarm(&mut self) {
        self.connection = None;
    }

    fn release_inner(&mut self) {
        if let Some(connection) = self.connection.take() {
            // Removal of a not-yet-stashed prompt id is a no-op; saturating
            // release can never underflow even if a caller double-releases.
            connection.pending_release(self.prompt_id.as_deref());
        }
    }
}

impl Drop for PendingSubmissionGuard {
    fn drop(&mut self) {
        self.release_inner();
    }
}

/// A raw pod HTTP response retained for verbatim relay (4xx bodies included).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodHttpResponse {
    /// Upstream status.
    pub status: StatusCode,
    /// Raw response body.
    pub body: Bytes,
}

impl PodHttpResponse {
    /// Parse the body as JSON (`None` for a non-JSON body).
    pub fn json(&self) -> Option<Value> {
        serde_json::from_slice(&self.body).ok()
    }
}

/// The native `POST /prompt` acknowledgement.
///
/// `raw` preserves every extra key so T9 can relay the ack byte-equivalently;
/// the typed fields mirror what the origin read (`prompt_id`, `number`,
/// `node_errors`).
#[derive(Clone, Debug, PartialEq)]
pub struct PromptAck {
    /// ComfyUI prompt id, when the ack carried a non-empty string.
    pub prompt_id: Option<String>,
    /// ComfyUI queue number, when numeric.
    pub number: Option<i64>,
    /// Validation errors, when present (normally `{}` on success).
    pub node_errors: Option<Value>,
    /// The complete ack document.
    pub raw: Value,
}

impl PromptAck {
    /// Interpret one ack JSON document. Accepts any JSON value, matching the
    /// origin's untyped cast; missing/non-matching fields become `None`.
    pub fn from_value(value: Value) -> Self {
        let prompt_id = value
            .get("prompt_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        let number = value.get("number").and_then(Value::as_i64);
        let node_errors = value.get("node_errors").cloned();
        Self {
            prompt_id,
            number,
            node_errors,
            raw: value,
        }
    }

    /// The ack synthesised for an ack-lost prompt recovered by id: only the
    /// prompt id is known.
    pub fn recovered(prompt_id: impl Into<String>) -> Self {
        let prompt_id = prompt_id.into();
        Self {
            prompt_id: Some(prompt_id.clone()),
            number: None,
            node_errors: None,
            raw: json!({ "prompt_id": prompt_id }),
        }
    }

    /// `node_errors ?? {}` - the direct-mode `prompt_queued` envelope shape.
    /// A missing or explicit `null` value both become `{}`, exactly like the
    /// TypeScript nullish coalescing; any actual value is preserved verbatim.
    pub fn node_errors_or_empty(&self) -> Value {
        match &self.node_errors {
            None | Some(Value::Null) => Value::Object(Map::new()),
            Some(value) => value.clone(),
        }
    }
}

/// One submission result: the raw HTTP response plus the parsed ack when the
/// pod answered 2xx with JSON.
#[derive(Clone, Debug, PartialEq)]
pub struct PromptSubmission {
    /// Raw upstream response (status + body) for verbatim relay.
    pub response: PodHttpResponse,
    /// Parsed ack, `None` for non-2xx or an unparseable success body (the
    /// latter returns an error instead).
    pub ack: Option<PromptAck>,
}

/// An already-converted prompt payload (the fast API-prompt document) plus
/// the optional ComfyUI `POST /prompt` envelope fields.
#[derive(Clone, Debug, PartialEq)]
pub struct PromptPayload {
    /// Flat API prompt (`{"<nodeId>": {"class_type", "inputs"}}`).
    pub prompt: Value,
    /// Passed through to ComfyUI's `extra_data`.
    pub extra_data: Option<Value>,
    /// Forwarded to ComfyUI's queue-front flag.
    pub front: Option<bool>,
    /// Forwarded to ComfyUI's `number` field (kept as JSON so any numeric
    /// literal survives; the origin forwarded the request value verbatim).
    pub number: Option<Value>,
}

impl PromptPayload {
    /// A payload carrying only the prompt document.
    pub fn new(prompt: Value) -> Self {
        Self {
            prompt,
            extra_data: None,
            front: None,
            number: None,
        }
    }

    /// Builder: `extra_data` passthrough.
    pub fn with_extra_data(mut self, extra_data: Value) -> Self {
        self.extra_data = Some(extra_data);
        self
    }

    /// Builder: `front` passthrough.
    pub fn with_front(mut self, front: bool) -> Self {
        self.front = Some(front);
        self
    }

    /// Builder: `number` passthrough.
    pub fn with_number(mut self, number: Value) -> Self {
        self.number = Some(number);
        self
    }

    /// Build the wire body: prompt + optional envelope fields + the pod's
    /// shared client id LAST (so a payload `client_id` can never override the
    /// socket binding, exactly like the origin's spread-then-assign).
    fn to_request_body(&self, client_id: &str) -> Value {
        let mut body = Map::new();
        body.insert("prompt".to_string(), self.prompt.clone());
        if let Some(extra_data) = &self.extra_data {
            body.insert("extra_data".to_string(), extra_data.clone());
        }
        if let Some(front) = self.front {
            body.insert("front".to_string(), Value::Bool(front));
        }
        if let Some(number) = &self.number {
            body.insert("number".to_string(), number.clone());
        }
        body.insert(
            "client_id".to_string(),
            Value::String(client_id.to_string()),
        );
        Value::Object(body)
    }

    /// The dashboard ids the pod's `extra_data` echoes - the recovery key.
    fn extra_ids(&self) -> (Option<String>, Option<String>) {
        let Some(extra) = self.extra_data.as_ref().and_then(Value::as_object) else {
            return (None, None);
        };
        (
            extra
                .get("workflow_id")
                .and_then(Value::as_str)
                .map(str::to_string),
            extra
                .get("generation_id")
                .and_then(Value::as_str)
                .map(str::to_string),
        )
    }
}

/// Transport / protocol failure before a usable ack existed. T9 maps these to
/// the direct-mode 502 (`Failed to reach pod: <message>`).
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum PodSubmissionError {
    /// The pod returned 2xx with a body that is not JSON.
    #[error("ComfyUI POST /prompt returned HTTP {status} with a non-JSON body")]
    MalformedAck {
        /// The 2xx status.
        status: u16,
    },
    /// Network/DNS/TLS/read failure.
    #[error("{0}")]
    Transport(String),
}

/// The extra_data ids a recovered prompt must match. At least one must be
/// provided; every provided key must match exactly.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PodPromptRecoveryMatch {
    /// Dashboard workflow id echoed in `extra_data.workflow_id`.
    pub workflow_id: Option<String>,
    /// Dashboard generation id echoed in `extra_data.generation_id`.
    pub generation_id: Option<String>,
}

impl PodPromptRecoveryMatch {
    /// Match both dashboard ids (the server-side processing shape).
    pub fn new(workflow_id: impl Into<String>, generation_id: impl Into<String>) -> Self {
        Self {
            workflow_id: Some(workflow_id.into()),
            generation_id: Some(generation_id.into()),
        }
    }

    /// Builder: match only/also the workflow id.
    pub fn with_workflow_id(mut self, workflow_id: impl Into<String>) -> Self {
        self.workflow_id = Some(workflow_id.into());
        self
    }

    /// Builder: match only/also the generation id.
    pub fn with_generation_id(mut self, generation_id: impl Into<String>) -> Self {
        self.generation_id = Some(generation_id.into());
        self
    }
}

/// A prompt recovered from the pod's own queue/history after its ack was lost.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveredPrompt {
    /// ComfyUI prompt_id (the routing key to resume tracking).
    pub prompt_id: String,
    /// Queue number from the tuple, when numeric.
    pub number: Option<i64>,
}

/// How `submit_prompt_reliably` ended - the endpoint response discriminator
/// (the origin's `PodPromptSubmitOutcome`).
#[derive(Clone, Debug, PartialEq)]
pub enum SubmitOutcome {
    /// The pod accepted the prompt (fresh ack or recovered by prompt_id).
    Accepted {
        /// Native acknowledgement (recovered acks carry only `prompt_id`).
        ack: PromptAck,
        /// True when the HTTP ack was lost and the prompt was found on the pod.
        recovered: bool,
        /// HTTP submission attempts made before acceptance (>= 1).
        attempts: usize,
    },
    /// The pod definitively rejected the prompt (HTTP 4xx). Relay verbatim.
    Rejected {
        /// Raw upstream response.
        response: PodHttpResponse,
        /// Submission attempts (always 1: 4xx is never retried).
        attempts: usize,
    },
    /// The retry budget expired / the pod died before accepting. The caller
    /// must fail the generation explicitly so it can never ghost.
    GaveUp {
        /// Human-readable reason (contains "unreachable" for a dead socket
        /// and "never accepted" for budget exhaustion).
        message: String,
        /// Submission attempts made.
        attempts: usize,
    },
}

impl SubmitOutcome {
    /// Attempts made by the loop (0 only for an immediate dead-pod verdict).
    pub fn attempts(&self) -> usize {
        match self {
            Self::Accepted { attempts, .. }
            | Self::Rejected { attempts, .. }
            | Self::GaveUp { attempts, .. } => *attempts,
        }
    }

    /// Whether the pod accepted the prompt.
    pub fn is_accepted(&self) -> bool {
        matches!(self, Self::Accepted { .. })
    }
}

impl PodConnection {
    /// Submit one prompt over the pod's HTTP endpoint, bound to the shared
    /// socket's `client_id` so its execution messages land on the persistent
    /// socket. NEVER opens a websocket.
    ///
    /// Returns the raw response + parsed ack on success; non-2xx is a normal
    /// `Ok` result (relay verbatim). Network failures and a 2xx non-JSON body
    /// are errors. Pending-count accounting is RAII: every error/non-2xx path
    /// releases via [`PendingSubmissionGuard`]'s Drop (so a cancelled future
    /// cannot leak), and only a parsed 2xx ack disarms it for the caller's
    /// later `subscribe`.
    pub async fn submit_prompt(
        &self,
        payload: PromptPayload,
        authorization: Option<&str>,
    ) -> Result<PromptSubmission, PodSubmissionError> {
        // The guard owns this attempt's count. Do NOT add explicit
        // `pending_release` calls on the early-return paths below: Drop is the
        // one release, which also covers cancellation at any await.
        let mut pending = PendingSubmissionGuard::begin(self, None);
        let body = payload.to_request_body(self.client_id());
        let url = server_route(self.pod_url(), "/prompt");

        let mut request = self
            .http()
            .post(url)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header(reqwest::header::ACCEPT, "application/json")
            .json(&body);
        if let Some(authorization) = authorization {
            request = request.header(reqwest::header::AUTHORIZATION, authorization);
        }
        let response = match request.send().await {
            Ok(response) => response,
            Err(error) => {
                return Err(PodSubmissionError::Transport(error.to_string()));
            }
        };
        let status = response.status();
        let bytes = match response.bytes().await {
            Ok(bytes) => bytes,
            Err(error) => {
                return Err(PodSubmissionError::Transport(error.to_string()));
            }
        };
        let http = PodHttpResponse {
            status,
            body: bytes,
        };

        if !status.is_success() {
            // The pod rejected the prompt (validation, capacity, ...):
            // relay its own status/body verbatim after the guard releases.
            return Ok(PromptSubmission {
                response: http,
                ack: None,
            });
        }

        let value: Value = match serde_json::from_slice(&http.body) {
            Ok(value) => value,
            Err(_) => {
                return Err(PodSubmissionError::MalformedAck {
                    status: status.as_u16(),
                });
            }
        };
        let ack = PromptAck::from_value(value);

        // Stash the ack + dashboard ids keyed by prompt_id - subscribe lifts
        // this into the pod's queue entry. A string-less ack has nothing to
        // key on (the caller must release the pending count).
        if let Some(prompt_id) = ack.prompt_id.clone() {
            let (workflow_id, generation_id) = payload.extra_ids();
            self.stash_submission_meta(
                prompt_id,
                SubmissionMeta {
                    number: ack.number,
                    workflow_id,
                    generation_id,
                },
            );
        }
        // A parsed 2xx ack transfers the count to the caller's subscribe.
        pending.disarm();
        Ok(PromptSubmission {
            response: http,
            ack: Some(ack),
        })
    }

    /// Find a prompt on the pod after its `POST /prompt` ack was lost.
    ///
    /// One count is held for the WHOLE window (otherwise an empty queue +
    /// released failed submission could let the idle countdown terminate the
    /// pod mid-recovery). Probes `/queue` first (queued + running), then
    /// `/history?max_items=64` (already finished), retrying on the configured
    /// cadence until the window expires. Every transport failure is swallowed
    /// (the retry keeps the window open); returns `None` when no prompt
    /// matches, i.e. the prompt never started.
    ///
    /// On success the matched metadata (queue number + the match ids) is
    /// stashed for the subscribe that resumes tracking - and the held count
    /// STAYS held for that subscribe, exactly like a normal ack. On failure
    /// (or cancellation) [`PendingSubmissionGuard`] releases it through Drop.
    pub async fn recover_prompt_id(
        &self,
        match_spec: &PodPromptRecoveryMatch,
        authorization: Option<&str>,
    ) -> Option<RecoveredPrompt> {
        let mut pending = PendingSubmissionGuard::begin(self, None);
        let deadline = Instant::now() + CloudTimings::duration(self.timings().recovery_window_ms);
        let mut found: Option<RecoveredPrompt> = None;

        while !self.is_closed() && Instant::now() < deadline {
            found = self.probe_for_prompt(match_spec, authorization).await;
            if found.is_some() {
                break;
            }
            if self.is_closed() || Instant::now() >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            tokio::time::sleep(
                remaining.min(CloudTimings::duration(self.timings().recovery_probe_ms)),
            )
            .await;
        }

        match found {
            Some(found) => {
                self.stash_submission_meta(
                    found.prompt_id.clone(),
                    SubmissionMeta {
                        number: found.number,
                        workflow_id: match_spec.workflow_id.clone(),
                        generation_id: match_spec.generation_id.clone(),
                    },
                );
                // The caller's subscribe consumes this count.
                pending.disarm();
                Some(found)
            }
            None => {
                // The prompt never started (or the pod died mid-window):
                // returning drops the guard, which releases the hold so the
                // idle countdown can resume. Kept as an explicit early return
                // to make the no-match contract obvious.
                None
            }
        }
    }

    /// One recovery sweep: `/queue` then `/history`. Never throws.
    async fn probe_for_prompt(
        &self,
        match_spec: &PodPromptRecoveryMatch,
        authorization: Option<&str>,
    ) -> Option<RecoveredPrompt> {
        let timeout = CloudTimings::duration(self.timings().recovery_probe_timeout_ms);

        // Queued / currently executing prompts.
        let queue_url = server_route(self.pod_url(), "/queue");
        let mut request = self
            .http()
            .get(queue_url)
            .header(reqwest::header::ACCEPT, "application/json")
            .timeout(timeout);
        if let Some(authorization) = authorization {
            request = request.header(reqwest::header::AUTHORIZATION, authorization);
        }
        if let Ok(response) = request.send().await
            && response.status().is_success()
            && let Ok(value) = response.json::<Value>().await
        {
            for key in ["queue_running", "queue_pending"] {
                let Some(entries) = value.get(key).and_then(Value::as_array) else {
                    continue;
                };
                for entry in entries {
                    if !tuple_extra_data_matches(entry, match_spec) {
                        continue;
                    }
                    if let Some(prompt_id) = tuple_prompt_id(entry) {
                        return Some(RecoveredPrompt {
                            prompt_id,
                            number: tuple_queue_number(entry),
                        });
                    }
                }
            }
        }

        // Already-finished prompts - a fast run can beat the probe entirely.
        // `max_items` keeps the response bounded on pods with long histories.
        let mut history_url = server_route(self.pod_url(), "/history");
        set_query_param(&mut history_url, "max_items", "64");
        let mut request = self
            .http()
            .get(history_url)
            .header(reqwest::header::ACCEPT, "application/json")
            .timeout(timeout);
        if let Some(authorization) = authorization {
            request = request.header(reqwest::header::AUTHORIZATION, authorization);
        }
        if let Ok(response) = request.send().await
            && response.status().is_success()
            && let Ok(value) = response.json::<Value>().await
            && let Some(histories) = value.as_object()
        {
            for history in histories.values() {
                let Some(tuple) = history.get("prompt") else {
                    continue;
                };
                if !tuple_extra_data_matches(tuple, match_spec) {
                    continue;
                }
                if let Some(prompt_id) = tuple_prompt_id(tuple) {
                    return Some(RecoveredPrompt {
                        prompt_id,
                        number: tuple_queue_number(tuple),
                    });
                }
            }
        }

        None
    }

    /// Submit a prompt with the bounded reliable retry loop.
    ///
    /// The cycle: `POST /prompt` -> (on 2xx + ack: accepted; on 4xx: rejected,
    /// never retried; on 5xx/transport failure: probe the pod's queue/history
    /// for THIS generation's extra_data BEFORE re-submitting, so a dispatched
    /// prompt is recovered instead of double-queued) -> pause -> repeat until
    /// accepted, the pod dies (a closed socket is terminal after the reconnect
    /// window), or the retry budget expires.
    ///
    /// The first submission always runs; the budget only bounds retries. The
    /// pending-count accounting is exactly [`PodConnection::submit_prompt`]'s +
    /// [`PodConnection::recover_prompt_id`]'s, so after a rejected/gave-up
    /// outcome the pod's in-flight count is back to zero. Each attempt's guard
    /// is released or disarmed inside those calls, so the retry loop never
    /// accumulates counts and a cancelled loop cannot strand one.
    ///
    /// `on_attempt` receives one human-readable line per failure/recovery for
    /// the generation `.log`; the exact strings match the TypeScript origin.
    pub async fn submit_prompt_reliably(
        &self,
        payload: PromptPayload,
        authorization: Option<&str>,
        match_spec: &PodPromptRecoveryMatch,
        mut on_attempt: impl FnMut(&str) + Send,
    ) -> SubmitOutcome {
        let deadline =
            Instant::now() + CloudTimings::duration(self.timings().submit_retry_window_ms);
        let mut attempts = 0usize;
        let mut last_error = String::from("unknown error");

        loop {
            // A terminated pod is terminal (the reconnect window already ran;
            // pods do not outlive it). Fail fast with a precise reason.
            if self.is_closed() {
                return SubmitOutcome::GaveUp {
                    attempts,
                    message: format!(
                        "Pod websocket for {} is closed — the pod is unreachable. The prompt was never accepted after {attempts} submission attempt(s) (last error: {last_error})",
                        self.key()
                    ),
                };
            }
            // The retry budget only bounds RETRIES - the first submission
            // always runs (attempts === 0 on the first iteration).
            if attempts > 0 && Instant::now() >= deadline {
                return SubmitOutcome::GaveUp {
                    attempts,
                    message: format!(
                        "The prompt was never accepted by the pod after {attempts} submission attempt(s) (last error: {last_error})"
                    ),
                };
            }

            attempts += 1;
            match self.submit_prompt(payload.clone(), authorization).await {
                Ok(submission) => {
                    let response = submission.response.clone();
                    if response.status.is_success() && submission.ack.is_some() {
                        let ack = submission.ack.clone().expect("ack checked above");
                        if attempts > 1 {
                            // Only a LATE acceptance is worth a .log line.
                            let prompt_id = ack
                                .prompt_id
                                .clone()
                                .unwrap_or_else(|| "undefined".to_string());
                            on_attempt(&format!(
                                "Submission attempt {attempts} accepted by the pod (prompt_id: {prompt_id})"
                            ));
                        }
                        return SubmitOutcome::Accepted {
                            ack,
                            recovered: false,
                            attempts,
                        };
                    }
                    if response.status.as_u16() < 500 {
                        // Definitive ComfyUI rejection (validation) - relay,
                        // NO probe, NO retry.
                        return SubmitOutcome::Rejected { response, attempts };
                    }
                    // 5xx is indistinguishable between a ComfyUI hiccup and a
                    // tunnel/gateway failure - retryable.
                    last_error = format!("pod returned HTTP {}", response.status.as_u16());
                }
                Err(error) => {
                    // Transport failure after (possibly) dispatching: the ack
                    // may be lost, so the probe below decides.
                    last_error = error.to_string();
                }
            }

            on_attempt(&format!(
                "Submission attempt {attempts} failed ({last_error}) — probing the pod's queue/history before re-submitting"
            ));

            // Probe BEFORE re-submitting: resuming a dispatched prompt by its
            // prompt_id is the only safe continuation (a blind re-submit would
            // run the same job twice on the pod).
            if let Some(recovered) = self.recover_prompt_id(match_spec, authorization).await {
                on_attempt(&format!(
                    "Submission attempt {attempts} lost its ack — prompt {} found on the pod's queue/history; tracking resumed",
                    recovered.prompt_id
                ));
                return SubmitOutcome::Accepted {
                    ack: PromptAck::recovered(recovered.prompt_id),
                    recovered: true,
                    attempts,
                };
            }

            if !self.is_closed() && Instant::now() < deadline {
                let remaining = deadline.saturating_duration_since(Instant::now());
                tokio::time::sleep(
                    remaining.min(CloudTimings::duration(self.timings().submit_retry_pause_ms)),
                )
                .await;
            }
        }
    }
}

/// Extract a queue/history entry's queue number (tuple index 0). `None` for
/// non-numeric values.
fn tuple_queue_number(entry: &Value) -> Option<i64> {
    entry.as_array()?.first()?.as_i64()
}

/// Extract a queue/history entry's extra_data (tuple index 3). `None` for
/// anything that is not a plain object (ComfyUI sends `{}` when absent).
fn tuple_extra_data(entry: &Value) -> Option<&Map<String, Value>> {
    entry.as_array()?.get(3)?.as_object()
}

/// Extract a queue/history entry's prompt_id (tuple index 1, non-empty).
fn tuple_prompt_id(entry: &Value) -> Option<String> {
    entry
        .as_array()?
        .get(1)?
        .as_str()
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Match a recovered entry's extra_data against the dashboard ids. Every
/// provided key must match exactly; at least one key must be provided so an
/// empty match spec can never return an arbitrary prompt.
fn tuple_extra_data_matches(entry: &Value, match_spec: &PodPromptRecoveryMatch) -> bool {
    if match_spec.workflow_id.is_none() && match_spec.generation_id.is_none() {
        return false;
    }
    let Some(extra) = tuple_extra_data(entry) else {
        return false;
    };
    if let Some(workflow_id) = &match_spec.workflow_id
        && extra.get("workflow_id").and_then(Value::as_str) != Some(workflow_id.as_str())
    {
        return false;
    }
    if let Some(generation_id) = &match_spec.generation_id
        && extra.get("generation_id").and_then(Value::as_str) != Some(generation_id.as_str())
    {
        return false;
    }
    true
}
