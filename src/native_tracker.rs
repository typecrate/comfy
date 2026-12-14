//! The production [`RunTracker`] adapter: T10's `track_generation` bound to a
//! T8 pod subscription.
//!
//! TypeScript origin: `packages/underload/comfy/src/server/endpoints/cloud/
//! generation-tracking.ts` (`trackGenerationOnPod`). The origin tracker owns
//! both the event consumer and the terminal persistence; in the Rust split
//! those live in `crate::tracking` (T10), and this module is the only glue
//! between the cloud transport (`crate::cloud`) and the run orchestrator
//! (`crate::run::RunTracker`).
//!
//! # Why a struct and not a closure
//!
//! [`reqwest::Client`] is explicitly designed to be cloned and shared: every
//! `/view` result download must reuse ONE connection pool. Building a client
//! inside `RunTracker::track` (the natural closure shape) would allocate a
//! pool per generation and re-do TLS setup per event batch. The adapter
//! therefore owns one client and hands a clone to [`track_generation`]; a
//! `reqwest::Client` clone is an `Arc` bump, not a new pool.
//!
//! # Metadata carried into the tracker
//!
//! Every field of [`TrackingConfig`] comes from the accepted
//! [`StartedGeneration`], which the submission path populated from the pod
//! acknowledgement:
//!   * `workflow_id` / `generation_id` - record + `.log` target;
//!   * `pod_url` - normalized URL, also the `/view` base;
//!   * `prompt_id` - the subscription's routing key (`''` when the ack
//!     omitted it, matching the origin's `promptId || ''`);
//!   * `client_id` - the pod's shared socket id, echoed into the start line;
//!   * `authorization` - the request's raw `Authorization` forwarded to
//!     `/view` downloads on authenticated pods (added to `StartedGeneration`
//!     by T13 because the origin's tracker received it through the submission
//!     options);
//!   * `node_errors` - the raw ack `node_errors`, so a validation-failed ack
//!     finalizes the generation immediately instead of waiting for events the
//!     pod will never emit.
//!
//! # Stream shape
//!
//! [`Subscription`] exposes `recv()` rather than implementing [`Stream`], so
//! this adapter wraps it with `futures_util::stream::unfold`. The wrapper
//! moves the subscription into the stream: dropping the tracker future (run
//! cancellation) drops the subscription, which unregisters the subscriber but
//! NEVER cancels the pod's execution or removes its queue entry (T8 contract).
//! `track_generation` stops at the first terminal event and synthesizes the
//! registry's socket-death `prompt_error` when the stream ends without one,
//! so the returned future always resolves after a terminal persisted state.

use std::sync::Arc;

use futures_util::stream;

use crate::cloud::PodEvent;
use crate::run::{RunTracker, StartedGeneration, TrackerFuture};
use crate::tracking::{TrackingConfig, TrackingEvent, track_generation};

/// Production tracker: one shared HTTP client + T10's pure tracking core.
#[derive(Clone, Debug)]
pub struct NativeRunTracker {
    /// Shared reqwest pool used exclusively for result downloads. Cloning the
    /// tracker clones this handle; it never constructs a per-event client.
    http: reqwest::Client,
}

impl NativeRunTracker {
    /// Build the tracker with a fresh, shared reqwest client.
    pub fn new() -> Self {
        Self {
            http: reqwest::Client::new(),
        }
    }

    /// Build the tracker around an existing client (tests inject a
    /// `no_proxy` client so loopback `/view` fakes are deterministic).
    pub fn with_http_client(http: reqwest::Client) -> Self {
        Self { http }
    }

    /// The client handed to every [`track_generation`] call.
    pub fn http_client(&self) -> &reqwest::Client {
        &self.http
    }

    /// Build the tracking configuration for one accepted generation.
    ///
    /// Kept separate so tests can assert the exact metadata mapping without
    /// running a full stream: every field is a pure projection of
    /// [`StartedGeneration`].
    pub fn tracking_config(started: &StartedGeneration) -> TrackingConfig {
        let mut config = TrackingConfig::new(
            started.workflow_id.clone(),
            started.generation_id.clone(),
            started.pod_url.clone(),
            started.subscription_prompt_id(),
        )
        .with_client_id(started.client_id.clone());
        if let Some(authorization) = started.authorization.as_ref() {
            config = config.with_authorization(authorization.clone());
        }
        if let Some(node_errors) = started.ack.node_errors.as_ref() {
            config = config.with_node_errors(node_errors.clone());
        }
        config
    }
}

impl Default for NativeRunTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl RunTracker for NativeRunTracker {
    /// Consume the accepted prompt to its terminal persisted state.
    ///
    /// The subscription is moved into an unfold stream; `track_generation`
    /// applies the origin's filter (`data.prompt_id == tracked` plus
    /// unattributed broadcasts), the chunk assembler, result capture and
    /// terminal patch. The future resolves only after the terminal write and
    /// the `.log` flush, which is exactly the release edge the run
    /// orchestrator awaits.
    fn track(&self, started: StartedGeneration) -> TrackerFuture {
        let config = Self::tracking_config(&started);
        let store = Arc::clone(&started.store);
        let http = self.http.clone();
        let workflow_id = started.workflow_id.clone();
        let generation_id = started.generation_id.clone();
        Box::pin(async move {
            let events = stream::unfold(started.subscription, |mut subscription| async move {
                subscription.recv().await.map(|event| (event, subscription))
            });
            let outcome = track_generation(store, http, config, events).await;
            tracing::debug!(
                target: "typecrate_comfy::native_tracker",
                workflow = %workflow_id,
                generation = %generation_id,
                status = outcome.status.as_str(),
                events = outcome.event_count,
                results = outcome.result_count,
                "generation tracking finished"
            );
        })
    }
}

/// Map one pod socket event into T10's tracking DTO.
///
/// This is the only conversion the adapter needs: both types are the same
/// `{type, data}` wire document. Keeping it here leaves `crate::tracking`
/// independent of the cloud transport (T10's module docs require that) while
/// still making `Subscription` usable as a tracking stream.
impl From<PodEvent> for TrackingEvent {
    fn from(event: PodEvent) -> Self {
        Self {
            kind: event.kind,
            data: event.data,
        }
    }
}
