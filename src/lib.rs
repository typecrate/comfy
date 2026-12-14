//! `typecrate_comfy` - the Rust-native `/v1/comfy` server core.
//!
//! Crate role: the ComfyUI workflow/generation control plane ported from
//! `packages/underload/comfy/src/server`. No TypeScript runtime remains in the
//! served path; this crate is the whole server core.
//!
//! FOUNDATION (this wave):
//! | Rust module        | TypeScript origin                                              |
//! |--------------------|----------------------------------------------------------------|
//! | `config`           | `@config/vault`'s `COMFY_CLOUD_SERVICE_ENDPOINTS` slice, the     |
//! |                    | gateway/worker port split of `@underload/service`               |
//! | `model`            | `workflow-*.ts`, `generation-store.ts` (records/summaries/patches) |
//! | `time`             | `Date#toISOString` and the local id shapes (`YYYYMMDD-HHMMSS`  |
//! |                    | workflow folders, `DDHHMMSS` generation fallback ids)           |
//! | `store`            | `workflow-*.ts` + `generation-store.ts` + the list/get heal in  |
//! |                    | `workflow-generate.ts`, all below one database root             |
//! | `tags`             | NONE - Rust-only per-result tag rules (normalize/validate/parse) |
//! | `preferences`      | `jobs/preferences.ts` + `@presource/comfy`'s resolver           |
//! | `active_runs`      | `jobs/active-runs.ts` (process-local run registry)              |
//! |                    | `jobs/generation-reconcile.ts` (method on the generation store) |
//!
//! The later waves add `cloud` (pod registry/sockets/spawner), `run` (the
//! `POST .../run` orchestrator), `*_http` (the Axum route groups),
//! `transport` (three-listener topology + CORS/PNA + the gateway 307 tier) and
//! `server` (the one runtime + bound/serve composer). `src/bin/server.rs` is
//! the real CLI over [`server::bind`]. The prompt-assembly module (`prompt`,
//! owned by a parallel worker) is present and exported; this module never
//! edits its files. The public APIs above are contractual: the HTTP layer maps
//! [`store::StoreError`] onto status codes (see its doc comment for the exact
//! mapping the origin used), and the run orchestrator drives
//! [`store::generation::CreateGenerationInput`] + [`active_runs::ActiveRuns`].
//!
//! ONE SHARED STATE: [`server::Runtime`] builds a single [`store::ComfyStore`]
//! (rooted at the service's database root), one [`cloud::PodRegistry`] and one
//! [`run::RunService`]; [`server::BoundServer`] shares those clones between the
//! gateway listener (9000) and the cloud (9300) / workflows (9350) workers.
//! These Rust defaults are the TypeScript origin's 5000/5300/5350 offset by
//! +4000 so both servers can run concurrently on one host.
//! Per-file serialization, the active-run registry and the pod registry live on
//! that one runtime.

/// Crate name, for banners and diagnostics.
pub const CRATE_NAME: &str = "typecrate_comfy";

/// The crate version. Pinned to the npm line in `package.json` (asserted by the
/// foundation tests).
pub fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

pub mod active_runs;
// The ONE Node-compatible lenient base64 decoder shared by every legacy
// `data:` payload path (store migration, tracker capture, result fallback).
// Private: all call sites are inside this crate, and Node parity is an
// implementation detail, not part of the served API.
mod base64_node;
// The per-chatbox chat-history Axum surface
// (`/v1/comfy/workflows/{id}/chat/{chatboxKey}`), merged into the gateway
// router by `workflow_http`. Backed by `store::chat`.
pub mod chat_http;
// The cloud transport subsystem (T8): pod registry, persistent sockets, event
// demux and reliable submission. `cloud_http` is its Axum surface.
pub mod cloud;
// The Axum surface for the cloud worker (port 9300): `/v1/comfy/cloud` and
// `/v1/comfy/cloud/prompt`, built on `cloud` + `run` + `tracking`.
pub mod cloud_http;
pub mod config;
// The streaming static-media mount and the workflow/generation/preference
// Axum surface. `media` is required by `workflow_http`; neither is part of the
// `/run` or cloud waves.
pub mod media;
pub mod model;
// The production `RunTracker` adapter binding T10's tracking core to a T8 pod
// subscription with one shared HTTP client.
pub mod native_tracker;
pub mod preferences;
// The workflow -> ComfyUI API-prompt assembly, owned by the parallel prompt
// worker (T6). The module files exist in this workspace, so it is exported here;
// do not create, edit or remove anything under `src/prompt/` from this module.
pub mod prompt;
// The shared run orchestrator (T11): validation, durable 202 record, placement,
// submission and the tracker boundary.
pub mod run;
// The `POST /v1/comfy/workflows/{id}/run` Axum adapter.
pub mod run_http;
// The production composition: one runtime (store + pod registry + run
// service) shared by the gateway and both workers, built from a `ComfyConfig`
// and served through `transport::BoundListeners`.
pub mod server;
// Embedding support for the `typecrate-services` route bridge: the same three
// routers and one shared runtime, dispatched from a services listener.
pub mod service;
pub mod store;
// Per-result tag normalization/validation shared by the tag mutation route and
// the global tag search (Rust-only extension; no TypeScript origin).
pub mod tags;
pub mod time;
// Generation event tracking + terminal persistence (T10).
pub mod tracking;
// The three-listener topology: host/port resolver, CORS/PNA policy, the exact
// 307 gateway redirect tier and `BoundListeners` (bind-all-then-serve).
pub mod transport;
pub mod workflow_http;
