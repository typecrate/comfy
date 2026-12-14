//! Route bridge for `/v1/comfy`, discovered by `typecrate-services`.
//!
//! `packages/typecrate/services/build.rs` walks the repository root and compiles every
//! `<stem>-route.rs` inside an `endpoint`/`endpoints` tree into the services crate as a
//! module of its own (`build_support/mod.rs` "Route file contract"). This file is a route
//! source because of its NAME and its directory, never because of its contents.
//!
//! There is no Comfy endpoint logic here. The whole `/v1/comfy` contract lives in the
//! `typecrate-comfy` crate; `typecrate_comfy::service::dispatch` forwards the request to
//! the exact router the standalone `typecrate-comfy-server` serves (gateway 9000, cloud
//! worker 9300, workflows collection worker 9350). This file only addresses that host and
//! declares the three listener ports.
//!
//! # Why a catch-all
//!
//! The Comfy router owns its own route table, including the exact-path 307 redirect tier
//! for `/v1/comfy/workflows` and `/v1/comfy/cloud*`. Re-declaring every child path here
//! would duplicate that table and drift from it; a catch-all hands the router exactly the
//! requests it already knows how to match, and unknown paths keep the router's own 404.
//! This is the same shape as the `/v1/harness` bridge's `{*rest}` mount.
//!
//! The preferences endpoint is the one Comfy route outside the `/v1/comfy` prefix, so it
//! needs its own entry. All groups are `ANY`: the Comfy router owns the verb decisions
//! (its handlers answer the origin's own 400/405 sentences rather than Axum's).
//!
//! The three ports are the standalone server's defaults (`typecrate_comfy::config`), so
//! one services process serves the identical topology the standalone executable does.

use axum::extract::{Request, State};
use axum::response::Response;
use typecrate_comfy::service;
use typecrate_comfy::transport::ListenerName;

/// Gateway listener (9000): workflow items/generations/media/preferences/chat
/// history and the 307 redirect tier for the collection and cloud workers.
async fn gateway(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    service::dispatch(ListenerName::Gateway, &state.database_root, request).await
}

/// Cloud worker listener (9300): pod management and prompt submission.
async fn cloud(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    service::dispatch(ListenerName::Cloud, &state.database_root, request).await
}

/// Workflows collection listener (9350): `GET`/`POST /v1/comfy/workflows`.
async fn workflows(
    State(state): State<crate::server::AppState>,
    request: Request,
) -> Response {
    service::dispatch(ListenerName::Workflows, &state.database_root, request).await
}

crate::service_routes! {
    "/v1/comfy" => {
        ANY: gateway, "ComfyUI gateway document and redirects";
    }, port: 9000;

    "/v1/comfy/{*rest}" => {
        ANY: gateway, "ComfyUI gateway resources (workflows, generations, media, preferences, chat history)";
    }, port: 9000;

    "/v1/preferences/variables" => {
        ANY: gateway, "ComfyUI dashboard preference variables";
    }, port: 9000;

    "/v1/comfy/{*rest}" => {
        ANY: cloud, "ComfyUI cloud worker resources (pods and prompts)";
    }, port: 9300;

    "/v1/comfy/{*rest}" => {
        ANY: workflows, "ComfyUI workflows collection worker resources";
    }, port: 9350;
}
