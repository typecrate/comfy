//! `POST /v1/comfy/workflows/{id}/run`: the one-call server-owned run
//! endpoint.
//!
//! TypeScript origin: `packages/underload/comfy/src/server/endpoints/workflows/
//! service-route-run.ts` (the route table) + `workflow-run.ts` (the thin
//! handler) + `jobs/workflow-run.ts` (everything else, owned by T11's
//! `crate::run`).
//!
//! # Contract
//!
//! The handler is deliberately symmetric with the origin's thin adapter:
//!   * id missing -> `400 {"error":"id is required"}` (unreachable through the
//!     Axum path matcher, kept for direct handler callers and parity);
//!   * validation failures -> T11's [`RunError`] status/body relayed EXACTLY
//!     (placement/product copy/available_gpus included);
//!   * accepted -> `202 {"generation": <entry>}` built from the in-memory
//!     record, then the durable background [`RunJob`] is scheduled;
//!   * a background placement/submission/tracking failure is NEVER a late HTTP
//!     error; it is persisted by [`crate::run::RunService::execute_run`] and
//!     the response already left.
//!
//! `Authorization` is read from the incoming request headers and forwarded to
//! [`crate::run::RunService::start_run_with_authorization`] so authenticated
//! pods receive it on `POST /prompt` and the tracker can reuse it for
//! `/view` result downloads.
//!
//! # Why the job is spawned after the response value is built
//!
//! `CreatedRun` owns the generation entry and the durable job. The response
//! JSON borrows the entry; scheduling first would move the job while the
//! response still needs the record. Building the `Value` first also mirrors
//! the origin's "respond, then let the async job continue" ordering and keeps
//! placement latency off the response path (the 202 is immediate even when the
//! pod spawner blocks).

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use axum::routing::post;
use serde_json::{Value, json};

use crate::run::RunService;

/// The run route path (public so the listener composer can log/assert it).
pub const RUN_ROUTE: &str = "/v1/comfy/workflows/{id}/run";

/// The run endpoint as a finished Axum router (gateway port 9000 in the
/// production topology; the route carries no `port` in its origin route file).
pub fn run_router(service: RunService) -> Router {
    Router::new()
        .route(
            RUN_ROUTE,
            post(handle_run)
                // The origin registers `app.all` and answers 400 for a method
                // its handler table does not own; Axum's automatic 405/HEAD
                // would be a different contract.
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(service)
}

/// Alias kept alongside [`run_router`] for callers that name routers by their
/// route group (`run_routes` reads naturally next to `cloud_routes`).
pub fn run_routes(service: RunService) -> Router {
    run_router(service)
}

/// `POST /v1/comfy/workflows/{id}/run`.
pub async fn handle_run(
    State(service): State<RunService>,
    AxumPath(workflow_id): AxumPath<String>,
    request: Request,
) -> Response {
    // The origin's handler checks `parameters.path?.id`; Axum guarantees a
    // non-empty path segment for `{id}`, but an empty trailing segment cannot
    // match this route anyway. Keep the copy for direct invocation.
    if workflow_id.is_empty() {
        return error_response(StatusCode::BAD_REQUEST, "id is required");
    }

    let authorization = authorization_header(&request);
    let body = request_json_body(request).await;

    match service
        .start_run_with_authorization(&workflow_id, &body, authorization.as_deref())
        .await
    {
        Ok(created) => {
            // (1) Build the exact 202 body from the durable in-memory record.
            let response = json_response(StatusCode::ACCEPTED, created.response_json());
            // (2) Split AFTER the body was built, then detach the background
            // job. Dropping the JoinHandle detaches the task by design; run
            // failures are persisted inside `execute_run`, never surfaced as a
            // late HTTP error.
            let (_generation, job) = created.into_parts();
            drop(service.spawn_run(job));
            response
        }
        Err(error) => {
            // T11 returns the origin's status + JSON body; relay both
            // unchanged so caller-visible copy (e.g. `allowed_placements`,
            // `available_gpus`) is never rewritten here.
            let (status, body) = error.into_parts();
            let status = StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            json_response(status, body)
        }
    }
}

/// Read an incoming `Authorization` header as the raw request value.
///
/// Mirrors the origin's `request.req.header().authorization`: the first header
/// value is used and a non-UTF-8 value is treated as absent (the origin's
/// header map only carries strings).
fn authorization_header(request: &Request) -> Option<String> {
    request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
}

/// Read the request body the way the origin's body parser does: only a
/// `Content-Type` containing `json` is parsed; an absent, malformed, non-JSON
/// body or any other content type becomes `{}` (T11 treats a non-object
/// exactly like `{}`). Same registrar gate as `crate::workflow_http`.
async fn request_json_body(request: Request) -> Value {
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !content_type.to_ascii_lowercase().contains("json") {
        return json!({});
    }
    let bytes = match to_bytes(request.into_body(), usize::MAX).await {
        Ok(bytes) => bytes,
        Err(_) => return json!({}),
    };
    serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({}))
}

/// JSON response with the exact `application/json` content type (same helper
/// contract as `crate::workflow_http`).
fn json_response(status: StatusCode, value: Value) -> Response {
    let bytes = serde_json::to_vec(&value)
        .unwrap_or_else(|_| br#"{"error":"Internal Server Error"}"#.to_vec());
    let mut response = Response::new(Body::from(bytes));
    *response.status_mut() = status;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    response
}

/// `{"error": message}` with a JSON content type.
fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    json_response(status, json!({ "error": message.into() }))
}

/// The origin's `asServiceHandler` answer for an unregistered method.
async fn handler_not_found() -> Response {
    error_response(StatusCode::BAD_REQUEST, "handler not found")
}
