//! The Axum HTTP surface for the non-cloud, non-run `/v1/comfy` API plus the
//! dashboard-required `/v1/preferences/variables` endpoint.
//!
//! TypeScript origins (the specification this module reproduces):
//!   * `packages/underload/comfy/src/server/endpoints/workflows/service-route*.ts`
//!     - the route table and method sets.
//!   * `packages/underload/comfy/src/server/endpoints/workflows/workflow-*.ts`
//!     - status codes, product-copy error strings and response envelopes.
//!   * `packages/underload/comfy/src/server/endpoints/workflows/workflow-result.ts`
//!     - the 302 / 422 / decode-fallback semantics and its exact headers.
//!   * `packages/underload/comfy/src/server/endpoints/workflows/workflow-log.ts`
//!     - the `{log}` envelope (the trail itself comes from the store).
//!   * `packages/underload/service/src/server/start.ts` lines 795-911
//!     - body parsing (`{}` for absent/malformed/non-JSON content), the global
//!       `{"error":"Internal Server Error"}` 500 guard, and `app.all`-style
//!       method dispatch (`handler not found` 400 for an unregistered method).
//!   * `runtime/endpoint/preferences/endpoints/{service-route,get-variables,put-variables,variables-store}.ts`
//!     - the preference profile selection, strict variable-map read, four-space
//!       persisted JSON, deep merge and null-deletion semantics.
//!
//! LAYERING / INTEGRATION SHAPE
//! ============================
//! Every router below is already fully stated (`Router<()>`): the caller only
//! binds it. The split mirrors the production listener topology:
//!
//! ```text
//! workflow_collection_routes  GET/POST /v1/comfy/workflows      -> workflow worker (9350)
//! workflow_item_routes        /workflows/{id}                   -> gateway (9000)
//! workflow_generation_routes  /workflows/{id}/generate...       -> gateway (9000)
//! media_routes                GET/HEAD /v1/comfy/media/{*rest}  -> gateway ONLY
//! preference_routes           GET/PUT /v1/preferences/variables -> gateway (9000)
//! workflow_gateway_routes     item + generation + media + prefs + chat (all but collection)
//! workflow_router             gateway + collection (one listener; tests/full server)
//! ```
//!
//! The per-chatbox history routes live in [`crate::chat_http`] and are merged
//! into [`workflow_gateway_routes`] below.
//!
//! The later composer decides whether collection GET/POST are 307-redirected
//! from the gateway. `/v1/comfy/workflows/{id}/run` and `/v1/comfy/cloud*` are
//! deliberately NOT stubbed here: a catch-all in this module would win over the
//! integration worker's routes when the routers are merged.
//!
//! STORAGE BOUNDARY
//! ================
//! All persistence goes through [`ComfyStore`]; this module never constructs a
//! path for a workflow/generation id except the validated helpers the store
//! exposes. `StoreError` maps as documented on the enum: invalid ids and the
//! two create validation errors are 400, missing rows are 404, and each
//! endpoint's historical catch-all keeps its exact product copy.
//!
//! BODY HANDLING
//! =============
//! Bodies are read manually with [`axum::body::to_bytes`], not through the
//! `Json` extractor. That reproduces the origin's behaviour exactly (`{}` on an
//! absent/malformed/non-JSON body) and sidesteps both serde's strict schema
//! rejection and Axum's 2 MiB default cap; [`DefaultBodyLimit::disable`] is
//! layered too so a future `Bytes`-based route cannot inherit the cap. Media
//! bodies are never buffered: GET streams the file and HEAD only stats it.

use std::path::Path;

use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{DefaultBodyLimit, OriginalUri, Path as AxumPath, Request, State};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::Response;
use axum::routing::{get, put};
use serde::Serialize;
use serde_json::{Map, Value, json};
use tokio::fs;

use crate::base64_node::decode_base64_node;
use crate::media::{RangeResolution, resolve_range, serve_media};
use crate::model::{
    COMFY_WORKFLOWS_DIRECTORY, CreateWorkflowInput, Field, GenerationPatch, GenerationPhase,
    GenerationResultItem, GenerationResultKind, GenerationStatus, ResultListResponse,
    TagSearchResponse, TagSearchResult, TagSearchResultItem, UpdateResultTagsResponse,
    WorkflowPatch, js_string, js_trim, js_truthy, result_mime_extension,
};
use crate::preferences::is_preference_profile;
use crate::store::generation::{
    ResultItemFilter, ResultItemMatch, TagUpdateOutcome, is_result_asset_file_name,
};
use crate::store::{ComfyStore, StoreError};
use crate::tags::{TagError, parse_optional_tags_query, parse_tags_body, parse_tags_query};

// ---------------------------------------------------------------------------
// Route strings (public so the composer can assert/log the same table).
// ---------------------------------------------------------------------------

/// `GET` (list/search) + `POST` (create) collection route.
pub const WORKFLOWS_ROUTE: &str = "/v1/comfy/workflows";
/// Item route (`GET` / `PATCH` / `DELETE`).
pub const WORKFLOW_ITEM_ROUTE: &str = "/v1/comfy/workflows/{id}";
/// Generation collection (`GET` list / `POST` create).
pub const WORKFLOW_GENERATE_ROUTE: &str = "/v1/comfy/workflows/{id}/generate";
/// One generation (`GET` / `PUT` / `DELETE`).
pub const WORKFLOW_GENERATE_ID_ROUTE: &str = "/v1/comfy/workflows/{id}/generate/{generate_id}";
/// One result payload (`GET`).
pub const WORKFLOW_RESULT_ROUTE: &str =
    "/v1/comfy/workflows/{id}/generate/{generate_id}/result/{index}";
/// One result item's tag set (`PUT`; Rust-only extension).
pub const WORKFLOW_RESULT_TAGS_ROUTE: &str =
    "/v1/comfy/workflows/{id}/generate/{generate_id}/result/{index}/tags";
/// Global result search by tags (`GET`; Rust-only extension).
pub const RESULT_SEARCH_ROUTE: &str = "/v1/comfy/results/search";
/// Global paginated result list (`GET`; Rust-only extension).
pub const RESULTS_ROUTE: &str = "/v1/comfy/results";
/// Default page size of [`RESULTS_ROUTE`] when `limit` is omitted.
pub const RESULT_LIST_DEFAULT_LIMIT: usize = 100;
/// Maximum accepted `limit` of [`RESULTS_ROUTE`].
pub const RESULT_LIST_MAX_LIMIT: usize = 200;
/// One generation log trail (`GET`).
pub const WORKFLOW_LOG_ROUTE: &str = "/v1/comfy/workflows/{id}/generate/{generate_id}/log";
/// The static media mount (`GET` / `HEAD`), raw percent-encoded tail.
pub const MEDIA_ROUTE: &str = "/v1/comfy/media/{*rest}";
/// Path prefix the media handler strips from `OriginalUri` (still encoded).
pub const MEDIA_MOUNT_PATH: &str = "/v1/comfy/media";
/// The dashboard preference-variable endpoint (`GET` / `PUT`).
pub const PREFERENCES_ROUTE: &str = "/v1/preferences/variables";

// ---------------------------------------------------------------------------
// Product copy / header constants.
// ---------------------------------------------------------------------------

/// Result payloads are immutable snapshots; same value as `workflow-result.ts`.
const RESULT_CACHE_CONTROL: &str = "private, max-age=3600";
/// Plain-text media refusal, byte-identical to `media.ts` (capital `UTF-8`).
const NOT_FOUND_TEXT: &str = "Not found";
const NOT_FOUND_CONTENT_TYPE: &str = "text/plain; charset=UTF-8";
/// Store id refusals are a transport-level 400 (documented deviation: the
/// origin passed the value into `path.join`; see `StoreError`).
const INVALID_WORKFLOW_ID: &str = "invalid workflow id";
const INVALID_GENERATION_ID: &str = "invalid generation id";
/// Preference query validation copy (`get-variables.ts` / `put-variables.ts`).
const PREFERENCE_PROFILE_ERROR: &str = "Query parameter \"profile\" must be a safe file name";
/// Preference PUT body validation copy (`put-variables.ts`).
const PREFERENCE_BODY_ERROR: &str = "Request body must be a JSON object";
const PREFERENCE_UPDATES_ERROR: &str =
    "Each preference variable must be a JSON object of versioned values or null";
/// Validation copy for [`RESULTS_ROUTE`]'s pagination/media-kind query values.
const RESULT_LIST_LIMIT_ERROR: &str =
    "Query parameter \"limit\" must be an integer between 1 and 200";
const RESULT_LIST_OFFSET_ERROR: &str = "Query parameter \"offset\" must be a non-negative integer";
const RESULT_LIST_TYPE_ERROR: &str = "Query parameter \"type\" must be one of image, video, audio";

// ---------------------------------------------------------------------------
// Router composition.
// ---------------------------------------------------------------------------

/// Collection route only: what the workflow worker (port 9350) serves.
pub fn workflow_collection_routes(store: Arc<ComfyStore>) -> Router {
    Router::new()
        .route(
            WORKFLOWS_ROUTE,
            get(handle_list_workflows)
                .post(handle_create_workflow)
                // The origin registers `app.all` and its handler table owns the
                // method decision: HEAD/OPTIONS/PUT here answer 400, not Axum's
                // automatic GET-on-HEAD or an empty 405.
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(store)
}

/// Workflow item route (`/v1/comfy/workflows/{id}`), served by the gateway.
pub fn workflow_item_routes(store: Arc<ComfyStore>) -> Router {
    Router::new()
        .route(
            WORKFLOW_ITEM_ROUTE,
            get(handle_get_workflow)
                .patch(handle_patch_workflow)
                .delete(handle_delete_workflow)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(store)
}

/// Generation list/create/get/put/delete + result + log routes, gateway-served.
pub fn workflow_generation_routes(store: Arc<ComfyStore>) -> Router {
    Router::new()
        .route(
            WORKFLOW_GENERATE_ROUTE,
            get(handle_list_generations)
                .post(handle_create_generation)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .route(
            WORKFLOW_GENERATE_ID_ROUTE,
            get(handle_get_generation)
                .put(handle_put_generation)
                .delete(handle_delete_generation)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .route(
            WORKFLOW_RESULT_ROUTE,
            get(handle_get_result)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .route(
            WORKFLOW_RESULT_TAGS_ROUTE,
            put(handle_put_result_tags)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        // Global tag search. Registered here (the gateway-served generation
        // group) so the standalone gateway, `workflow_router`/TestServer and
        // the `typecrate-services` catch-all bridge all answer it without new
        // route wiring; the 307 tier never sees it (exact-route only).
        .route(
            RESULT_SEARCH_ROUTE,
            get(handle_search_results)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        // Global paginated result asset list (Gallery read). Registered in the
        // same gateway-served generation group as the tag routes for the same
        // reason: standalone gateway, workflow_router/TestServer and the
        // services bridge all inherit it; the workflows collection worker does
        // not serve it.
        .route(
            RESULTS_ROUTE,
            get(handle_list_results)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .route(
            WORKFLOW_LOG_ROUTE,
            get(handle_get_log)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(store)
}

/// The static media mount. Gateway-only: the client may request the redirect
/// target from any origin, but worker listeners never expose it.
///
/// The handler reads the RAW path tail from `OriginalUri` (never the decoded
/// `Path` extractor), exactly as `crate::media` requires for `%2F` parity.
pub fn media_routes(store: Arc<ComfyStore>) -> Router {
    Router::new()
        .route(
            MEDIA_ROUTE,
            get(handle_media)
                .head(handle_media)
                // A method the raw dispatcher refuses falls through to Hono's
                // 404 in the origin; mirror that plain-text 404 rather than
                // Axum's 405. This is a METHOD fallback, never a router-wide
                // one: a router fallback here would swallow unknown paths
                // merged by the server composer.
                .fallback(plain_not_found_handler),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(store)
}

/// `/v1/preferences/variables`, served by the gateway (port 9000 in the
/// runtime endpoint's swagger).
pub fn preference_routes(store: Arc<ComfyStore>) -> Router {
    Router::new()
        .route(
            PREFERENCES_ROUTE,
            get(handle_get_preferences)
                .put(handle_put_preferences)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(store)
}

/// Everything the gateway (port 9000) serves directly: workflow items,
/// generations/results/logs, media, preferences and per-chatbox chat history.
/// Deliberately excludes the collection route, which is 307-redirected to the
/// workflow worker in the production topology.
pub fn workflow_gateway_routes(store: Arc<ComfyStore>) -> Router {
    workflow_item_routes(Arc::clone(&store))
        .merge(workflow_generation_routes(Arc::clone(&store)))
        .merge(media_routes(Arc::clone(&store)))
        .merge(preference_routes(Arc::clone(&store)))
        // The chat-history surface is a plain gateway route (no worker port),
        // so TestServer/`workflow_router` and the services bridge get it too.
        .merge(crate::chat_http::chat_routes(store))
}

/// The full non-cloud, non-run surface on one listener: gateway routes plus the
/// collection route. Safe to merge with a `/run` and `/cloud*` router later -
/// no catch-all is registered here.
pub fn workflow_router(store: Arc<ComfyStore>) -> Router {
    workflow_gateway_routes(Arc::clone(&store)).merge(workflow_collection_routes(store))
}

// ---------------------------------------------------------------------------
// Workflow handlers.
// ---------------------------------------------------------------------------

/// `GET /v1/comfy/workflows?q=...`
///
/// `q` is read from the raw query string (first occurrence, URLSearchParams
/// semantics) rather than through `Query<T>`, so a repeated/odd parameter can
/// never turn into an extractor rejection the origin did not have.
pub async fn handle_list_workflows(
    State(store): State<Arc<ComfyStore>>,
    request: Request,
) -> Response {
    let search = query_parameter(request.uri(), "q");
    match store.list_workflows(search.as_deref()).await {
        Ok(workflows) => json_response(StatusCode::OK, json!({ "workflows": workflows })),
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `POST /v1/comfy/workflows`
///
/// Validation order is the origin's: name first, then raw. A body that is not a
/// JSON object (or a malformed/non-JSON body, which parses as `{}`) fails the
/// name check exactly like `!body?.name`.
pub async fn handle_create_workflow(
    State(store): State<Arc<ComfyStore>>,
    request: Request,
) -> Response {
    let body = request_json_body(request).await;
    let Some(body) = body.as_object() else {
        return error_response(StatusCode::BAD_REQUEST, "name is required");
    };

    // `if (!body?.name)`: JS truthiness. Strings keep their exact value
    // (whitespace included); a truthy non-string is stringified because the
    // typed `WorkflowMeta` contract can only carry a string (out-of-contract
    // dashboard input never sends one).
    let name = match body.get("name") {
        Some(Value::String(name)) if !name.is_empty() => name.clone(),
        Some(value) if js_truthy(value) => js_string(value),
        _ => return error_response(StatusCode::BAD_REQUEST, "name is required"),
    };

    // `if (!body?.raw)`: delegated to the store so every JS-falsy document
    // (null/false/0/"") gets the origin's second 400.
    let raw = body.get("raw").cloned().unwrap_or(Value::Null);
    // `description: body.description ?? null`; the typed contract is string.
    let description = match body.get("description") {
        Some(Value::String(text)) => Some(text.clone()),
        _ => None,
    };

    match store
        .create_workflow(CreateWorkflowInput {
            name,
            description,
            raw,
        })
        .await
    {
        Ok(workflow) => json_response(StatusCode::OK, json!({ "workflow": workflow })),
        Err(StoreError::NameRequired) => {
            error_response(StatusCode::BAD_REQUEST, "name is required")
        }
        Err(StoreError::RawRequired) => {
            error_response(StatusCode::BAD_REQUEST, "raw workflow JSON is required")
        }
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `GET /v1/comfy/workflows/{id}`
pub async fn handle_get_workflow(
    State(store): State<Arc<ComfyStore>>,
    AxumPath(workflow_id): AxumPath<String>,
) -> Response {
    match store.get_workflow(&workflow_id).await {
        Ok(Some(workflow)) => json_response(StatusCode::OK, json!({ "workflow": workflow })),
        Ok(None) => error_response(
            StatusCode::NOT_FOUND,
            format!("Workflow '{workflow_id}' not found"),
        ),
        // A corrupt (present but unparsable) meta or document is the origin's
        // single catch-all 500. Read failures answer `None` from the store.
        Err(error) => invalid_id_response(&error).unwrap_or_else(|| {
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to read workflow data",
            )
        }),
    }
}

/// `PATCH /v1/comfy/workflows/{id}`
pub async fn handle_patch_workflow(
    State(store): State<Arc<ComfyStore>>,
    AxumPath(workflow_id): AxumPath<String>,
    request: Request,
) -> Response {
    let body = request_json_body(request).await;
    let patch = workflow_patch_from_value(&body);

    match store.patch_workflow(&workflow_id, patch).await {
        Ok(workflow) => json_response(StatusCode::OK, json!({ "workflow": workflow })),
        Err(StoreError::EmptyWorkflowPatch) => error_response(
            StatusCode::BAD_REQUEST,
            "At least one field (name, description, raw, tags) must be provided",
        ),
        // `raw: null` throws inside the origin's countNodes; its catch-all is
        // the same 500 every other patch failure gets.
        Err(error) => invalid_id_response(&error).unwrap_or_else(|| {
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to update workflow",
            )
        }),
    }
}

/// `DELETE /v1/comfy/workflows/{id}`
pub async fn handle_delete_workflow(
    State(store): State<Arc<ComfyStore>>,
    AxumPath(workflow_id): AxumPath<String>,
) -> Response {
    match store.delete_workflow(&workflow_id).await {
        Ok(true) => json_response(
            StatusCode::OK,
            json!({ "success": true, "id": workflow_id }),
        ),
        Ok(false) => error_response(
            StatusCode::NOT_FOUND,
            format!("Workflow '{workflow_id}' not found"),
        ),
        Err(error) => invalid_id_response(&error).unwrap_or_else(|| {
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to delete workflow folder",
            )
        }),
    }
}

// ---------------------------------------------------------------------------
// Generation handlers.
// ---------------------------------------------------------------------------

/// `GET /v1/comfy/workflows/{id}/generate`
pub async fn handle_list_generations(
    State(store): State<Arc<ComfyStore>>,
    AxumPath(workflow_id): AxumPath<String>,
) -> Response {
    match store.list_generations(&workflow_id).await {
        Ok(generations) => json_response(StatusCode::OK, json!({ "generations": generations })),
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `POST /v1/comfy/workflows/{id}/generate`
///
/// A snapshot-only generation: the prompt is the body's `prompt` object when
/// supplied, else the stored `workflow.json`. The stored document is read
/// tolerantly - a parse failure is only fatal when the request supplied no
/// usable prompt (the origin's `Failed to read workflow.json` 500).
pub async fn handle_create_generation(
    State(store): State<Arc<ComfyStore>>,
    AxumPath(workflow_id): AxumPath<String>,
    request: Request,
) -> Response {
    // Precondition: `workflow.json` exists (the origin's 404), checked before
    // any body parsing and before reading meta.json.
    let paths = match store.workflow_paths(&workflow_id) {
        Ok(paths) => paths,
        Err(error) => return invalid_id_response(&error).unwrap_or_else(internal_error_response),
    };
    match store.workflow_document_exists(&workflow_id).await {
        Ok(true) => {}
        Ok(false) => {
            return error_response(
                StatusCode::NOT_FOUND,
                format!("Workflow '{workflow_id}' not found"),
            );
        }
        Err(error) => return invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }

    let body = request_json_body(request).await;

    // `JSON.parse(await fs.readFile(workflowJsonPath))` with `catch {}`: any
    // failure is tolerated when the body supplies a prompt object.
    let stored_document = match fs::read(&paths.document).await {
        Ok(bytes) => serde_json::from_slice::<Value>(&bytes).ok(),
        Err(_) => None,
    };

    // `body.prompt && typeof === 'object' && !Array.isArray` else stored.
    let requested_prompt = body
        .as_object()
        .and_then(|body| body.get("prompt"))
        .filter(|prompt| prompt.is_object())
        .cloned();
    let prompt_value = requested_prompt.or(stored_document);
    // `if (!promptData) 500`. A JSON scalar prompt is outside the typed prompt
    // contract; the store needs an object, so it shares the same 500 path as
    // an absent/unreadable document (the origin would have stored the scalar).
    let Some(prompt) = prompt_value.as_ref().and_then(Value::as_object).cloned() else {
        return error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Failed to read workflow.json",
        );
    };

    // `typeof body.name === 'string' ? body.name : undefined`.
    let name = body
        .as_object()
        .and_then(|body| body.get("name"))
        .and_then(Value::as_str)
        .map(str::to_owned);

    let mut input = crate::store::generation::CreateGenerationInput::new(prompt);
    if let Some(name) = name {
        input = input.with_name(name);
    }

    match store.create_generation(&workflow_id, input).await {
        Ok(generation) => json_response(StatusCode::OK, json!({ "generation": generation })),
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `GET /v1/comfy/workflows/{id}/generate/{generate_id}`
///
/// Uses the store's healing read: reconciliation of a restart-orphaned run and
/// legacy inline-base64 asset migration both happen here and on the list.
pub async fn handle_get_generation(
    State(store): State<Arc<ComfyStore>>,
    AxumPath((workflow_id, generate_id)): AxumPath<(String, String)>,
) -> Response {
    match store.get_generation(&workflow_id, &generate_id).await {
        Ok(Some(generation)) => json_response(StatusCode::OK, json!({ "generation": generation })),
        Ok(None) => error_response(
            StatusCode::NOT_FOUND,
            format!("Generation '{generate_id}' not found"),
        ),
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `PUT /v1/comfy/workflows/{id}/generate/{generate_id}`
///
/// The patch is built from the raw JSON value (not serde-extracted) so a
/// misplaced type never produces an incidental 400: the origin simply writes
/// the member through and normalizes it on the next read. The one exception is
/// a present-but-non-array `result`: the origin calls `results.map` on it and
/// its global guard answers 500.
pub async fn handle_put_generation(
    State(store): State<Arc<ComfyStore>>,
    AxumPath((workflow_id, generate_id)): AxumPath<(String, String)>,
    request: Request,
) -> Response {
    let body = request_json_body(request).await;

    if body
        .as_object()
        .and_then(|body| body.get("result"))
        .is_some_and(|result| !result.is_array())
    {
        // `persistResultAssets(null/object)` throws TypeError in the origin;
        // the service-wide catch-all turns that into this exact 500.
        return internal_error_response();
    }

    let patch = generation_patch_from_value(&body);
    match store
        .patch_generation(&workflow_id, &generate_id, patch)
        .await
    {
        Ok(Some(generation)) => json_response(StatusCode::OK, json!({ "generation": generation })),
        Ok(None) => error_response(
            StatusCode::NOT_FOUND,
            format!("Generation '{generate_id}' not found"),
        ),
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `DELETE /v1/comfy/workflows/{id}/generate/{generate_id}`
pub async fn handle_delete_generation(
    State(store): State<Arc<ComfyStore>>,
    AxumPath((workflow_id, generate_id)): AxumPath<(String, String)>,
) -> Response {
    match store.delete_generation(&workflow_id, &generate_id).await {
        Ok(true) => json_response(
            StatusCode::OK,
            json!({ "success": true, "id": generate_id }),
        ),
        Ok(false) => error_response(
            StatusCode::NOT_FOUND,
            format!("Generation '{generate_id}' not found"),
        ),
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `GET /v1/comfy/workflows/{id}/generate/{generate_id}/log`
///
/// The store owns the whole trail contract (raw `.log` verbatim, synthesized
/// fallback). This handler only validates the ids, wraps the string in `{log}`
/// and maps the missing row.
pub async fn handle_get_log(
    State(store): State<Arc<ComfyStore>>,
    AxumPath((workflow_id, generate_id)): AxumPath<(String, String)>,
) -> Response {
    match store.read_generation_log(&workflow_id, &generate_id).await {
        Ok(Some(log)) => json_response(StatusCode::OK, json!({ "log": log })),
        Ok(None) => error_response(
            StatusCode::NOT_FOUND,
            format!("Generation '{generate_id}' not found"),
        ),
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

// ---------------------------------------------------------------------------
// Result handler (`workflow-result.ts`).
// ---------------------------------------------------------------------------

/// `GET /v1/comfy/workflows/{id}/generate/{generate_id}/result/{index}`
///
/// Order matters and follows the origin: index validation (400) happens BEFORE
/// the generation read (404), then the legacy asset migration runs, then the
/// stored `url` chooses one of three shapes:
///   * `file:` -> strict asset-name guard, then a root-relative 302 to media;
///   * `http(s):` -> 302 to the upstream URL;
///   * `data:` fallback -> decode + stream with T7's byte-range semantics.
pub async fn handle_get_result(
    State(store): State<Arc<ComfyStore>>,
    AxumPath((workflow_id, generate_id, index_parameter)): AxumPath<(String, String, String)>,
    request: Request,
) -> Response {
    let Some(index) = parse_result_index(&index_parameter) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "index must be a non-negative integer",
        );
    };

    let entry = match store.read_generation(&workflow_id, &generate_id).await {
        Ok(Some(entry)) => entry,
        Ok(None) => {
            return error_response(
                StatusCode::NOT_FOUND,
                format!("Generation '{generate_id}' not found"),
            );
        }
        Err(error) => return invalid_id_response(&error).unwrap_or_else(internal_error_response),
    };

    // One-time storage heal, exactly `migrateGenerationAssets` on read. A
    // failed rewrite leaves the inline payload in place; the fallback below
    // serves it and the next read retries the migration.
    let entry = match store
        .migrate_generation_assets(&workflow_id, &generate_id, entry)
        .await
    {
        Ok(entry) => entry,
        Err(error) => return invalid_id_response(&error).unwrap_or_else(internal_error_response),
    };

    let Some(item) = entry.result.get(index) else {
        return error_response(
            StatusCode::NOT_FOUND,
            format!(
                "Result index {index} not found — generation '{generate_id}' has {} result(s)",
                entry.result.len()
            ),
        );
    };

    if let Some(file_name) = item.url.strip_prefix(crate::model::FILE_URL_PREFIX) {
        // The same `/^\d+(\.[a-z0-9]+)?$/i` guard the origin applies before it
        // builds the redirect. Anything else is a hand-edited/foreign
        // reference and must never reach the media path.
        if !is_result_asset_file_name(file_name) {
            return error_response(
                StatusCode::UNPROCESSABLE_ENTITY,
                "Result file reference is malformed",
            );
        }
        let location = format!(
            "{MEDIA_MOUNT_PATH}/{COMFY_WORKFLOWS_DIRECTORY}/{}/generation/{}/{}",
            encode_uri_component(&workflow_id),
            encode_uri_component(&generate_id),
            encode_uri_component(file_name)
        );
        return redirect_with_headers(
            &location,
            Some(HeaderValue::from_static(RESULT_CACHE_CONTROL)),
            true,
        );
    }

    // `/^https?:\/\//i`. `Response.redirect()` parses the URL and serializes
    // it into Location (scheme/host lowercase, path percent-encoding), and
    // throws on an unparsable URL - which the origin's global guard answers as
    // 500. Reproduce that normalization instead of copying raw bytes.
    if has_http_scheme(&item.url) {
        let Ok(target) = url::Url::parse(&item.url) else {
            return internal_error_response();
        };
        // `Response.redirect()` has no cache/CORS headers of its own.
        return redirect_with_headers(target.as_str(), None, false);
    }

    // Legacy inline payload that the migration could not persist this request.
    let Some(payload) = decode_result_data_url(&item.url) else {
        return error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            "Result payload is not servable (unsupported url format)",
        );
    };

    // `item.mimeType || decoded.mime`.
    let mime = if item.mime_type.is_empty() {
        payload.mime
    } else {
        item.mime_type.clone()
    };
    let extension = result_mime_extension(&mime);
    let size = payload.bytes.len();
    let range_header = request
        .headers()
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok());

    // Base headers exactly as `workflow-result.ts` builds them. Header values
    // are parsed defensively: a malformed stored mime/id makes the origin's
    // Response constructor throw, which its global guard answers as 500.
    let content_type = match HeaderValue::from_str(&mime) {
        Ok(value) => value,
        Err(_) => return internal_error_response(),
    };
    let disposition = format!("inline; filename=\"{generate_id}-{index}{extension}\"");
    let disposition = match HeaderValue::from_str(&disposition) {
        Ok(value) => value,
        Err(_) => return internal_error_response(),
    };

    match resolve_range(range_header, size as u64) {
        RangeResolution::Unsatisfiable => {
            // The origin keeps the asset headers and advertises `bytes */size`;
            // the empty body mirrors T7's media 416 (and its zero length).
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::RANGE_NOT_SATISFIABLE;
            let headers = response.headers_mut();
            headers.insert(header::CONTENT_TYPE, content_type);
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static(RESULT_CACHE_CONTROL),
            );
            headers.insert(header::CONTENT_DISPOSITION, disposition);
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_ORIGIN,
                HeaderValue::from_static("*"),
            );
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(0_u64));
            if let Ok(value) = HeaderValue::from_str(&format!("bytes */{size}")) {
                headers.insert(header::CONTENT_RANGE, value);
            }
            response
        }
        RangeResolution::Full => {
            let mut response = Response::new(Body::from(payload.bytes));
            *response.status_mut() = StatusCode::OK;
            let headers = response.headers_mut();
            headers.insert(header::CONTENT_TYPE, content_type);
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static(RESULT_CACHE_CONTROL),
            );
            headers.insert(header::CONTENT_DISPOSITION, disposition);
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_ORIGIN,
                HeaderValue::from_static("*"),
            );
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(size as u64));
            response
        }
        RangeResolution::Partial(range) => {
            let start = range.start as usize;
            let end = range.end as usize;
            let slice = payload.bytes[start..=end].to_vec();
            let length = slice.len() as u64;
            let mut response = Response::new(Body::from(slice));
            *response.status_mut() = StatusCode::PARTIAL_CONTENT;
            let headers = response.headers_mut();
            headers.insert(header::CONTENT_TYPE, content_type);
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            headers.insert(
                header::CACHE_CONTROL,
                HeaderValue::from_static(RESULT_CACHE_CONTROL),
            );
            headers.insert(header::CONTENT_DISPOSITION, disposition);
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_ORIGIN,
                HeaderValue::from_static("*"),
            );
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
            if let Ok(value) =
                HeaderValue::from_str(&format!("bytes {}-{}/{size}", range.start, range.end))
            {
                headers.insert(header::CONTENT_RANGE, value);
            }
            response
        }
    }
}

// ---------------------------------------------------------------------------
// Tag handlers (Rust-only extensions: per-result tags + global tag search).
// ---------------------------------------------------------------------------

/// `PUT /v1/comfy/workflows/{id}/generate/{generate_id}/result/{index}/tags`
///
/// Whole-set replacement of one result item's tags; `{"tags": []}` clears.
/// Validation order is fixed: index syntax (400, the same
/// `parse_result_index` the result route uses) -> body shape/normalization
/// (400) -> store lookup, where a missing generation or out-of-range index is
/// 404 and a non-terminal generation is 409.
///
/// The response echoes the NORMALIZED set (trimmed, deduped case-insensitively,
/// first spelling/order preserved) that is now stored, so the caller does not
/// need a re-GET to learn the canonical spelling.
pub async fn handle_put_result_tags(
    State(store): State<Arc<ComfyStore>>,
    AxumPath((workflow_id, generate_id, index_parameter)): AxumPath<(String, String, String)>,
    request: Request,
) -> Response {
    let Some(index) = parse_result_index(&index_parameter) else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "index must be a non-negative integer",
        );
    };

    let body = request_json_body(request).await;
    let tags = match parse_tags_body(&body) {
        Ok(tags) => tags,
        Err(error) => return error_response(StatusCode::BAD_REQUEST, error.message()),
    };

    match store
        .update_result_tags(&workflow_id, &generate_id, index, tags)
        .await
    {
        Ok(TagUpdateOutcome::Updated(item)) => json_response(
            StatusCode::OK,
            json!(UpdateResultTagsResponse {
                generation_id: generate_id,
                result_index: index,
                tags: item.tags,
            }),
        ),
        Ok(TagUpdateOutcome::MissingGeneration) => error_response(
            StatusCode::NOT_FOUND,
            format!("Generation '{generate_id}' not found"),
        ),
        // Same copy as the result route's out-of-range answer, so a client can
        // treat both as "that result does not exist".
        Ok(TagUpdateOutcome::IndexOutOfRange { count }) => error_response(
            StatusCode::NOT_FOUND,
            format!(
                "Result index {index} not found — generation '{generate_id}' has {count} result(s)"
            ),
        ),
        // CONFLICT: the record will be rewritten by terminal persistence; a
        // tag written now would be silently erased, so it is refused instead.
        Ok(TagUpdateOutcome::NonTerminal { status }) => error_response(
            StatusCode::CONFLICT,
            format!(
                "Generation '{generate_id}' is not finished (status: {}) — tags can only be edited on a terminal generation",
                status.as_str()
            ),
        ),
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `GET /v1/comfy/results/search?tags=portrait,night`
///
/// Global (all workflows) AND-search over stored IMAGE result items. The query
/// is read from the raw query string with first-occurrence semantics (the same
/// rule the workflow list's `q` follows): a repeated `tags` parameter is
/// ignored after the first. Missing/blank/all-separator values are 400 - this
/// endpoint exists to search tags, not to dump every result.
///
/// `result.url` is ALWAYS the canonical result-serving path
/// (`GET .../result/{index}`), never the stored `file:`/`data:`/remote value:
/// it is root-relative like the media mount, works directly as an `<img src>`
/// (the result route 302s file-backed items to `/v1/comfy/media`, follows
/// remote URLs and streams the legacy inline fallback), and it never leaks an
/// internal filesystem path or a multi-megabyte base64 payload into the search
/// JSON.
pub async fn handle_search_results(
    State(store): State<Arc<ComfyStore>>,
    request: Request,
) -> Response {
    let Some(raw_tags) = query_parameter(request.uri(), "tags") else {
        return error_response(StatusCode::BAD_REQUEST, TagError::MissingQuery.message());
    };
    let tags = match parse_tags_query(&raw_tags) {
        Ok(tags) => tags,
        Err(error) => return error_response(StatusCode::BAD_REQUEST, error.message()),
    };

    match store.search_results_by_tags(&tags).await {
        Ok(matches) => {
            // The tag search keeps its exact wire contract; it shares the entry
            // mapping (and canonical result-serving URL) with the result list.
            let results = matches.into_iter().map(result_search_entry).collect();
            json_response(StatusCode::OK, json!(TagSearchResponse { results }))
        }
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// `GET /v1/comfy/results`
///
/// Global, paginated inventory of generated result assets across every
/// workflow (Rust-only extension). All query parameters are optional:
///   * `tags=a,b`: non-blank value requires ALL normalized tags on the same
///     item (case-insensitive AND). Missing/blank/separator-only means no tag
///     filter. Non-blank values go through the same normalization/bounds as the
///     tag search (400 on invalid tags).
///   * `q`: trimmed case-insensitive substring over the asset metadata fields
///     `workflowId`, `generationId`, generation `title`, result `nodeId`, each
///     stored result tag, and `mimeType`. Blank means no text filter.
///   * `type=image|video|audio`: exact media-kind filter; omitted means all
///     supported result kinds. Any other value (including blank) is 400.
///   * `limit`: integer 1..=200 (default 100). Invalid/zero/above-max -> 400.
///   * `offset`: non-negative integer (default 0). Invalid -> 400.
///
/// Each parameter uses the first-occurrence convention via [`query_parameter`].
/// Unknown query parameters are ignored. Validation is structured 400
/// (`{"error": message}`) before the read-only store sweep; `results` carries
/// the shared tag-search entry DTO (canonical root-relative serving `url`,
/// untagged items still carry `"tags": []`), `total` is the filtered count
/// before pagination, and `limit`/`offset` echo the effective pagination.
pub async fn handle_list_results(
    State(store): State<Arc<ComfyStore>>,
    request: Request,
) -> Response {
    // Optional tags: blank/separator-only = no tag filter, non-blank validated
    // by the shared tag rules. Missing `tags` is also no filter.
    let tags = match query_parameter(request.uri(), "tags") {
        Some(raw) => match parse_optional_tags_query(&raw) {
            Ok(tags) => tags,
            Err(error) => return error_response(StatusCode::BAD_REQUEST, error.message()),
        },
        None => Vec::new(),
    };

    // Optional text filter: JS trim; blank after trim = no text filter.
    let query = query_parameter(request.uri(), "q").and_then(|raw| {
        let trimmed = js_trim(&raw);
        (!trimmed.is_empty()).then(|| trimmed.to_string())
    });

    // Optional exact media kind: omitted = all; any non-enum value is 400.
    let kind = match query_parameter(request.uri(), "type") {
        None => None,
        Some(raw) => match GenerationResultKind::parse_exact(&raw) {
            Some(kind) => Some(kind),
            None => return error_response(StatusCode::BAD_REQUEST, RESULT_LIST_TYPE_ERROR),
        },
    };

    // Optional limit: default 100, accepted range 1..=200.
    let limit = match query_parameter(request.uri(), "limit") {
        None => RESULT_LIST_DEFAULT_LIMIT,
        Some(raw) => match parse_query_usize(&raw) {
            Some(value) if (1..=RESULT_LIST_MAX_LIMIT).contains(&value) => value,
            _ => return error_response(StatusCode::BAD_REQUEST, RESULT_LIST_LIMIT_ERROR),
        },
    };

    // Optional offset: default 0, any non-negative decimal integer accepted.
    let offset = match query_parameter(request.uri(), "offset") {
        None => 0,
        Some(raw) => match parse_query_usize(&raw) {
            Some(value) => value,
            None => return error_response(StatusCode::BAD_REQUEST, RESULT_LIST_OFFSET_ERROR),
        },
    };

    let filter = ResultItemFilter { tags, query, kind };
    match store.list_result_items(&filter, limit, offset).await {
        Ok(page) => {
            let results = page.results.into_iter().map(result_search_entry).collect();
            json_response(
                StatusCode::OK,
                json!(ResultListResponse {
                    results,
                    total: page.total,
                    limit,
                    offset,
                }),
            )
        }
        Err(error) => invalid_id_response(&error).unwrap_or_else(internal_error_response),
    }
}

/// Shared projection of a store match into the result-search/result-list entry
/// DTO (Rust-only extension).
///
/// Both endpoints reuse [`TagSearchResult`] / [`TagSearchResultItem`] so the
/// wire shape of one item and its canonical root-relative serving `url` cannot
/// drift between `/v1/comfy/results` and `/v1/comfy/results/search`.
fn result_search_entry(matched: ResultItemMatch) -> TagSearchResult {
    // Compute the serving path before moving the ids out of the match.
    let url = result_serving_path(
        &matched.workflow_id,
        &matched.generation_id,
        matched.result_index,
    );
    TagSearchResult {
        workflow_id: matched.workflow_id,
        generation_id: matched.generation_id,
        result_index: matched.result_index,
        title: matched.title,
        created_date: matched.created_date,
        result: TagSearchResultItem {
            kind: matched.result.kind,
            url,
            mime_type: matched.result.mime_type,
            size: matched.result.size,
            node_id: matched.result.node_id,
            tags: matched.result.tags,
        },
    }
}

/// Root-relative URL that serves one result item, encoded exactly like the
/// result route's redirect `Location` (percent-encoded path segments, `/`
/// separators literal). Used by the tag search and global result list so every
/// item has a stable, servable `url` regardless of the stored url shape.
fn result_serving_path(workflow_id: &str, generation_id: &str, index: usize) -> String {
    format!(
        "/v1/comfy/workflows/{}/generate/{}/result/{index}",
        encode_uri_component(workflow_id),
        encode_uri_component(generation_id)
    )
}

// ---------------------------------------------------------------------------
// Media handler.
// ---------------------------------------------------------------------------

/// `GET`/`HEAD /v1/comfy/media/{*rest}`
///
/// The raw, still-percent-encoded path after [`MEDIA_MOUNT_PATH`] is handed to
/// [`crate::media::serve_media`]. Using the `OriginalUri` extractor (never the
/// decoded `Path`) is contractual: Axum decodes `%2F` into `/`, while the
/// reference `decodeURI` keeps reserved escapes literal. GET streams; HEAD
/// only stats (both live in `media.rs`).
pub async fn handle_media(
    State(store): State<Arc<ComfyStore>>,
    OriginalUri(original): OriginalUri,
    request: Request,
) -> Response {
    let raw_remainder = original
        .path()
        .strip_prefix(MEDIA_MOUNT_PATH)
        .unwrap_or_else(|| original.path())
        .to_owned();

    // `serve_media_request` borrows the whole `Request` across its await; an
    // `&Request<Body>` is not `Send`, which would make this Axum handler future
    // non-Send. Extract the two values the dispatcher needs (method + raw Range)
    // and drop the request before awaiting - same behaviour, sendable future.
    let method = request.method().clone();
    let range_header = request
        .headers()
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);

    match serve_media(
        store.data_root(),
        &raw_remainder,
        &method,
        range_header.as_deref(),
    )
    .await
    {
        Some(response) => response,
        // `serve_media` only declines a non-GET/HEAD method; the explicit
        // GET/HEAD routes make this defensive.
        None => plain_not_found_response(),
    }
}

// ---------------------------------------------------------------------------
// Preference handlers (`runtime/endpoint/preferences`).
// ---------------------------------------------------------------------------

/// `GET /v1/preferences/variables?profile=...`
///
/// Profile validation precedes the read, exactly like `get-variables.ts`.
/// The read is the runtime endpoint's STRICT one: a file whose root is not an
/// object, or that has ANY non-object variable, is treated as `{}` (this
/// differs from the run resolver's looser fail-open read, which must accept
/// hand-edited version maps).
pub async fn handle_get_preferences(
    State(store): State<Arc<ComfyStore>>,
    request: Request,
) -> Response {
    let profile = query_parameter(request.uri(), "profile");
    if !is_preference_profile(profile.as_deref()) {
        return error_response(StatusCode::BAD_REQUEST, PREFERENCE_PROFILE_ERROR);
    }

    let path = preference_path(&store, profile.as_deref());
    let preferences = read_preference_document(&path).await;
    json_response(StatusCode::OK, Value::Object(preferences))
}

/// `PUT /v1/preferences/variables?profile=...`
///
/// Validation order is the origin's: body object, per-variable version objects
/// (or null), then profile safety. The whole read-merge-delete-write runs under
/// the same per-file lock the store uses, restoring the origin's single-thread
/// atomicity for concurrent PUTs. Persistence is four-space pretty JSON to stay
/// byte-compatible with `JSON.stringify(variables, null, 4)`.
pub async fn handle_put_preferences(
    State(store): State<Arc<ComfyStore>>,
    request: Request,
) -> Response {
    let profile = query_parameter(request.uri(), "profile");
    let body = request_json_body(request).await;
    let Some(updates) = body.as_object() else {
        return error_response(StatusCode::BAD_REQUEST, PREFERENCE_BODY_ERROR);
    };
    // `isPreferenceVariableUpdates`: every value is null or a version object.
    if !updates
        .values()
        .all(|value| value.is_null() || value.is_object())
    {
        return error_response(StatusCode::BAD_REQUEST, PREFERENCE_UPDATES_ERROR);
    }

    // The body checks above precede profile validation, exactly like
    // `put-variables.ts`; the selector itself was read off the URI before the
    // body was consumed.
    if !is_preference_profile(profile.as_deref()) {
        return error_response(StatusCode::BAD_REQUEST, PREFERENCE_PROFILE_ERROR);
    }

    let path = preference_path(&store, profile.as_deref());
    let _guard = store.lock_path(&path).await;
    let mut preferences = read_preference_document(&path).await;
    merge_json_objects(&mut preferences, updates);
    apply_preference_deletions(&mut preferences);

    match write_preference_document(&path, &preferences).await {
        Ok(()) => json_response(StatusCode::OK, Value::Object(preferences)),
        Err(_) => internal_error_response(),
    }
}

// ---------------------------------------------------------------------------
// Request/response helpers.
// ---------------------------------------------------------------------------

/// Parse a request body the way the service registrar does:
///   * only `Content-Type` containing `json` is parsed;
///   * absent/empty/malformed JSON is `{}`;
///   * every other content type is `{}` (the origin's `parseBody` result for
///     these JSON endpoints is effectively empty);
///   * no size cap - the origin used `req.json()` unbounded, and workflow
///     documents / inline-base64 results are routinely multi-megabyte.
pub(crate) async fn request_json_body(request: Request) -> Value {
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !content_type.to_ascii_lowercase().contains("json") {
        return empty_object();
    }
    match to_bytes(request.into_body(), usize::MAX).await {
        Ok(bytes) if !bytes.is_empty() => {
            serde_json::from_slice(&bytes).unwrap_or_else(|_| empty_object())
        }
        // An unreadable stream is the origin's `catch { body = {} }` too.
        _ => empty_object(),
    }
}

fn empty_object() -> Value {
    Value::Object(Map::new())
}

/// First occurrence of a query parameter, URLSearchParams-style (`+` is a
/// space, percent escapes are decoded, invalid UTF-8 is replaced).
fn query_parameter(uri: &axum::http::Uri, name: &str) -> Option<String> {
    url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes())
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.into_owned())
}

/// Build a JSON response with the exact `application/json` content type.
pub(crate) fn json_response(status: StatusCode, value: Value) -> Response {
    // `Value` serialization is infallible for the JSON value model; the
    // fallback keeps the function total if a contract type ever violates it.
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

/// `{"error": message}` with a JSON content type (every non-media error).
pub(crate) fn error_response(status: StatusCode, message: impl Into<String>) -> Response {
    json_response(status, json!({ "error": message.into() }))
}

/// The service-wide catch-all (`start.ts`'s 500 guard).
fn internal_error_response() -> Response {
    error_response(StatusCode::INTERNAL_SERVER_ERROR, "Internal Server Error")
}

/// Invalid ids are the storage layer's 400 mapping; `None` means the caller
/// should use its endpoint-specific 500 copy.
fn invalid_id_response(error: &StoreError) -> Option<Response> {
    match error {
        StoreError::InvalidWorkflowId(_) => {
            Some(error_response(StatusCode::BAD_REQUEST, INVALID_WORKFLOW_ID))
        }
        StoreError::InvalidGenerationId(_) => Some(error_response(
            StatusCode::BAD_REQUEST,
            INVALID_GENERATION_ID,
        )),
        _ => None,
    }
}

/// `asServiceHandler`'s answer for a method the endpoint table does not own.
pub(crate) async fn handler_not_found() -> Response {
    error_response(StatusCode::BAD_REQUEST, "handler not found")
}

/// Axum handler form of the raw media dispatcher's refusal (`media.ts`), used
/// when the method is neither GET nor HEAD (the media route's METHOD fallback,
/// not a router-wide catch-all).
async fn plain_not_found_handler() -> Response {
    plain_not_found_response()
}

/// The exact bare 404 the media dispatcher returns (plain text, no CORS/cache).
fn plain_not_found_response() -> Response {
    let mut response = Response::new(Body::from(NOT_FOUND_TEXT));
    *response.status_mut() = StatusCode::NOT_FOUND;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(NOT_FOUND_CONTENT_TYPE),
    );
    response
}

/// 302 with a validated `Location`; CORS/cache headers are attached only when
/// the caller asks for them (the origin's file-backed redirect carries both,
/// its remote redirect carries neither).
fn redirect_with_headers(
    location: &str,
    cache_control: Option<HeaderValue>,
    allow_origin: bool,
) -> Response {
    let Ok(location) = HeaderValue::from_str(location) else {
        // `Response.redirect` would throw on an unusable URL/location.
        return internal_error_response();
    };
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::FOUND;
    let headers = response.headers_mut();
    headers.insert(header::LOCATION, location);
    if let Some(value) = cache_control {
        headers.insert(header::CACHE_CONTROL, value);
    }
    if allow_origin {
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    }
    response
}

// ---------------------------------------------------------------------------
// Patch/request conversion.
// ---------------------------------------------------------------------------

/// Build a [`WorkflowPatch`] from the raw JSON body without serde's strict
/// field typing. Anything typed outside the contract is kept in `extra` so the
/// origin's `Object.keys(body).length === 0` emptiness rule still holds, and a
/// body carrying only such members proceeds (bumping `modifiedDate`) instead of
/// being rejected with 400.
fn workflow_patch_from_value(body: &Value) -> WorkflowPatch {
    let mut patch = WorkflowPatch::default();
    let Some(body) = body.as_object() else {
        return patch;
    };
    for (key, value) in body {
        match key.as_str() {
            "name" => match value {
                Value::String(name) => patch.name = Field::Value(name.clone()),
                Value::Null => patch.name = Field::Null,
                other => {
                    patch.extra.insert(key.clone(), other.clone());
                }
            },
            "description" => match value {
                Value::String(description) => {
                    patch.description = Field::Value(description.clone());
                }
                Value::Null => patch.description = Field::Null,
                other => {
                    patch.extra.insert(key.clone(), other.clone());
                }
            },
            // Any JSON document is acceptable as raw (the store rejects only
            // JS-falsy documents and an explicit null with the origin's 500).
            "raw" => {
                patch.raw = match value {
                    Value::Null => Field::Null,
                    other => Field::Value(other.clone()),
                };
            }
            "tags" => match value {
                Value::Null => patch.tags = Field::Null,
                Value::Array(items) => {
                    patch.tags = Field::Value(
                        items
                            .iter()
                            .filter_map(|item| item.as_str().map(str::to_owned))
                            .collect(),
                    );
                }
                other => {
                    patch.extra.insert(key.clone(), other.clone());
                }
            },
            _ => {
                patch.extra.insert(key.clone(), value.clone());
            }
        }
    }
    patch
}

/// Build a [`GenerationPatch`] from the raw JSON body with the same tolerant
/// field narrowing as [`workflow_patch_from_value`]. Null keeps its "clear the
/// member" meaning for every nullable field; members whose JSON type is outside
/// the contract are left untouched (the origin would write them and normalize on
/// the next read, which the typed model cannot represent).
fn generation_patch_from_value(body: &Value) -> GenerationPatch {
    let mut patch = GenerationPatch::default();
    let Some(body) = body.as_object() else {
        return patch;
    };
    for (key, value) in body {
        match key.as_str() {
            "status" => match value {
                Value::Null => patch.status = Field::Null,
                Value::String(status) => {
                    patch.status = Field::Value(GenerationStatus::from_str_lossy(status));
                }
                _ => {}
            },
            "result" => {
                if let Value::Array(items) = value {
                    patch.result =
                        Field::Value(items.iter().map(GenerationResultItem::from_json).collect());
                }
                // A non-array is rejected with the origin's 500 before this
                // builder runs (see `handle_put_generation`).
            }
            "generatedTime" => assign_string_field(&mut patch.generated_time, value),
            "completedDate" => assign_string_field(&mut patch.completed_date, value),
            "error" => assign_string_field(&mut patch.error, value),
            // Display title: same string-or-null narrowing as the other text
            // members. A non-string is outside the contract and leaves the
            // stored title alone (no incidental 400).
            "title" => assign_string_field(&mut patch.title, value),
            "runRequested" => match value {
                Value::Null => patch.run_requested = Field::Null,
                Value::Bool(flag) => patch.run_requested = Field::Value(*flag),
                _ => {}
            },
            "phase" => match value {
                Value::Null => patch.phase = Field::Null,
                Value::String(phase) => {
                    if let Some(phase) = GenerationPhase::parse(phase) {
                        patch.phase = Field::Value(phase);
                    }
                }
                _ => {}
            },
            "podUrl" => assign_string_field(&mut patch.pod_url, value),
            "promptId" => assign_string_field(&mut patch.prompt_id, value),
            "startedDate" => assign_string_field(&mut patch.started_date, value),
            "attempts" => match value {
                Value::Null => patch.attempts = Field::Null,
                Value::Number(number) => {
                    if let Some(attempts) = number.as_u64() {
                        patch.attempts = Field::Value(attempts);
                    } else if let Some(attempts) = number
                        .as_f64()
                        .filter(|n| n.is_finite() && n.fract() == 0.0 && *n >= 0.0)
                    {
                        patch.attempts = Field::Value(attempts as u64);
                    }
                }
                _ => {}
            },
            // Unknown members are ignored by `patchGenerationFile`; they do not
            // affect generation patch semantics (no emptiness check exists).
            _ => {}
        }
    }
    patch
}

/// `Field<String>` assignment for a patch member: null clears, a string sets,
/// anything else is outside the contract and leaves the stored value alone.
fn assign_string_field(field: &mut Field<String>, value: &Value) {
    match value {
        Value::Null => *field = Field::Null,
        Value::String(text) => *field = Field::Value(text.clone()),
        _ => {}
    }
}

// ---------------------------------------------------------------------------
// Result index / URI helpers.
// ---------------------------------------------------------------------------

/// Strict non-negative decimal integer for the global result list's `limit` and
/// `offset` query parameters.
///
/// Unlike [`parse_result_index`] (which reproduces JS `Number()` for the result
/// path), query pagination accepts only a JS-trimmed run of ASCII digits - no
/// signs, fractions, exponents, hex or overflow - and maps every other value to
/// `None` so the handler answers the contract's structured 400.
fn parse_query_usize(value: &str) -> Option<usize> {
    let text = js_trim(value);
    if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    text.parse::<usize>().ok()
}

/// Parse the result index exactly like `Number(indexParam)` +
/// `Number.isInteger(index) && index >= 0`: decimal, exponent and hex/binary/
/// octal literals are accepted, whitespace is trimmed, and `-0` is zero.
/// A value too large to index the result array saturates to `usize::MAX`, which
/// reaches the same 404 as any other out-of-range index.
fn parse_result_index(value: &str) -> Option<usize> {
    let text = js_trim(value);
    if text.is_empty() {
        // `Number('') === 0` (a path segment cannot be empty, but an encoded
        // whitespace-only segment reaches here as '' after trimming).
        return Some(0);
    }

    // ECMAScript `Number` accepts 0x/0b/0o integer literals.
    let (radix, digits) =
        if let Some(hex) = text.strip_prefix("0x").or_else(|| text.strip_prefix("0X")) {
            (16u32, hex)
        } else if let Some(binary) = text.strip_prefix("0b").or_else(|| text.strip_prefix("0B")) {
            (2, binary)
        } else if let Some(octal) = text.strip_prefix("0o").or_else(|| text.strip_prefix("0O")) {
            (8, octal)
        } else {
            (10, "")
        };
    if !digits.is_empty() {
        // Leading zeros do not change the Number value; drop them so a long
        // zero-padded literal is still index 0, not an overflow.
        let significant = digits.trim_start_matches('0');
        if significant.is_empty() {
            return Some(0);
        }
        return match u128::from_str_radix(significant, radix) {
            Ok(value) => Some(usize::try_from(value).unwrap_or(usize::MAX)),
            // Beyond u128 the literal is still a finite JS integer until it
            // overflows f64 (JS `Number.isInteger(Infinity)` is false -> 400).
            // Approximate the f64 limit from the radix digit count: a finite
            // value can address no result item, so it saturates to the same
            // out-of-range 404 as any other too-large index.
            Err(_)
                if significant
                    .bytes()
                    .all(|byte| (byte as char).is_digit(radix)) =>
            {
                let bits_per_digit = match radix {
                    2 => 1,
                    8 => 3,
                    16 => 4,
                    _ => 0,
                };
                if significant.len().saturating_mul(bits_per_digit) > 1024 {
                    None
                } else {
                    Some(usize::MAX)
                }
            }
            Err(_) => None,
        };
    }

    // `Number` is not a decimal-only parser: reject the Rust spellings it
    // would treat as NaN (`inf`, `NaN`, `1_0`).
    let number: f64 = text.parse().ok()?;
    if !number.is_finite() || number.fract() != 0.0 || number < 0.0 {
        return None;
    }
    // A finite integer beyond usize range cannot address any result item; it is
    // a 404 (out-of-range), not a 400.
    if number >= usize::MAX as f64 {
        return Some(usize::MAX);
    }
    Some(number as usize)
}

/// ECMAScript `encodeURIComponent`: A-Z a-z 0-9 `- _ . ! ~ * ' ( )` stay
/// literal, every other UTF-8 byte becomes an uppercase `%XX`.
fn encode_uri_component(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());
    for byte in value.bytes() {
        match byte {
            b'A'..=b'Z'
            | b'a'..=b'z'
            | b'0'..=b'9'
            | b'-'
            | b'_'
            | b'.'
            | b'!'
            | b'~'
            | b'*'
            | b'\''
            | b'('
            | b')' => encoded.push(byte as char),
            other => {
                const HEX: &[u8; 16] = b"0123456789ABCDEF";
                encoded.push('%');
                encoded.push(HEX[(other >> 4) as usize] as char);
                encoded.push(HEX[(other & 0x0f) as usize] as char);
            }
        }
    }
    encoded
}

/// `/^https?:\/\//i`.
fn has_http_scheme(url: &str) -> bool {
    let bytes = url.as_bytes();
    let http = bytes.len() >= 7
        && bytes[..5].eq_ignore_ascii_case(b"http:")
        && bytes[5] == b'/'
        && bytes[6] == b'/';
    let https = bytes.len() >= 8
        && bytes[..6].eq_ignore_ascii_case(b"https:")
        && bytes[6] == b'/'
        && bytes[7] == b'/';
    http || https
}

/// A decoded legacy inline result payload.
struct DecodedResultPayload {
    /// MIME from the `data:` meta (`^data:([^;,]*)`).
    mime: String,
    /// Decoded bytes (lenient base64, Node `Buffer.from` parity).
    bytes: Vec<u8>,
}

/// Decode a `data:` result URL, or `None` for the origin's three refusal cases:
/// not a `data:` URL, no comma, or no `;base64` marker in the meta section.
fn decode_result_data_url(url: &str) -> Option<DecodedResultPayload> {
    let rest = url.strip_prefix("data:")?;
    let comma = url.find(',')?;
    let meta = &url[..comma];
    if !meta.to_ascii_lowercase().contains(";base64") {
        return None;
    }
    let mime = rest.split([';', ',']).next().unwrap_or("").to_string();
    Some(DecodedResultPayload {
        mime,
        // `Buffer.from(payload, 'base64')` is infallible; malformed payloads
        // serve their decoded (possibly empty) bytes via the legacy path.
        bytes: decode_base64_node(&url[comma + 1..]),
    })
}

// ---------------------------------------------------------------------------
// Preference document helpers.
// ---------------------------------------------------------------------------

/// `<root>/preferences/variables/<profile>.json` with the runtime endpoint's
/// trim/default selector rules (delegated to the accepted preferences module).
fn preference_path(store: &ComfyStore, profile: Option<&str>) -> std::path::PathBuf {
    store.preference_variables_path(profile)
}

/// The runtime endpoint's STRICT read (`isPreferenceVariables`): only a root
/// object whose every member is a version object is a preference document.
/// Missing/unreadable/corrupt files and any invalid member degrade to `{}`.
async fn read_preference_document(path: &Path) -> Map<String, Value> {
    let Ok(bytes) = fs::read(path).await else {
        return Map::new();
    };
    let Ok(Value::Object(document)) = serde_json::from_slice::<Value>(&bytes) else {
        return Map::new();
    };
    if document.values().all(Value::is_object) {
        document
    } else {
        Map::new()
    }
}

/// `objectMerge` from `@presource/core` for JSON plain objects: incoming plain
/// objects merge recursively into an existing plain object, every other value
/// overwrites. Iteration order gives first-seen keys precedence (IndexMap's
/// insert keeps an existing slot), matching JS except for its numeric-key
/// ordering (preference names are not numeric in practice).
fn merge_json_objects(accumulator: &mut Map<String, Value>, incoming: &Map<String, Value>) {
    for (key, value) in incoming {
        if value.is_object() && accumulator.get(key).is_some_and(Value::is_object) {
            if let Some(existing) = accumulator.get_mut(key).and_then(Value::as_object_mut)
                && let Some(incoming_object) = value.as_object()
            {
                merge_json_objects(existing, incoming_object);
            }
        } else {
            accumulator.insert(key.clone(), value.clone());
        }
    }
}

/// `applyPreferenceDeletions`: a top-level null removes the whole variable; a
/// null version removes that revision; a variable left with no versions is
/// removed too. Only DIRECT version members are inspected - nested nulls below
/// a version object are ordinary stored JSON, exactly like the origin.
fn apply_preference_deletions(preferences: &mut Map<String, Value>) {
    let keys: Vec<String> = preferences.keys().cloned().collect();
    for key in keys {
        let mut remove_variable = false;
        if let Some(value) = preferences.get_mut(&key) {
            match value {
                Value::Null => remove_variable = true,
                Value::Object(versions) => {
                    let version_keys: Vec<String> = versions.keys().cloned().collect();
                    for version in version_keys {
                        if versions.get(&version).is_some_and(Value::is_null) {
                            versions.shift_remove(&version);
                        }
                    }
                    remove_variable = versions.is_empty();
                }
                // The update validator rejects scalars, so a scalar can only
                // be pre-existing corrupt data; the strict read already
                // returned `{}` for that file.
                _ => {}
            }
        }
        if remove_variable {
            preferences.shift_remove(&key);
        }
    }
}

/// Persist the complete preference map as `JSON.stringify(variables, null, 4)`
/// (four-space indentation, no trailing newline) through the store's atomic
/// temp-file+rename publish, so a concurrent GET never observes half a write.
async fn write_preference_document(
    path: &Path,
    preferences: &Map<String, Value>,
) -> Result<(), StoreError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).await?;
    }
    let mut bytes = Vec::new();
    let formatter = serde_json::ser::PrettyFormatter::with_indent(b"    ");
    let mut serializer = serde_json::Serializer::with_formatter(&mut bytes, formatter);
    preferences.serialize(&mut serializer)?;
    crate::store::atomic_write(path, &bytes).await?;
    Ok(())
}
