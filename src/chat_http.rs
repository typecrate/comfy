//! The `/v1/comfy/workflows/{id}/chat/{chatboxKey}` Axum surface.
//!
//! Durable per-chatbox dialog history for the dashboard's text boxes (see
//! [`crate::store::chat`]). NOT part of the TypeScript origin: the frontend
//! owns the dialog array, this server owns its persistence.
//!
//! CONTRACT (fixed; the dashboard is written against it):
//! ```text
//! GET  .../chat/{chatboxKey}  200 {chatboxKey, messages, updatedDate}
//!                             no saved history -> 200 with [] / null
//!                             unknown workflow -> 404 {error}
//!                             400 invalid key
//! PUT  .../chat/{chatboxKey}  body {messages: [{role, content}]}
//!                             200 same shape as GET, updatedDate = save time
//!                             400 invalid body/key, 404 unknown workflow
//! ```
//! `messages` is 0..=200 entries; `role` is exactly `"assistant"` or `"user"`;
//! `content` is a string of at most 100_000 characters (empty allowed).
//! `chatboxKey` is ONE path segment, non-empty, at most 200 characters; the
//! dashboard sends `{nodeId}:{widgetIndex}` (e.g. `17:9`) URL-encoded.
//!
//! WHERE IT IS SERVED: [`chat_routes`] is merged into
//! [`crate::workflow_http::workflow_gateway_routes`], so the gateway (9000),
//! `tests/http_support::TestServer` and the `typecrate-services` bridge all
//! answer it; the 307 redirect tier never sees these paths (it is exact-route
//! only).
//!
//! BODY HANDLING follows the rest of the surface: the body is read manually
//! (see `workflow_http::request_json_body`) and validated by hand so every
//! rejection gets the exact product copy below instead of an extractor's
//! generic status. Unknown object members (top-level and per message) are
//! IGNORED - the same forward-compatible convention every existing PATCH/PUT
//! handler uses (no `deny_unknown_fields`).

use std::sync::Arc;

use axum::Router;
use axum::extract::{DefaultBodyLimit, Path as AxumPath, Request, State};
use axum::http::StatusCode;
use axum::response::Response;
use axum::routing::get;
use serde_json::{Value, json};

use crate::model::{CHAT_CONTENT_MAX_CHARS, CHAT_MESSAGES_MAX, ChatMessage, ChatRole};
use crate::store::chat::validate_chatbox_key;
use crate::store::{ComfyStore, StoreError};
use crate::workflow_http::{error_response, handler_not_found, json_response, request_json_body};

// ---------------------------------------------------------------------------
// Route strings (public so the composer can assert/log the same table).
// ---------------------------------------------------------------------------

/// One chatbox's history (`GET` read / `PUT` replace).
pub const WORKFLOW_CHAT_ROUTE: &str = "/v1/comfy/workflows/{id}/chat/{chatbox_key}";
/// The trailing-slash form of the same path: an EMPTY key cannot match the
/// `{chatbox_key}` parameter (parameters match at least one character), so it
/// needs its own route to answer the contract's 400 instead of Axum's 404.
pub const WORKFLOW_CHAT_EMPTY_KEY_ROUTE: &str = "/v1/comfy/workflows/{id}/chat/";

// ---------------------------------------------------------------------------
// Product copy. These strings are the contract's 400/500 envelope text; the
// frontend only branches on the status code, so keep them descriptive.
// ---------------------------------------------------------------------------

const CHAT_BODY_ERROR: &str = "Request body must be an object with a messages array";
const CHAT_MESSAGES_LIMIT_ERROR: &str = "messages must contain at most 200 entries";
const CHAT_MESSAGE_ERROR: &str = "Each message must be an object with a role and content";
const CHAT_ROLE_ERROR: &str = "Message role must be \"assistant\" or \"user\"";
const CHAT_CONTENT_ERROR: &str = "Message content must be a string";
const CHAT_CONTENT_LIMIT_ERROR: &str = "Message content must be at most 100000 characters";
const CHAT_KEY_ERROR: &str =
    "chatboxKey must be a non-empty single path segment of at most 200 characters";
const CHAT_READ_ERROR: &str = "Failed to read chat history";
const CHAT_WRITE_ERROR: &str = "Failed to save chat history";

// ---------------------------------------------------------------------------
// Router.
// ---------------------------------------------------------------------------

/// The per-chatbox history routes, gateway-served (merged into
/// [`crate::workflow_http::workflow_gateway_routes`]).
pub fn chat_routes(store: Arc<ComfyStore>) -> Router {
    Router::new()
        .route(
            WORKFLOW_CHAT_ROUTE,
            get(handle_get_chat)
                .put(handle_put_chat)
                // Same method fallback as the other endpoint routes: the origin
                // answers unhandled methods with 400 `handler not found`, not
                // Axum's 405.
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .route(
            WORKFLOW_CHAT_EMPTY_KEY_ROUTE,
            get(handle_empty_chat_key)
                .put(handle_empty_chat_key)
                .head(handler_not_found)
                .fallback(handler_not_found),
        )
        .layer(DefaultBodyLimit::disable())
        .with_state(store)
}

// ---------------------------------------------------------------------------
// Handlers.
// ---------------------------------------------------------------------------

/// `GET /v1/comfy/workflows/{id}/chat/{chatbox_key}`
///
/// Returns the saved dialog or the empty state (`messages: []`,
/// `updatedDate: null`). Validation order mirrors PUT: key 400, then workflow
/// 404, then the stored read.
pub async fn handle_get_chat(
    State(store): State<Arc<ComfyStore>>,
    AxumPath((workflow_id, chatbox_key)): AxumPath<(String, String)>,
) -> Response {
    if !validate_chatbox_key(&chatbox_key) {
        return error_response(StatusCode::BAD_REQUEST, CHAT_KEY_ERROR);
    }
    if let Err(response) = ensure_workflow(&store, &workflow_id, CHAT_READ_ERROR).await {
        return response;
    }

    match store.read_chat(&workflow_id, &chatbox_key).await {
        Ok(Some(record)) => chat_response(&chatbox_key, record.messages, record.updated_date),
        Ok(None) => chat_response(&chatbox_key, Vec::new(), None),
        Err(error) => invalid_id_or(error, CHAT_READ_ERROR),
    }
}

/// `PUT /v1/comfy/workflows/{id}/chat/{chatbox_key}`
///
/// Replaces the chatbox's whole message array (0 messages clears it) and
/// answers the saved record with `updatedDate` stamped from the store clock.
pub async fn handle_put_chat(
    State(store): State<Arc<ComfyStore>>,
    AxumPath((workflow_id, chatbox_key)): AxumPath<(String, String)>,
    request: Request,
) -> Response {
    if !validate_chatbox_key(&chatbox_key) {
        return error_response(StatusCode::BAD_REQUEST, CHAT_KEY_ERROR);
    }

    let body = request_json_body(request).await;
    let messages = match chat_messages_from_body(&body) {
        Ok(messages) => messages,
        Err(message) => return error_response(StatusCode::BAD_REQUEST, message),
    };

    if let Err(response) = ensure_workflow(&store, &workflow_id, CHAT_WRITE_ERROR).await {
        return response;
    }

    match store.write_chat(&workflow_id, &chatbox_key, messages).await {
        Ok(record) => chat_response(&chatbox_key, record.messages, record.updated_date),
        // The store re-checks existence inside its document lock, so a workflow
        // deleted between the check above and the write answers 404 (it is
        // never resurrected by a chat write).
        Err(StoreError::WorkflowNotFound(_)) => workflow_not_found(&workflow_id),
        Err(error) => invalid_id_or(error, CHAT_WRITE_ERROR),
    }
}

/// `GET|PUT /v1/comfy/workflows/{id}/chat/` - the empty-key shape that cannot
/// reach the parameterized route.
pub async fn handle_empty_chat_key() -> Response {
    error_response(StatusCode::BAD_REQUEST, CHAT_KEY_ERROR)
}

// ---------------------------------------------------------------------------
// Body parsing / response builders.
// ---------------------------------------------------------------------------

/// Validate a PUT body into the message array the store persists.
///
/// Whole-body rules first (object with a `messages` array, then the 200-entry
/// cap), then per-message rules in field order (role before content), so the
/// reported 400 is deterministic for a body with several defects.
fn chat_messages_from_body(body: &Value) -> Result<Vec<ChatMessage>, &'static str> {
    let Some(items) = body
        .as_object()
        .and_then(|body| body.get("messages"))
        .and_then(Value::as_array)
    else {
        return Err(CHAT_BODY_ERROR);
    };
    if items.len() > CHAT_MESSAGES_MAX {
        return Err(CHAT_MESSAGES_LIMIT_ERROR);
    }

    let mut messages = Vec::with_capacity(items.len());
    for item in items {
        let Some(data) = item.as_object() else {
            return Err(CHAT_MESSAGE_ERROR);
        };
        let role = data
            .get("role")
            .and_then(Value::as_str)
            .and_then(ChatRole::parse)
            .ok_or(CHAT_ROLE_ERROR)?;
        let content = data
            .get("content")
            .and_then(Value::as_str)
            .ok_or(CHAT_CONTENT_ERROR)?;
        // Character (Unicode scalar) count, not bytes: the contract's cap is a
        // text length and this keeps multi-byte dialog text from being rejected
        // three characters early.
        if content.chars().count() > CHAT_CONTENT_MAX_CHARS {
            return Err(CHAT_CONTENT_LIMIT_ERROR);
        }
        messages.push(ChatMessage {
            role,
            content: content.to_string(),
        });
    }
    Ok(messages)
}

/// The exact 200 shape shared by GET and PUT (`chatboxKey` first).
fn chat_response(
    chatbox_key: &str,
    messages: Vec<ChatMessage>,
    updated_date: Option<String>,
) -> Response {
    json_response(
        StatusCode::OK,
        json!({
            "chatboxKey": chatbox_key,
            "messages": messages,
            "updatedDate": updated_date,
        }),
    )
}

/// 404 for an unknown workflow, with the product copy every workflow route
/// already uses.
fn workflow_not_found(workflow_id: &str) -> Response {
    error_response(
        StatusCode::NOT_FOUND,
        format!("Workflow '{workflow_id}' not found"),
    )
}

/// 400 invalid-id / 500 endpoint catch-all, matching the store's documented
/// `StoreError` mapping.
fn invalid_id_or(error: StoreError, fallback: &str) -> Response {
    match error {
        StoreError::InvalidWorkflowId(_) => {
            error_response(StatusCode::BAD_REQUEST, "invalid workflow id")
        }
        _ => error_response(StatusCode::INTERNAL_SERVER_ERROR, fallback),
    }
}

/// Answer 404 when the workflow's document is missing; map an invalid id to
/// 400 and any other storage failure to the endpoint's 500 copy.
///
/// The existence probe is `workflow_document_exists` (the same precondition the
/// run/generate surface uses): a folder without `workflow.json` is not a usable
/// workflow even if a stale `meta.json` survived.
async fn ensure_workflow(
    store: &ComfyStore,
    workflow_id: &str,
    fallback: &str,
) -> Result<(), Response> {
    match store.workflow_document_exists(workflow_id).await {
        Ok(true) => Ok(()),
        Ok(false) => Err(workflow_not_found(workflow_id)),
        Err(error) => Err(invalid_id_or(error, fallback)),
    }
}
