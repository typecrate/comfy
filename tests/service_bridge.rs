//! Bridge-dispatch integration tests.
//!
//! The `typecrate-services` route file (`endpoint/comfy/comfy-route.rs`) mounts
//! this crate behind a catch-all on every listener and forwards each request,
//! unchanged, into the listener router. These tests reproduce exactly that host
//! shape (`Router::route("/v1/comfy/{*rest}", any(...))` around
//! [`ComfyService::handle`]) and pin the one thing the hand-off must own: the
//! host's own matched path parameters must not leak into the listener's `Path`
//! extractors.
//!
//! Regression context: Axum APPENDS a route's params to the ones already in the
//! request, so without the strip in `service::handle` an item request matches
//! the bridge catch-all (`rest`) and then the item route (`{id}`); the handler's
//! `Path<String>` sees two parameters and Axum answers 500
//! `Wrong number of path arguments for `Path`. Expected 1 but got 2.`
//! (`endpoint/comfy/comfy-route.rs` is the only path that triggers it, which is
//! why the standalone-server tests never saw it).

mod http_support;

use std::sync::Arc;

use axum::Router;
use axum::extract::{Request, State};
use axum::response::Response;
use axum::routing::any;
use http_support::TempRoot;
use typecrate_comfy::service::ComfyService;
use typecrate_comfy::transport::ListenerName;

/// The services bridge's gateway handler shape: hand the request to the exact
/// gateway router the standalone server serves.
async fn bridge_gateway(State(service): State<Arc<ComfyService>>, request: Request) -> Response {
    service.handle(ListenerName::Gateway, request).await
}

#[tokio::test]
async fn host_catch_all_params_do_not_break_listener_path_extractors() {
    let root = TempRoot::new("service-bridge");
    let bridge = Router::new()
        // The exact mount table of `endpoint/comfy/comfy-route.rs`: the bare
        // prefix plus the `{*rest}` catch-all that every workflow, generation,
        // result, log and run request reaches.
        .route("/v1/comfy", any(bridge_gateway))
        .route("/v1/comfy/{*rest}", any(bridge_gateway))
        .with_state(Arc::new(ComfyService::new(root.path())));

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("an ephemeral localhost port is bindable");
    let address = listener.local_addr().expect("the listener has an address");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, bridge).await;
    });
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .expect("the test client builds");

    // One path parameter (`/v1/comfy/workflows/{id}`). Before the fix: 500 with
    // "Expected 1 but got 2"; the store-backed 404 is the origin's envelope.
    let item = client
        .get(format!("http://{address}/v1/comfy/workflows/nope"))
        .send()
        .await
        .expect("the item request round-trips");
    assert_eq!(item.status(), reqwest::StatusCode::NOT_FOUND);
    assert_eq!(
        item.text().await.expect("the body is readable"),
        r#"{"error":"Workflow 'nope' not found"}"#
    );

    // Three path parameters (`.../generate/{generate_id}/result/{index}`): the
    // widest extractor tuple. An invalid index is refused before any store read,
    // so the 400 proves the tuple was extracted instead of the request failing
    // in the extractor ("Expected 3 but got 4" before the fix).
    let result = client
        .get(format!(
            "http://{address}/v1/comfy/workflows/20261206-020657/generate/20261206-020658/result/nope"
        ))
        .send()
        .await
        .expect("the result request round-trips");
    assert_eq!(result.status(), reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        result.text().await.expect("the body is readable"),
        r#"{"error":"index must be a non-negative integer"}"#
    );

    // The tag mutation route adds a suffix to the same three-parameter tuple and
    // is registered in the generation group the bridge forwards to.
    let tags = client
        .put(format!(
            "http://{address}/v1/comfy/workflows/20261206-020657/generate/20261206-020658/result/nope/tags"
        ))
        .json(&serde_json::json!({"tags": ["portrait"]}))
        .send()
        .await
        .expect("the tags request round-trips");
    assert_eq!(tags.status(), reqwest::StatusCode::BAD_REQUEST);
    assert_eq!(
        tags.text().await.expect("the body is readable"),
        r#"{"error":"index must be a non-negative integer"}"#
    );

    // The global tag search is a ROOT-level `/v1/comfy/results/search` route:
    // the bridge's `{*rest}` catch-all must hand it to the gateway router, where
    // it answers an empty database with an empty result set.
    let search = client
        .get(format!(
            "http://{address}/v1/comfy/results/search?tags=portrait"
        ))
        .send()
        .await
        .expect("the search request round-trips");
    assert_eq!(search.status(), reqwest::StatusCode::OK);
    assert_eq!(
        search.text().await.expect("the body is readable"),
        r#"{"results":[]}"#
    );

    // The global result list is likewise a ROOT-level `/v1/comfy/results`
    // route forwarded through the bridge's catch-all; an empty database answers
    // the exact default page envelope.
    let list = client
        .get(format!("http://{address}/v1/comfy/results"))
        .send()
        .await
        .expect("the result list request round-trips");
    assert_eq!(list.status(), reqwest::StatusCode::OK);
    assert_eq!(
        list.text().await.expect("the body is readable"),
        r#"{"results":[],"total":0,"limit":100,"offset":0}"#
    );

    server.abort();
}
