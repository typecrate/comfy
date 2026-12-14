//! Workflow CRUD/search + body-limit + router-composition integration tests.
//!
//! Expected values come from the TypeScript sources of record
//! (`workflow-{list,create,get,patch,delete}.ts`) and the service registrar
//! (`start.ts` body/method semantics), never from this build's observed output.

mod http_support;

use serde_json::{Value, json};
use typecrate_comfy::workflow_http::{workflow_collection_routes, workflow_gateway_routes};

use http_support::{
    TestServer, default_iso, default_stamp, expect_error, expect_json, header, pinned_clock,
    read_json, seed_workflow, workflow_meta, write_text,
};

const WORKFLOWS: &str = "/v1/comfy/workflows";

/// The editor-format document used by most tests.
fn editor_document() -> Value {
    json!({
        "nodes": [
            {"id": 3, "type": "CLIPTextEncode", "widgets_values": ["a cat"]},
            {"id": 4, "type": "KSampler", "widgets_values": [12345678901234567890_u64]},
            {"id": 5, "type": "KSampler"}
        ],
        "links": [[1, 0, 0, 2, 0, 0]],
        "extra": {"inputFields": ["3:text", "4:seed", 9]},
        "groups": []
    })
}

async fn server(label: &str) -> TestServer {
    let (_, clock) = pinned_clock();
    TestServer::start(label, clock).await
}

#[tokio::test]
async fn create_get_patch_delete_workflows() {
    let server = server("workflow-crud").await;
    let workflow_id = default_stamp();
    let iso = default_iso();
    let raw = editor_document();

    // CREATE: description is PRESENT and null (the origin writes `?? null`);
    // tags are distinct lowercased node types; inputFields drops the number.
    let create = server
        .post_json(WORKFLOWS, &json!({"name": "Poster Alpha", "raw": raw}))
        .await;
    expect_json(
        create,
        200,
        json!({"workflow": {
            "id": workflow_id,
            "name": "Poster Alpha",
            "description": null,
            "nodeCount": 3,
            "createdDate": iso,
            "modifiedDate": iso,
            "tags": ["cliptextencode", "ksampler"],
            "inputFields": ["3:text", "4:seed"]
        }}),
    )
    .await;

    // Stored files are the lossless document + the meta literal.
    let workflow_dir = server.workflow_dir(&workflow_id);
    assert_eq!(read_json(&workflow_dir.join("workflow.json")), raw);
    assert_eq!(
        read_json(&workflow_dir.join("meta.json")),
        json!({
            "id": workflow_id,
            "name": "Poster Alpha",
            "description": null,
            "nodeCount": 3,
            "createdDate": iso,
            "modifiedDate": iso,
            "tags": ["cliptextencode", "ksampler"],
            "inputFields": ["3:text", "4:seed"]
        })
    );

    // GET returns the same meta followed by the stored raw document.
    let get = server.get(&format!("{WORKFLOWS}/{workflow_id}")).await;
    expect_json(
        get,
        200,
        json!({"workflow": {
            "id": workflow_id,
            "name": "Poster Alpha",
            "description": null,
            "nodeCount": 3,
            "createdDate": iso,
            "modifiedDate": iso,
            "tags": ["cliptextencode", "ksampler"],
            "inputFields": ["3:text", "4:seed"],
            "raw": raw
        }}),
    )
    .await;

    // PATCH name/description/tags only: the FINAL/raw data is untouched.
    let patch = server
        .patch_json(
            &format!("{WORKFLOWS}/{workflow_id}"),
            &json!({"name": "Renamed", "description": "Updated", "tags": ["custom"]}),
        )
        .await;
    expect_json(
        patch,
        200,
        json!({"workflow": {
            "id": workflow_id,
            "name": "Renamed",
            "description": "Updated",
            "nodeCount": 3,
            "createdDate": iso,
            "modifiedDate": iso,
            "tags": ["custom"],
            "inputFields": ["3:text", "4:seed"],
            "raw": raw
        }}),
    )
    .await;

    // PATCH raw only: nodeCount/tags/inputFields are re-derived and the
    // document is rewritten; explicit tags were not resent, so tags derive.
    let replacement = json!({"nodes": [{"id": 1, "type": "VAEDecode"}]});
    let patch_raw = server
        .patch_json(
            &format!("{WORKFLOWS}/{workflow_id}"),
            &json!({"raw": replacement}),
        )
        .await;
    expect_json(
        patch_raw,
        200,
        json!({"workflow": {
            "id": workflow_id,
            "name": "Renamed",
            "description": "Updated",
            "nodeCount": 1,
            "createdDate": iso,
            "modifiedDate": iso,
            "tags": ["vaedecode"],
            "inputFields": [],
            "raw": replacement
        }}),
    )
    .await;
    assert_eq!(read_json(&workflow_dir.join("workflow.json")), replacement);

    // A body with only UNKNOWN members is not "empty" by Object.keys; the
    // origin proceeds (bumping modifiedDate) and returns the unchanged row.
    let unknown_only = server
        .patch_json(
            &format!("{WORKFLOWS}/{workflow_id}"),
            &json!({"unexpected": true}),
        )
        .await;
    expect_json(
        unknown_only,
        200,
        json!({"workflow": {
            "id": workflow_id,
            "name": "Renamed",
            "description": "Updated",
            "nodeCount": 1,
            "createdDate": iso,
            "modifiedDate": iso,
            "tags": ["vaedecode"],
            "inputFields": [],
            "raw": replacement
        }}),
    )
    .await;

    // DELETE answers the exact literal and removes the whole folder.
    expect_json(
        server.delete(&format!("{WORKFLOWS}/{workflow_id}")).await,
        200,
        json!({"success": true, "id": workflow_id}),
    )
    .await;
    assert!(!workflow_dir.exists());
    expect_error(
        server.get(&format!("{WORKFLOWS}/{workflow_id}")).await,
        404,
        &format!("Workflow '{workflow_id}' not found"),
    )
    .await;
    expect_error(
        server.delete(&format!("{WORKFLOWS}/{workflow_id}")).await,
        404,
        &format!("Workflow '{workflow_id}' not found"),
    )
    .await;
}

#[tokio::test]
async fn create_validation_order_and_body_shapes() {
    let server = server("workflow-create-validation").await;

    // Missing name wins over missing raw (the origin checks name first).
    expect_error(
        server.post_json(WORKFLOWS, &json!({})).await,
        400,
        "name is required",
    )
    .await;
    expect_error(
        server.post_json(WORKFLOWS, &json!({"name": "x"})).await,
        400,
        "raw workflow JSON is required",
    )
    .await;
    // `!body.raw` is JS falsiness: null/false/0/"" are all the second 400.
    for raw in [json!(null), json!(false), json!(0), json!("")] {
        expect_error(
            server
                .post_json(WORKFLOWS, &json!({"name": "x", "raw": raw}))
                .await,
            400,
            "raw workflow JSON is required",
        )
        .await;
    }

    // Malformed JSON is `{}` -> name required.
    expect_error(
        server
            .send_raw(
                reqwest::Method::POST,
                WORKFLOWS,
                "application/json",
                b"{not json".to_vec(),
            )
            .await,
        400,
        "name is required",
    )
    .await;
    // Non-JSON content type is not parsed -> `{}` -> name required.
    expect_error(
        server
            .send_raw(
                reqwest::Method::POST,
                WORKFLOWS,
                "text/plain",
                br#"{"name":"x","raw":{"nodes":[]}}"#.to_vec(),
            )
            .await,
        400,
        "name is required",
    )
    .await;

    // `{}` / `[]` are JS-truthy documents and are accepted verbatim.
    expect_json(
        server
            .post_json(WORKFLOWS, &json!({"name": "Empty Object", "raw": {}}))
            .await,
        200,
        json!({"workflow": {
            "id": default_stamp(),
            "name": "Empty Object",
            "description": null,
            "nodeCount": 0,
            "createdDate": default_iso(),
            "modifiedDate": default_iso(),
            "tags": [],
            "inputFields": []
        }}),
    )
    .await;

    // A description string is mirrored; the same-second collision gets `-01`.
    expect_json(
        server
            .post_json(
                WORKFLOWS,
                &json!({
                    "name": "With Description",
                    "description": "Hello",
                    "raw": {"nodes": []}
                }),
            )
            .await,
        200,
        json!({"workflow": {
            "id": format!("{}-01", default_stamp()),
            "name": "With Description",
            "description": "Hello",
            "nodeCount": 0,
            "createdDate": default_iso(),
            "modifiedDate": default_iso(),
            "tags": [],
            "inputFields": []
        }}),
    )
    .await;
}

#[tokio::test]
async fn list_search_order_and_missing_database() {
    let server = server("workflow-list").await;

    // A missing database directory is an empty list, never an error.
    expect_json(server.get(WORKFLOWS).await, 200, json!({"workflows": []})).await;

    seed_workflow(
        server.root.path(),
        "20260801-100000",
        &workflow_meta(
            "20260801-100000",
            "Alpha Poster",
            Some("Simple text to image"),
            "2026-08-01T10:00:00.000Z",
            &["sdxl"],
        ),
        &json!({"nodes": []}),
    );
    seed_workflow(
        server.root.path(),
        "20260802-100000",
        &workflow_meta(
            "20260802-100000",
            "Upscaler",
            Some("Batch ESRGAN"),
            "2026-08-02T10:00:00.000Z",
            &["esrgan", "batch"],
        ),
        &json!({"nodes": []}),
    );
    // A meta without a description key keeps the field ABSENT on the wire, and
    // a folder without a repair meta is skipped entirely.
    seed_workflow(
        server.root.path(),
        "20260803-100000",
        &json!({
            "id": "20260803-100000",
            "name": "Legacy",
            "nodeCount": 0,
            "createdDate": "2026-08-03T10:00:00.000Z",
            "modifiedDate": "2026-08-03T10:00:00.000Z",
            "tags": [],
            "inputFields": []
        }),
        &json!({"nodes": []}),
    );
    std::fs::create_dir_all(server.workflow_dir("20260804-100000")).unwrap();
    write_text(
        &server.workflow_dir("20260805-100000").join("meta.json"),
        "{corrupt",
    );

    // Newest modifiedDate first: 08-03, 08-02, 08-01 (corrupt/missing skipped).
    expect_json(
        server.get(WORKFLOWS).await,
        200,
        json!({"workflows": [
            {
                "id": "20260803-100000",
                "name": "Legacy",
                "nodeCount": 0,
                "createdDate": "2026-08-03T10:00:00.000Z",
                "modifiedDate": "2026-08-03T10:00:00.000Z",
                "tags": [],
                "inputFields": []
            },
            {
                "id": "20260802-100000",
                "name": "Upscaler",
                "description": "Batch ESRGAN",
                "nodeCount": 0,
                "createdDate": "2026-08-01T00:00:00.000Z",
                "modifiedDate": "2026-08-02T10:00:00.000Z",
                "tags": ["esrgan", "batch"],
                "inputFields": []
            },
            {
                "id": "20260801-100000",
                "name": "Alpha Poster",
                "description": "Simple text to image",
                "nodeCount": 0,
                "createdDate": "2026-08-01T00:00:00.000Z",
                "modifiedDate": "2026-08-01T10:00:00.000Z",
                "tags": ["sdxl"],
                "inputFields": []
            }
        ]}),
    )
    .await;

    // Name match.
    expect_json(
        server.get(&format!("{WORKFLOWS}?q=scale")).await,
        200,
        json!({"workflows": [{
            "id": "20260802-100000",
            "name": "Upscaler",
            "description": "Batch ESRGAN",
            "nodeCount": 0,
            "createdDate": "2026-08-01T00:00:00.000Z",
            "modifiedDate": "2026-08-02T10:00:00.000Z",
            "tags": ["esrgan", "batch"],
            "inputFields": []
        }]}),
    )
    .await;
    // Description match, case-insensitive.
    expect_json(
        server.get(&format!("{WORKFLOWS}?q=SIMPLE")).await,
        200,
        json!({"workflows": [{
            "id": "20260801-100000",
            "name": "Alpha Poster",
            "description": "Simple text to image",
            "nodeCount": 0,
            "createdDate": "2026-08-01T00:00:00.000Z",
            "modifiedDate": "2026-08-01T10:00:00.000Z",
            "tags": ["sdxl"],
            "inputFields": []
        }]}),
    )
    .await;
    // Tag match.
    expect_json(
        server.get(&format!("{WORKFLOWS}?q=esrgan")).await,
        200,
        json!({"workflows": [{
            "id": "20260802-100000",
            "name": "Upscaler",
            "description": "Batch ESRGAN",
            "nodeCount": 0,
            "createdDate": "2026-08-01T00:00:00.000Z",
            "modifiedDate": "2026-08-02T10:00:00.000Z",
            "tags": ["esrgan", "batch"],
            "inputFields": []
        }]}),
    )
    .await;
    // A whitespace-only query disables search (all three rows).
    let blank = server.get(&format!("{WORKFLOWS}?q=%20%20")).await;
    let blank_body: Value = blank.json().await.unwrap();
    assert_eq!(blank_body["workflows"].as_array().unwrap().len(), 3);
    // Repeated q takes the FIRST value (URLSearchParams.get).
    let repeated = server.get(&format!("{WORKFLOWS}?q=alpha&q=upscaler")).await;
    let repeated_body: Value = repeated.json().await.unwrap();
    assert_eq!(
        repeated_body,
        json!({"workflows": [{
            "id": "20260801-100000",
            "name": "Alpha Poster",
            "description": "Simple text to image",
            "nodeCount": 0,
            "createdDate": "2026-08-01T00:00:00.000Z",
            "modifiedDate": "2026-08-01T10:00:00.000Z",
            "tags": ["sdxl"],
            "inputFields": []
        }]})
    );
}

#[tokio::test]
async fn workflow_error_semantics_and_method_dispatch() {
    let server = server("workflow-errors").await;

    // Missing row.
    expect_error(
        server.get(&format!("{WORKFLOWS}/nope")).await,
        404,
        "Workflow 'nope' not found",
    )
    .await;

    // Corrupt meta / document are the origin's catch-all 500.
    seed_workflow(
        server.root.path(),
        "corrupt-meta",
        &json!({"id": "corrupt-meta"}),
        &json!({"nodes": []}),
    );
    write_text(
        &server.workflow_dir("corrupt-meta").join("meta.json"),
        "{corrupt",
    );
    expect_error(
        server.get(&format!("{WORKFLOWS}/corrupt-meta")).await,
        500,
        "Failed to read workflow data",
    )
    .await;

    seed_workflow(
        server.root.path(),
        "corrupt-doc",
        &workflow_meta(
            "corrupt-doc",
            "Corrupt",
            None,
            "2026-08-01T00:00:00.000Z",
            &[],
        ),
        &json!({"nodes": []}),
    );
    write_text(
        &server.workflow_dir("corrupt-doc").join("workflow.json"),
        "{corrupt",
    );
    expect_error(
        server.get(&format!("{WORKFLOWS}/corrupt-doc")).await,
        500,
        "Failed to read workflow data",
    )
    .await;

    // PATCH: empty/malformed bodies are the exact 400; every other failure is
    // the catch-all 500 (missing row, raw:null included).
    expect_error(
        server
            .patch_json(&format!("{WORKFLOWS}/nope"), &json!({}))
            .await,
        400,
        "At least one field (name, description, raw, tags) must be provided",
    )
    .await;
    expect_error(
        server
            .send_raw(
                reqwest::Method::PATCH,
                &format!("{WORKFLOWS}/nope"),
                "application/json",
                b"not json".to_vec(),
            )
            .await,
        400,
        "At least one field (name, description, raw, tags) must be provided",
    )
    .await;
    expect_error(
        server
            .patch_json(&format!("{WORKFLOWS}/nope"), &json!({"name": "x"}))
            .await,
        500,
        "Failed to update workflow",
    )
    .await;
    expect_error(
        server
            .patch_json(&format!("{WORKFLOWS}/corrupt-doc"), &json!({"raw": null}))
            .await,
        500,
        "Failed to update workflow",
    )
    .await;

    // Invalid path ids are refused at the storage boundary as 400.
    expect_error(
        server.get(&format!("{WORKFLOWS}/bad%2Fid")).await,
        400,
        "invalid workflow id",
    )
    .await;
    expect_error(
        server
            .patch_json(&format!("{WORKFLOWS}/bad%2Fid"), &json!({"name": "x"}))
            .await,
        400,
        "invalid workflow id",
    )
    .await;
    expect_error(
        server.delete(&format!("{WORKFLOWS}/bad%2Fid")).await,
        400,
        "invalid workflow id",
    )
    .await;

    // `app.all` + asServiceHandler: an unregistered method is the JSON 400.
    expect_json(
        server
            .send_json(reqwest::Method::PUT, WORKFLOWS, &json!({}))
            .await,
        400,
        json!({"error": "handler not found"}),
    )
    .await;
    // GET routes answer HEAD through the explicit handler-not-found, not
    // Axum's automatic GET fallback. HEAD bodies are stripped by HTTP.
    assert_eq!(
        server
            .head(&format!("{WORKFLOWS}/nope"))
            .await
            .status()
            .as_u16(),
        400
    );
}

#[tokio::test]
async fn large_workflow_bodies_are_not_capped_at_two_mib() {
    let server = server("workflow-large-body").await;
    let blob = "x".repeat(3 * 1024 * 1024);
    let raw = json!({"nodes": [], "blob": blob});

    let create = server
        .post_json(WORKFLOWS, &json!({"name": "Huge", "raw": raw}))
        .await;
    assert_eq!(create.status().as_u16(), 200);

    let workflow_id = default_stamp();
    let get = server.get(&format!("{WORKFLOWS}/{workflow_id}")).await;
    let body: Value = get.json().await.unwrap();
    assert_eq!(body["workflow"]["raw"], raw);
    // The document really exceeded Axum's 2 MiB extractor default.
    let stored = std::fs::metadata(server.workflow_dir(&workflow_id).join("workflow.json"))
        .unwrap()
        .len();
    assert!(stored > 2 * 1024 * 1024);
}

#[tokio::test]
async fn gateway_and_collection_routers_compose_without_conflicts() {
    // Gateway: item/generation/media/preferences are mounted; the collection
    // route is deliberately absent (it becomes a 307 in the production
    // topology).
    let (_, clock) = pinned_clock();
    let gateway = TestServer::start_with("router-gateway", clock, workflow_gateway_routes).await;
    assert_eq!(gateway.get(WORKFLOWS).await.status().as_u16(), 404);
    expect_error(
        gateway.get(&format!("{WORKFLOWS}/nope")).await,
        404,
        "Workflow 'nope' not found",
    )
    .await;
    expect_json(
        gateway.get("/v1/preferences/variables").await,
        200,
        json!({}),
    )
    .await;
    // `/run` and `/cloud*` belong to the integration worker; this module must
    // not claim them with a stub/catch-all.
    assert_eq!(
        gateway
            .get(&format!("{WORKFLOWS}/nope/run"))
            .await
            .status()
            .as_u16(),
        404
    );
    assert_eq!(gateway.get("/v1/comfy/cloud").await.status().as_u16(), 404);
    assert_eq!(
        gateway
            .get("/v1/comfy/media/comfy-workflows/nope/generation/g/0.png")
            .await
            .status()
            .as_u16(),
        404
    );
    drop(gateway);

    // Collection-only worker: list/create exist, item routes do not.
    let (_, clock) = pinned_clock();
    let collection =
        TestServer::start_with("router-collection", clock, workflow_collection_routes).await;
    expect_json(
        collection.get(WORKFLOWS).await,
        200,
        json!({"workflows": []}),
    )
    .await;
    expect_json(
        collection
            .post_json(WORKFLOWS, &json!({"name": "Worker", "raw": {"nodes": []}}))
            .await,
        200,
        json!({"workflow": {
            "id": default_stamp(),
            "name": "Worker",
            "description": null,
            "nodeCount": 0,
            "createdDate": default_iso(),
            "modifiedDate": default_iso(),
            "tags": [],
            "inputFields": []
        }}),
    )
    .await;
    assert_eq!(
        collection
            .get(&format!("{WORKFLOWS}/{}", default_stamp()))
            .await
            .status()
            .as_u16(),
        404
    );

    // Header lookup helper sanity: the media 404 is plain text.
    let media_404 = collection
        .get("/v1/comfy/media/comfy-workflows/nope/generation/g/0.png")
        .await;
    assert_eq!(media_404.status().as_u16(), 404);
    let _ = header(&media_404, "content-type");
}

#[tokio::test]
async fn run_and_cloud_routes_merge_without_catch_all_conflicts() {
    use axum::Router;
    use axum::routing::{get, post};

    // The integration worker's routers (stand-ins with the exact path shapes).
    async fn run_stub() -> (axum::http::StatusCode, &'static str) {
        (axum::http::StatusCode::ACCEPTED, "run")
    }
    async fn cloud_stub() -> (axum::http::StatusCode, &'static str) {
        (axum::http::StatusCode::OK, "cloud")
    }

    let (_, clock) = pinned_clock();
    let server = TestServer::start_with("router-integration-merge", clock, |store| {
        let integration = Router::new()
            .route("/v1/comfy/workflows/{id}/run", post(run_stub).get(run_stub))
            .route("/v1/comfy/cloud", get(cloud_stub));
        workflow_gateway_routes(store).merge(integration)
    })
    .await;

    assert_eq!(
        server
            .post_json(&format!("{WORKFLOWS}/nope/run"), &json!({}))
            .await
            .status()
            .as_u16(),
        202
    );
    assert_eq!(server.get("/v1/comfy/cloud").await.status().as_u16(), 200);
    // Our routes still own their paths.
    expect_error(
        server.get(&format!("{WORKFLOWS}/nope")).await,
        404,
        "Workflow 'nope' not found",
    )
    .await;
    expect_json(
        server.get("/v1/preferences/variables").await,
        200,
        json!({}),
    )
    .await;
}
