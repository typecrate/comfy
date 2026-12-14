//! Generation CRUD, summary projection, prompt fallback, reconciliation, log
//! and the endpoint error semantics. Expected values come from
//! `workflow-generate.ts`, `generation-store.ts`, `generation-reconcile.ts` and
//! `workflow-log.ts`.

mod http_support;

use base64::Engine as _;
use serde_json::{Value, json};
use typecrate_comfy::active_runs::SERVER_RESTARTED_RUN_ERROR;

use http_support::{
    TestServer, default_generation_stamp, default_iso, default_stamp, expect_error, expect_json,
    pinned_clock, read_json, seed_generation, seed_workflow, workflow_meta, write_json, write_text,
};

const WORKFLOWS: &str = "/v1/comfy/workflows";
const WF: &str = "wf-generation";

fn seed_generation_workflow(server: &TestServer) {
    seed_workflow(
        server.root.path(),
        WF,
        &workflow_meta(
            WF,
            "Generation Workflow",
            None,
            "2026-08-01T00:00:00.000Z",
            &[],
        ),
        &json!({"nodes": [], "version": 1}),
    );
}

/// Seed a generation entry with the full required-null shape.
fn base_generation(id: &str, status: &str) -> Value {
    json!({
        "id": id,
        "status": status,
        "createdDate": "2026-08-01T00:00:00.000Z",
        "completedDate": null,
        "generatedTime": null,
        "error": null,
        "prompt": {},
        "result": []
    })
}

#[tokio::test]
async fn generation_crud_summary_and_asset_persistence() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-crud", clock).await;
    let iso = default_iso();
    let workflow_id = default_stamp();

    let create_workflow = server
        .post_json(
            WORKFLOWS,
            &json!({"name": "Workflow", "raw": {"nodes": []}}),
        )
        .await;
    assert_eq!(create_workflow.status().as_u16(), 200);

    // CREATE: snapshot-only (no runRequested/phase), prompt is the body object.
    let prompt = json!({"nodes": [{"id": 1}], "extra": {"x": 1}});
    expect_json(
        server
            .post_json(
                &format!("{WORKFLOWS}/{workflow_id}/generate"),
                &json!({"name": "run", "prompt": prompt}),
            )
            .await,
        200,
        json!({"generation": {
            "id": "run",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": prompt,
            "result": []
        }}),
    )
    .await;

    // List returns only the lightweight summary.
    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{workflow_id}/generate"))
            .await,
        200,
        json!({"generations": [{
            "id": "run",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "resultCount": 0,
            "resultItems": []
        }]}),
    )
    .await;

    // GET one returns the complete full entry.
    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{workflow_id}/generate/run"))
            .await,
        200,
        json!({"generation": {
            "id": "run",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": prompt,
            "result": []
        }}),
    )
    .await;

    // PUT partial run fields: absent completedDate stays null, everything
    // provided is merged and the optional run members become present.
    let put = server
        .put_json(
            &format!("{WORKFLOWS}/{workflow_id}/generate/run"),
            &json!({
                "status": "processing",
                "runRequested": true,
                "phase": "running",
                "podUrl": "https://pod.example:8188",
                "promptId": "abc-123",
                "startedDate": "2026-08-06T12:34:57.000Z",
                "attempts": 2,
                "generatedTime": "1.0s"
            }),
        )
        .await;
    expect_json(
        put,
        200,
        json!({"generation": {
            "id": "run",
            "status": "processing",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": "1.0s",
            "error": null,
            "prompt": prompt,
            "result": [],
            "runRequested": true,
            "phase": "running",
            "podUrl": "https://pod.example:8188",
            "promptId": "abc-123",
            "startedDate": "2026-08-06T12:34:57.000Z",
            "attempts": 2
        }}),
    )
    .await;

    // PUT a result array carrying an inline payload: it is written to an asset
    // file, the response and the stored json carry only the file reference.
    let bytes = b"PNGDATA!";
    let data_url = format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(bytes)
    );
    let completed = server
        .put_json(
            &format!("{WORKFLOWS}/{workflow_id}/generate/run"),
            &json!({
                "status": "completed",
                "completedDate": "2026-08-06T12:35:00.000Z",
                "generatedTime": "2.5s",
                "error": null,
                "result": [{
                    "type": "image",
                    "url": data_url,
                    "mimeType": "image/png",
                    "nodeId": "3"
                }]
            }),
        )
        .await;
    expect_json(
        completed,
        200,
        json!({"generation": {
            "id": "run",
            "status": "completed",
            "createdDate": iso,
            "completedDate": "2026-08-06T12:35:00.000Z",
            "generatedTime": "2.5s",
            "error": null,
            "prompt": prompt,
            "result": [{
                "type": "image",
                "url": "file:0.png",
                "mimeType": "image/png",
                "size": 8,
                "nodeId": "3"
            }],
            "runRequested": true,
            "phase": "running",
            "podUrl": "https://pod.example:8188",
            "promptId": "abc-123",
            "startedDate": "2026-08-06T12:34:57.000Z",
            "attempts": 2
        }}),
    )
    .await;
    assert_eq!(
        std::fs::read(
            server
                .generation_dir(&workflow_id)
                .join("run")
                .join("0.png")
        )
        .unwrap(),
        bytes
    );
    let stored = read_json(&server.generation_dir(&workflow_id).join("run.json"));
    assert_eq!(stored["result"][0]["url"], "file:0.png");

    // The summary reflects result metadata (never the url payload).
    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{workflow_id}/generate"))
            .await,
        200,
        json!({"generations": [{
            "id": "run",
            "status": "completed",
            "createdDate": iso,
            "completedDate": "2026-08-06T12:35:00.000Z",
            "generatedTime": "2.5s",
            "error": null,
            "resultCount": 1,
            "resultItems": [{
                "type": "image",
                "mimeType": "image/png",
                "size": 8,
                "nodeId": "3"
            }],
            "runRequested": true,
            "phase": "running",
            "podUrl": "https://pod.example:8188",
            "promptId": "abc-123",
            "startedDate": "2026-08-06T12:34:57.000Z",
            "attempts": 2
        }]}),
    )
    .await;

    // DELETE removes json + log + assets.
    expect_json(
        server
            .delete(&format!("{WORKFLOWS}/{workflow_id}/generate/run"))
            .await,
        200,
        json!({"success": true, "id": "run"}),
    )
    .await;
    assert!(
        !server
            .generation_dir(&workflow_id)
            .join("run.json")
            .exists()
    );
    assert!(!server.generation_dir(&workflow_id).join("run").exists());
    expect_error(
        server
            .get(&format!("{WORKFLOWS}/{workflow_id}/generate/run"))
            .await,
        404,
        "Generation 'run' not found",
    )
    .await;
    expect_error(
        server
            .delete(&format!("{WORKFLOWS}/{workflow_id}/generate/run"))
            .await,
        404,
        "Generation 'run' not found",
    )
    .await;
}

#[tokio::test]
async fn create_generation_prompt_fallback_names_and_collisions() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-create", clock).await;
    let iso = default_iso();
    let stamp = default_generation_stamp();

    let stored_document = json!({"nodes": [{"id": 9}], "extra": {"inputFields": ["9:x"]}});
    seed_workflow(
        server.root.path(),
        "wf-default",
        &workflow_meta(
            "wf-default",
            "Default",
            None,
            "2026-08-01T00:00:00.000Z",
            &[],
        ),
        &stored_document,
    );

    // No body at all: the stored workflow.json is snapshotted and the id is the
    // bare LOCAL timestamp.
    expect_json(
        server
            .client
            .post(server.url("/v1/comfy/workflows/wf-default/generate"))
            .send()
            .await
            .unwrap(),
        200,
        json!({"generation": {
            "id": stamp,
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": stored_document,
            "result": []
        }}),
    )
    .await;

    // A second same-clock default gets the `-01` collision suffix.
    expect_json(
        server
            .post_json("/v1/comfy/workflows/wf-default/generate", &json!({}))
            .await,
        200,
        json!({"generation": {
            "id": format!("{stamp}-01"),
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": stored_document,
            "result": []
        }}),
    )
    .await;

    // Array prompt falls back to the stored document; a string name is used.
    expect_json(
        server
            .post_json(
                "/v1/comfy/workflows/wf-default/generate",
                &json!({"prompt": [], "name": "arr"}),
            )
            .await,
        200,
        json!({"generation": {
            "id": "arr",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": stored_document,
            "result": []
        }}),
    )
    .await;

    // A custom object prompt + a name whose whitespace sanitizes to `_`.
    expect_json(
        server
            .post_json(
                "/v1/comfy/workflows/wf-default/generate",
                &json!({"prompt": {"custom": true}, "name": "my run"}),
            )
            .await,
        200,
        json!({"generation": {
            "id": "my_run",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {"custom": true},
            "result": []
        }}),
    )
    .await;

    // A non-string name is ignored (`typeof body.name === 'string'`).
    expect_json(
        server
            .post_json(
                "/v1/comfy/workflows/wf-default/generate",
                &json!({"name": 7, "prompt": {"p": 1}}),
            )
            .await,
        200,
        json!({"generation": {
            "id": format!("{stamp}-02"),
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {"p": 1},
            "result": []
        }}),
    )
    .await;

    // An invalid stored document is fatal only without a body prompt.
    seed_workflow(
        server.root.path(),
        "wf-corrupt",
        &workflow_meta(
            "wf-corrupt",
            "Corrupt",
            None,
            "2026-08-01T00:00:00.000Z",
            &[],
        ),
        &json!({"nodes": []}),
    );
    write_text(
        &server.workflow_dir("wf-corrupt").join("workflow.json"),
        "{corrupt",
    );
    expect_error(
        server
            .post_json("/v1/comfy/workflows/wf-corrupt/generate", &json!({}))
            .await,
        500,
        "Failed to read workflow.json",
    )
    .await;
    expect_json(
        server
            .post_json(
                "/v1/comfy/workflows/wf-corrupt/generate",
                &json!({"prompt": {"custom": true}, "name": "ok"}),
            )
            .await,
        200,
        json!({"generation": {
            "id": "ok",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {"custom": true},
            "result": []
        }}),
    )
    .await;

    // Missing workflow.json (and missing folder) is the origin's 404.
    expect_error(
        server
            .post_json("/v1/comfy/workflows/ghost/generate", &json!({}))
            .await,
        404,
        "Workflow 'ghost' not found",
    )
    .await;
    std::fs::create_dir_all(server.workflow_dir("wf-no-doc")).unwrap();
    write_json(
        &server.workflow_dir("wf-no-doc").join("meta.json"),
        &workflow_meta("wf-no-doc", "No Doc", None, "2026-08-01T00:00:00.000Z", &[]),
    );
    expect_error(
        server
            .post_json("/v1/comfy/workflows/wf-no-doc/generate", &json!({}))
            .await,
        404,
        "Workflow 'wf-no-doc' not found",
    )
    .await;
}

#[tokio::test]
async fn generation_missing_rows_and_invalid_ids() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-errors", clock).await;
    seed_generation_workflow(&server);

    // A missing generation folder is an empty list.
    expect_json(
        server.get("/v1/comfy/workflows/no-folder/generate").await,
        200,
        json!({"generations": []}),
    )
    .await;

    for path in [
        format!("{WORKFLOWS}/{WF}/generate/nope"),
        format!("{WORKFLOWS}/{WF}/generate/nope/log"),
        format!("{WORKFLOWS}/{WF}/generate/nope/result/0"),
    ] {
        expect_error(server.get(&path).await, 404, "Generation 'nope' not found").await;
    }
    expect_error(
        server
            .put_json(&format!("{WORKFLOWS}/{WF}/generate/nope"), &json!({}))
            .await,
        404,
        "Generation 'nope' not found",
    )
    .await;
    expect_error(
        server
            .delete(&format!("{WORKFLOWS}/{WF}/generate/nope"))
            .await,
        404,
        "Generation 'nope' not found",
    )
    .await;

    // Invalid path ids are storage-boundary 400s.
    for path in [
        format!("{WORKFLOWS}/{WF}/generate/bad%2Fid"),
        format!("{WORKFLOWS}/{WF}/generate/bad%2Fid/log"),
        format!("{WORKFLOWS}/{WF}/generate/bad%2Fid/result/0"),
    ] {
        expect_error(server.get(&path).await, 400, "invalid generation id").await;
    }
    expect_error(
        server
            .put_json(&format!("{WORKFLOWS}/{WF}/generate/bad%2Fid"), &json!({}))
            .await,
        400,
        "invalid generation id",
    )
    .await;
    expect_error(
        server
            .delete(&format!("{WORKFLOWS}/{WF}/generate/bad%2Fid"))
            .await,
        400,
        "invalid generation id",
    )
    .await;
    expect_error(
        server.get(&format!("{WORKFLOWS}/bad%2Fid/generate")).await,
        400,
        "invalid workflow id",
    )
    .await;

    // A present-but-non-array result is the origin's TypeError -> global 500.
    expect_error(
        server
            .put_json(
                &format!("{WORKFLOWS}/{WF}/generate/nope"),
                &json!({"result": null}),
            )
            .await,
        500,
        "Internal Server Error",
    )
    .await;
}

#[tokio::test]
async fn list_and_get_reconcile_restart_orphans_but_never_snapshots() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-reconcile", clock).await;
    let iso = default_iso();
    seed_generation_workflow(&server);

    let orphan = json!({
        "id": "orphan",
        "status": "processing",
        "createdDate": "2026-08-02T00:00:00.000Z",
        "completedDate": null,
        "generatedTime": null,
        "error": null,
        "prompt": {"nodes": []},
        "result": [],
        "runRequested": true,
        "phase": "running",
        "podUrl": "https://pod.example:8188",
        "attempts": 1
    });
    seed_generation(server.root.path(), WF, "orphan", &orphan);

    let snapshot = json!({
        "id": "snapshot",
        "status": "processing",
        "createdDate": "2026-08-01T00:00:00.000Z",
        "completedDate": null,
        "generatedTime": null,
        "error": null,
        "prompt": {},
        "result": []
    });
    seed_generation(server.root.path(), WF, "snapshot", &snapshot);

    // GET heals the orphan to the exact terminal failure shape.
    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{WF}/generate/orphan"))
            .await,
        200,
        json!({"generation": {
            "id": "orphan",
            "status": "failed",
            "createdDate": "2026-08-02T00:00:00.000Z",
            "completedDate": iso,
            "generatedTime": null,
            "error": SERVER_RESTARTED_RUN_ERROR,
            "prompt": {"nodes": []},
            "result": [],
            "runRequested": true,
            "phase": "failed",
            "podUrl": "https://pod.example:8188",
            "attempts": 1
        }}),
    )
    .await;

    // The heal persisted the patch and appended the log line.
    let stored = read_json(&server.generation_dir(WF).join("orphan.json"));
    assert_eq!(stored["status"], "failed");
    assert_eq!(stored["completedDate"], iso);
    assert_eq!(
        std::fs::read_to_string(server.generation_dir(WF).join("orphan.log")).unwrap(),
        format!("[{iso}] Generation FAILED: {SERVER_RESTARTED_RUN_ERROR}\n")
    );

    // The snapshot-only record is NEVER reconciled.
    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{WF}/generate/snapshot"))
            .await,
        200,
        json!({"generation": snapshot}),
    )
    .await;

    // The list applies the same heal and orders by createdDate desc.
    let list = server.get(&format!("{WORKFLOWS}/{WF}/generate")).await;
    let status = list.status().as_u16();
    let body: Value = list.json().await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(
        body,
        json!({"generations": [
            {
                "id": "orphan",
                "status": "failed",
                "createdDate": "2026-08-02T00:00:00.000Z",
                "completedDate": iso,
                "generatedTime": null,
                "error": SERVER_RESTARTED_RUN_ERROR,
                "resultCount": 0,
                "resultItems": [],
                "runRequested": true,
                "phase": "failed",
                "podUrl": "https://pod.example:8188",
                "attempts": 1
            },
            {
                "id": "snapshot",
                "status": "processing",
                "createdDate": "2026-08-01T00:00:00.000Z",
                "completedDate": null,
                "generatedTime": null,
                "error": null,
                "resultCount": 0,
                "resultItems": []
            }
        ]})
    );
}

#[tokio::test]
async fn log_endpoint_serves_stored_synthesized_and_large_trails() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-log", clock).await;
    let iso = default_iso();
    seed_generation_workflow(&server);

    let stored_log = "[2026-08-01T00:00:00.000Z] Generation started\n[2026-08-01T00:00:10.000Z] Generation FAILED\n";
    let mut failed = base_generation("stored-log", "failed");
    failed["completedDate"] = json!("2026-08-01T00:00:10.000Z");
    failed["generatedTime"] = json!("10.0s");
    failed["error"] = json!("KSampler exploded");
    seed_generation(server.root.path(), WF, "stored-log", &failed);
    write_text(
        &server.generation_dir(WF).join("stored-log.log"),
        stored_log,
    );

    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{WF}/generate/stored-log/log"))
            .await,
        200,
        json!({"log": stored_log}),
    )
    .await;

    // No .log file -> synthesized from the json, exact text.
    seed_generation(server.root.path(), WF, "synth-failed", &failed.clone());
    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{WF}/generate/synth-failed/log"))
            .await,
        200,
        json!({"log": "(no .log file recorded for this generation — trail synthesized from the generation json)\n\n\
             [2026-08-01T00:00:00.000Z] Generation created (status: pending)\n\
             [2026-08-01T00:00:10.000Z] Generation FAILED in 10.0s\n\
             Error: KSampler exploded"}),
    )
    .await;

    // Still-running generation -> a "current status" line from the store clock.
    let mut processing = base_generation("synth-processing", "processing");
    processing["createdDate"] = json!("2026-08-01T00:00:00.000Z");
    seed_generation(server.root.path(), WF, "synth-processing", &processing);
    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{WF}/generate/synth-processing/log"))
            .await,
        200,
        json!({"log": format!(
            "(no .log file recorded for this generation — trail synthesized from the generation json)\n\n\
             [2026-08-01T00:00:00.000Z] Generation created (status: pending)\n\
             [{iso}] Current status: processing (not finished)"
        )}),
    )
    .await;

    // Large logs are served in full (no response-size cap).
    let marker = "END-OF-LOG-MARKER";
    let filler = format!(
        "[2026-08-01T00:00:05.000Z] Event: progress {}\n",
        "x".repeat(200)
    );
    let mut big = String::new();
    while big.len() <= 512 * 1024 {
        big.push_str(&filler);
    }
    big.push_str(&format!(
        "[2026-08-01T00:00:10.000Z] Generation FAILED: boom {marker}\n"
    ));
    seed_generation(server.root.path(), WF, "big-log", &failed.clone());
    write_text(&server.generation_dir(WF).join("big-log.log"), &big);

    let response = server
        .get(&format!("{WORKFLOWS}/{WF}/generate/big-log/log"))
        .await;
    assert_eq!(response.status().as_u16(), 200);
    let body: Value = response.json().await.unwrap();
    let log = body["log"].as_str().unwrap();
    assert_eq!(log, big);
    assert!(log.contains(marker));
}

#[tokio::test]
async fn generation_create_touches_parent_modified_date() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-parent-touch", clock).await;
    seed_generation_workflow(&server);
    assert_eq!(
        read_json(&server.workflow_dir(WF).join("meta.json"))["modifiedDate"],
        "2026-08-01T00:00:00.000Z"
    );

    let create = server
        .post_json(
            &format!("{WORKFLOWS}/{WF}/generate"),
            &json!({"name": "touch", "prompt": {"nodes": []}}),
        )
        .await;
    assert_eq!(create.status().as_u16(), 200);
    assert_eq!(
        read_json(&server.workflow_dir(WF).join("meta.json"))["modifiedDate"],
        default_iso()
    );
    assert_eq!(
        read_json(&server.workflow_dir(WF).join("meta.json"))["name"],
        "Generation Workflow"
    );
}

#[tokio::test]
async fn patch_null_clears_members_unknown_members_are_ignored_and_empty_bodies_are_noops() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-patch-null", clock).await;
    seed_generation_workflow(&server);

    let entry = json!({
        "id": "clear",
        "status": "failed",
        "createdDate": "2026-08-01T00:00:00.000Z",
        "completedDate": "2026-08-02T00:00:00.000Z",
        "generatedTime": "5.0s",
        "error": "boom",
        "prompt": {"nodes": [{"id": 1}]},
        "result": [{
            "type": "image",
            "url": "file:0.png",
            "mimeType": "image/png",
            "size": 4,
            "nodeId": "2"
        }],
        "runRequested": true,
        "phase": "failed",
        "podUrl": "https://pod.example:8188",
        "promptId": "pid",
        "startedDate": "2026-08-02T00:00:01.000Z",
        "attempts": 3
    });
    seed_generation(server.root.path(), WF, "clear", &entry);
    let cleared = json!({
        "id": "clear",
        "status": "failed",
        "createdDate": "2026-08-01T00:00:00.000Z",
        "completedDate": null,
        "generatedTime": null,
        "error": null,
        "prompt": {"nodes": [{"id": 1}]},
        "result": [{
            "type": "image",
            "url": "file:0.png",
            "mimeType": "image/png",
            "size": 4,
            "nodeId": "2"
        }],
        "podUrl": "https://pod.example:8188",
        "promptId": "pid",
        "startedDate": "2026-08-02T00:00:01.000Z"
    });

    // Explicit null clears every nullable member; null on the non-nullable run
    // members removes them from the response (their read semantics); unknown
    // members are ignored by the origin's spread.
    expect_json(
        server
            .put_json(
                &format!("{WORKFLOWS}/{WF}/generate/clear"),
                &json!({
                    "completedDate": null,
                    "generatedTime": null,
                    "error": null,
                    "phase": null,
                    "attempts": null,
                    "runRequested": null,
                    "unknown": "ignored"
                }),
            )
            .await,
        200,
        json!({"generation": cleared}),
    )
    .await;

    // A malformed JSON body is `{}`; the PUT still rewrites and returns the
    // unchanged entry (patchGenerationFile with an empty patch).
    expect_json(
        server
            .send_raw(
                reqwest::Method::PUT,
                &format!("{WORKFLOWS}/{WF}/generate/clear"),
                "application/json",
                b"{not json".to_vec(),
            )
            .await,
        200,
        json!({"generation": cleared}),
    )
    .await;

    // An explicit empty result array replaces the stored results.
    let mut emptied = cleared.clone();
    emptied["status"] = json!("completed");
    emptied["result"] = json!([]);
    expect_json(
        server
            .put_json(
                &format!("{WORKFLOWS}/{WF}/generate/clear"),
                &json!({"status": "completed", "result": []}),
            )
            .await,
        200,
        json!({"generation": emptied}),
    )
    .await;
}

#[tokio::test]
async fn title_put_persists_and_projects_into_get_and_list_while_other_patches_preserve_it() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-title", clock).await;
    seed_generation_workflow(&server);
    let iso = default_iso();

    // CREATE keeps its established `name` semantics: the name selects the
    // generation id and never seeds the display title.
    expect_json(
        server
            .post_json(
                &format!("{WORKFLOWS}/{WF}/generate"),
                &json!({"name": "titled-run", "prompt": {"nodes": []}}),
            )
            .await,
        200,
        json!({"generation": {
            "id": "titled-run",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {"nodes": []},
            "result": []
        }}),
    )
    .await;

    // A historic record with no `title` member deserializes fine and keeps its
    // historical shape in reads.
    seed_generation(
        server.root.path(),
        WF,
        "historic",
        &base_generation("historic", "completed"),
    );

    let titled = json!({
        "id": "titled-run",
        "title": "Sunset over the lake",
        "status": "pending",
        "createdDate": iso,
        "completedDate": null,
        "generatedTime": null,
        "error": null,
        "prompt": {"nodes": []},
        "result": []
    });

    // PUT {title} persists the nonblank title and returns the updated entry;
    // the id is unchanged, so the record file stays `titled-run.json`.
    expect_json(
        server
            .put_json(
                &format!("{WORKFLOWS}/{WF}/generate/titled-run"),
                &json!({"title": "Sunset over the lake"}),
            )
            .await,
        200,
        json!({"generation": titled}),
    )
    .await;
    assert!(server.generation_dir(WF).join("titled-run.json").exists());
    assert_eq!(
        read_json(&server.generation_dir(WF).join("titled-run.json"))["title"],
        "Sunset over the lake"
    );
    assert_eq!(
        read_json(&server.generation_dir(WF).join("titled-run.json"))["id"],
        "titled-run"
    );

    // A later title PUT replaces the stored title.
    let retitled = json!({
        "id": "titled-run",
        "title": "Second title",
        "status": "pending",
        "createdDate": iso,
        "completedDate": null,
        "generatedTime": null,
        "error": null,
        "prompt": {"nodes": []},
        "result": []
    });
    expect_json(
        server
            .put_json(
                &format!("{WORKFLOWS}/{WF}/generate/titled-run"),
                &json!({"title": "Second title"}),
            )
            .await,
        200,
        json!({"generation": retitled}),
    )
    .await;

    // A patch WITHOUT title (plus a non-string title outside the contract, which
    // the origin-shaped builder ignores) still patches the other members and
    // never erases the title.
    let mut patched = retitled.clone();
    patched["status"] = json!("processing");
    expect_json(
        server
            .put_json(
                &format!("{WORKFLOWS}/{WF}/generate/titled-run"),
                &json!({"status": "processing", "title": 42}),
            )
            .await,
        200,
        json!({"generation": patched}),
    )
    .await;

    // GET and the list summary both project the persisted title; the historic
    // record still omits the member entirely.
    expect_json(
        server
            .get(&format!("{WORKFLOWS}/{WF}/generate/titled-run"))
            .await,
        200,
        json!({"generation": patched}),
    )
    .await;
    expect_json(
        server.get(&format!("{WORKFLOWS}/{WF}/generate")).await,
        200,
        json!({"generations": [
            {
                "id": "titled-run",
                "title": "Second title",
                "status": "processing",
                "createdDate": iso,
                "completedDate": null,
                "generatedTime": null,
                "error": null,
                "resultCount": 0,
                "resultItems": []
            },
            {
                "id": "historic",
                "status": "completed",
                "createdDate": "2026-08-01T00:00:00.000Z",
                "completedDate": null,
                "generatedTime": null,
                "error": null,
                "resultCount": 0,
                "resultItems": []
            }
        ]}),
    )
    .await;
    assert!(
        read_json(&server.generation_dir(WF).join("historic.json"))
            .get("title")
            .is_none()
    );

    // An explicit null clears the title (the patch contract's clear member); the
    // stored json returns to the historical no-title shape and the id is still
    // the storage key.
    let mut cleared = patched.clone();
    cleared.as_object_mut().unwrap().remove("title");
    expect_json(
        server
            .put_json(
                &format!("{WORKFLOWS}/{WF}/generate/titled-run"),
                &json!({"title": null}),
            )
            .await,
        200,
        json!({"generation": cleared}),
    )
    .await;
    let stored = read_json(&server.generation_dir(WF).join("titled-run.json"));
    assert!(stored.get("title").is_none());
    assert_eq!(stored["id"], "titled-run");
}

#[tokio::test]
async fn large_inline_result_payloads_are_accepted_and_persisted() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-large-result", clock).await;
    seed_generation_workflow(&server);

    let create = server
        .post_json(
            &format!("{WORKFLOWS}/{WF}/generate"),
            &json!({"name": "large", "prompt": {"nodes": []}}),
        )
        .await;
    assert_eq!(create.status().as_u16(), 200);

    // 3 MiB of bytes -> ~4 MiB base64, deliberately above Axum's 2 MiB default.
    let bytes = vec![0xAB_u8; 3 * 1024 * 1024];
    let data_url = format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(&bytes)
    );
    let body = json!({
        "status": "completed",
        "result": [{
            "type": "image",
            "url": data_url,
            "mimeType": "image/png",
            "nodeId": "3"
        }]
    });
    let put = server
        .put_json(&format!("{WORKFLOWS}/{WF}/generate/large"), &body)
        .await;
    assert_eq!(put.status().as_u16(), 200);
    let response: Value = put.json().await.unwrap();
    assert_eq!(response["generation"]["result"][0]["url"], "file:0.png");
    assert_eq!(
        response["generation"]["result"][0]["size"],
        3 * 1024 * 1024_u64
    );
    let asset = server.generation_dir(WF).join("large").join("0.png");
    assert_eq!(
        std::fs::metadata(&asset).unwrap().len(),
        3 * 1024 * 1024_u64
    );
    // The stored json holds only the reference, never the base64 payload.
    let stored = std::fs::read_to_string(server.generation_dir(WF).join("large.json")).unwrap();
    assert!(stored.contains("file:0.png"));
    assert!(!stored.contains("base64"));
}

#[tokio::test]
async fn get_and_list_migrate_legacy_inline_results_through_the_store() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("generation-migration", clock).await;
    seed_generation_workflow(&server);

    let bytes = b"MIGRATED";
    let data_url = format!(
        "data:image/png;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(bytes)
    );
    let legacy = json!({
        "id": "legacy",
        "status": "completed",
        "createdDate": "2026-08-01T00:00:00.000Z",
        "completedDate": "2026-08-01T00:00:10.000Z",
        "generatedTime": "10.0s",
        "error": null,
        "prompt": {},
        "result": [{
            "type": "image",
            "url": data_url,
            "mimeType": "image/png",
            "size": 8,
            "nodeId": "3"
        }]
    });
    seed_generation(server.root.path(), WF, "legacy", &legacy);

    // GET one heals the payload: the response/hard drive carry only `file:`.
    let get = server
        .get(&format!("{WORKFLOWS}/{WF}/generate/legacy"))
        .await;
    let status = get.status().as_u16();
    let body: Value = get.json().await.unwrap();
    assert_eq!(status, 200);
    assert_eq!(body["generation"]["result"][0]["url"], "file:0.png");
    assert_eq!(body["generation"]["result"][0]["mimeType"], "image/png");
    assert_eq!(body["generation"]["result"][0]["size"], 8);
    assert_eq!(
        std::fs::read(server.generation_dir(WF).join("legacy").join("0.png")).unwrap(),
        bytes
    );

    // The list sweep performs the same heal for a second legacy record.
    let second = json!({
        "id": "legacy-list",
        "status": "completed",
        "createdDate": "2026-08-02T00:00:00.000Z",
        "completedDate": "2026-08-02T00:00:10.000Z",
        "generatedTime": "10.0s",
        "error": null,
        "prompt": {},
        "result": [{
            "type": "image",
            "url": format!(
                "data:image/png;base64,{}",
                base64::engine::general_purpose::STANDARD.encode(b"SECOND!!")
            ),
            "mimeType": "image/png",
            "size": 8,
            "nodeId": "4"
        }]
    });
    seed_generation(server.root.path(), WF, "legacy-list", &second);
    let list = server.get(&format!("{WORKFLOWS}/{WF}/generate")).await;
    let status = list.status().as_u16();
    let body: Value = list.json().await.unwrap();
    assert_eq!(status, 200);
    let summaries = body["generations"].as_array().unwrap();
    assert_eq!(summaries.len(), 2);
    assert_eq!(
        summaries[0],
        json!({
            "id": "legacy-list",
            "status": "completed",
            "createdDate": "2026-08-02T00:00:00.000Z",
            "completedDate": "2026-08-02T00:00:10.000Z",
            "generatedTime": "10.0s",
            "error": null,
            "resultCount": 1,
            "resultItems": [{
                "type": "image",
                "mimeType": "image/png",
                "size": 8,
                "nodeId": "4"
            }]
        })
    );
    assert_eq!(
        std::fs::read(server.generation_dir(WF).join("legacy-list").join("0.png")).unwrap(),
        b"SECOND!!"
    );
    let rewritten = read_json(&server.generation_dir(WF).join("legacy-list.json"));
    assert_eq!(rewritten["result"][0]["url"], "file:0.png");
}
