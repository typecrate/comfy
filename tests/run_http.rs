//! Real-socket HTTP tests for `POST /v1/comfy/workflows/{id}/run`.
//!
//! Production code under test: `run_http`'s router/handler, T11's run
//! orchestrator, T8's placement/socket/submission and T10's tracker through the
//! production adapter. The pod is a local Axum + websocket fake.

mod http13_support;

use std::time::{Duration, Instant};

use serde_json::{Value, json};

use http13_support::{
    FakePod, FakeReply, TestServer, api_prompt, cloud_clock, connect_pod, fast_timings, now_iso,
    read_generation, seed_workflow, wait_until_async,
};
use typecrate_comfy::cloud::{CloudTimings, PodRegistry, PodRegistryOptions, SpawnerRegistry};
use typecrate_comfy::run_http::run_router;

const WORKFLOW_ID: &str = "wf-run";
const RUN_ID: &str = "20260806-123456";

fn registry(timings: CloudTimings) -> PodRegistry {
    PodRegistry::with_options(PodRegistryOptions {
        spawners: SpawnerRegistry::default(),
        timings,
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    })
}

async fn start_run(registry: PodRegistry) -> TestServer {
    TestServer::start("run-http", run_router, registry).await
}

/// The 202 generation entry for one run id under the suite's fixed clock/prompt.
fn pending_run_record_for(id: &str) -> Value {
    json!({
        "id": id,
        "status": "pending",
        "createdDate": now_iso(),
        "completedDate": null,
        "generatedTime": null,
        "error": null,
        "prompt": api_prompt(),
        "result": [],
        "runRequested": true,
        "phase": "preparing",
    })
}

/// The standard suite run (`RUN_ID`) as its 202 generation entry.
fn pending_run_record() -> Value {
    pending_run_record_for(RUN_ID)
}

// ---------------------------------------------------------------------------
// Accepted run -> real background success
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_run_answers_202_then_tracks_to_a_real_completed_state() {
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "run-p1", "number": 1, "node_errors": {}}),
    });
    let registry = registry(fast_timings());
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_run(registry).await;
    seed_workflow(server.root.path(), WORKFLOW_ID, &api_prompt());

    let response = server
        .post_json_with_auth(
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"),
            &json!({"podUrl": fake.pod_url(), "prompt": api_prompt()}),
            "Bearer run-token",
        )
        .await;
    assert_eq!(response.status(), 202);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"generation": pending_run_record()})
    );
    assert!(server.service.is_run_active(WORKFLOW_ID, RUN_ID));

    // The background job submitted on the registered shared socket and
    // forwarded the request's Authorization plus the run recovery ids.
    wait_until_async(|| async { !fake.prompt_requests().is_empty() }).await;
    let captured = fake.prompt_requests();
    assert_eq!(captured.len(), 1);
    assert_eq!(
        captured[0].authorization.as_deref(),
        Some("Bearer run-token")
    );
    let client_id = fake.ws_client_ids()[0].clone();
    assert_eq!(
        captured[0].body,
        json!({
            "prompt": api_prompt(),
            "extra_data": {
                "workflow_id": WORKFLOW_ID,
                "generation_id": RUN_ID,
            },
            "client_id": client_id,
        })
    );

    fake.send_text(json!({
        "type": "execution_success",
        "data": {"prompt_id": "run-p1"},
    }));

    wait_until_async(|| async {
        read_generation(server.root.path(), WORKFLOW_ID, RUN_ID)["status"] == "completed"
    })
    .await;
    assert_eq!(
        read_generation(server.root.path(), WORKFLOW_ID, RUN_ID),
        json!({
            "id": RUN_ID,
            "status": "completed",
            "createdDate": now_iso(),
            "completedDate": now_iso(),
            "generatedTime": "0.0s",
            "error": null,
            "prompt": api_prompt(),
            "result": [],
            "runRequested": true,
            "phase": "completed",
            "podUrl": fake.pod_url(),
            "promptId": "run-p1",
            "startedDate": now_iso(),
            "attempts": 1,
        })
    );
    wait_until_async(|| async { !server.service.is_run_active(WORKFLOW_ID, RUN_ID) }).await;
}

// ---------------------------------------------------------------------------
// Immediate 202 while placement is blocked; later failure is persisted
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_answers_202_before_a_blocked_placement_and_persists_the_later_failure() {
    let fake = FakePod::start().await;
    // The handshake never succeeds quickly (the server sleeps before the
    // upgrade and then refuses); placement stays blocked for the full connect
    // budget while the HTTP response must already be gone.
    fake.set_ws_delay_ms(1_200);
    fake.set_refuse_ws(true);
    let registry = registry(fast_timings());
    let server = start_run(registry.clone()).await;
    seed_workflow(server.root.path(), WORKFLOW_ID, &api_prompt());

    let started = Instant::now();
    let response = server
        .post_json(
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"),
            &json!({"podUrl": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 202);
    assert!(
        started.elapsed() < Duration::from_millis(1_000),
        "the 202 must not await placement (took {:?})",
        started.elapsed()
    );
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"generation": pending_run_record()})
    );

    wait_until_async(|| async {
        read_generation(server.root.path(), WORKFLOW_ID, RUN_ID)["status"] == "failed"
    })
    .await;
    let record = read_generation(server.root.path(), WORKFLOW_ID, RUN_ID);
    assert_eq!(record["phase"], "failed");
    assert_eq!(
        record["error"],
        "Pod refused the direct ComfyUI websocket: Timed out connecting to ComfyUI websocket"
    );
    assert_eq!(record["completedDate"], now_iso());
    assert_eq!(record["result"], json!([]));
    assert_eq!(record["generatedTime"], Value::Null);
    assert!(registry.list().is_empty());
    assert!(!server.service.is_run_active(WORKFLOW_ID, RUN_ID));
}

// ---------------------------------------------------------------------------
// Background pod rejection
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_still_answers_202_then_persists_a_pod_rejection() {
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 400,
        body: json!({"error": "Prompt has no outputs", "node_errors": {}}),
    });
    let registry = registry(fast_timings());
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_run(registry).await;
    seed_workflow(server.root.path(), WORKFLOW_ID, &api_prompt());

    let response = server
        .post_json(
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"),
            &json!({"podUrl": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 202);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"generation": pending_run_record()})
    );

    wait_until_async(|| async {
        read_generation(server.root.path(), WORKFLOW_ID, RUN_ID)["status"] == "failed"
    })
    .await;
    assert_eq!(
        read_generation(server.root.path(), WORKFLOW_ID, RUN_ID),
        json!({
            "id": RUN_ID,
            "status": "failed",
            "createdDate": now_iso(),
            "completedDate": now_iso(),
            "generatedTime": null,
            "error": "Prompt has no outputs",
            "prompt": api_prompt(),
            "result": [],
            "runRequested": true,
            "phase": "failed",
            "attempts": 1,
        })
    );
    assert!(!server.service.is_run_active(WORKFLOW_ID, RUN_ID));
}

// ---------------------------------------------------------------------------
// Background validation failure carried by a 2xx ack (`node_errors`)
// ---------------------------------------------------------------------------

/// A 2xx `POST /prompt` whose `node_errors` object is nonempty is a validation
/// failure: no execution event will ever arrive. The shared submission path
/// must release the pending count without creating a queue entry, still hand
/// the real tracker the original prompt id + node_errors, and persist the
/// failure - while `/run` keeps its 202 shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_with_node_errors_ack_fails_fast_and_leaves_the_pod_queue_empty() {
    let fake = FakePod::start().await;
    let node_errors = json!({"3": {"errors": ["value not in list"]}});
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({
            "prompt_id": "bad-run",
            "number": 2,
            "node_errors": node_errors.clone(),
        }),
    });
    let registry = registry(fast_timings());
    let connection = connect_pod(&registry, &fake).await;
    let server = start_run(registry).await;
    seed_workflow(server.root.path(), WORKFLOW_ID, &api_prompt());

    let response = server
        .post_json(
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"),
            &json!({"podUrl": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 202);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"generation": pending_run_record()})
    );

    wait_until_async(|| async {
        read_generation(server.root.path(), WORKFLOW_ID, RUN_ID)["status"] == "failed"
    })
    .await;
    assert_eq!(
        read_generation(server.root.path(), WORKFLOW_ID, RUN_ID),
        json!({
            "id": RUN_ID,
            "status": "failed",
            "createdDate": now_iso(),
            "completedDate": now_iso(),
            "generatedTime": "0.0s",
            "error": "Prompt validation failed: {\"3\":{\"errors\":[\"value not in list\"]}}",
            "prompt": api_prompt(),
            "result": [],
            "runRequested": true,
            "phase": "failed",
            "podUrl": fake.pod_url(),
            "promptId": "bad-run",
            "startedDate": now_iso(),
            "attempts": 1,
        })
    );
    assert!(!server.service.is_run_active(WORKFLOW_ID, RUN_ID));

    // No queue entry and no pending count: GET /v1/comfy/cloud would report
    // prompts 0, so the idle timer can arm on an otherwise empty pod.
    let snapshot = connection.snapshot().expect("pod still connected");
    assert_eq!(snapshot.prompts, 0);
    assert!(snapshot.queue.is_empty());
    let pods = server.service.pods().list();
    assert_eq!(pods.len(), 1);
    assert_eq!(pods[0].prompts, 0);
    assert!(pods[0].queue.is_empty());
}

/// The `/run` body parser uses the same registrar gate as the workflow
/// endpoints: absent/non-JSON content types are `{}`. `text/plain` JSON must
/// therefore take the empty-body validation path (no `placement` => 202), while
/// the same bytes as application/json are parsed and rejected.
#[tokio::test]
async fn run_body_is_only_parsed_for_json_content_types() {
    let server = start_run(registry(fast_timings())).await;
    seed_workflow(server.root.path(), WORKFLOW_ID, &api_prompt());

    let text = server
        .client
        .post(server.url(&format!("/v1/comfy/workflows/{WORKFLOW_ID}/run")))
        .header("content-type", "text/plain")
        .body(r#"{"placement":"bogus"}"#)
        .send()
        .await
        .expect("text/plain request reaches the server");
    assert_eq!(text.status(), 202);
    assert_eq!(
        text.json::<Value>().await.unwrap(),
        json!({"generation": pending_run_record()})
    );

    let parsed = server
        .post_json(
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"),
            &json!({"placement": "bogus"}),
        )
        .await;
    assert_eq!(parsed.status(), 400);
    assert_eq!(
        parsed.json::<Value>().await.unwrap(),
        json!({
            "error": "Invalid placement: bogus",
            "allowed_placements": ["auto", "new", "reuse"],
        })
    );
}

// ---------------------------------------------------------------------------
// Run-request naming: JSON `namePrefix` over the real route
// ---------------------------------------------------------------------------

/// The public field is exactly `namePrefix` (camelCase) and the real router
/// forwards it into the store's `<sanitized prefix>_<stamp>` id base. The
/// seeded workflow's meta.json has NO display name, so a `Default_` id can only
/// come from the request body: the suite's pinned local clock yields
/// `Default_20260806-123456` instead of the bare `20260806-123456` fallback.
#[tokio::test]
async fn run_forwards_the_name_prefix_field_into_the_generation_id() {
    let server = start_run(registry(fast_timings())).await;
    seed_workflow(server.root.path(), WORKFLOW_ID, &api_prompt());

    let response = server
        .post_json(
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"),
            &json!({"prompt": api_prompt(), "namePrefix": "Default"}),
        )
        .await;
    assert_eq!(response.status(), 202);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"generation": pending_run_record_for("Default_20260806-123456")})
    );

    // The prefixed id is the durable record's id. Only the id is asserted here:
    // the detached background job may already have moved the record to its
    // no-pod placement failure, and the id itself never changes.
    assert_eq!(
        read_generation(server.root.path(), WORKFLOW_ID, "Default_20260806-123456")["id"],
        "Default_20260806-123456"
    );
}

// ---------------------------------------------------------------------------
// Synchronous validation + method table
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_relays_validation_status_bodies_and_rejects_other_methods() {
    let server = start_run(registry(fast_timings())).await;
    seed_workflow(server.root.path(), WORKFLOW_ID, &api_prompt());

    let response = server
        .post_json(
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"),
            &json!({"placement": "nope"}),
        )
        .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "error": "Invalid placement: nope",
            "allowed_placements": ["auto", "new", "reuse"],
        })
    );

    let response = server
        .post_json(
            "/v1/comfy/workflows/missing/run",
            &json!({"prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 404);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "Workflow 'missing' not found"})
    );

    let response = server
        .get(&format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"))
        .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "handler not found"})
    );
}
