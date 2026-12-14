// POST /v1/comfy/workflows/{id}/run - validation, document resolution, naming
// and the durable 202 record.
//
// Covers the origin's exact validation order/copy (`workflow-run.ts:198-367`),
// prompt source precedence (source generation verbatim > body prompt > stored
// workflow.json with server-side preference resolution), server-side naming
// (`<workflow name>_<timestamp>` fallback, request `namePrefix`, explicit
// names, collision suffixes) and the durable -> registered -> meta-touch window
// including both failure cleanups.
//
// WIRING NOTE (T11): this target compiles once `src/lib.rs` gains the
// integration exports `pub mod cloud;` and `pub mod run;` (owned by the
// integrator, not T11). Until then run it through the isolated path-import
// harness at Temp/typecrate-comfy-t11/harness, whose lib target is named
// `typecrate_comfy` so this file is used verbatim:
//   cd Temp/typecrate-comfy-t11/harness && cargo test --test run_validation

mod run_support;

use std::sync::Arc;

use serde_json::{Value, json};
use typecrate_comfy::run::{RunError, RunService};
use typecrate_comfy::store::ComfyStore;

use run_support::*;

const WORKFLOW_ID: &str = "wf-run";
const DOCUMENT: &str = "{\"nodes\":[]}";

fn document() -> Value {
    serde_json::from_str(DOCUMENT).expect("document json")
}

/// A service over the fixture store with an empty spawner registry.
fn service(fixture: &Fixture) -> RunService {
    RunService::new(fixture.store(), registry())
}

/// Seed the standard workflow (display name with a space, proving sanitizing).
fn seed(fixture: &Fixture) {
    seed_workflow(
        &fixture.root,
        WORKFLOW_ID,
        &document(),
        Some("Orchestrator workflow"),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_placement_body_is_exact() {
    let fixture = Fixture::new();
    seed(&fixture);
    let service = service(&fixture);

    let error = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "placement": "sometimes" }),
        )
        .await
        .expect_err("invalid placement must fail");

    assert_eq!(
        error,
        RunError::new(
            400,
            json!({
                "error": "Invalid placement: sometimes",
                "allowed_placements": ["auto", "new", "reuse"],
            }),
        )
    );
    // Nothing durable was written.
    assert!(
        !fixture
            .workflow_dir(WORKFLOW_ID)
            .join("generation")
            .exists()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placement_new_without_gpu_lists_the_configured_gpus() {
    let fixture = Fixture::new();
    seed(&fixture);
    let pods = registry_with(
        fast_timings(),
        spawner_chain(
            "4090",
            &[
                ("lancer", "http://127.0.0.1:9/spawn-a".to_string()),
                ("backup", "http://127.0.0.1:9/spawn-b".to_string()),
            ],
        ),
    );
    let service = RunService::new(fixture.store(), pods);

    let error = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "placement": "new" }),
        )
        .await
        .expect_err("placement:new without a GPU must fail synchronously");

    assert_eq!(
        error,
        RunError::new(
            400,
            json!({
                "error": "Missing gpu — specify which GPU to spawn the pod on",
                "available_gpus": ["4090"],
            }),
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placement_new_without_gpu_is_allowed_with_an_operator_spawner_override() {
    let fixture = Fixture::new();
    seed(&fixture);
    let service =
        service(&fixture).with_spawner_override(Some("http://127.0.0.1:9/spawn".to_string()));

    let created = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "placement": "new" }),
        )
        .await
        .expect("an operator spawner override makes placement:new GPU-free");

    assert_eq!(
        created.response_json(),
        json!({ "generation": run_record(&created.generation.id, &document()) })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn validation_copy_and_order_are_origin_exact() {
    let fixture = Fixture::new();
    seed(&fixture);
    let service = service(&fixture);

    // Each body triggers exactly ONE failure; together they pin the order
    // (placement > profile > gpu > podUrl > sourceGenerationId > prompt >
    // new-without-gpu > workflow existence > source existence > stored parse).
    let cases: Vec<(Value, RunError)> = vec![
        (
            // placement wins over an invalid profile AND a non-object prompt.
            json!({ "placement": "nope", "profile": "../x", "prompt": [] }),
            RunError::new(
                400,
                json!({
                    "error": "Invalid placement: nope",
                    "allowed_placements": ["auto", "new", "reuse"],
                }),
            ),
        ),
        (
            json!({ "profile": "../default", "gpu": 5 }),
            RunError::message(400, "Invalid preference profile: ../default"),
        ),
        (
            json!({ "profile": 42, "gpu": 5 }),
            RunError::message(400, "Invalid preference profile: 42"),
        ),
        (
            json!({ "profile": true, "gpu": 5 }),
            RunError::message(400, "Invalid preference profile: true"),
        ),
        (
            json!({ "gpu": 5, "podUrl": "not a url" }),
            RunError::message(400, "gpu must be a string"),
        ),
        (
            json!({ "gpu": null }),
            RunError::message(400, "gpu must be a string"),
        ),
        (
            json!({ "podUrl": "not a url", "sourceGenerationId": "" }),
            RunError::message(400, "Invalid podUrl: not a url"),
        ),
        (
            json!({ "podUrl": "", "sourceGenerationId": "" }),
            RunError::message(400, "podUrl must be a non-empty string"),
        ),
        (
            json!({ "podUrl": "   " }),
            RunError::message(400, "podUrl must be a non-empty string"),
        ),
        (
            json!({ "podUrl": 5 }),
            RunError::message(400, "podUrl must be a non-empty string"),
        ),
        (
            json!({ "sourceGenerationId": "", "prompt": [] }),
            RunError::message(400, "sourceGenerationId must be a non-empty string"),
        ),
        (
            json!({ "sourceGenerationId": null }),
            RunError::message(400, "sourceGenerationId must be a non-empty string"),
        ),
        (
            json!({ "prompt": [] }),
            RunError::message(400, "prompt must be an object"),
        ),
        (
            json!({ "prompt": null }),
            RunError::message(400, "prompt must be an object"),
        ),
        (
            json!({ "prompt": "document" }),
            RunError::message(400, "prompt must be an object"),
        ),
        (
            // `new` without a GPU is checked before the workflow probe.
            json!({ "prompt": document(), "placement": "new" }),
            RunError::new(
                400,
                json!({
                    "error": "Missing gpu — specify which GPU to spawn the pod on",
                    "available_gpus": [],
                }),
            ),
        ),
        (
            json!({ "sourceGenerationId": "missing" }),
            RunError::message(404, "Generation 'missing' not found"),
        ),
    ];

    for (request, expected) in cases {
        let error = service
            .start_run(WORKFLOW_ID, &request)
            .await
            .expect_err("request must be rejected");
        assert_eq!(
            error,
            expected,
            "request {request} produced {}",
            pretty(&error.body)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn id_and_workflow_existence_errors_are_first_and_exact() {
    let fixture = Fixture::new();
    seed(&fixture);
    let service = service(&fixture);

    assert_eq!(
        service.start_run("", &json!({})).await.expect_err("no id"),
        RunError::message(400, "id is required")
    );
    assert_eq!(
        service
            .start_run("missing-workflow", &json!({ "prompt": document() }))
            .await
            .expect_err("missing workflow"),
        RunError::message(404, "Workflow 'missing-workflow' not found")
    );
    // A path-traversal id is refused at the storage boundary and reported as
    // the same "not found" (the origin would have probed a joined path).
    assert_eq!(
        service
            .start_run("../escape", &json!({ "prompt": document() }))
            .await
            .expect_err("unsafe id"),
        RunError::message(404, "Workflow '../escape' not found")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_project_root_is_the_historical_500() {
    let store = Arc::new(ComfyStore::with_clock(
        std::path::PathBuf::new(),
        Arc::new(fixed_clock()),
    ));
    let service = RunService::new(store, registry());

    assert_eq!(
        service
            .start_run(WORKFLOW_ID, &json!({ "prompt": document() }))
            .await
            .expect_err("no root"),
        RunError::message(500, "Server misconfigured: missing project root")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn body_prompt_resolves_the_default_profile_preferences() {
    let fixture = Fixture::new();
    seed(&fixture);
    seed_preferences(
        &fixture.root,
        "default",
        &json!({ "name": { "current": "Ada" } }),
    );
    let service = service(&fixture);

    let created = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": { "text": "Hello {{name}}" }, "name": "resolved" }),
        )
        .await
        .expect("valid run");

    assert_eq!(
        created.response_json(),
        json!({ "generation": run_record("resolved", &json!({ "text": "Hello Ada" })) })
    );
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "resolved"),
        run_record("resolved", &json!({ "text": "Hello Ada" }))
    );
    // The parent workflow was marked recently used with the captured clock.
    assert_eq!(
        read_meta(&fixture.root, WORKFLOW_ID)["modifiedDate"],
        json!(now_iso())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn blank_or_null_profile_selects_the_default_document() {
    let fixture = Fixture::new();
    seed(&fixture);
    seed_preferences(
        &fixture.root,
        "default",
        &json!({ "name": { "current": "Ada" } }),
    );
    seed_preferences(
        &fixture.root,
        "alt",
        &json!({ "name": { "current": "Grace" } }),
    );
    let service = service(&fixture);

    for (profile, expected) in [
        (Value::Null, "Hello Ada"),
        (json!("   "), "Hello Ada"),
        (json!(" alt "), "Hello Grace"),
    ] {
        let id = format!("profile-{}", expected.replace(' ', "-"));
        let created = service
            .start_run(
                WORKFLOW_ID,
                &json!({
                    "prompt": { "text": "Hello {{name}}" },
                    "profile": profile,
                    "name": id,
                }),
            )
            .await
            .expect("valid run");
        assert_eq!(
            Value::Object(created.generation.prompt),
            json!({ "text": expected })
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn source_generation_prompt_wins_verbatim_without_a_preference_pass() {
    let fixture = Fixture::new();
    seed(&fixture);
    seed_preferences(
        &fixture.root,
        "default",
        &json!({ "name": { "current": "Ada" } }),
    );
    seed_run_generation(
        &fixture.root,
        WORKFLOW_ID,
        "source-gen",
        &json!({ "text": "{{name}}" }),
    );
    let service = service(&fixture);

    // The body prompt is invalid as a prompt AND would resolve differently:
    // the source prompt must be used verbatim and the body prompt ignored.
    let created = service
        .start_run(
            WORKFLOW_ID,
            &json!({
                "sourceGenerationId": "source-gen",
                "prompt": ["ignored"],
                "name": "rerun",
            }),
        )
        .await
        .expect("rerun from a source generation");

    assert_eq!(
        created.response_json(),
        json!({ "generation": run_record("rerun", &json!({ "text": "{{name}}" })) })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stored_workflow_json_is_the_fallback_and_resolves_preferences() {
    let fixture = Fixture::new();
    seed_workflow(
        &fixture.root,
        WORKFLOW_ID,
        &json!({ "text": "stored {{name}}" }),
        Some("Stored workflow"),
    );
    seed_preferences(
        &fixture.root,
        "default",
        &json!({ "name": { "current": "Ada" } }),
    );
    let service = service(&fixture);

    let created = service
        .start_run(WORKFLOW_ID, &json!({ "name": "stored-run" }))
        .await
        .expect("stored fallback");

    assert_eq!(
        created.response_json(),
        json!({
            "generation": run_record("stored-run", &json!({ "text": "stored Ada" })),
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn corrupt_stored_workflow_json_is_the_historical_500() {
    let fixture = Fixture::new();
    seed(&fixture);
    std::fs::write(
        fixture.workflow_dir(WORKFLOW_ID).join("workflow.json"),
        b"not json",
    )
    .expect("corrupt workflow");
    let service = service(&fixture);

    assert_eq!(
        service
            .start_run(WORKFLOW_ID, &json!({}))
            .await
            .expect_err("corrupt document"),
        RunError::message(500, "Failed to read workflow.json")
    );

    // A non-object document is refused rather than stored: the record model's
    // prompt is always an object (documented narrowing).
    std::fs::write(
        fixture.workflow_dir(WORKFLOW_ID).join("workflow.json"),
        b"[1,2,3]",
    )
    .expect("array workflow");
    assert_eq!(
        service
            .start_run(WORKFLOW_ID, &json!({}))
            .await
            .expect_err("non-object document"),
        RunError::message(500, "Failed to read workflow.json")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unnamed_runs_use_the_workflow_display_name_plus_local_timestamp() {
    let fixture = Fixture::new();
    seed(&fixture);
    let service = service(&fixture);

    let created = service
        .start_run(WORKFLOW_ID, &json!({ "prompt": document() }))
        .await
        .expect("valid run");

    // `Orchestrator workflow` sanitizes to `Orchestrator_workflow`; the stamp
    // is the LOCAL 20260806-123456 of the pinned clock.
    assert_eq!(
        created.generation.id,
        "Orchestrator_workflow_20260806-123456"
    );

    // A workflow whose meta.json has no usable name falls back to the bare
    // timestamp.
    seed_workflow(&fixture.root, "wf-nameless", &document(), None);
    let bare = service
        .start_run("wf-nameless", &json!({ "prompt": document() }))
        .await
        .expect("valid run");
    assert_eq!(bare.generation.id, "20260806-123456");

    // A blank explicit name is "no name" and keeps the server naming.
    let blank = service
        .start_run(WORKFLOW_ID, &json!({ "prompt": document(), "name": "   " }))
        .await
        .expect("valid run");
    assert_eq!(
        blank.generation.id,
        "Orchestrator_workflow_20260806-123456-01"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn request_name_prefix_sets_the_generation_id_base() {
    let fixture = Fixture::new();
    seed(&fixture);
    let service = service(&fixture);

    // Request `namePrefix` outranks the workflow display name. This is the
    // Result Viewer's Default option: the dashboard sends `namePrefix:
    // "Default"`, so the id is `Default_<local stamp>` and never the storing
    // workflow's name.
    let default_run = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "namePrefix": "Default" }),
        )
        .await
        .expect("default-prefixed run");
    assert_eq!(default_run.generation.id, "Default_20260806-123456");

    // A run passed into another/SELECTED workflow sends that workflow's name;
    // the existing sanitizer turns the space into '_' and keeps the stamp.
    let selected = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "namePrefix": "SDXL Poster" }),
        )
        .await
        .expect("selected-workflow-prefixed run");
    assert_eq!(selected.generation.id, "SDXL_Poster_20260806-123456");

    // An explicit `name` is the COMPLETE id base and outranks `namePrefix`:
    // no timestamp is appended and the prefix is ignored.
    let explicit = service
        .start_run(
            WORKFLOW_ID,
            &json!({
                "prompt": document(),
                "name": "chosen-run",
                "namePrefix": "Default",
            }),
        )
        .await
        .expect("explicit-name run");
    assert_eq!(explicit.generation.id, "chosen-run");

    // A blank or non-string prefix is "no prefix" and keeps the historical
    // workflow-display-name default, including its collision suffix.
    let blank = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "namePrefix": "   " }),
        )
        .await
        .expect("blank-prefix run");
    assert_eq!(blank.generation.id, "Orchestrator_workflow_20260806-123456");

    let non_string = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "namePrefix": 5 }),
        )
        .await
        .expect("non-string-prefix run");
    assert_eq!(
        non_string.generation.id,
        "Orchestrator_workflow_20260806-123456-01"
    );

    // The 202 entry is the durable record: the prefixed id is the stored id.
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "Default_20260806-123456"),
        run_record("Default_20260806-123456", &document())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_names_are_sanitized_and_collision_suffixed() {
    let fixture = Fixture::new();
    seed(&fixture);
    let service = service(&fixture);

    let first = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "name": "named-run" }),
        )
        .await
        .expect("first run");
    assert_eq!(first.generation.id, "named-run");

    let second = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "name": "named-run" }),
        )
        .await
        .expect("second run");
    assert_eq!(second.generation.id, "named-run-01");

    let sanitized = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "name": "a/b c" }),
        )
        .await
        .expect("sanitized run");
    assert_eq!(sanitized.generation.id, "a-b_c");

    // A non-string name is ignored (the origin's `isString(body.name)` guard).
    let non_string = service
        .start_run(WORKFLOW_ID, &json!({ "prompt": document(), "name": 5 }))
        .await
        .expect("non-string name");
    assert_eq!(
        non_string.generation.id,
        "Orchestrator_workflow_20260806-123456"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_run_registers_the_run_and_never_touches_a_pod() {
    let fixture = Fixture::new();
    seed(&fixture);
    let fake = FakeComfy::start().await;
    let pods = registry();
    let _connection = connect_pod(&pods, &fake).await;
    let service = RunService::new(fixture.store(), pods);

    assert_eq!(fake.ws_requests(), 1);
    assert!(fake.prompt_requests().is_empty());

    let created = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "name": "no-pod-contact" }),
        )
        .await
        .expect("valid run");

    // 202 data is the durable in-memory record.
    assert_eq!(
        created.response_json(),
        json!({ "generation": run_record("no-pod-contact", &document()) })
    );
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "no-pod-contact"),
        run_record("no-pod-contact", &document())
    );

    // The run is registered before start_run returns; the background half was
    // NOT started (the caller owns scheduling after the response is built).
    assert!(service.is_run_active(WORKFLOW_ID, "no-pod-contact"));
    assert_eq!(fake.ws_requests(), 1);
    assert!(fake.prompt_requests().is_empty());
    assert!(fake.spawn_requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn start_run_exposes_the_background_job_for_post_response_scheduling() {
    let fixture = Fixture::new();
    seed(&fixture);
    let service = service(&fixture);

    let created = service
        .start_run_with_authorization(
            WORKFLOW_ID,
            &json!({
                "prompt": document(),
                "name": "job-options",
                "placement": "reuse",
                "gpu": " 4090 ",
                "podUrl": "http://127.0.0.1:9/",
            }),
            Some("Bearer run-token"),
        )
        .await
        .expect("valid run");

    assert_eq!(created.job.workflow_id, WORKFLOW_ID);
    assert_eq!(created.job.generation_id, "job-options");
    assert_eq!(
        created.job.placement,
        typecrate_comfy::run::RunPlacement::Reuse
    );
    // A GPU selector is trimmed, and the explicit podUrl stays raw for adoption.
    assert_eq!(created.job.gpu.as_deref(), Some("4090"));
    assert_eq!(created.job.pod_url.as_deref(), Some("http://127.0.0.1:9/"));
    assert_eq!(
        created.job.authorization.as_deref(),
        Some("Bearer run-token")
    );
    assert_eq!(Value::Object(created.job.prompt.clone()), document());

    // An omitted placement defaults to `auto`.
    let defaulted = service
        .start_run(WORKFLOW_ID, &json!({ "prompt": document() }))
        .await
        .expect("valid run");
    assert_eq!(
        defaulted.job.placement,
        typecrate_comfy::run::RunPlacement::Auto
    );
    assert_eq!(defaulted.job.gpu, None);
    assert_eq!(defaulted.job.pod_url, None);
    assert_eq!(defaulted.job.authorization, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_durable_meta_failure_terminalizes_then_unregisters() {
    let fixture = Fixture::new();
    seed(&fixture);
    // A corrupt meta.json makes the parent recency touch fail AFTER the
    // generation json became durable and on_durable registered the run.
    std::fs::write(
        fixture.workflow_dir(WORKFLOW_ID).join("meta.json"),
        b"not json",
    )
    .expect("corrupt meta");
    let store = fixture.store();
    let service = RunService::new(Arc::clone(&store), registry());

    let expected_message =
        format!("Failed to create the run record: workflow data is unreadable: {WORKFLOW_ID}");
    let error = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": document(), "name": "meta-failure" }),
        )
        .await
        .expect_err("post-durable failure");
    assert_eq!(
        error,
        RunError::message(500, expected_message.clone()),
        "body: {}",
        pretty(&error.body)
    );

    // Persist FIRST, unregister SECOND: the record is terminal and no
    // registration survives, so reconciliation can never see a live ghost.
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "meta-failure"),
        failed_run_record("meta-failure", &document(), &expected_message, None)
    );
    assert!(store.active_runs().is_empty());
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "meta-failure"),
        format!(
            "[{}] Generation FAILED at submission: {expected_message}\n",
            now_iso()
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pre_durable_failure_answers_the_global_500_and_leaves_nothing() {
    let fixture = Fixture::new();
    seed(&fixture);
    // A file where the generation DIRECTORY must be makes mkdir fail before
    // the generation json exists.
    std::fs::write(fixture.workflow_dir(WORKFLOW_ID).join("generation"), b"")
        .expect("block generation dir");
    let store = fixture.store();
    let service = RunService::new(Arc::clone(&store), registry());

    assert_eq!(
        service
            .start_run(
                WORKFLOW_ID,
                &json!({ "prompt": document(), "name": "pre-durable" })
            )
            .await
            .expect_err("pre-durable failure"),
        RunError::message(500, "Internal Server Error")
    );
    assert!(!generation_exists(
        &fixture.root,
        WORKFLOW_ID,
        "pre-durable"
    ));
    assert!(store.active_runs().is_empty());
}
