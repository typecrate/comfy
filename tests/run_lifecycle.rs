// Background run lifecycle: placement -> submission -> tracking, the exact
// phase ordering, terminal failure records, and the active-run registration
// lifetime (released only after the tracker persisted its terminal state).
//
// Real local ComfyUI fakes (T8 registry/websocket) + a controllable fake
// tracker implementing the `RunTracker` boundary. Placeholder generation
// records are seeded exactly like `start_run` creates them, so the
// execute_run half can be driven directly (the production caller is the
// listener, which schedules the job returned by `start_run`).
//
// WIRING NOTE (T11): this target compiles once `src/lib.rs` gains the
// integration exports `pub mod cloud;` and `pub mod run;` (owned by the
// integrator, not T11). Until then run it through the isolated path-import
// harness at Temp/typecrate-comfy-t11/harness, whose lib target is named
// `typecrate_comfy` so this file is used verbatim:
//   cd Temp/typecrate-comfy-t11/harness && cargo test --test run_lifecycle

mod run_support;

use std::sync::{Arc, Mutex};

use serde_json::{Value, json};
use typecrate_comfy::cloud::PodEvent;
use typecrate_comfy::run::{RunJob, RunPlacement, RunService, RunTracker, StartedGeneration};

use run_support::*;

const WORKFLOW_ID: &str = "wf-lifecycle";

fn document() -> Value {
    json!({ "nodes": [] })
}

fn prompt_document() -> Value {
    json!({ "1": { "class_type": "PreviewImage", "inputs": {} } })
}

/// Seed the workflow only (for tests that let `start_run` create the record).
fn seed_workflow_only(fixture: &Fixture) -> Value {
    seed_workflow(
        &fixture.root,
        WORKFLOW_ID,
        &document(),
        Some("Lifecycle workflow"),
    );
    prompt_document()
}

/// Seed the workflow AND a placeholder run record (for direct `execute_run`).
fn seed_existing(fixture: &Fixture, generation_id: &str) -> Value {
    let prompt = seed_workflow_only(fixture);
    seed_run_generation(&fixture.root, WORKFLOW_ID, generation_id, &prompt);
    prompt
}

fn job(
    generation_id: &str,
    prompt: &Value,
    placement: RunPlacement,
    gpu: Option<&str>,
    pod_url: Option<&str>,
) -> RunJob {
    RunJob {
        workflow_id: WORKFLOW_ID.to_string(),
        generation_id: generation_id.to_string(),
        prompt: prompt
            .as_object()
            .cloned()
            .expect("prompt must be an object"),
        placement,
        gpu: gpu.map(str::to_string),
        pod_url: pod_url.map(str::to_string),
        authorization: None,
    }
}

// ---------------------------------------------------------------------------
// Accepted runs
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_run_stays_registered_until_the_tracker_finishes() {
    let fixture = Fixture::new();
    let prompt = seed_workflow_only(&fixture);
    let fake = FakeComfy::start().await;
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let client_id = connection.client_id().to_string();
    let (tracker, tracking) = gated_tracker();
    let service =
        RunService::new(fixture.store(), pods).with_tracker(tracker as Arc<dyn RunTracker>);

    let created = service
        .start_run(
            WORKFLOW_ID,
            &json!({ "prompt": prompt, "name": "gen-accepted" }),
        )
        .await
        .expect("valid run");
    assert_eq!(
        created.response_json(),
        json!({ "generation": run_record("gen-accepted", &prompt) })
    );
    assert!(service.is_run_active(WORKFLOW_ID, "gen-accepted"));

    let (_, run_job) = created.into_parts();
    let run_task = service.spawn_run(run_job);

    // The tracker received the real connection + subscription.
    wait_until(|| {
        !tracking
            .observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty()
    })
    .await;
    let observed = tracking
        .observed
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())[0]
        .clone();
    assert_eq!(
        observed,
        TrackedRun {
            workflow_id: WORKFLOW_ID.to_string(),
            generation_id: "gen-accepted".to_string(),
            prompt_id: Some("prompt-default".to_string()),
            client_id: client_id.clone(),
            pod_url: fake.pod_url(),
            started_date: now_iso(),
            attempts: 1,
            recovered: false,
            ack_raw: json!({ "prompt_id": "prompt-default", "number": 1, "node_errors": {} }),
            subscription_registered: true,
            root: fixture.root.clone(),
            connection_key: fake.pod_url(),
        }
    );

    // The run path injected its recovery ids and converted the document once.
    assert_eq!(
        fake.prompt_requests()[0].body,
        json!({
            "prompt": prompt,
            "extra_data": {
                "workflow_id": WORKFLOW_ID,
                "generation_id": "gen-accepted",
            },
            "client_id": client_id,
        })
    );

    // The accepted metadata landed before the tracker even settles.
    wait_until(|| {
        read_generation(&fixture.root, WORKFLOW_ID, "gen-accepted")
            == accepted_run_record(
                "gen-accepted",
                &prompt,
                &fake.pod_url(),
                Some("prompt-default"),
                1,
            )
    })
    .await;

    // A prompt event reaches the subscribed stream exactly once.
    fake.send_text(json!({
        "type": "execution_success",
        "data": { "prompt_id": "prompt-default" },
    }));
    let mut received: Option<PodEvent> = None;
    wait_until(|| {
        let mut slot = tracking
            .started
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let Some(started) = slot.as_mut() else {
            return false;
        };
        match started.subscription.try_recv() {
            Ok(event) => {
                received = Some(event);
                true
            }
            Err(_) => false,
        }
    })
    .await;
    assert_eq!(
        received,
        Some(PodEvent::new(
            "execution_success",
            json!({ "prompt_id": "prompt-default" }),
        ))
    );

    // Still registered: the tracker has NOT persisted a terminal state yet.
    assert!(service.is_run_active(WORKFLOW_ID, "gen-accepted"));

    tracking.finish();
    wait_until(|| !service.is_run_active(WORKFLOW_ID, "gen-accepted")).await;
    run_task
        .await
        .expect("the background run task never panics");

    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-accepted"),
        completed_run_record(
            "gen-accepted",
            &prompt,
            &fake.pod_url(),
            Some("prompt-default"),
            1,
        )
    );
    assert_eq!(
        *tracking
            .terminal_writes
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        vec!["gen-accepted".to_string()]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn run_authorization_is_forwarded_to_the_pod() {
    let fixture = Fixture::new();
    let prompt = seed_workflow_only(&fixture);
    let fake = FakeComfy::start().await;
    let pods = registry();
    let _connection = connect_pod(&pods, &fake).await;
    let (tracker, tracking) = immediate_tracker();
    let service =
        RunService::new(fixture.store(), pods).with_tracker(tracker as Arc<dyn RunTracker>);

    let created = service
        .start_run_with_authorization(
            WORKFLOW_ID,
            &json!({ "prompt": prompt, "name": "gen-auth" }),
            Some("Bearer run-token"),
        )
        .await
        .expect("valid run");
    let (_, run_job) = created.into_parts();
    service.execute_run(run_job).await;

    assert_eq!(
        fake.prompt_requests()[0].authorization.as_deref(),
        Some("Bearer run-token")
    );
    tracking.finish();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_placement_persists_spawning_then_submitting_before_the_pod_legs() {
    let fixture = Fixture::new();
    let prompt = seed_existing(&fixture, "gen-phases");
    let fake = FakeComfy::start().await;
    fake.set_spawn_location(Some(fake.base().to_string()));

    // Both observations read the generation json off disk: the spawn probe runs
    // inside the spawner request, the prompt observer inside POST /prompt.
    let observed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    fake.set_spawn_probe(Some({
        let observed = Arc::clone(&observed);
        let root = fixture.root.clone();
        Arc::new(move || {
            let phase = stored_phase(&root, WORKFLOW_ID, "gen-phases");
            observed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(phase.clone());
            phase == "spawning"
        })
    }));
    fake.set_prompt_observer(Some({
        let observed = Arc::clone(&observed);
        let root = fixture.root.clone();
        Arc::new(move || {
            observed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(stored_phase(&root, WORKFLOW_ID, "gen-phases"));
        })
    }));

    let pods = registry_with(
        fast_timings(),
        single_spawner("4090", "lancer", &fake.url("spawn-ok")),
    );
    let (tracker, tracking) = immediate_tracker();
    let store = fixture.store();
    store
        .active_runs()
        .register(store.data_root(), WORKFLOW_ID, "gen-phases");
    let service =
        RunService::new(Arc::clone(&store), pods).with_tracker(tracker as Arc<dyn RunTracker>);

    let run_job = job("gen-phases", &prompt, RunPlacement::New, Some("4090"), None);
    service.execute_run(run_job).await;
    tracking.finish();

    // Exact phase order, read from disk at each blocking leg.
    assert_eq!(
        *observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        vec!["spawning".to_string(), "submitting".to_string()]
    );
    assert_eq!(fake.spawn_probes(), vec![true]);
    assert_eq!(fake.spawn_requests(), vec!["/spawn-ok".to_string()]);
    assert_eq!(fake.ws_requests(), 1);
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-phases"),
        completed_run_record(
            "gen-phases",
            &prompt,
            &fake.pod_url(),
            Some("prompt-default"),
            1,
        )
    );
    assert!(!service.is_run_active(WORKFLOW_ID, "gen-phases"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_pod_url_wins_and_never_reports_the_spawning_phase() {
    let fixture = Fixture::new();
    let prompt = seed_existing(&fixture, "gen-explicit");
    let fake = FakeComfy::start().await;
    let observed: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    fake.set_prompt_observer(Some({
        let observed = Arc::clone(&observed);
        let root = fixture.root.clone();
        Arc::new(move || {
            observed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(stored_phase(&root, WORKFLOW_ID, "gen-explicit"));
        })
    }));

    let pods = registry();
    let (tracker, tracking) = immediate_tracker();
    let store = fixture.store();
    store
        .active_runs()
        .register(store.data_root(), WORKFLOW_ID, "gen-explicit");
    let service =
        RunService::new(Arc::clone(&store), pods).with_tracker(tracker as Arc<dyn RunTracker>);

    // `placement: New` is ignored: the explicit pod is adopted.
    let run_job = job(
        "gen-explicit",
        &prompt,
        RunPlacement::New,
        Some("4090"),
        Some(fake.base().as_str().trim_end_matches('/')),
    );
    service.execute_run(run_job).await;
    tracking.finish();

    assert_eq!(
        *observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        vec!["submitting".to_string()]
    );
    assert!(fake.spawn_requests().is_empty());
    assert_eq!(fake.ws_requests(), 1);
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-explicit")["podUrl"],
        json!(fake.pod_url())
    );
}

// ---------------------------------------------------------------------------
// Failures
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placement_failure_persists_a_terminal_record_and_releases() {
    let fixture = Fixture::new();
    let prompt = seed_existing(&fixture, "gen-placement");
    let store = fixture.store();
    store
        .active_runs()
        .register(store.data_root(), WORKFLOW_ID, "gen-placement");
    let service = RunService::new(Arc::clone(&store), registry());

    let message = "No ready pod available — supply a gpu for placement 'auto' to spawn one, or use an explicit podUrl";
    service
        .execute_run(job(
            "gen-placement",
            &prompt,
            RunPlacement::Auto,
            None,
            None,
        ))
        .await;

    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-placement"),
        failed_run_record("gen-placement", &prompt, message, None)
    );
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "gen-placement"),
        format!(
            "[{now}] Generation FAILED at submission: {message}\n",
            now = now_iso()
        )
    );
    assert!(!service.is_run_active(WORKFLOW_ID, "gen-placement"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_submission_through_execute_run_fails_and_unregisters() {
    let fixture = Fixture::new();
    let prompt = seed_existing(&fixture, "gen-rejected");
    let fake = FakeComfy::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 400,
        body: json!({ "error": "Prompt has no outputs" }),
    });
    let pods = registry();
    let _connection = connect_pod(&pods, &fake).await;
    let store = fixture.store();
    store
        .active_runs()
        .register(store.data_root(), WORKFLOW_ID, "gen-rejected");
    let (tracker, tracking) = immediate_tracker();
    let service =
        RunService::new(Arc::clone(&store), pods).with_tracker(tracker as Arc<dyn RunTracker>);

    service
        .execute_run(job(
            "gen-rejected",
            &prompt,
            RunPlacement::Reuse,
            None,
            None,
        ))
        .await;
    tracking.finish();

    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-rejected"),
        failed_run_record("gen-rejected", &prompt, "Prompt has no outputs", Some(1))
    );
    assert!(!service.is_run_active(WORKFLOW_ID, "gen-rejected"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_run_without_a_tracker_fails_explicitly_and_releases() {
    let fixture = Fixture::new();
    let prompt = seed_existing(&fixture, "gen-no-tracker");
    let fake = FakeComfy::start().await;
    let pods = registry();
    let _connection = connect_pod(&pods, &fake).await;
    let store = fixture.store();
    store
        .active_runs()
        .register(store.data_root(), WORKFLOW_ID, "gen-no-tracker");
    let service = RunService::new(Arc::clone(&store), pods);

    service
        .execute_run(job(
            "gen-no-tracker",
            &prompt,
            RunPlacement::Reuse,
            None,
            None,
        ))
        .await;

    let message = "No generation tracker is configured — the accepted run cannot be tracked";
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-no-tracker"),
        failed_accepted_run_record(
            "gen-no-tracker",
            &prompt,
            &fake.pod_url(),
            Some("prompt-default"),
            1,
            message,
        )
    );
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "gen-no-tracker"),
        format!(
            "[{now}] Generation FAILED at submission: {message}\n",
            now = now_iso()
        )
    );
    assert!(!service.is_run_active(WORKFLOW_ID, "gen-no-tracker"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panicking_tracker_releases_the_registration_and_fails_the_run() {
    let fixture = Fixture::new();
    let prompt = seed_existing(&fixture, "gen-panic");
    let fake = FakeComfy::start().await;
    let pods = registry();
    let _connection = connect_pod(&pods, &fake).await;
    let store = fixture.store();
    store
        .active_runs()
        .register(store.data_root(), WORKFLOW_ID, "gen-panic");
    let tracker = Arc::new(|_started: StartedGeneration| async move {
        panic!("tracker exploded");
    });
    let service = RunService::new(Arc::clone(&store), pods).with_tracker(tracker);

    service
        .execute_run(job("gen-panic", &prompt, RunPlacement::Reuse, None, None))
        .await;

    let record = read_generation(&fixture.root, WORKFLOW_ID, "gen-panic");
    assert_eq!(record["status"], json!("failed"));
    assert_eq!(record["phase"], json!("failed"));
    assert_eq!(record["completedDate"], json!(now_iso()));
    assert_eq!(record["result"], json!([]));
    assert_eq!(record["generatedTime"], Value::Null);
    let error = record["error"].as_str().expect("error string");
    assert!(
        error.starts_with("Generation tracking failed: "),
        "unexpected error {error}"
    );
    assert!(!service.is_run_active(WORKFLOW_ID, "gen-panic"));
}
