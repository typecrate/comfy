// Shared pod submission (`start_generation_on_pod`): the accepted contract
// both `POST /v1/comfy/cloud/prompt` and `POST .../run` rely on.
//
// Covers: original-document conversion exactly once (T6) with the stored
// prompt kept lossless, caller `extra_data` preservation, `submitting` phase
// durability before the HTTP leg, accepted metadata (processing/running/
// podUrl/promptId/startedDate/attempts), ack-loss recovery by extra_data ids,
// retry-attempt counting, 4xx relay, give-up, and the typed unavailable-pod
// 502 before any submission.
//
// WIRING NOTE (T11): this target compiles once `src/lib.rs` gains the
// integration exports `pub mod cloud;` and `pub mod run;` (owned by the
// integrator, not T11). Until then run it through the isolated path-import
// harness at Temp/typecrate-comfy-t11/harness, whose lib target is named
// `typecrate_comfy` so this file is used verbatim:
//   cd Temp/typecrate-comfy-t11/harness && cargo test --test run_submission

mod run_support;

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use typecrate_comfy::cloud::{PodRegistry, SpawnerRegistry};
use typecrate_comfy::native_tracker::NativeRunTracker;
use typecrate_comfy::run::{
    RunError, RunService, RunTracker, StartGenerationOnPodOptions, StartGenerationOnPodResult,
};

use run_support::*;

const WORKFLOW_ID: &str = "wf-submit";

fn flat_prompt() -> Value {
    json!({
        "1": { "class_type": "KSampler", "inputs": { "seed": 1 } },
        "2": { "class_type": "PreviewImage", "inputs": { "images": ["1", 0] } }
    })
}

fn service(fixture: &Fixture, pods: PodRegistry) -> RunService {
    RunService::new(fixture.store(), pods)
}

fn options(generation_id: &str, prompt: &Value, pod_url: &str) -> StartGenerationOnPodOptions {
    StartGenerationOnPodOptions::new(
        WORKFLOW_ID,
        generation_id,
        prompt.as_object().cloned().expect("prompt object"),
        pod_url,
    )
}

fn seed_generation(fixture: &Fixture, generation_id: &str, prompt: &Value) {
    seed_run_generation(&fixture.root, WORKFLOW_ID, generation_id, prompt);
}

// ---------------------------------------------------------------------------
// Accepted
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_preserves_caller_extra_data_and_persists_the_metadata() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-1", &prompt);
    let fake = FakeComfy::start().await;
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    // The phase observed by the pod, read from disk INSIDE the POST /prompt
    // handler: the submitting phase must already be durable.
    let observed = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    fake.set_prompt_observer(Some({
        let observed = std::sync::Arc::clone(&observed);
        let root = fixture.root.clone();
        std::sync::Arc::new(move || {
            observed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(stored_phase(&root, WORKFLOW_ID, "gen-1"));
        })
    }));

    let started = match service
        .start_generation_on_pod(
            options("gen-1", &prompt, &fake.pod_url())
                .with_connection(connection.clone())
                .with_authorization("Bearer pod-token")
                .with_extra_data(json!({ "foo": 1 }))
                .with_front(true)
                .with_number(json!(7)),
        )
        .await
        .expect("accepted")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        StartGenerationOnPodResult::Rejected { status, body } => {
            panic!("unexpected rejection {status}: {}", pretty(&body))
        }
        StartGenerationOnPodResult::GaveUp { status, body } => {
            panic!("unexpected give-up {status}: {}", pretty(&body))
        }
    };

    // The submitting phase was durable BEFORE the HTTP leg ran.
    assert_eq!(
        *observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()),
        vec!["submitting".to_string()]
    );

    // The wire body: converted prompt + caller extra_data verbatim + envelope
    // fields + the pod's own client id.
    let requests = fake.prompt_requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Bearer pod-token")
    );
    assert_eq!(
        requests[0].body,
        json!({
            "prompt": prompt,
            "extra_data": { "foo": 1 },
            "front": true,
            "number": 7,
            "client_id": connection.client_id(),
        })
    );

    // The accepted metadata is persisted exactly.
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-1"),
        accepted_run_record("gen-1", &prompt, &fake.pod_url(), Some("prompt-default"), 1)
    );

    // The tracker adapter receives the real connection + subscription and
    // every id/time the .log trail needs.
    assert_eq!(started.workflow_id, WORKFLOW_ID);
    assert_eq!(started.generation_id, "gen-1");
    assert_eq!(started.prompt_id.as_deref(), Some("prompt-default"));
    assert_eq!(started.client_id, connection.client_id());
    assert_eq!(started.pod_url, fake.pod_url());
    assert_eq!(started.started_date, now_iso());
    assert_eq!(started.attempts, 1);
    assert!(!started.recovered);
    assert_eq!(
        started.ack.raw,
        json!({ "prompt_id": "prompt-default", "number": 1, "node_errors": {} })
    );
    assert_eq!(started.subscription_prompt_id(), "prompt-default");
    assert!(started.subscription.is_registered());
    assert_eq!(started.connection.key(), fake.pod_url());
    assert_eq!(started.store.data_root(), fixture.root.as_path());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn editor_document_is_converted_at_submission_and_stored_losslessly() {
    let fixture = Fixture::new();
    let (editor, api_prompt) = golden_case("v1_txt2img");
    seed_generation(&fixture, "gen-editor", &editor);
    let fake = FakeComfy::start().await;
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    let started = match service
        .start_generation_on_pod(
            options("gen-editor", &editor, &fake.pod_url()).with_connection(connection),
        )
        .await
        .expect("accepted")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        StartGenerationOnPodResult::Rejected { status, body } => {
            panic!("unexpected rejection {status}: {}", pretty(&body))
        }
        StartGenerationOnPodResult::GaveUp { status, body } => {
            panic!("unexpected give-up {status}: {}", pretty(&body))
        }
    };

    // T6 converted the editor document exactly once, into the golden prompt.
    assert_eq!(fake.prompt_requests()[0].body["prompt"], api_prompt);
    // The stored generation document stayed the ORIGINAL editor document.
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-editor")["prompt"],
        editor
    );
    assert_eq!(started.ack.raw["prompt_id"], json!("prompt-default"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovered_prompt_id_and_attempts_come_from_the_pod_recovery_probe() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-recover", &prompt);
    let fake = FakeComfy::start().await;
    // The POST ack is lost (500) but the pod DID queue the prompt: the probe
    // matches it by the run's extra_data ids.
    fake.push_prompt_reply(FakeReply::Status(500));
    fake.set_queue(json!({
        "queue_running": [],
        "queue_pending": [
            [1, "recovered-prompt", {}, { "workflow_id": WORKFLOW_ID, "generation_id": "gen-recover" }]
        ]
    }));
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    let started = match service
        .start_generation_on_pod(
            options("gen-recover", &prompt, &fake.pod_url())
                .with_connection(connection)
                .with_extra_data(json!({
                    "workflow_id": WORKFLOW_ID,
                    "generation_id": "gen-recover",
                })),
        )
        .await
        .expect("accepted")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        StartGenerationOnPodResult::Rejected { status, body } => {
            panic!("unexpected rejection {status}: {}", pretty(&body))
        }
        StartGenerationOnPodResult::GaveUp { status, body } => {
            panic!("unexpected give-up {status}: {}", pretty(&body))
        }
    };

    assert!(started.recovered);
    assert_eq!(started.prompt_id.as_deref(), Some("recovered-prompt"));
    assert_eq!(started.attempts, 1);
    assert_eq!(started.ack.raw, json!({ "prompt_id": "recovered-prompt" }));
    assert!(started.subscription.is_registered());
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-recover"),
        accepted_run_record(
            "gen-recover",
            &prompt,
            &fake.pod_url(),
            Some("recovered-prompt"),
            1
        )
    );
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "gen-recover"),
        format!(
            "[{now}] Submission attempt 1 failed (pod returned HTTP 500) — probing the pod's queue/history before re-submitting\n\
             [{now}] Submission attempt 1 lost its ack — prompt recovered-prompt found on the pod's queue/history; tracking resumed\n",
            now = now_iso()
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retries_are_counted_before_acceptance() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-retry", &prompt);
    let fake = FakeComfy::start().await;
    fake.push_prompt_reply(FakeReply::Status(500));
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    let started = match service
        .start_generation_on_pod(
            options("gen-retry", &prompt, &fake.pod_url())
                .with_connection(connection)
                .with_extra_data(json!({
                    "workflow_id": WORKFLOW_ID,
                    "generation_id": "gen-retry",
                })),
        )
        .await
        .expect("accepted on the retry")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        StartGenerationOnPodResult::Rejected { status, body } => {
            panic!("unexpected rejection {status}: {}", pretty(&body))
        }
        StartGenerationOnPodResult::GaveUp { status, body } => {
            panic!("unexpected give-up {status}: {}", pretty(&body))
        }
    };

    assert_eq!(started.attempts, 2);
    assert_eq!(started.prompt_id.as_deref(), Some("prompt-default"));
    assert_eq!(fake.prompt_requests().len(), 2);
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-retry"),
        accepted_run_record(
            "gen-retry",
            &prompt,
            &fake.pod_url(),
            Some("prompt-default"),
            2
        )
    );
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "gen-retry"),
        format!(
            "[{now}] Submission attempt 1 failed (pod returned HTTP 500) — probing the pod's queue/history before re-submitting\n\
             [{now}] Submission attempt 2 accepted by the pod (prompt_id: prompt-default)\n",
            now = now_iso()
        )
    );
}

// ---------------------------------------------------------------------------
// Failure outcomes
// ---------------------------------------------------------------------------

/// T21 regression: the pod accepts the prompt, then the accepted-state write
/// fails. The submission count held for `subscribe` must be released exactly
/// once (no pending pin, no queue entry/metadata), the API error must stay the
/// storage 500, the record must keep its pre-accept (`submitting`) phase, and
/// the idle countdown must be able to terminate the now-idle pod.
///
/// The failure is induced after the ack: the fake's `POST /prompt` observer
/// makes the generation directory read-only immediately before answering, so
/// the earlier `phase: submitting` patch succeeded but the post-ack atomic
/// write cannot create its temp file. Unix-only because it relies on POSIX
/// directory permissions.
#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_state_patch_failure_releases_the_accepted_pending_hold() {
    use std::os::unix::fs::PermissionsExt;

    /// Restore write permission even when an assertion unwinds.
    struct RestorePermissions(std::path::PathBuf);
    impl Drop for RestorePermissions {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-patch-fail", &prompt);
    let generation_dir = fixture.workflow_dir(WORKFLOW_ID).join("generation");
    let fake = FakeComfy::start().await;
    // A REAL idle countdown: after the failed patch released its hold the pod
    // must be able to terminate (the pre-fix leak kept `prompts` pinned).
    let pods = registry_with(
        fast_timings().with_idle_timeout(500),
        SpawnerRegistry::default(),
    );
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    let _restore = RestorePermissions(generation_dir.clone());
    fake.set_prompt_observer(Some(Arc::new({
        let generation_dir = generation_dir.clone();
        move || {
            std::fs::set_permissions(&generation_dir, std::fs::Permissions::from_mode(0o555))
                .expect("the generation directory must become read-only");
        }
    })));

    let error = service
        .start_generation_on_pod(
            options("gen-patch-fail", &prompt, &fake.pod_url()).with_connection(connection.clone()),
        )
        .await
        .expect_err("the accepted-state write must fail");

    // The returned API error is the storage 500, unchanged in shape.
    assert_eq!(error.status, 500);
    assert_eq!(
        error.body,
        json!({ "error": std::io::Error::from_raw_os_error(13).to_string() })
    );
    // Exactly one POST: the ack was real, no retry followed it.
    assert_eq!(fake.prompt_requests().len(), 1);

    // The accepted patch never landed: the record keeps the durable
    // `submitting` phase written before the HTTP leg.
    let mut expected = run_record("gen-patch-fail", &prompt);
    expected["phase"] = json!("submitting");
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-patch-fail"),
        expected
    );
    // No attempt log line exists (the first attempt succeeded), and no
    // terminal failure was fabricated by this primitive.
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "gen-patch-fail"),
        String::new()
    );

    // The accepted pending count + stashed metadata were released: no queue
    // entry, no prompt count, and the idle transition can take the pod.
    let snapshot = connection.snapshot().expect("the pod is still registered");
    assert_eq!(snapshot.prompts, 0);
    assert!(snapshot.queue.is_empty());
    let idle = tokio::time::timeout(Duration::from_secs(4), async {
        while connection.snapshot().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        idle.is_ok(),
        "idle countdown never armed after the failed accepted-state write"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_relays_the_pod_body_and_fails_the_record() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-rejected", &prompt);
    let fake = FakeComfy::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 400,
        body: json!({ "error": "Prompt has no outputs" }),
    });
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    match service
        .start_generation_on_pod(
            options("gen-rejected", &prompt, &fake.pod_url()).with_connection(connection.clone()),
        )
        .await
        .expect("a rejection is a normal outcome")
    {
        StartGenerationOnPodResult::Rejected { status, body } => {
            assert_eq!(status, 400);
            assert_eq!(body, json!({ "error": "Prompt has no outputs" }));
        }
        _ => panic!("expected a rejection"),
    }

    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-rejected"),
        failed_run_record("gen-rejected", &prompt, "Prompt has no outputs", Some(1))
    );
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "gen-rejected"),
        format!(
            "[{now}] Generation FAILED at submission: Prompt has no outputs\n",
            now = now_iso()
        )
    );
    // No subscription was registered: the held pending count was released.
    assert_eq!(connection.snapshot().expect("pod snapshot").prompts, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_structured_error_logs_the_server_response() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-structured", &prompt);
    let fake = FakeComfy::start().await;
    // The modern ComfyUI validation body: a structured `error` object plus the
    // actionable `node_errors` map. JS-style interpolation of this `error`
    // value used to leave only `[object Object]` in the .log/error fields.
    let rejection = json!({
        "error": {
            "type": "prompt_outputs_failed_validation",
            "message": "Prompt outputs failed validation",
            "details": "Return type mismatch between linked nodes",
            "extra_info": {}
        },
        "node_errors": {
            "3": { "errors": ["value not in list"] }
        }
    });
    fake.push_prompt_reply(FakeReply::Json {
        status: 400,
        body: rejection.clone(),
    });
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    match service
        .start_generation_on_pod(
            options("gen-structured", &prompt, &fake.pod_url()).with_connection(connection),
        )
        .await
        .expect("a rejection is a normal outcome")
    {
        StartGenerationOnPodResult::Rejected { status, body } => {
            assert_eq!(status, 400);
            assert_eq!(body, rejection, "the HTTP relay stays verbatim");
        }
        _ => panic!("expected a rejection"),
    }

    let message = format!(
        "Pod returned HTTP 400: {}",
        serde_json::to_string(&rejection).expect("serialized rejection")
    );
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-structured"),
        failed_run_record("gen-structured", &prompt, &message, Some(1))
    );
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "gen-structured"),
        format!(
            "[{now}] Generation FAILED at submission: {message}\n",
            now = now_iso()
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_non_json_body_synthesizes_the_historical_message() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-opaque", &prompt);
    let fake = FakeComfy::start().await;
    fake.push_prompt_reply(FakeReply::Status(400));
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    match service
        .start_generation_on_pod(
            options("gen-opaque", &prompt, &fake.pod_url()).with_connection(connection),
        )
        .await
        .expect("a rejection is a normal outcome")
    {
        StartGenerationOnPodResult::Rejected { status, body } => {
            assert_eq!(status, 400);
            assert_eq!(body, json!({ "error": "Pod returned HTTP 400" }));
        }
        _ => panic!("expected a rejection"),
    }
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-opaque")["error"],
        json!("Pod returned HTTP 400")
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gave_up_answers_502_and_fails_the_record_with_attempts() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-gave-up", &prompt);
    let fake = FakeComfy::start().await;
    let pods = registry_with(
        fail_fast_timings(),
        typecrate_comfy::cloud::SpawnerRegistry::default(),
    );
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);
    fake.push_prompt_reply(FakeReply::Status(500));

    let message = "The prompt was never accepted by the pod after 1 submission attempt(s) \
                   (last error: pod returned HTTP 500)";
    match service
        .start_generation_on_pod(
            options("gen-gave-up", &prompt, &fake.pod_url()).with_connection(connection.clone()),
        )
        .await
        .expect("a give-up is a normal outcome")
    {
        StartGenerationOnPodResult::GaveUp { status, body } => {
            assert_eq!(status, 502);
            assert_eq!(body, json!({ "error": message }));
        }
        _ => panic!("expected a give-up"),
    }

    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-gave-up"),
        failed_run_record("gen-gave-up", &prompt, message, Some(1))
    );
    assert_eq!(
        read_log(&fixture.root, WORKFLOW_ID, "gen-gave-up"),
        format!(
            "[{now}] Submission attempt 1 failed (pod returned HTTP 500) — probing the pod's queue/history before re-submitting\n\
             [{now}] Generation FAILED at submission: {message}\n",
            now = now_iso()
        )
    );
    assert_eq!(connection.snapshot().expect("pod snapshot").prompts, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn missing_pod_is_the_typed_502_before_any_submission() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-missing-pod", &prompt);
    let service = service(&fixture, registry());
    let pod_url = "http://127.0.0.1:1/";

    assert_eq!(
        service
            .start_generation_on_pod(options("gen-missing-pod", &prompt, pod_url))
            .await
            .expect_err("unknown pod"),
        RunError::new(
            502,
            json!({
                "error": "Pod is not connected — no active websocket for http://127.0.0.1:1/ \
                          (spawn or verify it via POST /v1/comfy/cloud first)",
            }),
        )
    );
    // Untouched: the failure happened before conversion/submission/patch.
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-missing-pod"),
        run_record("gen-missing-pod", &prompt)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn conversion_failure_is_a_500_and_leaves_the_record_untouched() {
    let fixture = Fixture::new();
    let malformed = json!({ "nodes": [5] });
    seed_generation(&fixture, "gen-malformed", &malformed);
    let fake = FakeComfy::start().await;
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    assert_eq!(
        service
            .start_generation_on_pod(
                options("gen-malformed", &malformed, &fake.pod_url()).with_connection(connection),
            )
            .await
            .expect_err("malformed workflow"),
        RunError::message(500, "invalid ComfyUI workflow: nodes[0] is not an object")
    );
    assert!(fake.prompt_requests().is_empty());
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-malformed"),
        run_record("gen-malformed", &malformed)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_prompt_tracker_attachment_completes_the_generation_without_a_registration() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-attach", &prompt);
    let fake = FakeComfy::start().await;
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let (tracker, tracking) = gated_tracker();
    let service =
        RunService::new(fixture.store(), pods).with_tracker(tracker as Arc<dyn RunTracker>);

    let started = match service
        .start_generation_on_pod(
            options("gen-attach", &prompt, &fake.pod_url()).with_connection(connection),
        )
        .await
        .expect("accepted")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        _ => panic!("expected acceptance"),
    };
    let tracking_task = service.spawn_tracking(started);

    // The cloud-prompt path owns no active-run registration: reconciliation
    // of that record is the caller's contract, not the tracker's.
    assert!(!service.is_run_active(WORKFLOW_ID, "gen-attach"));
    wait_until(|| {
        !tracking
            .observed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty()
    })
    .await;

    tracking.finish();
    tracking_task.await.expect("tracking task never panics");
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-attach"),
        completed_run_record(
            "gen-attach",
            &prompt,
            &fake.pod_url(),
            Some("prompt-default"),
            1
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_prompt_tracker_attachment_without_a_tracker_fails_explicitly() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-attach-missing", &prompt);
    let fake = FakeComfy::start().await;
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    let started = match service
        .start_generation_on_pod(
            options("gen-attach-missing", &prompt, &fake.pod_url()).with_connection(connection),
        )
        .await
        .expect("accepted")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        _ => panic!("expected acceptance"),
    };
    service
        .spawn_tracking(started)
        .await
        .expect("tracking task never panics");

    let message = "No generation tracker is configured — the accepted run cannot be tracked";
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-attach-missing"),
        failed_accepted_run_record(
            "gen-attach-missing",
            &prompt,
            &fake.pod_url(),
            Some("prompt-default"),
            1,
            message,
        )
    );
}

// ---------------------------------------------------------------------------
// Cloud-prompt reuse shape
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn provided_connection_wins_over_the_registry() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-provided", &prompt);
    let fake_a = FakeComfy::start().await;
    let fake_b = FakeComfy::start().await;
    let pods = registry();
    let connection_a = connect_pod(&pods, &fake_a).await;
    let service = service(&fixture, pods);

    // The pod_url names an UNREGISTERED pod; the supplied connection must be
    // used without ever consulting the registry.
    let started = match service
        .start_generation_on_pod(
            options("gen-provided", &prompt, &fake_b.pod_url()).with_connection(connection_a),
        )
        .await
        .expect("the provided connection is accepted")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        _ => panic!("expected acceptance"),
    };

    assert_eq!(fake_a.prompt_requests().len(), 1);
    assert_eq!(fake_b.ws_requests(), 0);
    assert!(fake_b.prompt_requests().is_empty());
    assert_eq!(fake_b.ws_requests(), 0);
    assert_eq!(started.pod_url, fake_a.pod_url());
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-provided")["podUrl"],
        json!(fake_a.pod_url())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_prompt_does_not_require_a_generation_record() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    let fake = FakeComfy::start().await;
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    let started = match service
        .start_generation_on_pod(
            options("gen-absent", &prompt, &fake.pod_url()).with_connection(connection),
        )
        .await
        .expect("accepted without a record")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        _ => panic!("expected acceptance"),
    };

    assert_eq!(started.generation_id, "gen-absent");
    assert!(!generation_exists(&fixture.root, WORKFLOW_ID, "gen-absent"));
    // The caller's `extra_data` is payload data only; no ids are injected on
    // the cloud-prompt path.
    assert_eq!(
        fake.prompt_requests()[0].body,
        json!({
            "prompt": prompt,
            "client_id": started.client_id,
        })
    );
}

/// T18A regression: a `POST /prompt` 2xx ack carrying nonempty `node_errors`
/// means ComfyUI rejected the prompt at validation time and will never execute
/// it. The origin releases the pending submission and NEVER subscribes, so no
/// queue entry may exist (which used to pin `prompts`, the idle countdown and
/// the pod forever). The real local pod + real `NativeRunTracker` prove the
/// generation still fails immediately with the origin's validation message.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn node_errors_ack_fails_generation_and_releases_the_pod_queue() {
    let fixture = Fixture::new();
    let prompt = flat_prompt();
    seed_generation(&fixture, "gen-invalid", &prompt);
    let fake = FakeComfy::start().await;
    let node_errors = json!({"3": {"errors": ["value not in list"]}});
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({
            "prompt_id": "bad-prompt",
            "number": 4,
            "node_errors": node_errors.clone(),
        }),
    });
    // A live idle timer that CAN arm: if the rejected submission leaked a queue
    // entry or a pending count, the connection would stay registered forever.
    let pods = registry_with(
        fast_timings().with_idle_timeout(80),
        SpawnerRegistry::default(),
    );
    let connection = connect_pod(&pods, &fake).await;
    let service = service(&fixture, pods);

    let started = match service
        .start_generation_on_pod(
            options("gen-invalid", &prompt, &fake.pod_url()).with_connection(connection.clone()),
        )
        .await
        .expect("a validation-failed ack is still accepted by the pod")
    {
        StartGenerationOnPodResult::Accepted(started) => started,
        StartGenerationOnPodResult::Rejected { status, body } => {
            panic!("unexpected rejection {status}: {}", pretty(&body))
        }
        StartGenerationOnPodResult::GaveUp { status, body } => {
            panic!("unexpected give-up {status}: {}", pretty(&body))
        }
    };

    // The accepted metadata was persisted exactly like any other ack.
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-invalid"),
        accepted_run_record(
            "gen-invalid",
            &prompt,
            &fake.pod_url(),
            Some("bad-prompt"),
            1,
        )
    );

    // The pending submission was released and NO queue entry was registered.
    let snapshot = connection
        .snapshot()
        .expect("the pod is still connected right after the ack");
    assert_eq!(snapshot.prompts, 0, "rejected prompt must not count");
    assert!(snapshot.queue.is_empty(), "no queue entry may be created");

    // The tracker still receives the ORIGINAL prompt id and node_errors.
    let config = NativeRunTracker::tracking_config(&started);
    assert_eq!(config.prompt_id, "bad-prompt");
    assert_eq!(config.node_errors.as_ref(), Some(&node_errors));

    // The real tracker must finish (no event will ever arrive) and persist the
    // validation failure. A hang fails the timeout.
    let tracker = NativeRunTracker::new();
    tokio::time::timeout(Duration::from_secs(2), tracker.track(started))
        .await
        .expect("node_errors tracking must not hang");

    let expected_error = format!(
        "Prompt validation failed: {}",
        serde_json::to_string(&node_errors).unwrap()
    );
    let mut expected = accepted_run_record(
        "gen-invalid",
        &prompt,
        &fake.pod_url(),
        Some("bad-prompt"),
        1,
    );
    expected["status"] = json!("failed");
    expected["phase"] = json!("failed");
    expected["error"] = json!(expected_error);
    expected["result"] = json!([]);
    expected["generatedTime"] = json!("0.0s");
    expected["completedDate"] = json!(now_iso());
    assert_eq!(
        read_generation(&fixture.root, WORKFLOW_ID, "gen-invalid"),
        expected
    );

    // The queue stays empty; with no pending hold the idle countdown arms and
    // terminates the otherwise empty pod (the leak this regression covers).
    let idle = tokio::time::timeout(Duration::from_secs(3), async {
        while connection.snapshot().is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(
        idle.is_ok(),
        "idle countdown never armed after the rejected submission"
    );
}
