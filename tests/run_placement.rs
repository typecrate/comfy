// Pod placement policy: least-loaded scoring, explicit adoption, `new`/`reuse`/
// `auto`, the spawning-phase hook ordering and the typed placement failure
// carrying the spawner attempts trail.
//
// The scoring test drives pure data; every policy test drives a REAL local
// ComfyUI fake (T8 registry + websocket) so adoption, spawn+connect and reuse
// run through the production registry.
//
// WIRING NOTE (T11): this target compiles once `src/lib.rs` gains the
// integration exports `pub mod cloud;` and `pub mod run;` (owned by the
// integrator, not T11). Until then run it through the isolated path-import
// harness at Temp/typecrate-comfy-t11/harness, whose lib target is named
// `typecrate_comfy` so this file is used verbatim:
//   cd Temp/typecrate-comfy-t11/harness && cargo test --test run_placement

mod run_support;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use serde_json::json;
use typecrate_comfy::cloud::{PodQueueEntry, PodQueueStatus, PodSocketInfo, SpawnAttempt};
use typecrate_comfy::run::{
    ResolvePodForRunOptions, RunPlacement, SpawnPhaseHook, pick_least_loaded_pod,
    resolve_pod_for_run,
};

use run_support::*;

// ---------------------------------------------------------------------------
// Synthetic pod snapshots (pure scoring contract)
// ---------------------------------------------------------------------------

fn queue_entry(index: usize) -> PodQueueEntry {
    PodQueueEntry {
        prompt_id: format!("prompt-{index}"),
        number: None,
        status: PodQueueStatus::Queued,
        workflow_id: None,
        generation_id: None,
        queued_at: "2026-08-05T10:00:00.000Z".to_string(),
        started_at: None,
    }
}

fn pod(
    pod_url: &str,
    gpu: Option<&str>,
    active: bool,
    prompts: usize,
    queue_len: usize,
    connected_at: &str,
) -> PodSocketInfo {
    PodSocketInfo {
        pod_url: pod_url.to_string(),
        gpu: gpu.map(str::to_string),
        name: None,
        client_id: "client".to_string(),
        active,
        prompts,
        queue: (0..queue_len).map(queue_entry).collect(),
        connected_at: connected_at.to_string(),
    }
}

#[test]
fn least_loaded_scores_prompts_then_queue_then_connection_then_url() {
    let pods = vec![
        pod(
            "https://busy.example/",
            Some("4090"),
            true,
            3,
            3,
            "2026-08-05T10:00:00.000Z",
        ),
        pod(
            "https://tie-queue.example/",
            Some("4090"),
            true,
            1,
            2,
            "2026-08-05T10:00:00.000Z",
        ),
        pod(
            "https://winner.example/",
            Some("4090"),
            true,
            1,
            1,
            "2026-08-05T10:00:00.000Z",
        ),
        pod(
            "https://other-gpu.example/",
            Some("6000"),
            true,
            0,
            0,
            "2026-08-05T10:00:00.000Z",
        ),
        pod(
            "https://inactive.example/",
            Some("4090"),
            false,
            0,
            0,
            "2026-08-05T10:00:00.000Z",
        ),
    ];
    assert_eq!(
        pick_least_loaded_pod(&pods, Some("4090")).map(|pod| pod.pod_url),
        Some("https://winner.example/".to_string())
    );

    // Exact tie: older connection wins...
    let tied = vec![
        pod(
            "https://b.example/",
            None,
            true,
            1,
            1,
            "2026-08-05T10:00:00.000Z",
        ),
        pod(
            "https://a.example/",
            None,
            true,
            1,
            1,
            "2026-08-05T10:00:00.000Z",
        ),
        pod(
            "https://older.example/",
            None,
            true,
            1,
            1,
            "2026-08-05T09:00:00.000Z",
        ),
    ];
    assert_eq!(
        pick_least_loaded_pod(&tied, None).map(|pod| pod.pod_url),
        Some("https://older.example/".to_string())
    );

    // ...then the lexicographically smaller normalized URL.
    let urls = vec![
        pod(
            "https://b.example/",
            None,
            true,
            1,
            1,
            "2026-08-05T10:00:00.000Z",
        ),
        pod(
            "https://a.example/",
            None,
            true,
            1,
            1,
            "2026-08-05T10:00:00.000Z",
        ),
    ];
    assert_eq!(
        pick_least_loaded_pod(&urls, None).map(|pod| pod.pod_url),
        Some("https://a.example/".to_string())
    );

    // No active pod matches the GPU filter.
    let filtered = vec![pod(
        "https://gpu.example/",
        Some("6000"),
        true,
        0,
        0,
        "2026-08-05T10:00:00.000Z",
    )];
    assert_eq!(pick_least_loaded_pod(&filtered, Some("4090")), None);
    assert_eq!(pick_least_loaded_pod(&[], None), None);
}

// ---------------------------------------------------------------------------
// Explicit adoption
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_pod_url_is_adopted_and_normalized() {
    let fake = FakeComfy::start().await;
    let pods = registry();
    // The bare URL (no trailing slash) is what a caller sends; the registry
    // key and every persisted podUrl must be the normalized form.
    let bare = fake.base().as_str().trim_end_matches('/').to_string();
    let flag = Arc::new(AtomicUsize::new(0));
    let hook: SpawnPhaseHook = {
        let flag = Arc::clone(&flag);
        Box::new(move || {
            flag.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        })
    };

    let resolved = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::New,
            gpu: Some("4090"),
            pod_url: Some(&bare),
            spawner_url: None,
        },
        Some(hook),
    )
    .await
    .expect("explicit pod is adopted");

    assert!(!resolved.spawned);
    assert_eq!(resolved.pod_url, fake.pod_url());
    assert_eq!(resolved.connection.key(), fake.pod_url());
    // Adopting with a GPU refreshes the pod's spawn metadata.
    assert_eq!(resolved.gpu, Some("4090".to_string()));
    assert_eq!(resolved.connection.gpu(), Some("4090".to_string()));
    // The spawning-phase hook belongs to the spawn path only.
    assert_eq!(flag.load(Ordering::SeqCst), 0);
    assert_eq!(fake.ws_requests(), 1);
    assert!(fake.spawn_requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_invalid_url_has_the_origin_copy() {
    let pods = registry();
    let error = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::Auto,
            gpu: None,
            pod_url: Some("not a url"),
            spawner_url: None,
        },
        None,
    )
    .await
    .expect_err("invalid url");

    assert_eq!(error.message, "Invalid podUrl: not a url");
    assert!(error.attempts.is_empty());
}

// ---------------------------------------------------------------------------
// `new`: spawn + phase hook
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placement_new_spawns_after_the_spawning_phase_hook() {
    let fake = FakeComfy::start().await;
    fake.set_spawn_location(Some(fake.base().to_string()));
    let pods = registry_with(
        fast_timings(),
        single_spawner("4090", "lancer", &fake.url("spawn-ok")),
    );

    // The fake reads the hook flag INSIDE the spawner request: resolving proves
    // the phase was persisted before the blocking spawn/websocket wait.
    let hook_ran = Arc::new(AtomicBool::new(false));
    let probe = {
        let hook_ran = Arc::clone(&hook_ran);
        Arc::new(move || hook_ran.load(Ordering::SeqCst))
    };
    fake.set_spawn_probe(Some(probe));
    let hook: SpawnPhaseHook = {
        let hook_ran = Arc::clone(&hook_ran);
        Box::new(move || {
            hook_ran.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        })
    };

    let resolved = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::New,
            gpu: Some("4090"),
            pod_url: None,
            spawner_url: None,
        },
        Some(hook),
    )
    .await
    .expect("spawn succeeds");

    assert!(resolved.spawned);
    // The spawn path reports the normalized connection URL.
    assert_eq!(resolved.pod_url, fake.pod_url());
    assert_eq!(resolved.gpu, Some("4090".to_string()));
    assert_eq!(resolved.connection.key(), fake.pod_url());
    assert_eq!(fake.spawn_requests(), vec!["/spawn-ok".to_string()]);
    assert_eq!(fake.spawn_probes(), vec![true]);
    assert_eq!(fake.ws_requests(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn placement_new_direct_call_without_gpu_uses_the_long_copy() {
    let pods = registry_with(
        fast_timings(),
        single_spawner("4090", "lancer", "http://127.0.0.1:9/spawn"),
    );
    let error = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::New,
            gpu: None,
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect_err("missing gpu");

    assert_eq!(
        error.message,
        "Missing gpu — specify which GPU to spawn the pod on (available: 4090)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn spawn_failure_carries_the_ordered_attempts_trail() {
    let fake = FakeComfy::start().await;
    let pods = registry_with(
        fast_timings(),
        spawner_chain(
            "4090",
            &[
                ("lancer", fake.url("spawn-fail")),
                ("backup", fake.url("spawn-fail")),
            ],
        ),
    );

    let error = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::New,
            gpu: Some("4090"),
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect_err("every spawner failed");

    assert_eq!(
        error.message,
        "No server available to spawn gpu=4090 — every spawner failed"
    );
    assert_eq!(
        error.attempts,
        vec![
            SpawnAttempt {
                server: "lancer".to_string(),
                error: "Spawner returned HTTP 503 (expected 302 redirect)".to_string(),
            },
            SpawnAttempt {
                server: "backup".to_string(),
                error: "Spawner returned HTTP 503 (expected 302 redirect)".to_string(),
            },
        ]
    );
    assert_eq!(
        fake.spawn_requests(),
        vec!["/spawn-fail".to_string(), "/spawn-fail".to_string()]
    );
    assert_eq!(fake.ws_requests(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failing_phase_hook_aborts_before_the_spawn_request() {
    let fake = FakeComfy::start().await;
    fake.set_spawn_location(Some(fake.base().to_string()));
    let pods = registry_with(
        fast_timings(),
        single_spawner("4090", "lancer", &fake.url("spawn-ok")),
    );
    let hook: SpawnPhaseHook =
        Box::new(|| Box::pin(async { Err("phase patch exploded".to_string()) }));

    let error = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::New,
            gpu: Some("4090"),
            pod_url: None,
            spawner_url: None,
        },
        Some(hook),
    )
    .await
    .expect_err("hook failure aborts the spawn");

    assert_eq!(error.message, "phase patch exploded");
    assert!(fake.spawn_requests().is_empty());
    assert_eq!(fake.ws_requests(), 0);
}

// ---------------------------------------------------------------------------
// `reuse` / `auto`
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reuse_picks_the_least_loaded_ready_pod() {
    let fake_a = FakeComfy::start().await;
    let fake_b = FakeComfy::start().await;
    let pods = registry();
    let connection_a = connect_pod(&pods, &fake_a).await;
    let connection_b = connect_pod(&pods, &fake_b).await;

    // Load pod B with two in-flight submissions (no subscribe): its snapshot
    // `prompts` becomes 2, pod A stays at 0.
    for _ in 0..2 {
        let submission = connection_b
            .submit_prompt(typecrate_comfy::cloud::PromptPayload::new(json!({})), None)
            .await
            .expect("pod B accepts the probe submissions");
        assert!(submission.ack.is_some());
    }
    assert_eq!(connection_b.snapshot().expect("pod B snapshot").prompts, 2);

    let resolved = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::Reuse,
            gpu: None,
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect("a ready pod exists");

    assert!(!resolved.spawned);
    assert_eq!(resolved.connection.key(), connection_a.key());
    assert_eq!(resolved.pod_url, fake_a.pod_url());
    assert!(fake_a.spawn_requests().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reuse_without_a_ready_pod_has_the_origin_copy() {
    let fake = FakeComfy::start().await;
    let pods = registry();

    let plain = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::Reuse,
            gpu: None,
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect_err("nothing to reuse");
    assert_eq!(
        plain.message,
        "No ready pod available — spawn one first or use placement 'new'"
    );

    // A GPU-filtered reuse reports the filter in the copy.
    let gpu = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::Reuse,
            gpu: Some("4090"),
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect_err("nothing to reuse");
    assert_eq!(
        gpu.message,
        "No ready pod available on gpu=4090 — spawn one first or use placement 'new'"
    );

    // A pod on another GPU does not satisfy the filter.
    let _connection = connect_pod_with_gpu(&pods, &fake, "6000").await;
    let miss = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::Reuse,
            gpu: Some("4090"),
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect_err("gpu mismatch");
    assert_eq!(
        miss.message,
        "No ready pod available on gpu=4090 — spawn one first or use placement 'new'"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn auto_reuses_or_spawns_or_fails_with_the_policy_copy() {
    // reuse: a ready pod exists.
    let fake = FakeComfy::start().await;
    let pods = registry();
    let connection = connect_pod(&pods, &fake).await;
    let reused = resolve_pod_for_run(
        &pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::Auto,
            gpu: None,
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect("auto reuses");
    assert!(!reused.spawned);
    assert_eq!(reused.connection.key(), connection.key());
    assert!(fake.spawn_requests().is_empty());

    // no pod + no gpu: the explicit-podUrl hint.
    let empty = registry();
    let failure = resolve_pod_for_run(
        &empty,
        ResolvePodForRunOptions {
            placement: RunPlacement::Auto,
            gpu: None,
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect_err("auto cannot spawn without a gpu");
    assert_eq!(
        failure.message,
        "No ready pod available — supply a gpu for placement 'auto' to spawn one, or use an explicit podUrl"
    );

    // no pod + gpu: spawn.
    let spawn_fake = FakeComfy::start().await;
    spawn_fake.set_spawn_location(Some(spawn_fake.base().to_string()));
    let spawn_pods = registry_with(
        fast_timings(),
        single_spawner("4090", "lancer", &spawn_fake.url("spawn-ok")),
    );
    let spawned = resolve_pod_for_run(
        &spawn_pods,
        ResolvePodForRunOptions {
            placement: RunPlacement::Auto,
            gpu: Some("4090"),
            pod_url: None,
            spawner_url: None,
        },
        None,
    )
    .await
    .expect("auto spawns with a gpu");
    assert!(spawned.spawned);
    assert_eq!(spawned.pod_url, spawn_fake.base().to_string());
    assert_eq!(spawn_fake.spawn_requests(), vec!["/spawn-ok".to_string()]);
}

/// Connect a fake pod and pin its spawn GPU metadata (test-local variant of
/// [`connect_pod`]).
async fn connect_pod_with_gpu(
    registry: &typecrate_comfy::cloud::PodRegistry,
    fake: &FakeComfy,
    gpu: &str,
) -> typecrate_comfy::cloud::PodConnection {
    registry
        .connect(
            fake.base(),
            Some(typecrate_comfy::cloud::PodMeta {
                gpu: Some(gpu.to_string()),
                name: None,
            }),
        )
        .await
        .expect("fake pod connects with gpu metadata")
}
