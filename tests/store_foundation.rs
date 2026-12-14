//! Foundation contracts shared by every later Comfy wave: deployment config +
//! spawner vault, clock/ISO/queue-timing helpers, the active-run registry and
//! the PATCH presence semantics (`absent` vs explicit `null`).
//!
//! Expected values come from the TypeScript sources:
//!   * ports + spawner registry - `packages/underload/service/src/server/start.ts`,
//!     `.../endpoints/cloud/cloud.ts:28-42`, `config/vault/src/services/modal.ts`
//!   * timestamps - `Date#toISOString`, local `YYYYMMDD-HHMMSS`,
//!     `generation-tracking.ts:186` (`toFixed(1)` duration)
//!   * run key/registry - `jobs/active-runs.ts`

mod store_support;

use std::path::Path;

use chrono::{Duration, TimeZone, Utc};
use serde_json::json;
use typecrate_comfy::active_runs::ActiveRuns;
use typecrate_comfy::config::{
    ComfyConfig, ComfyVault, DEFAULT_CLOUD_PORT, DEFAULT_GATEWAY_PORT, DEFAULT_HOST,
    DEFAULT_VAULT_ARTIFACT, DEFAULT_WORKFLOWS_PORT, REGENERATION_COMMAND, load_default_vault,
};
use typecrate_comfy::model::{
    Field, GenerationPatch, GenerationPhase, GenerationStatus, WorkflowPatch,
};
use typecrate_comfy::store::generation::is_result_asset_file_name;
use typecrate_comfy::time::{
    Clock, FixedClock, SystemClock, format_elapsed_millis, generation_timestamp_id, iso_millis,
    iso_millis_utc, parse_iso_millis, timestamp_id,
};

fn utc_millis(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
    millis: i64,
) -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(year, month, day, hour, minute, second)
        .unwrap()
        + Duration::milliseconds(millis)
}

#[test]
fn iso_millis_matches_to_iso_string_exactly_in_utc() {
    let instant = utc_millis(2026, 8, 6, 12, 34, 56, 789);
    assert_eq!(iso_millis_utc(&instant), "2026-08-06T12:34:56.789Z");
    // A value with no sub-second part prints .000, not a shortened form.
    assert_eq!(
        iso_millis_utc(&utc_millis(2026, 1, 2, 3, 4, 5, 0)),
        "2026-01-02T03:04:05.000Z"
    );
    // The Local-instant overload converts through UTC first.
    let clock = FixedClock::from_utc(instant);
    assert_eq!(iso_millis(clock.instant()), "2026-08-06T12:34:56.789Z");
    // SystemClock is only checked for being a Clock: the wall clock is not a
    // test input.
    let system: &dyn Clock = &SystemClock;
    assert!(!system.now().to_rfc3339().is_empty());
}

#[test]
fn local_timestamp_id_uses_the_wall_clock_components() {
    let local = store_support::local_time(2026, 8, 6, 12, 34, 56);
    assert_eq!(timestamp_id(&local), "20260806-123456");
    let local = store_support::local_time(2026, 1, 2, 3, 4, 5);
    assert_eq!(timestamp_id(&local), "20260102-030405");
}

#[test]
fn generation_timestamp_id_uses_only_day_hour_minute_second() {
    // `%d%H%M%S`: day-of-month, hour, minute, second, zero-padded - no year
    // and no month. The workflow `timestamp_id` above is deliberately NOT
    // changed by this naming uplift.
    let local = store_support::local_time(2026, 8, 6, 12, 34, 56);
    assert_eq!(generation_timestamp_id(&local), "06123456");
    let local = store_support::local_time(2026, 1, 2, 3, 4, 5);
    assert_eq!(generation_timestamp_id(&local), "02030405");
    let local = store_support::local_time(2026, 12, 31, 23, 59, 59);
    assert_eq!(generation_timestamp_id(&local), "31235959");
}

#[test]
fn elapsed_millis_reproduces_javascript_to_fixed_one() {
    // `(ms / 1000).toFixed(1) + 's'` for every interesting rounding class.
    assert_eq!(format_elapsed_millis(0), "0.0s");
    assert_eq!(format_elapsed_millis(49), "0.0s");
    assert_eq!(format_elapsed_millis(50), "0.1s");
    assert_eq!(format_elapsed_millis(999), "1.0s");
    // Exact .05 s ties round away from zero in ECMAScript (1.25 -> "1.3").
    assert_eq!(format_elapsed_millis(1_250), "1.3s");
    assert_eq!(format_elapsed_millis(1_249), "1.2s");
    assert_eq!(format_elapsed_millis(1_349), "1.3s");
    assert_eq!(format_elapsed_millis(10_050), "10.1s");
    assert_eq!(format_elapsed_millis(10_049), "10.0s");
    assert_eq!(format_elapsed_millis(59_999), "60.0s");
}

#[test]
fn parse_iso_millis_round_trips_and_fails_softly() {
    let parsed = parse_iso_millis("2026-08-06T12:34:56.789Z").expect("valid ISO");
    assert_eq!(iso_millis_utc(&parsed), "2026-08-06T12:34:56.789Z");
    // Offset input normalizes to the same UTC instant.
    let offset = parse_iso_millis("2026-08-06T22:34:56.789+10:00").unwrap();
    assert_eq!(iso_millis_utc(&offset), "2026-08-06T12:34:56.789Z");
    for invalid in ["", "not a date", "2026-08-06", "2026-13-40T99:99:99Z"] {
        assert_eq!(parse_iso_millis(invalid), None, "{invalid}");
    }
}

#[test]
fn config_defaults_mirror_the_gateway_and_worker_topology() {
    let config = ComfyConfig::new("/database");
    assert_eq!(config.data_root(), Path::new("/database"));
    assert_eq!(config.host, DEFAULT_HOST);
    assert_eq!(config.host, "0.0.0.0");
    // Rust defaults are the TypeScript origin ports offset by +4000.
    assert_eq!(config.gateway_port, 9000);
    assert_eq!(config.cloud_port, 9300);
    assert_eq!(config.workflows_port, 9350);
    assert_eq!(
        config.ports(),
        [
            DEFAULT_GATEWAY_PORT,
            DEFAULT_CLOUD_PORT,
            DEFAULT_WORKFLOWS_PORT
        ]
    );
    assert!(config.spawner_url_override.is_none());

    let custom = ComfyConfig::new("/db")
        .with_host("192.168.50.109")
        .with_ports(7000, 7300, 7350)
        .with_spawner_url_override("https://spawner.example/");
    assert_eq!(custom.host, "192.168.50.109");
    assert_eq!(custom.ports(), [7000, 7300, 7350]);
    assert_eq!(
        custom.spawner_url_override.as_deref(),
        Some("https://spawner.example/")
    );
}

#[test]
fn vault_parses_the_exported_modal_spawner_chain_in_order() {
    // The exact shape `yarn workspace @config/vault export -- --consumer
    // comfy-dashboard` writes: grouped GPU entries with child spawners. The
    // URLs here are a fixture; the live document is read at runtime.
    let exported = json!({
        "schema_version": 1,
        "package": "@config/vault",
        "consumers": ["comfy-dashboard"],
        "sentinels": {
            "keyless": ["none"],
            "invalid": ["NotAvailable", "error", "null", "undefined"],
            "placeholder": []
        },
        "vendors": [{
            "id": "modal",
            "slots": [{
                "id": "comfy_cloud_service_endpoints",
                "kind": "service_endpoints",
                "secret": false,
                "optional": false,
                "retired": false,
                "nesting": "nested",
                "entries": [{
                    "label": "Modal",
                    "value": null,
                    "validity": "valid",
                    "children": [
                        {
                            "label": "MorelZeroOne",
                            "value": "https://morel-zero-ai--comfy-qwen21-comfy.us-east.modal.run",
                            "validity": "valid"
                        },
                        {
                            "label": "TheoXyZComfy",
                            "value": "https://theo-xyx-theo--2b6c1e5caa29dee8-comfy.us-east.modal.run",
                            "validity": "valid"
                        }
                    ]
                }],
                "default": null
            }]
        }]
    });
    let vault = ComfyVault::from_exported_json(&exported).expect("the exported modal slot parses");
    assert_eq!(vault.available_gpus(), vec!["Modal".to_string()]);
    assert_eq!(
        vault.spawners("Modal"),
        Some(
            [
                (
                    "MorelZeroOne".to_string(),
                    "https://morel-zero-ai--comfy-qwen21-comfy.us-east.modal.run".to_string()
                ),
                (
                    "TheoXyZComfy".to_string(),
                    "https://theo-xyx-theo--2b6c1e5caa29dee8-comfy.us-east.modal.run".to_string()
                ),
            ]
            .as_slice()
        )
    );
    assert_eq!(vault.spawners("unknown"), None);

    // The legacy operator shape round-trips to the same registry (declaration
    // order preserved).
    let legacy = json!({
        "Modal": {
            "MorelZeroOne": "https://morel-zero-ai--comfy-qwen21-comfy.us-east.modal.run",
            "TheoXyZComfy": "https://theo-xyx-theo--2b6c1e5caa29dee8-comfy.us-east.modal.run"
        }
    });
    assert_eq!(ComfyVault::from_json(&legacy), vault);
    // A malformed legacy artifact degrades instead of panicking: a non-object
    // GPU is skipped (it could never index a spawner chain), while an object GPU
    // with no usable string URLs stays listed with an empty chain - the origin's
    // `Object.keys(registry)` would list that key too.
    assert_eq!(
        ComfyVault::from_json(&json!({"Modal": "not-a-map", "Other": {"S": 42}})),
        ComfyVault {
            cloud_service_endpoints: vec![("Other".to_string(), Vec::new())]
        }
    );

    // An exported document with no modal slot is refused, not degraded.
    assert!(
        ComfyVault::from_exported_json(&json!({
            "schema_version": 1,
            "vendors": []
        }))
        .is_err()
    );
}

#[test]
fn default_vault_artifact_is_the_generated_comfy_dashboard_document() {
    assert!(DEFAULT_VAULT_ARTIFACT.ends_with("config/vault/generated/comfy-dashboard.json"));
    assert_eq!(
        REGENERATION_COMMAND,
        "yarn workspace @config/vault export -- --consumer comfy-dashboard"
    );

    // A fresh clone has no generated/ directory (it is git-ignored), so absence
    // is legitimate; when the artifact exists it must parse. Either way nothing
    // static is fabricated.
    match load_default_vault() {
        Ok(vault) => assert!(!vault.available_gpus().is_empty()),
        Err(error) => {
            eprintln!("NOT CHECKED: {error} (run `{REGENERATION_COMMAND}` to produce the artifact)")
        }
    }
}

#[test]
fn active_run_registry_keys_by_root_and_workflow_and_generation() {
    let runs = ActiveRuns::new();
    let root_a = Path::new("/database-a");
    let root_b = Path::new("/database-b");
    assert!(runs.is_empty());

    runs.register(root_a, "wf", "gen");
    assert!(runs.is_active(root_a, "wf", "gen"));
    assert!(!runs.is_active(root_b, "wf", "gen"));
    assert!(!runs.is_active(root_a, "wf2", "gen"));
    assert!(!runs.is_active(root_a, "wf", "gen2"));
    assert_eq!(runs.len(), 1);
    assert_eq!(ActiveRuns::key(root_a, "wf", "gen"), "/database-a|wf|gen");

    // Duplicate registration is a set no-op; one unregister removes it.
    runs.register(root_a, "wf", "gen");
    assert_eq!(runs.len(), 1);
    runs.unregister(root_a, "wf", "gen");
    assert!(!runs.is_active(root_a, "wf", "gen"));
    assert!(runs.snapshot().is_empty());
    runs.clear();
}

#[test]
fn patch_fields_distinguish_absent_null_and_value() {
    // Absent members keep the stored value, explicit nulls clear nullable ones.
    let patch: GenerationPatch = serde_json::from_value(json!({
        "completedDate": null,
        "phase": "running",
        "attempts": 4,
        "runRequested": true,
        "podUrl": "https://pod.example/",
        "error": "boom"
    }))
    .unwrap();
    assert_eq!(patch.status, Field::Absent);
    assert_eq!(patch.completed_date, Field::Null);
    assert_eq!(patch.phase, Field::Value(GenerationPhase::Running));
    assert_eq!(patch.attempts, Field::Value(4));
    assert_eq!(patch.run_requested, Field::Value(true));
    assert_eq!(
        patch.pod_url,
        Field::Value("https://pod.example/".to_string())
    );
    assert_eq!(patch.generated_time, Field::Absent);
    assert_eq!(patch.result, Field::Absent);
    assert_eq!(patch.title, Field::Absent);
    assert!(patch.extra.is_empty());

    // The display title uses the same three-state presence contract: a value
    // sets it, an explicit null clears it.
    let title: GenerationPatch =
        serde_json::from_value(json!({"title": "Sunset over the lake"})).unwrap();
    assert_eq!(
        title.title,
        Field::Value("Sunset over the lake".to_string())
    );
    let cleared: GenerationPatch = serde_json::from_value(json!({"title": null})).unwrap();
    assert_eq!(cleared.title, Field::Null);

    // Unknown members are captured (the origin ignores them) but do not change
    // a provided field.
    let unknown: GenerationPatch =
        serde_json::from_value(json!({"mystery": {"nested": [1, 2]}})).unwrap();
    assert_eq!(unknown.extra.len(), 1);
    assert_eq!(unknown.extra["mystery"], json!({"nested": [1, 2]}));

    // The workflow patch emptiness rule is Object.keys(body).length === 0.
    let empty: WorkflowPatch = serde_json::from_value(json!({})).unwrap();
    assert!(empty.is_empty());
    let unknown_only: WorkflowPatch = serde_json::from_value(json!({"mystery": 1})).unwrap();
    assert!(!unknown_only.is_empty());
    let null_name: WorkflowPatch = serde_json::from_value(json!({"name": null})).unwrap();
    assert_eq!(null_name.name, Field::Null);
    assert!(!null_name.is_empty());
    let raw: WorkflowPatch = serde_json::from_value(json!({"raw": {"nodes": []}})).unwrap();
    assert_eq!(raw.raw, Field::Value(json!({"nodes": []})));
}

#[test]
fn result_asset_file_names_follow_the_endpoint_guard() {
    for valid in ["0", "12", "0.png", "3.MP4", "10.webp"] {
        assert!(is_result_asset_file_name(valid), "{valid}");
    }
    for invalid in [
        "", ".", ".png", "-1.png", "1..png", "a.png", "1/2.png", "1 png", "1.png ", "../1.png",
        "1.png/2", "1.p-ng",
    ] {
        assert!(!is_result_asset_file_name(invalid), "{invalid}");
    }
}

#[test]
fn generation_status_and_phase_wire_spellings_are_pinned() {
    assert_eq!(GenerationStatus::Pending.as_str(), "pending");
    assert_eq!(GenerationStatus::Processing.as_str(), "processing");
    assert_eq!(GenerationStatus::Completed.as_str(), "completed");
    assert_eq!(GenerationStatus::Failed.as_str(), "failed");
    assert!(GenerationStatus::Completed.is_terminal());
    assert!(GenerationStatus::Failed.is_terminal());
    assert!(!GenerationStatus::Pending.is_terminal());
    assert_eq!(
        GenerationStatus::from_str_lossy("cancelled"),
        GenerationStatus::Pending
    );

    assert_eq!(
        GenerationPhase::ALL.map(GenerationPhase::as_str),
        [
            "preparing",
            "spawning",
            "submitting",
            "running",
            "completed",
            "failed"
        ]
    );
    assert_eq!(
        GenerationPhase::parse("running"),
        Some(GenerationPhase::Running)
    );
    assert_eq!(GenerationPhase::parse("not-a-phase"), None);

    // Values serialized into a patch keep the lowercase enum spelling.
    let patch: GenerationPatch =
        serde_json::from_value(json!({"status": "processing", "phase": "submitting"})).unwrap();
    assert_eq!(patch.status, Field::Value(GenerationStatus::Processing));
    assert_eq!(patch.phase, Field::Value(GenerationPhase::Submitting));
    assert_eq!(
        serde_json::to_value(GenerationStatus::Processing).unwrap(),
        json!("processing")
    );
    assert_eq!(
        serde_json::to_value(GenerationPhase::Submitting).unwrap(),
        json!("submitting")
    );
}
