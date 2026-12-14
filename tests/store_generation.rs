//! Generation store contract: record shapes, naming/collisions, per-generation
//! serialization, optional run fields, summary projection, asset persistence,
//! legacy migration, log trail, restart reconciliation and concurrent updates.
//!
//! Expected values are taken from the TypeScript sources of record:
//!   * record/summary/phases/assets/logs - `generation-store.ts`
//!   * list/get heal + reconciliation     - `workflow-generate.ts`,
//!     `generation-reconcile.ts`, `active-runs.ts`
//!   * log read/synthesis/truncation      - `workflow-log.ts`

mod store_support;

use std::collections::HashMap;
use std::sync::Arc;

use base64::Engine as _;
use serde_json::{Map, Value, json};
use typecrate_comfy::active_runs::SERVER_RESTARTED_RUN_ERROR;
use typecrate_comfy::model::{
    Field, GenerationEntry, GenerationPatch, GenerationPhase, GenerationResultItem,
    GenerationStatus,
};
use typecrate_comfy::store::generation::{
    CreateGenerationInput, sanitize_generation_name, synthesize_generation_log_at,
};
use typecrate_comfy::store::{ComfyStore, StoreError};

use store_support::{TempRoot, iso_of, read_json, store_at, write_json};

const WORKFLOW: &str = "wf-generation";

/// Seed the parent `meta.json` (the create-generation recency touch needs it).
fn seed_workflow(root: &std::path::Path) {
    write_json(
        &root
            .join("comfy-workflows")
            .join(WORKFLOW)
            .join("meta.json"),
        &json!({"id": WORKFLOW, "modifiedDate": "2026-08-01T00:00:00.000Z"}),
    );
}

/// A prompt map from a JSON object.
fn prompt(value: Value) -> Map<String, Value> {
    value
        .as_object()
        .cloned()
        .expect("prompt fixture is an object")
}

fn base_entry(id: &str, document: Value) -> GenerationEntry {
    GenerationEntry {
        id: id.to_string(),
        title: None,
        status: GenerationStatus::Pending,
        created_date: "2026-08-05T10:00:00.000Z".to_string(),
        completed_date: None,
        generated_time: None,
        error: None,
        prompt: prompt(document),
        result: Vec::new(),
        run_requested: None,
        phase: None,
        pod_url: None,
        prompt_id: None,
        started_date: None,
        attempts: None,
    }
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

#[tokio::test]
async fn create_generation_keeps_the_historical_snapshot_shape_and_touches_the_parent() {
    let root = TempRoot::new("generation-create");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    let generation = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({"text": "snapshot"}))),
        )
        .await
        .expect("create succeeds");

    // Field ORDER and absent run members are contractual: the literal below is
    // the origin's `GenerationEntry` construction order minus runRequested/phase.
    assert_eq!(
        serde_json::to_string(&generation).unwrap(),
        format!(
            r#"{{"id":"06123456","status":"pending","createdDate":"{iso}","completedDate":null,"generatedTime":null,"error":null,"prompt":{{"text":"snapshot"}},"result":[]}}"#
        )
    );

    // The file holds the same record, pretty-printed with no trailing newline.
    let file = root
        .path()
        .join("comfy-workflows")
        .join(WORKFLOW)
        .join("generation/06123456.json");
    let text = std::fs::read_to_string(&file).unwrap();
    assert_eq!(
        text,
        serde_json::to_string_pretty(&serde_json::to_value(&generation).unwrap()).unwrap()
    );

    // The parent recency stamp is the SAME captured clock value.
    let meta = read_json(
        &root
            .path()
            .join("comfy-workflows")
            .join(WORKFLOW)
            .join("meta.json"),
    );
    assert_eq!(meta["modifiedDate"], iso);
}

#[tokio::test]
async fn server_owned_generation_seeds_run_fields_and_defaults_to_the_workflow_name() {
    let root = TempRoot::new("generation-run-create");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    let generation = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({"text": "resolved"})))
                .with_name("run-name")
                .server_owned(),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(&generation).unwrap(),
        json!({
            "id": "run-name",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {"text": "resolved"},
            "result": [],
            "runRequested": true,
            "phase": "preparing"
        })
    );

    // An unnamed server-owned run uses `<workflow display name>_<stamp>`.
    let prefixed = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({})))
                .with_name_prefix("SDXL Poster")
                .server_owned(),
        )
        .await
        .unwrap();
    assert_eq!(prefixed.id, "SDXL_Poster_06123456");
    assert_eq!(prefixed.created_date, iso);
    assert_eq!(prefixed.run_requested, Some(true));
    assert_eq!(prefixed.phase, Some(GenerationPhase::Preparing));

    // A prefix that sanitizes to nothing falls back to the bare timestamp.
    let blank_prefix = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({})))
                .with_name_prefix("...")
                .server_owned(),
        )
        .await
        .unwrap();
    assert_eq!(blank_prefix.id, "06123456");

    // An explicit sanitized name wins over the prefix.
    let explicit = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({})))
                .with_name("explicit run")
                .with_name_prefix("SDXL Poster")
                .server_owned(),
        )
        .await
        .unwrap();
    assert_eq!(explicit.id, "explicit_run");
}

#[tokio::test]
async fn generation_ids_collide_safely_including_across_concurrent_creates() {
    let root = TempRoot::new("generation-collision");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    // Sequential collision suffixes: -01, -02, ...
    let mut ids = Vec::new();
    for _ in 0..3 {
        let generation = store
            .create_generation(
                WORKFLOW,
                CreateGenerationInput::new(prompt(json!({}))).with_name("same"),
            )
            .await
            .unwrap();
        ids.push(generation.id);
    }
    assert_eq!(ids, vec!["same", "same-01", "same-02"]);

    // Concurrent creates with the SAME pinned clock and name must still get one
    // unique file each (create_new reservation under the directory lock).
    let store = Arc::new(store);
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            store
                .create_generation(
                    WORKFLOW,
                    CreateGenerationInput::new(prompt(json!({}))).with_name("race"),
                )
                .await
                .unwrap()
                .id
        }));
    }
    let mut raced = Vec::new();
    for task in tasks {
        raced.push(task.await.unwrap());
    }
    raced.sort();
    let mut expected: Vec<String> = vec!["race".to_string()];
    for counter in 1..16 {
        expected.push(format!("race-{counter:02}"));
    }
    expected.sort();
    assert_eq!(raced, expected);

    // Every reserved record is readable and carries its own id.
    for id in &raced {
        let entry = store
            .read_generation(WORKFLOW, id)
            .await
            .unwrap()
            .expect("the record exists");
        assert_eq!(&entry.id, id);
    }
}

#[tokio::test]
async fn on_durable_runs_after_the_json_is_durable_and_before_the_meta_touch() {
    let root = TempRoot::new("generation-ondurrable");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let store = Arc::new(store);

    let captured = Arc::new(std::sync::Mutex::new(None));
    let captured_for_callback = captured.clone();
    let store_for_callback = store.clone();

    let generation = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({"text": "hooked"})))
                .with_name("hook-order")
                .server_owned()
                .on_durable(move |entry| {
                    // Synchronous probe: the json must already be readable while
                    // the parent recency stamp is still untouched.
                    let file = store_for_callback
                        .generation_paths(WORKFLOW, &entry.id)
                        .unwrap()
                        .json;
                    let stored: Value =
                        serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap();
                    let meta: Value = serde_json::from_slice(
                        &std::fs::read(root_meta_path(&store_for_callback)).unwrap(),
                    )
                    .unwrap();
                    *captured_for_callback.lock().unwrap() =
                        Some((stored, meta["modifiedDate"].clone()));
                }),
        )
        .await
        .unwrap();

    let (stored, meta_at_callback) = captured
        .lock()
        .unwrap()
        .clone()
        .expect("the durable callback ran exactly once");
    assert_eq!(stored, serde_json::to_value(&generation).unwrap());
    assert_eq!(meta_at_callback, "2026-08-01T00:00:00.000Z");

    let meta = read_json(&root_meta_path(&store));
    assert_eq!(meta["modifiedDate"], generation.created_date);
}

fn root_meta_path(store: &ComfyStore) -> std::path::PathBuf {
    store
        .data_root()
        .join("comfy-workflows")
        .join(WORKFLOW)
        .join("meta.json")
}

#[tokio::test]
async fn patch_round_trips_every_optional_run_field_and_projects_the_summary() {
    let root = TempRoot::new("generation-patch");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({})))
                .with_name("round-trip")
                .server_owned(),
        )
        .await
        .unwrap();

    let patched = store
        .patch_generation(
            WORKFLOW,
            "round-trip",
            GenerationPatch {
                status: Field::Value(GenerationStatus::Processing),
                phase: Field::Value(GenerationPhase::Running),
                pod_url: Field::Value("https://pod.example/".to_string()),
                prompt_id: Field::Value("prompt-123".to_string()),
                started_date: Field::Value("2026-08-06T12:35:00.000Z".to_string()),
                attempts: Field::Value(2),
                error: Field::Null,
                ..GenerationPatch::default()
            },
        )
        .await
        .unwrap()
        .expect("the record exists");

    assert_eq!(
        serde_json::to_value(&patched).unwrap(),
        json!({
            "id": "round-trip",
            "status": "processing",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {},
            "result": [],
            "runRequested": true,
            "phase": "running",
            "podUrl": "https://pod.example/",
            "promptId": "prompt-123",
            "startedDate": "2026-08-06T12:35:00.000Z",
            "attempts": 2
        })
    );

    // A full read equals the patch response, and the summary carries the run
    // members in the origin's order with no prompt/url payloads.
    let stored = store
        .read_generation(WORKFLOW, "round-trip")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&stored).unwrap(),
        serde_json::to_value(&patched).unwrap()
    );
    assert_eq!(
        serde_json::to_value(stored.to_summary()).unwrap(),
        json!({
            "id": "round-trip",
            "status": "processing",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "resultCount": 0,
            "resultItems": [],
            "runRequested": true,
            "phase": "running",
            "podUrl": "https://pod.example/",
            "promptId": "prompt-123",
            "startedDate": "2026-08-06T12:35:00.000Z",
            "attempts": 2
        })
    );

    // Null clears the nullable members (the next read's value), and an absent
    // member keeps the stored one.
    let cleared = store
        .patch_generation(
            WORKFLOW,
            "round-trip",
            GenerationPatch {
                completed_date: Field::Null,
                generated_time: Field::Null,
                prompt_id: Field::Null,
                attempts: Field::Null,
                phase: Field::Null,
                ..GenerationPatch::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cleared.completed_date, None);
    assert_eq!(cleared.generated_time, None);
    assert_eq!(cleared.prompt_id, None);
    assert_eq!(cleared.attempts, None);
    assert_eq!(cleared.phase, None);
    // Absent members survive.
    assert_eq!(cleared.status, GenerationStatus::Processing);
    assert_eq!(cleared.pod_url.as_deref(), Some("https://pod.example/"));
    assert_eq!(cleared.run_requested, Some(true));

    // Patching a missing record is None (the origin's 404).
    assert!(
        store
            .patch_generation(WORKFLOW, "missing", GenerationPatch::default())
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn title_patch_persists_projects_and_leaves_the_id_and_absent_patches_alone() {
    let root = TempRoot::new("generation-title");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    let created = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({}))).with_name("title-target"),
        )
        .await
        .unwrap();
    // Creation is unchanged: `name` only selects the id, never a title, and a
    // record that never had a title keeps the historical JSON shape (the member
    // is absent, not null).
    assert_eq!(created.title, None);
    let paths = store.generation_paths(WORKFLOW, "title-target").unwrap();
    assert!(
        !std::fs::read_to_string(&paths.json)
            .unwrap()
            .contains("\"title\"")
    );
    assert_eq!(
        GenerationEntry::from_json(&read_json(&paths.json), "title-target")
            .unwrap()
            .title,
        None
    );

    // Setting the title persists it and returns the updated entry. `title`
    // directly follows `id` on the wire; the id is untouched.
    let titled = store
        .patch_generation(
            WORKFLOW,
            "title-target",
            GenerationPatch {
                title: Field::Value("Sunset over the lake".to_string()),
                ..GenerationPatch::default()
            },
        )
        .await
        .unwrap()
        .expect("the record exists");
    assert_eq!(titled.id, "title-target");
    assert_eq!(titled.title.as_deref(), Some("Sunset over the lake"));
    assert_eq!(
        serde_json::to_string(&titled).unwrap(),
        format!(
            r#"{{"id":"title-target","title":"Sunset over the lake","status":"pending","createdDate":"{iso}","completedDate":null,"generatedTime":null,"error":null,"prompt":{{}},"result":[]}}"#
        )
    );

    // The title lands in the SAME `<id>.json`; no rename, no sibling moves:
    // the id still keys the json, the log and the asset folder.
    assert_eq!(
        store
            .generation_paths(WORKFLOW, "title-target")
            .unwrap()
            .json,
        paths.json
    );
    assert_eq!(read_json(&paths.json)["title"], "Sunset over the lake");
    assert_eq!(paths.log.file_stem().unwrap(), "title-target");
    assert_eq!(paths.assets.file_name().unwrap(), "title-target");
    let mut names: Vec<String> = std::fs::read_dir(&paths.dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    assert_eq!(names, ["title-target.json"]);

    // Direct read and list/summary projection both expose the title.
    let reread = store
        .read_generation(WORKFLOW, "title-target")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reread.title.as_deref(), Some("Sunset over the lake"));
    let summaries = store.list_generations(WORKFLOW).await.unwrap();
    assert_eq!(
        serde_json::to_value(&summaries[0]).unwrap(),
        json!({
            "id": "title-target",
            "title": "Sunset over the lake",
            "status": "pending",
            "createdDate": iso,
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "resultCount": 0,
            "resultItems": []
        })
    );

    // A patch that omits `title` cannot erase it; the other members still patch
    // exactly as before.
    let patched = store
        .patch_generation(
            WORKFLOW,
            "title-target",
            GenerationPatch {
                status: Field::Value(GenerationStatus::Completed),
                error: Field::Value("boom".to_string()),
                ..GenerationPatch::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(patched.title.as_deref(), Some("Sunset over the lake"));
    assert_eq!(patched.status, GenerationStatus::Completed);
    assert_eq!(patched.error.as_deref(), Some("boom"));

    // An explicit null clears the title, returning the file to the historical
    // no-title shape (the member disappears rather than being written as null).
    let cleared = store
        .patch_generation(
            WORKFLOW,
            "title-target",
            GenerationPatch {
                title: Field::Null,
                ..GenerationPatch::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(cleared.title, None);
    assert_eq!(cleared.status, GenerationStatus::Completed);
    assert!(
        !std::fs::read_to_string(&paths.json)
            .unwrap()
            .contains("\"title\"")
    );
}

#[tokio::test]
async fn malformed_optional_run_fields_are_ignored_on_read() {
    let root = TempRoot::new("generation-malformed");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let generation_dir = root
        .path()
        .join("comfy-workflows")
        .join(WORKFLOW)
        .join("generation");
    std::fs::create_dir_all(&generation_dir).unwrap();
    std::fs::write(
        generation_dir.join("corrupt-fields.json"),
        serde_json::to_string(&json!({
            "id": "corrupt-fields",
            "status": "pending",
            "createdDate": "2026-08-06T12:00:00.000Z",
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {},
            "result": [],
            "runRequested": "yes",
            "phase": "not-a-phase",
            "podUrl": 42,
            "promptId": null,
            "startedDate": 0,
            "attempts": "many"
        }))
        .unwrap(),
    )
    .unwrap();

    let entry = store
        .read_generation(WORKFLOW, "corrupt-fields")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&entry).unwrap(),
        json!({
            "id": "corrupt-fields",
            "status": "pending",
            "createdDate": "2026-08-06T12:00:00.000Z",
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {},
            "result": []
        })
    );
    assert_eq!(
        serde_json::to_value(entry.to_summary()).unwrap(),
        json!({
            "id": "corrupt-fields",
            "status": "pending",
            "createdDate": "2026-08-06T12:00:00.000Z",
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "resultCount": 0,
            "resultItems": []
        })
    );
}

#[tokio::test]
async fn persist_result_assets_writes_index_named_files_and_normalizes_metadata() {
    let root = TempRoot::new("generation-assets");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let png = b"fake-png-bytes";
    let mp4 = b"fake-mp4-bytes!!";
    let mp3 = b"fake-mp3-bytes!";
    let results = vec![
        GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: format!("data:image/png;base64,{}", b64(png)),
            mime_type: "image/png".to_string(),
            size: 0,
            node_id: "1".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        },
        GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Video,
            url: format!("data:video/mp4;base64,{}", b64(mp4)),
            mime_type: "video/mp4".to_string(),
            size: 0,
            node_id: "2".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        },
        GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Audio,
            url: format!("data:audio/mpeg;base64,{}", b64(mp3)),
            mime_type: "audio/mpeg".to_string(),
            size: 0,
            node_id: "3".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        },
    ];

    let persisted = store
        .persist_result_assets(WORKFLOW, "assets-run", results)
        .await
        .unwrap();
    assert_eq!(
        persisted
            .iter()
            .map(|item| item.url.as_str())
            .collect::<Vec<_>>(),
        vec!["file:0.png", "file:1.mp4", "file:2.mp3"]
    );
    assert_eq!(
        persisted.iter().map(|item| item.size).collect::<Vec<_>>(),
        vec![png.len() as u64, mp4.len() as u64, mp3.len() as u64]
    );
    let assets = store
        .generation_paths(WORKFLOW, "assets-run")
        .unwrap()
        .assets;
    assert_eq!(std::fs::read(assets.join("0.png")).unwrap(), png.as_slice());
    assert_eq!(std::fs::read(assets.join("1.mp4")).unwrap(), mp4.as_slice());
    assert_eq!(std::fs::read(assets.join("2.mp3")).unwrap(), mp3.as_slice());

    // The data: meta MIME is used when the item has none; extension follows it.
    let fallback = store
        .persist_result_assets(
            WORKFLOW,
            "mime-fallback",
            vec![GenerationResultItem {
                kind: typecrate_comfy::model::GenerationResultKind::Image,
                url: "data:image/jpeg;base64,AAAA".to_string(),
                mime_type: String::new(),
                size: 0,
                node_id: String::new(),
                tags: Vec::new(),
                extra: Map::new(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(fallback[0].url, "file:0.jpg");
    assert_eq!(fallback[0].mime_type, "image/jpeg");
    assert_eq!(fallback[0].size, 3);

    // Remote/remote-less items are untouched and create no assets folder.
    let untouched = vec![
        GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Video,
            url: "https://cdn.example.com/a.mp4".to_string(),
            mime_type: "video/mp4".to_string(),
            size: 1,
            node_id: "1".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        },
        GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: "file:1.png".to_string(),
            mime_type: "image/png".to_string(),
            size: 2,
            node_id: "2".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        },
    ];
    let kept = store
        .persist_result_assets(WORKFLOW, "untouched", untouched.clone())
        .await
        .unwrap();
    assert_eq!(kept, untouched);
    assert!(
        !store
            .generation_paths(WORKFLOW, "untouched")
            .unwrap()
            .assets
            .exists()
    );

    // A malformed data URL (no comma) stays inline and writes nothing.
    let malformed_url = "data:image/png;base64".to_string();
    let malformed = store
        .persist_result_assets(
            WORKFLOW,
            "malformed",
            vec![GenerationResultItem {
                kind: typecrate_comfy::model::GenerationResultKind::Image,
                url: malformed_url.clone(),
                mime_type: "image/png".to_string(),
                size: 0,
                node_id: "1".to_string(),
                tags: Vec::new(),
                extra: Map::new(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(malformed[0].url, malformed_url);
    assert!(
        !store
            .generation_paths(WORKFLOW, "malformed")
            .unwrap()
            .assets
            .exists()
    );

    // An unknown MIME gets an extension-less `<index>` file.
    let unknown_mime = store
        .persist_result_assets(
            WORKFLOW,
            "unknown-mime",
            vec![GenerationResultItem {
                kind: typecrate_comfy::model::GenerationResultKind::Image,
                url: "data:application/octet-stream;base64,AAAA".to_string(),
                mime_type: String::new(),
                size: 0,
                node_id: String::new(),
                tags: Vec::new(),
                extra: Map::new(),
            }],
        )
        .await
        .unwrap();
    assert_eq!(unknown_mime[0].url, "file:0");
    assert_eq!(unknown_mime[0].mime_type, "application/octet-stream");
}

/// T18A: legacy `data:` payloads decode with the ONE Node `Buffer.from`
/// implementation. Malformed payloads are decodable (Node is infallible), so
/// they become asset files instead of staying inline; valid payloads are
/// unchanged. Expected bytes come from Node, not from this crate's decoder.
#[tokio::test]
async fn legacy_data_urls_use_node_lenient_base64_semantics() {
    let root = TempRoot::new("generation-base64-node");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let item = |url: &str, mime: &str| GenerationResultItem {
        kind: typecrate_comfy::model::GenerationResultKind::Image,
        url: url.to_string(),
        mime_type: mime.to_string(),
        size: 0,
        node_id: String::new(),
        tags: Vec::new(),
        extra: Map::new(),
    };
    let persisted = store
        .persist_result_assets(
            WORKFLOW,
            "node-base64",
            vec![
                item("data:image/png;base64,AAAAA", "image/png"),
                item("data:image/jpeg;base64,AA=A", ""),
            ],
        )
        .await
        .unwrap();

    assert_eq!(
        persisted,
        vec![
            GenerationResultItem {
                url: "file:0.png".to_string(),
                mime_type: "image/png".to_string(),
                size: 3,
                ..item("", "image/png")
            },
            GenerationResultItem {
                url: "file:1.jpg".to_string(),
                // Empty item MIME falls back to the data URL's MIME.
                mime_type: "image/jpeg".to_string(),
                size: 1,
                ..item("", "")
            },
        ]
    );
    let assets = store
        .generation_paths(WORKFLOW, "node-base64")
        .unwrap()
        .assets;
    assert_eq!(std::fs::read(assets.join("0.png")).unwrap(), vec![0, 0, 0]);
    assert_eq!(std::fs::read(assets.join("1.jpg")).unwrap(), vec![0]);
}

#[tokio::test]
async fn migrate_generation_assets_heals_once_and_rewrites_the_json() {
    let root = TempRoot::new("generation-migrate");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let bytes = b"legacy-payload";
    let legacy = GenerationEntry {
        result: vec![GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: format!("data:image/png;base64,{}", b64(bytes)),
            mime_type: "image/png".to_string(),
            size: 0,
            node_id: "1".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        }],
        ..base_entry("legacy", json!({}))
    };
    store
        .write_generation(WORKFLOW, "legacy", &legacy)
        .await
        .unwrap();

    let loaded = store
        .read_generation(WORKFLOW, "legacy")
        .await
        .unwrap()
        .unwrap();
    let migrated = store
        .migrate_generation_assets(WORKFLOW, "legacy", loaded)
        .await
        .unwrap();
    assert_eq!(migrated.result[0].url, "file:0.png");
    assert_eq!(migrated.result[0].size, bytes.len() as u64);
    let assets = store.generation_paths(WORKFLOW, "legacy").unwrap().assets;
    assert_eq!(
        std::fs::read(assets.join("0.png")).unwrap(),
        bytes.as_slice()
    );

    // The stored json was rewritten without base64.
    let json_path = store.generation_paths(WORKFLOW, "legacy").unwrap().json;
    let stored_text = std::fs::read_to_string(&json_path).unwrap();
    assert!(!stored_text.contains("base64"));
    let stored = GenerationEntry::from_json(&read_json(&json_path), "legacy").unwrap();
    assert_eq!(stored.result[0].url, "file:0.png");

    // Already-file-backed: the same entry is returned and the file is untouched.
    let before = std::fs::read_to_string(&json_path).unwrap();
    let loaded = store
        .read_generation(WORKFLOW, "legacy")
        .await
        .unwrap()
        .unwrap();
    let second = store
        .migrate_generation_assets(WORKFLOW, "legacy", loaded.clone())
        .await
        .unwrap();
    assert_eq!(second, loaded);
    assert_eq!(std::fs::read_to_string(&json_path).unwrap(), before);
}

/// REGRESSION (stale migration write): the read paths hand
/// `migrate_generation_assets` an entry observed BEFORE they persisted assets.
/// A concurrent tag/title write can commit after the observed entry. The
/// migration re-reads the CURRENT record under the record lock and derives the
/// assets from it, so the newer members are served and persisted unchanged.
#[tokio::test]
async fn migrate_generation_assets_preserves_newer_tags_and_title_from_a_stale_observation() {
    let root = TempRoot::new("generation-migrate-race");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let bytes = b"legacy-payload";
    let legacy = GenerationEntry {
        result: vec![GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: format!("data:image/png;base64,{}", b64(bytes)),
            mime_type: "image/png".to_string(),
            size: 0,
            node_id: "1".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        }],
        ..base_entry("race", json!({}))
    };
    store
        .write_generation(WORKFLOW, "race", &legacy)
        .await
        .unwrap();

    // The stale entry a read path holds while its asset writes are in flight.
    let stale = store
        .read_generation(WORKFLOW, "race")
        .await
        .unwrap()
        .unwrap();

    // A newer writer commits title/status and tags AFTER that observation.
    // Both writes take the same per-record lock the migration will take.
    store
        .patch_generation(
            WORKFLOW,
            "race",
            GenerationPatch {
                status: Field::Value(GenerationStatus::Completed),
                title: Field::Value("Edited after read".to_string()),
                ..GenerationPatch::default()
            },
        )
        .await
        .unwrap()
        .unwrap();
    store
        .update_result_tags(WORKFLOW, "race", 0, vec!["Portrait".to_string()])
        .await
        .unwrap();

    let migrated = store
        .migrate_generation_assets(WORKFLOW, "race", stale)
        .await
        .unwrap();

    // The served entry carries the migration AND every newer member.
    assert_eq!(migrated.title.as_deref(), Some("Edited after read"));
    assert_eq!(migrated.status, GenerationStatus::Completed);
    assert_eq!(migrated.result[0].tags, vec!["Portrait".to_string()]);
    assert_eq!(migrated.result[0].url, "file:0.png");
    assert_eq!(migrated.result[0].size, bytes.len() as u64);

    // The same is true on disk (the rewrite merged, never replaced).
    let stored = store
        .read_generation(WORKFLOW, "race")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.title.as_deref(), Some("Edited after read"));
    assert_eq!(stored.result[0].tags, vec!["Portrait".to_string()]);
    assert_eq!(stored.result[0].url, "file:0.png");
    assert_eq!(
        std::fs::read(
            store
                .generation_paths(WORKFLOW, "race")
                .unwrap()
                .assets
                .join("0.png")
        )
        .unwrap(),
        bytes.as_slice()
    );
}

/// REGRESSION (exact reviewer case - stale index-asset overwrite): a stale
/// observation with `data:first` must never republish `0.png=first` after a
/// fresh migration already made the current record `file:0.png=second`. The
/// whole migration is serialized on the record lock and derives its bytes from
/// the re-read CURRENT record, so the second migration sees `file:` and performs
/// no asset write at all. The former implementation wrote the stale bytes before
/// taking the lock, which left media serving `first` under a `file:0.png` json.
#[tokio::test]
async fn migrate_generation_assets_stale_observation_never_overwrites_current_asset_bytes() {
    let root = TempRoot::new("generation-migrate-stale-bytes");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let first_bytes = b"first-payload";
    let second_bytes = b"second-payload";

    // 1. The original record with the FIRST inline payload and old metadata.
    let first = GenerationEntry {
        result: vec![GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: format!("data:image/png;base64,{}", b64(first_bytes)),
            mime_type: "image/png".to_string(),
            size: 0,
            node_id: "1".to_string(),
            tags: vec!["Old".to_string()],
            extra: Map::new(),
        }],
        ..base_entry("stale-bytes", json!({}))
    };
    store
        .write_generation(WORKFLOW, "stale-bytes", &first)
        .await
        .unwrap();

    // 2. The stale observation a read path holds (first payload, old metadata).
    let stale = store
        .read_generation(WORKFLOW, "stale-bytes")
        .await
        .unwrap()
        .unwrap();

    // 3. The CURRENT record becomes the second payload with new metadata.
    let mut current = first;
    current.status = GenerationStatus::Completed;
    current.title = Some("Edited after read".to_string());
    current.result[0].url = format!("data:image/png;base64,{}", b64(second_bytes));
    current.result[0].tags = vec!["Kept".to_string()];
    store
        .write_generation(WORKFLOW, "stale-bytes", &current)
        .await
        .unwrap();

    // 4. A FRESH migration converts the current record: json file:0.png,
    //    asset 0.png = second.
    let fresh = store
        .read_generation(WORKFLOW, "stale-bytes")
        .await
        .unwrap()
        .unwrap();
    let migrated_current = store
        .migrate_generation_assets(WORKFLOW, "stale-bytes", fresh)
        .await
        .unwrap();
    assert_eq!(migrated_current.result[0].url, "file:0.png");
    let assets = store
        .generation_paths(WORKFLOW, "stale-bytes")
        .unwrap()
        .assets;
    assert_eq!(
        std::fs::read(assets.join("0.png")).unwrap(),
        second_bytes.as_slice()
    );

    // 5. The stale observation now runs its migration. It must observe the
    //    current `file:` state and publish nothing (old code republished
    //    `0.png=first` here, corrupting the media bytes).
    let served = store
        .migrate_generation_assets(WORKFLOW, "stale-bytes", stale)
        .await
        .unwrap();
    assert_eq!(served.result[0].url, "file:0.png");
    assert_eq!(served.result[0].tags, vec!["Kept".to_string()]);
    assert_eq!(served.title.as_deref(), Some("Edited after read"));
    assert_eq!(served.status, GenerationStatus::Completed);

    // The asset bytes remain the CURRENT payload, never the stale observation's.
    assert_eq!(
        std::fs::read(assets.join("0.png")).unwrap(),
        second_bytes.as_slice()
    );
    let stored = store
        .read_generation(WORKFLOW, "stale-bytes")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.result[0].url, "file:0.png");
    assert_eq!(stored.result[0].tags, vec!["Kept".to_string()]);
    assert_eq!(stored.title.as_deref(), Some("Edited after read"));
    assert_eq!(stored.status, GenerationStatus::Completed);
}

/// A migration that runs after the generation was deleted returns the last
/// observation and never recreates the record or its asset folder.
#[tokio::test]
async fn migrate_generation_assets_does_not_resurrect_a_deleted_generation() {
    let root = TempRoot::new("generation-migrate-deleted");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let bytes = b"deleted-payload";
    let legacy = GenerationEntry {
        result: vec![GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: format!("data:image/png;base64,{}", b64(bytes)),
            mime_type: "image/png".to_string(),
            size: 0,
            node_id: "1".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        }],
        ..base_entry("deleted", json!({}))
    };
    store
        .write_generation(WORKFLOW, "deleted", &legacy)
        .await
        .unwrap();
    let stale = store
        .read_generation(WORKFLOW, "deleted")
        .await
        .unwrap()
        .unwrap();

    assert!(store.delete_generation(WORKFLOW, "deleted").await.unwrap());

    // The record lock finds no current record: the observation is returned and
    // no index-named asset write happens.
    let served = store
        .migrate_generation_assets(WORKFLOW, "deleted", stale)
        .await
        .unwrap();
    assert_eq!(
        served.result[0].url,
        format!("data:image/png;base64,{}", b64(bytes))
    );
    let paths = store.generation_paths(WORKFLOW, "deleted").unwrap();
    assert!(!paths.json.exists(), "the deleted record is not recreated");
    assert!(
        !paths.assets.exists(),
        "no asset folder is recreated for a deleted record"
    );
}

#[tokio::test]
async fn delete_generation_removes_json_log_and_assets_and_reports_missing() {
    let root = TempRoot::new("generation-delete");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({}))).with_name("doomed"),
        )
        .await
        .unwrap();
    store
        .append_generation_log(WORKFLOW, "doomed", "line")
        .await;
    store
        .persist_result_assets(
            WORKFLOW,
            "doomed",
            vec![GenerationResultItem {
                kind: typecrate_comfy::model::GenerationResultKind::Image,
                url: "data:image/png;base64,AAAA".to_string(),
                mime_type: "image/png".to_string(),
                size: 0,
                node_id: "1".to_string(),
                tags: Vec::new(),
                extra: Map::new(),
            }],
        )
        .await
        .unwrap();
    let paths = store.generation_paths(WORKFLOW, "doomed").unwrap();
    assert!(paths.json.exists() && paths.log.exists() && paths.assets.exists());

    assert!(store.delete_generation(WORKFLOW, "doomed").await.unwrap());
    assert!(!paths.json.exists());
    assert!(!paths.log.exists());
    assert!(!paths.assets.exists());
    assert!(!store.delete_generation(WORKFLOW, "doomed").await.unwrap());
}

#[tokio::test]
async fn append_log_keeps_lines_in_order_and_read_serves_them_verbatim() {
    let root = TempRoot::new("generation-log");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({}))).with_name("logged"),
        )
        .await
        .unwrap();
    store
        .append_generation_log(
            WORKFLOW,
            "logged",
            "Generation started — submitting to https://pod:8188/",
        )
        .await;
    store
        .append_generation_log(WORKFLOW, "logged", "Enqueued — prompt_id: abc")
        .await;

    let expected = format!(
        "[{iso}] Generation started — submitting to https://pod:8188/\n[{iso}] Enqueued — prompt_id: abc\n"
    );
    let log_path = store.generation_paths(WORKFLOW, "logged").unwrap().log;
    assert_eq!(std::fs::read_to_string(&log_path).unwrap(), expected);
    assert_eq!(
        store.read_generation_log(WORKFLOW, "logged").await.unwrap(),
        Some(expected)
    );
    assert_eq!(
        store
            .read_generation_log(WORKFLOW, "missing")
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn synthesize_log_matches_the_origin_lines_exactly() {
    let failed = GenerationEntry {
        status: GenerationStatus::Failed,
        completed_date: Some("2026-08-01T00:00:10.000Z".to_string()),
        generated_time: Some("10.0s".to_string()),
        error: Some("KSampler exploded".to_string()),
        ..base_entry("failed", json!({}))
    };
    assert_eq!(
        synthesize_generation_log_at(&failed, "2026-08-06T00:00:00.000Z"),
        [
            "(no .log file recorded for this generation — trail synthesized from the generation json)",
            "",
            "[2026-08-05T10:00:00.000Z] Generation created (status: pending)",
            "[2026-08-01T00:00:10.000Z] Generation FAILED in 10.0s",
            "Error: KSampler exploded",
        ]
        .join("\n")
    );

    let processing = GenerationEntry {
        status: GenerationStatus::Processing,
        ..base_entry("processing", json!({}))
    };
    assert_eq!(
        synthesize_generation_log_at(&processing, "2026-08-06T08:00:00.000Z"),
        [
            "(no .log file recorded for this generation — trail synthesized from the generation json)",
            "",
            "[2026-08-05T10:00:00.000Z] Generation created (status: pending)",
            "[2026-08-06T08:00:00.000Z] Current status: processing (not finished)",
        ]
        .join("\n")
    );

    let completed = GenerationEntry {
        status: GenerationStatus::Completed,
        completed_date: Some("2026-08-05T10:00:05.000Z".to_string()),
        generated_time: None,
        result: vec![GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: "file:0.png".to_string(),
            mime_type: "image/png".to_string(),
            size: 1,
            node_id: "1".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        }],
        ..base_entry("completed", json!({}))
    };
    assert_eq!(
        synthesize_generation_log_at(&completed, "ignored"),
        [
            "(no .log file recorded for this generation — trail synthesized from the generation json)",
            "",
            "[2026-08-05T10:00:00.000Z] Generation created (status: pending)",
            "[2026-08-05T10:00:05.000Z] Generation COMPLETED",
            "1 result(s)",
        ]
        .join("\n")
    );

    // The store method pins its clock; read_generation_log uses it when the
    // .log file is absent.
    let root = TempRoot::new("generation-synth");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    store
        .write_generation(WORKFLOW, "processing", &processing)
        .await
        .unwrap();
    // The "current status" line carries the pinned clock's UTC ISO form. The
    // local calculator's conversion is the expected operand, so this stays
    // exact in every time zone while still pinning the line format.
    let now_iso = iso_of(&local);
    assert_eq!(
        store
            .read_generation_log(WORKFLOW, "processing")
            .await
            .unwrap(),
        Some(format!(
            "{}\n\n{}\n[{}] Current status: processing (not finished)",
            "(no .log file recorded for this generation — trail synthesized from the generation json)",
            "[2026-08-05T10:00:00.000Z] Generation created (status: pending)",
            now_iso
        ))
    );
}

#[tokio::test]
async fn large_logs_are_served_in_full() {
    let root = TempRoot::new("generation-log-full");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({}))).with_name("big-log"),
        )
        .await
        .unwrap();

    // Well beyond the old 256 KiB response cap: the whole trail comes back.
    let filler = "A".repeat(512 * 1024);
    let content = format!("{filler}\nTAIL\n");
    let log_path = store.generation_paths(WORKFLOW, "big-log").unwrap().log;
    std::fs::write(&log_path, content.as_bytes()).unwrap();

    assert_eq!(
        store
            .read_generation_log(WORKFLOW, "big-log")
            .await
            .unwrap(),
        Some(content)
    );
}

#[tokio::test]
async fn restart_reconciliation_fails_only_orphaned_server_owned_runs() {
    let root = TempRoot::new("generation-reconcile");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    let mut run_pending = base_entry("run-pending", json!({"id": "run-pending"}));
    run_pending.run_requested = Some(true);
    run_pending.phase = Some(GenerationPhase::Preparing);
    let mut run_processing = base_entry("run-processing", json!({"id": "run-processing"}));
    run_processing.status = GenerationStatus::Processing;
    run_processing.run_requested = Some(true);
    run_processing.phase = Some(GenerationPhase::Running);
    let snapshot_pending = base_entry("snapshot-pending", json!({}));
    let mut run_active = base_entry("run-active", json!({}));
    run_active.run_requested = Some(true);
    run_active.phase = Some(GenerationPhase::Submitting);
    let mut run_complete = base_entry("run-complete", json!({}));
    run_complete.status = GenerationStatus::Completed;
    run_complete.completed_date = Some("2026-08-05T10:00:10.000Z".to_string());
    run_complete.run_requested = Some(true);
    run_complete.phase = Some(GenerationPhase::Completed);

    for entry in [
        &run_pending,
        &run_processing,
        &snapshot_pending,
        &run_active,
        &run_complete,
    ] {
        store
            .write_generation(WORKFLOW, &entry.id, entry)
            .await
            .unwrap();
    }
    store
        .active_runs()
        .register(root.path(), WORKFLOW, "run-active");

    let summaries = store.list_generations(WORKFLOW).await.unwrap();
    let by_id: HashMap<&str, Value> = summaries
        .iter()
        .map(|summary| (summary.id.as_str(), serde_json::to_value(summary).unwrap()))
        .collect();

    let orphan_common = json!({
        "status": "failed",
        "phase": "failed",
        "error": SERVER_RESTARTED_RUN_ERROR,
        "completedDate": iso,
        "resultCount": 0,
        "resultItems": []
    });
    let pending = by_id["run-pending"].as_object().unwrap();
    let mut expected_pending = orphan_common.clone();
    expected_pending["id"] = json!("run-pending");
    expected_pending["createdDate"] = json!("2026-08-05T10:00:00.000Z");
    expected_pending["generatedTime"] = Value::Null;
    expected_pending["runRequested"] = json!(true);
    for (key, value) in expected_pending.as_object().unwrap() {
        assert_eq!(pending.get(key), Some(value), "run-pending.{key}");
    }

    let processing = by_id["run-processing"].as_object().unwrap();
    assert_eq!(processing["status"], "failed");
    assert_eq!(processing["phase"], "failed");
    assert_eq!(processing["error"], SERVER_RESTARTED_RUN_ERROR);
    assert_eq!(processing["completedDate"], iso);

    // Historical snapshot keeps its exact shape/status.
    assert_eq!(
        by_id["snapshot-pending"],
        json!({
            "id": "snapshot-pending",
            "status": "pending",
            "createdDate": "2026-08-05T10:00:00.000Z",
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "resultCount": 0,
            "resultItems": []
        })
    );
    // A live registration is never failed.
    assert_eq!(by_id["run-active"]["status"], "pending");
    assert_eq!(by_id["run-active"]["phase"], "submitting");
    assert_eq!(by_id["run-active"]["error"], Value::Null);
    // Already-terminal runs are untouched.
    assert_eq!(by_id["run-complete"]["status"], "completed");
    assert_eq!(by_id["run-complete"]["phase"], "completed");
    assert_eq!(
        by_id["run-complete"]["completedDate"],
        "2026-08-05T10:00:10.000Z"
    );

    // The persisted json is terminal too.
    let stored = store
        .read_generation(WORKFLOW, "run-pending")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.status, GenerationStatus::Failed);
    assert_eq!(stored.phase, Some(GenerationPhase::Failed));
    assert_eq!(stored.error.as_deref(), Some(SERVER_RESTARTED_RUN_ERROR));

    // A read of an orphan appends one explicit FAILED log line.
    let mut fresh = base_entry("run-orphan", json!({}));
    fresh.run_requested = Some(true);
    fresh.phase = Some(GenerationPhase::Spawning);
    store
        .write_generation(WORKFLOW, "run-orphan", &fresh)
        .await
        .unwrap();
    let reconciled = store
        .get_generation(WORKFLOW, "run-orphan")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reconciled.status, GenerationStatus::Failed);
    assert_eq!(reconciled.phase, Some(GenerationPhase::Failed));
    assert_eq!(reconciled.completed_date.as_deref(), Some(iso.as_str()));
    let log = std::fs::read_to_string(store.generation_paths(WORKFLOW, "run-orphan").unwrap().log)
        .unwrap();
    assert_eq!(
        log,
        format!("[{iso}] Generation FAILED: {SERVER_RESTARTED_RUN_ERROR}\n")
    );
}

/// Regression for T16's completion-vs-orphan race: a GET/list reconciliation
/// that read a live record BEFORE the tracker persisted its terminal state and
/// the orchestrator unregistered the run must never overwrite that terminal
/// state with SERVER_RESTARTED_RUN_ERROR. The stale entry below reproduces the
/// exact read window deterministically; the stress loop then races a real
/// `get_generation` against terminal persistence + unregistration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stale_reconciliation_never_overwrites_completed_or_failed_terminal_state() {
    let root = TempRoot::new("generation-reconcile-terminal-race");
    seed_workflow(root.path());
    let (store, _local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    // Deterministic stale-read window, once for each terminal status.
    let cases = [
        (
            "race-completed",
            GenerationStatus::Completed,
            GenerationPhase::Completed,
            None,
        ),
        (
            "race-failed",
            GenerationStatus::Failed,
            GenerationPhase::Failed,
            Some("pod execution failed"),
        ),
    ];
    for (id, status, phase, error) in cases {
        let mut live = base_entry(id, json!({"text": id}));
        live.status = GenerationStatus::Processing;
        live.run_requested = Some(true);
        live.phase = Some(GenerationPhase::Running);
        store.write_generation(WORKFLOW, id, &live).await.unwrap();

        // This is the GET's stale read: nonterminal, with the live run already
        // holding no registration (the tracker persisted + the orchestrator
        // unregistered after the read in the real race).
        let stale = store.read_generation(WORKFLOW, id).await.unwrap().unwrap();
        let mut terminal = stale.clone();
        terminal.status = status;
        terminal.phase = Some(phase);
        terminal.error = error.map(str::to_string);
        terminal.completed_date = Some("2026-08-06T04:35:10.000Z".to_string());
        terminal.generated_time = Some("0.4s".to_string());
        terminal.result = Vec::new();
        store
            .write_generation(WORKFLOW, id, &terminal)
            .await
            .unwrap();

        let reconciled = store
            .reconcile_generation_run(WORKFLOW, stale)
            .await
            .unwrap();
        assert_eq!(reconciled, terminal, "{id}: reconciliation must serve disk");
        assert_eq!(
            store.read_generation(WORKFLOW, id).await.unwrap().unwrap(),
            terminal,
            "{id}: terminal json was overwritten"
        );
        // No restart-failure log line may be appended for a terminal run.
        assert!(
            !store.generation_paths(WORKFLOW, id).unwrap().log.exists(),
            "{id}: an orphan log line was written for a terminal run"
        );
    }

    // Stress the real interleaving: get_generation runs concurrently with the
    // terminal patch, then the active registration disappears. Every outcome
    // must preserve the terminal json.
    let store = Arc::new(store);
    let root_path = root.path().to_path_buf();
    for index in 0..64 {
        for (label, status, phase, error) in [
            (
                "completed",
                GenerationStatus::Completed,
                GenerationPhase::Completed,
                None,
            ),
            (
                "failed",
                GenerationStatus::Failed,
                GenerationPhase::Failed,
                Some("tracker terminal failure"),
            ),
        ] {
            let id = format!("race-{label}-{index}");
            let mut live = base_entry(&id, json!({"index": index}));
            live.status = GenerationStatus::Processing;
            live.run_requested = Some(true);
            live.phase = Some(GenerationPhase::Running);
            store.write_generation(WORKFLOW, &id, &live).await.unwrap();
            store.active_runs().register(&root_path, WORKFLOW, &id);

            let reader = {
                let store = Arc::clone(&store);
                let id = id.clone();
                tokio::spawn(async move {
                    store
                        .get_generation(WORKFLOW, &id)
                        .await
                        .unwrap()
                        .expect("record exists")
                })
            };
            let writer = {
                let store = Arc::clone(&store);
                let id = id.clone();
                let root_path = root_path.clone();
                let error = error.map(str::to_string);
                tokio::spawn(async move {
                    store
                        .patch_generation(
                            WORKFLOW,
                            &id,
                            GenerationPatch {
                                status: Field::Value(status),
                                phase: Field::Value(phase),
                                error: match error {
                                    Some(error) => Field::Value(error),
                                    None => Field::Null,
                                },
                                generated_time: Field::Value("0.4s".to_string()),
                                completed_date: Field::Value(
                                    "2026-08-06T04:35:10.000Z".to_string(),
                                ),
                                ..GenerationPatch::default()
                            },
                        )
                        .await
                        .unwrap();
                    store.active_runs().unregister(&root_path, WORKFLOW, &id);
                })
            };
            let (read, written) = tokio::join!(reader, writer);
            written.unwrap();
            let read = read.unwrap();
            // The reader may observe the live record (processing) or the
            // terminal record, but NEVER the restart-failure verdict.
            assert!(
                read.status != GenerationStatus::Failed
                    || read.error.as_deref() != Some(SERVER_RESTARTED_RUN_ERROR),
                "{id}: GET overwrote a terminal run"
            );
            let stored = store.read_generation(WORKFLOW, &id).await.unwrap().unwrap();
            assert_eq!(stored.status, status, "{id}");
            assert_eq!(stored.phase, Some(phase), "{id}");
            assert_eq!(stored.error, error.map(str::to_string), "{id}");
            assert_eq!(
                stored.completed_date.as_deref(),
                Some("2026-08-06T04:35:10.000Z"),
                "{id}"
            );
        }
    }
}

#[tokio::test]
async fn list_generations_sorts_newest_first_and_projects_summaries_without_payloads() {
    let root = TempRoot::new("generation-list");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let mut old = base_entry("old", json!({"heavy": {"nodes": [1, 2, 3]}}));
    old.status = GenerationStatus::Completed;
    old.created_date = "2026-08-01T00:00:00.000Z".to_string();
    old.completed_date = Some("2026-08-01T00:00:05.000Z".to_string());
    old.generated_time = Some("5.0s".to_string());
    old.result = vec![GenerationResultItem {
        kind: typecrate_comfy::model::GenerationResultKind::Image,
        url: "file:0.png".to_string(),
        mime_type: "image/png".to_string(),
        size: 123,
        node_id: "9".to_string(),
        tags: Vec::new(),
        extra: Map::new(),
    }];
    let mut new = base_entry("new", json!({}));
    new.created_date = "2026-08-03T00:00:00.000Z".to_string();
    let mut missing_date = base_entry("no-date", json!({}));
    missing_date.created_date = String::new();

    for entry in [&old, &new, &missing_date] {
        store
            .write_generation(WORKFLOW, &entry.id, entry)
            .await
            .unwrap();
    }

    let summaries = store.list_generations(WORKFLOW).await.unwrap();
    assert_eq!(
        summaries
            .iter()
            .map(|summary| summary.id.as_str())
            .collect::<Vec<_>>(),
        vec!["new", "old", "no-date"]
    );
    assert_eq!(
        serde_json::to_value(&summaries[1]).unwrap(),
        json!({
            "id": "old",
            "status": "completed",
            "createdDate": "2026-08-01T00:00:00.000Z",
            "completedDate": "2026-08-01T00:00:05.000Z",
            "generatedTime": "5.0s",
            "error": null,
            "resultCount": 1,
            // exactly the display metadata - the heavy url is absent
            "resultItems": [{"type": "image", "mimeType": "image/png", "size": 123, "nodeId": "9"}]
        })
    );
    // The projection has no prompt key at all.
    assert!(
        serde_json::to_value(&summaries[1])
            .unwrap()
            .as_object()
            .unwrap()
            .get("prompt")
            .is_none()
    );

    // Missing generation folder -> empty list.
    let empty_root = TempRoot::new("generation-list-empty");
    let (empty_store, _) = store_at(empty_root.path(), 2026, 8, 6, 12, 34, 56);
    assert!(
        empty_store
            .list_generations("absent")
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn create_generation_without_a_parent_meta_fails_after_the_record_is_durable() {
    let root = TempRoot::new("generation-orphan-parent");
    // No seed_workflow: the generation json write succeeds, the recency touch
    // cannot (the origin throws there too, AFTER durability).
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let outcome = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({"text": "orphaned"}))).with_name("orphan"),
        )
        .await;
    assert!(matches!(outcome, Err(StoreError::WorkflowNotFound(id)) if id == WORKFLOW));
    // The record is durable even though the call rejected.
    let stored = store
        .read_generation(WORKFLOW, "orphan")
        .await
        .unwrap()
        .expect("the generation was written before the meta touch failed");
    assert_eq!(stored.id, "orphan");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_reads_never_observe_a_partial_generation_record() {
    let root = TempRoot::new("generation-concurrent-read");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let store = Arc::new(store);

    // A payload large enough that an in-place truncate+write would be visible
    // as a torn document to a concurrent reader.
    let blob = "x".repeat(128 * 1024);
    let created = store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({"blob": blob}))).with_name("racy"),
        )
        .await
        .unwrap();
    assert_eq!(created.id, "racy");

    let writer = {
        let store = store.clone();
        tokio::spawn(async move {
            for attempts in 0..40u64 {
                store
                    .patch_generation(
                        WORKFLOW,
                        "racy",
                        GenerationPatch {
                            attempts: Field::Value(attempts),
                            generated_time: Field::Value(format!("{attempts}.0s")),
                            ..GenerationPatch::default()
                        },
                    )
                    .await
                    .unwrap()
                    .expect("the record exists");
            }
        })
    };

    let mut readers = Vec::new();
    for _ in 0..4 {
        let store = store.clone();
        let expected_blob = blob.clone();
        readers.push(tokio::spawn(async move {
            for _ in 0..100 {
                // Atomic temp+rename publish: every read is a COMPLETE record,
                // never a truncated one (which would read as None).
                let entry = store
                    .read_generation(WORKFLOW, "racy")
                    .await
                    .unwrap()
                    .expect("a concurrent reader must never see a partial record");
                assert_eq!(entry.id, "racy");
                assert_eq!(entry.prompt["blob"].as_str(), Some(expected_blob.as_str()));
            }
        }));
    }
    writer.await.unwrap();
    for reader in readers {
        reader.await.unwrap();
    }
    let final_entry = store
        .read_generation(WORKFLOW, "racy")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_entry.attempts, Some(39));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_patches_serialize_into_one_complete_record() {
    let root = TempRoot::new("generation-concurrent-patch");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let store = Arc::new(store);
    store
        .create_generation(
            WORKFLOW,
            CreateGenerationInput::new(prompt(json!({}))).with_name("concurrent"),
        )
        .await
        .unwrap();

    let mut tasks = Vec::new();
    let patches = vec![
        GenerationPatch {
            status: Field::Value(GenerationStatus::Completed),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            phase: Field::Value(GenerationPhase::Completed),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            pod_url: Field::Value("https://pod.example/".to_string()),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            prompt_id: Field::Value("prompt-1".to_string()),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            started_date: Field::Value("2026-08-06T12:35:00.000Z".to_string()),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            attempts: Field::Value(3),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            generated_time: Field::Value("1.5s".to_string()),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            completed_date: Field::Value("2026-08-06T12:36:30.000Z".to_string()),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            error: Field::Value("boom".to_string()),
            ..GenerationPatch::default()
        },
        GenerationPatch {
            run_requested: Field::Value(false),
            ..GenerationPatch::default()
        },
    ];
    for patch in patches {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            store
                .patch_generation(WORKFLOW, "concurrent", patch)
                .await
                .unwrap()
                .expect("the record exists")
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    // Every distinct write survived - no read-modify-write lost an update.
    let final_entry = store
        .read_generation(WORKFLOW, "concurrent")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_entry.status, GenerationStatus::Completed);
    assert_eq!(final_entry.phase, Some(GenerationPhase::Completed));
    assert_eq!(final_entry.pod_url.as_deref(), Some("https://pod.example/"));
    assert_eq!(final_entry.prompt_id.as_deref(), Some("prompt-1"));
    assert_eq!(
        final_entry.started_date.as_deref(),
        Some("2026-08-06T12:35:00.000Z")
    );
    assert_eq!(final_entry.attempts, Some(3));
    assert_eq!(final_entry.generated_time.as_deref(), Some("1.5s"));
    assert_eq!(
        final_entry.completed_date.as_deref(),
        Some("2026-08-06T12:36:30.000Z")
    );
    assert_eq!(final_entry.error.as_deref(), Some("boom"));
    // A stored `runRequested: false` is dropped by the read normalization
    // (`runRequested === true` is the only value the origin carries), while the
    // other nine writes all survived.
    assert_eq!(final_entry.run_requested, None);
    assert_eq!(final_entry.created_date, iso_of(&local));
}

#[tokio::test]
async fn generation_name_sanitization_matches_the_origin_rules() {
    assert_eq!(sanitize_generation_name("SDXL Poster"), "SDXL_Poster");
    assert_eq!(sanitize_generation_name("  .hidden  name  "), "hidden_name");
    assert_eq!(sanitize_generation_name("a<b>c:d"), "a-b-c-d");
    assert_eq!(sanitize_generation_name("a/b\\c"), "a-b-c");
    assert_eq!(sanitize_generation_name("name..."), "name");
    assert_eq!(sanitize_generation_name("..."), "");
    assert_eq!(sanitize_generation_name("a\u{1}b"), "a-b");
    assert_eq!(sanitize_generation_name(&"x".repeat(200)), "x".repeat(150));
    // JS whitespace trimming includes U+FEFF.
    assert_eq!(sanitize_generation_name("\u{feff}name\u{feff}"), "name");
}

#[tokio::test]
async fn generation_ids_are_confined_to_one_path_component() {
    let root = TempRoot::new("generation-traversal");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    for hostile in ["../escape", "a/b", "a\\b", "..", ".", "", "a\0b", "C:evil"] {
        let read = store.read_generation(WORKFLOW, hostile).await;
        assert!(
            matches!(read, Err(StoreError::InvalidGenerationId(_))),
            "expected {hostile:?} to be refused, got {read:?}"
        );
        let patch = store
            .patch_generation(WORKFLOW, hostile, GenerationPatch::default())
            .await;
        assert!(matches!(patch, Err(StoreError::InvalidGenerationId(_))));
        let delete = store.delete_generation(WORKFLOW, hostile).await;
        assert!(matches!(delete, Err(StoreError::InvalidGenerationId(_))));
    }
    assert!(!root.path().parent().unwrap().join("escape").exists());
}
