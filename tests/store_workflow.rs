//! Workflow store contract: create/list/search/get/patch/delete, metadata
//! extraction, naming/collision rules and the storage-boundary id safety.
//!
//! Expected values are taken from the TypeScript sources of record, not from
//! this build's observed output:
//!   * create/meta literal + extraction - `workflow-create.ts:24-166`
//!   * list normalization/search/sort    - `workflow-list.ts:26-86`
//!   * get response shape                - `workflow-get.ts:40-63`
//!   * patch field/tag rules             - `workflow-patch.ts:78-140`

mod store_support;

use std::sync::Arc;

use serde_json::{Value, json};
use typecrate_comfy::model::{
    CreateWorkflowInput, Field, WORKFLOW_DOCUMENT_FILE, WORKFLOW_META_FILE, WorkflowPatch,
};
use typecrate_comfy::store::{StoreError, workflow::count_nodes, workflow::extract_tags};
use typecrate_comfy::time::Clock;

use store_support::{TempRoot, iso_of, read_json, store_at, write_json};

/// The npm/cargo version handshake pinned in package.json.
#[test]
fn version_matches_npm_line() {
    assert_eq!(typecrate_comfy::version(), "1.0.2");
    assert_eq!(typecrate_comfy::CRATE_NAME, "typecrate_comfy");
}

/// The editor-format document used by most tests. Deliberately contains:
///   * a seed above 2^53 and one above u64 (lossless-number requirement);
///   * a float that has no short decimal form;
///   * two node types, one repeated with different casing;
///   * extra.inputFields, the mirrored Input markings.
const EDITOR_DOCUMENT: &str = r#"{
    "nodes": [
        {"id": 3, "type": "CLIPTextEncode", "widgets_values": ["a cat"], "pos": [10, 20]},
        {"id": 4, "type": "KSampler", "widgets_values": [12345678901234567890]},
        {"id": 5, "type": "KSampler", "widgets_values": [0.30000000000000004]},
        {"id": 6, "type": "Note"}
    ],
    "bigSeed": 18446744073709551615,
    "hugeSeed": 123456789012345678901234567890,
    "links": [[1, 0, 0, 2, 0, 0]],
    "extra": {"inputFields": ["3:text", "4:seed", 7]},
    "groups": []
}"#;

fn editor_document() -> Value {
    serde_json::from_str(EDITOR_DOCUMENT).expect("the fixture document parses")
}

#[tokio::test]
async fn create_workflow_writes_the_exact_meta_and_lossless_document() {
    let root = TempRoot::new("workflow-create");
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    let raw = editor_document();
    let created = store
        .create_workflow(CreateWorkflowInput {
            name: "Poster Alpha".to_string(),
            description: None,
            raw: raw.clone(),
        })
        .await
        .expect("create succeeds");

    // The create response is the meta literal `workflow-create.ts` builds:
    // description is PRESENT and null when omitted.
    assert_eq!(
        created.to_json(),
        json!({
            "id": "20260806-123456",
            "name": "Poster Alpha",
            "description": null,
            "nodeCount": 4,
            // Tags are the first five DISTINCT lowercased node types, first-seen
            // order: clip, ksampler (repeated), note.
            "tags": ["cliptextencode", "ksampler", "note"],
            "inputFields": ["3:text", "4:seed"],
            "createdDate": iso,
            "modifiedDate": iso
        })
    );

    // meta.json on disk is byte-identical JSON (same key set/order, pretty 2).
    let folder = root.path().join("comfy-workflows").join("20260806-123456");
    let meta_text = std::fs::read_to_string(folder.join(WORKFLOW_META_FILE)).unwrap();
    assert_eq!(
        meta_text,
        serde_json::to_string_pretty(&created.to_json()).unwrap()
    );

    // workflow.json preserves unknown data and number literals verbatim.
    let document_text = std::fs::read_to_string(folder.join(WORKFLOW_DOCUMENT_FILE)).unwrap();
    assert_eq!(serde_json::from_str::<Value>(&document_text).unwrap(), raw);
    assert!(document_text.contains("18446744073709551615"));
    assert!(document_text.contains("123456789012345678901234567890"));
    assert!(document_text.contains("0.30000000000000004"));
    // Key order survived: nodes before bigSeed before hugeSeed before links.
    let nodes_at = document_text.find("\"nodes\"").unwrap();
    let big_at = document_text.find("\"bigSeed\"").unwrap();
    let huge_at = document_text.find("\"hugeSeed\"").unwrap();
    let links_at = document_text.find("\"links\"").unwrap();
    assert!(nodes_at < big_at && big_at < huge_at && huge_at < links_at);
}

#[tokio::test]
async fn create_workflow_rejects_missing_name_and_raw_like_the_origin() {
    let root = TempRoot::new("workflow-create-errors");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let no_name = store
        .create_workflow(CreateWorkflowInput {
            name: String::new(),
            description: None,
            raw: json!({"nodes": []}),
        })
        .await;
    assert!(matches!(no_name, Err(StoreError::NameRequired)));

    for falsy in [Value::Null, json!(false), json!(0), json!("")] {
        let no_raw = store
            .create_workflow(CreateWorkflowInput {
                name: "x".to_string(),
                description: None,
                raw: falsy.clone(),
            })
            .await;
        assert!(
            matches!(no_raw, Err(StoreError::RawRequired)),
            "raw {falsy} must be rejected like JS `!body.raw`"
        );
    }
    // An empty object/array is JS-truthy and accepted.
    for truthy in [json!({}), json!([])] {
        store
            .create_workflow(CreateWorkflowInput {
                name: "x".to_string(),
                description: None,
                raw: truthy.clone(),
            })
            .await
            .expect("empty object/array raw documents are truthy");
    }

    // A whitespace-only name is JS-truthy and therefore accepted.
    let blank_name = store
        .create_workflow(CreateWorkflowInput {
            name: "   ".to_string(),
            description: Some("d".to_string()),
            raw: json!({"nodes": []}),
        })
        .await
        .expect("a whitespace name is truthy in JS");
    assert_eq!(blank_name.name, "   ");
    assert_eq!(blank_name.description.as_deref(), Some("d"));
    assert!(blank_name.description_present);
}

#[tokio::test]
async fn create_workflow_collision_suffixes_are_local_timestamp_folders() {
    let root = TempRoot::new("workflow-create-collision");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    let first = store
        .create_workflow(CreateWorkflowInput {
            name: "one".to_string(),
            description: None,
            raw: json!({"nodes": []}),
        })
        .await
        .unwrap();
    let second = store
        .create_workflow(CreateWorkflowInput {
            name: "two".to_string(),
            description: None,
            raw: json!({"nodes": []}),
        })
        .await
        .unwrap();

    assert_eq!(first.id, "20260806-123456");
    assert_eq!(second.id, "20260806-123456-01");
    assert!(
        root.path()
            .join("comfy-workflows/20260806-123456/meta.json")
            .exists()
    );
    assert!(
        root.path()
            .join("comfy-workflows/20260806-123456-01/meta.json")
            .exists()
    );
}

#[tokio::test]
async fn list_workflows_normalizes_skips_corrupt_and_searches_name_description_tags() {
    let root = TempRoot::new("workflow-list");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let database = root.path().join("comfy-workflows");

    // A full modern meta.
    write_json(
        &database.join("20260801-100000").join(WORKFLOW_META_FILE),
        &json!({
            "id": "20260801-100000",
            "name": "Poster Alpha",
            "description": "a cat on a sofa",
            "nodeCount": 3,
            "createdDate": "2026-08-01T10:00:00.000Z",
            "modifiedDate": "2026-08-03T10:00:00.000Z",
            "tags": ["Cat", "Sofa"],
            "inputFields": ["3:text"]
        }),
    );
    // A LEGACY meta: no description / tags / inputFields keys at all.
    write_json(
        &database.join("20260802-100000").join(WORKFLOW_META_FILE),
        &json!({
            "id": "20260802-100000",
            "name": "Dog Walk",
            "nodeCount": 0,
            "createdDate": "2026-08-02T10:00:00.000Z",
            "modifiedDate": "2026-08-02T10:00:00.000Z"
        }),
    );
    // No id key: the folder name is the id fallback.
    write_json(
        &database.join("20260804-100000").join(WORKFLOW_META_FILE),
        &json!({"name": "Untitled but valid", "description": "nothing"}),
    );
    // Corrupt JSON and a missing meta are both skipped.
    std::fs::create_dir_all(database.join("20260805-100000")).unwrap();
    std::fs::write(database.join("20260805-100000/meta.json"), b"{not json").unwrap();
    std::fs::create_dir_all(database.join("20260806-100000")).unwrap();
    // A plain file is not a workflow folder.
    std::fs::write(database.join("stray.txt"), b"x").unwrap();

    let listed = store.list_workflows(None).await.expect("list succeeds");
    assert_eq!(
        listed
            .iter()
            .map(|meta| meta.id.as_str())
            .collect::<Vec<_>>(),
        vec!["20260801-100000", "20260802-100000", "20260804-100000"]
    );

    // Exact normalization rows.
    assert_eq!(
        listed[0].to_json(),
        json!({
            "id": "20260801-100000",
            "name": "Poster Alpha",
            "description": "a cat on a sofa",
            "nodeCount": 3,
            "createdDate": "2026-08-01T10:00:00.000Z",
            "modifiedDate": "2026-08-03T10:00:00.000Z",
            "tags": ["Cat", "Sofa"],
            "inputFields": ["3:text"]
        })
    );
    // Legacy meta: tags/inputFields arrays, description key absent (not null).
    assert_eq!(
        listed[1].to_json(),
        json!({
            "id": "20260802-100000",
            "name": "Dog Walk",
            "nodeCount": 0,
            "createdDate": "2026-08-02T10:00:00.000Z",
            "modifiedDate": "2026-08-02T10:00:00.000Z",
            "tags": [],
            "inputFields": []
        })
    );
    assert_eq!(
        listed[2].to_json(),
        json!({
            "id": "20260804-100000",
            "name": "Untitled but valid",
            "description": "nothing",
            "nodeCount": 0,
            "createdDate": "",
            "modifiedDate": "",
            "tags": [],
            "inputFields": []
        })
    );

    // Search: case-insensitive substring; the query is trimmed first.
    let cat = store.list_workflows(Some("  CAT  ")).await.unwrap();
    assert_eq!(
        cat.iter().map(|meta| meta.id.as_str()).collect::<Vec<_>>(),
        vec!["20260801-100000"]
    );
    let dog = store.list_workflows(Some("dog")).await.unwrap();
    assert_eq!(
        dog.iter().map(|meta| meta.id.as_str()).collect::<Vec<_>>(),
        vec!["20260802-100000"]
    );
    let description_hit = store.list_workflows(Some("sofa")).await.unwrap();
    assert_eq!(
        description_hit
            .iter()
            .map(|meta| meta.id.as_str())
            .collect::<Vec<_>>(),
        vec!["20260801-100000"]
    );
    // A blank query is no filter.
    assert_eq!(store.list_workflows(Some("   ")).await.unwrap().len(), 3);
    // A miss is an empty list.
    assert!(store.list_workflows(Some("zzz")).await.unwrap().is_empty());

    // A missing database directory is an empty list, never an error.
    let empty_root = TempRoot::new("workflow-list-empty");
    let (empty_store, _) = store_at(empty_root.path(), 2026, 8, 6, 12, 34, 56);
    assert!(empty_store.list_workflows(None).await.unwrap().is_empty());
}

#[tokio::test]
async fn get_workflow_returns_meta_plus_raw_and_distinguishes_missing_from_corrupt() {
    let root = TempRoot::new("workflow-get");
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let raw = editor_document();

    let created = store
        .create_workflow(CreateWorkflowInput {
            name: "Poster".to_string(),
            description: Some("desc".to_string()),
            raw: raw.clone(),
        })
        .await
        .unwrap();

    let workflow = store
        .get_workflow(&created.id)
        .await
        .unwrap()
        .expect("the workflow exists");
    let expected = json!({
        "id": "20260806-123456",
        "name": "Poster",
        "description": "desc",
        "nodeCount": 4,
        "createdDate": iso_of(&local),
        "modifiedDate": iso_of(&local),
        "tags": ["cliptextencode", "ksampler", "note"],
        "inputFields": ["3:text", "4:seed"],
        "raw": raw
    });
    assert_eq!(workflow.to_json(), expected);

    // Missing folder -> None (404); corrupt document -> CorruptWorkflow (500).
    assert!(
        store
            .get_workflow("20990101-000000")
            .await
            .unwrap()
            .is_none()
    );
    std::fs::write(
        root.path()
            .join("comfy-workflows")
            .join(&created.id)
            .join(WORKFLOW_DOCUMENT_FILE),
        b"{broken",
    )
    .unwrap();
    assert!(matches!(
        store.get_workflow(&created.id).await,
        Err(StoreError::CorruptWorkflow(id)) if id == created.id
    ));
}

#[tokio::test]
async fn patch_workflow_updates_fields_preserves_unknown_meta_keys_and_rewrites_the_document() {
    let root = TempRoot::new("workflow-patch");
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let created = store
        .create_workflow(CreateWorkflowInput {
            name: "Before".to_string(),
            description: Some("old".to_string()),
            raw: json!({"nodes": [{"type": "KSampler"}]}),
        })
        .await
        .unwrap();

    let folder = root.path().join("comfy-workflows").join(&created.id);
    // An unknown meta key written by a newer dashboard must survive the PATCH
    // (the origin mutates the parsed object in place).
    let mut meta = read_json(&folder.join(WORKFLOW_META_FILE));
    meta.as_object_mut()
        .unwrap()
        .insert("customFlag".to_string(), json!({"keep": true}));
    write_json(&folder.join(WORKFLOW_META_FILE), &meta);

    // A second store over the same root advances the clock for the patch.
    let (patch_store, patch_local) = store_at(root.path(), 2026, 8, 7, 9, 0, 0);
    let replacement = json!({
        "1": {"class_type": "CLIPTextEncode", "inputs": {"text": "{{name}}"}},
        "2": {"class_type": "VAEDecode", "inputs": {}}
    });
    let patched = patch_store
        .patch_workflow(
            &created.id,
            WorkflowPatch {
                name: Field::Value("After".to_string()),
                description: Field::Null,
                raw: Field::Value(replacement.clone()),
                tags: Field::Absent,
                extra: Default::default(),
            },
        )
        .await
        .expect("patch succeeds");

    let iso = iso_of(&patch_local);
    // The response carries the typed members only (unknown meta keys are not
    // part of the origin's response literal) and re-derived raw metadata.
    assert_eq!(
        patched.to_json(),
        json!({
            "id": created.id,
            "name": "After",
            "description": null,
            "nodeCount": 2,
            "createdDate": iso_of(&local),
            "modifiedDate": iso,
            "tags": ["cliptextencode", "vaedecode"],
            "inputFields": [],
            "raw": replacement
        })
    );

    // On disk: description null (cleared), customFlag preserved, raw rewritten.
    let stored_meta = read_json(&folder.join(WORKFLOW_META_FILE));
    assert_eq!(stored_meta["name"], "After");
    assert_eq!(stored_meta["description"], Value::Null);
    assert_eq!(stored_meta["customFlag"], json!({"keep": true}));
    assert_eq!(stored_meta["nodeCount"], 2);
    assert_eq!(stored_meta["tags"], json!(["cliptextencode", "vaedecode"]));
    assert_eq!(stored_meta["inputFields"], json!([]));
    assert_eq!(stored_meta["modifiedDate"], iso);
    assert_eq!(read_json(&folder.join(WORKFLOW_DOCUMENT_FILE)), replacement);
}

#[tokio::test]
async fn patch_workflow_explicit_tags_win_and_empty_or_missing_bodies_are_errors() {
    let root = TempRoot::new("workflow-patch-tags");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let created = store
        .create_workflow(CreateWorkflowInput {
            name: "Tags".to_string(),
            description: None,
            raw: json!({"nodes": [{"type": "KSampler"}]}),
        })
        .await
        .unwrap();

    let patched = store
        .patch_workflow(
            &created.id,
            WorkflowPatch {
                tags: Field::Value(vec!["manual".to_string()]),
                raw: Field::Value(json!({"nodes": [{"type": "VAEDecode"}]})),
                ..WorkflowPatch::default()
            },
        )
        .await
        .unwrap();
    // An explicit tags list wins over raw-derived tags; nodeCount still updates.
    assert_eq!(patched.meta.tags, vec!["manual".to_string()]);
    assert_eq!(patched.meta.node_count, 1);

    let empty = store
        .patch_workflow(&created.id, WorkflowPatch::default())
        .await;
    assert!(matches!(empty, Err(StoreError::EmptyWorkflowPatch)));
    assert_eq!(
        empty.unwrap_err().to_string(),
        "At least one field (name, description, raw, tags) must be provided"
    );

    // An unknown-only body is NOT empty for the origin's Object.keys check, so
    // it is accepted and bumps modifiedDate without changing typed fields.
    let unknown_only = store
        .patch_workflow(
            &created.id,
            WorkflowPatch {
                extra: serde_json::Map::from_iter([("mystery".to_string(), json!(1))]),
                ..WorkflowPatch::default()
            },
        )
        .await
        .expect("an unknown-only body passes the origin's emptiness check");
    assert_eq!(unknown_only.meta.name, "Tags");

    // `raw: null` is the origin's `countNodes(null)` throw -> 500.
    let raw_null = store
        .patch_workflow(
            &created.id,
            WorkflowPatch {
                raw: Field::Null,
                ..WorkflowPatch::default()
            },
        )
        .await;
    assert!(matches!(raw_null, Err(StoreError::RawDocumentNull)));

    // A missing workflow is the origin's catch-all failure, represented as
    // WorkflowNotFound for the transport to map onto its 500.
    let missing = store
        .patch_workflow(
            "20990101-000000",
            WorkflowPatch {
                name: Field::Value("x".to_string()),
                ..WorkflowPatch::default()
            },
        )
        .await;
    assert!(matches!(missing, Err(StoreError::WorkflowNotFound(id)) if id == "20990101-000000"));
}

#[tokio::test]
async fn delete_workflow_removes_the_folder_and_reports_missing() {
    let root = TempRoot::new("workflow-delete");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let created = store
        .create_workflow(CreateWorkflowInput {
            name: "Doomed".to_string(),
            description: None,
            raw: json!({"nodes": []}),
        })
        .await
        .unwrap();
    let folder = root.path().join("comfy-workflows").join(&created.id);
    assert!(folder.is_dir());

    assert!(store.delete_workflow(&created.id).await.unwrap());
    assert!(!folder.exists());
    assert!(store.get_workflow(&created.id).await.unwrap().is_none());

    assert!(!store.delete_workflow(&created.id).await.unwrap());
    // A plain file at the id path is "not a directory" -> the origin's 404.
    std::fs::write(root.path().join("comfy-workflows").join("plain"), b"x").unwrap();
    assert!(!store.delete_workflow("plain").await.unwrap());
}

#[tokio::test]
async fn stored_ids_are_confined_to_one_path_component() {
    let root = TempRoot::new("workflow-traversal");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    for hostile in ["../escape", "a/b", "a\\b", "..", ".", "", "a\0b", "C:evil"] {
        let got = store.get_workflow(hostile).await;
        assert!(
            matches!(got, Err(StoreError::InvalidWorkflowId(_))),
            "expected {hostile:?} to be refused, got {got:?}"
        );
        let listed = store.list_workflows(Some(hostile)).await;
        // listing accepts any search string; only id validation is refused.
        assert!(listed.is_ok());
        let deleted = store.delete_workflow(hostile).await;
        assert!(matches!(deleted, Err(StoreError::InvalidWorkflowId(_))));
    }
    // Nothing escaped the fixture root.
    assert!(!root.path().parent().unwrap().join("escape").exists());
}

#[tokio::test]
async fn metadata_extraction_handles_api_prompt_wrappers_and_truthiness() {
    // Flat API prompt: only entries carrying class_type count as nodes.
    let api = json!({
        "3": {"class_type": "KSampler", "inputs": {}},
        "4": {"inputs": {}},
        "5": {"class_type": "KSampler", "inputs": {}},
        "note": "not a node"
    });
    assert_eq!(count_nodes(&api), 2);
    assert_eq!(extract_tags(&api), vec!["ksampler".to_string()]);

    // Wrapped prompt takes precedence over the raw object.
    let wrapped = json!({
        "prompt": {"1": {"class_type": "CheckpointLoaderSimple"}},
        "nodes": "not-an-array"
    });
    assert_eq!(count_nodes(&wrapped), 1);
    assert_eq!(
        extract_tags(&wrapped),
        vec!["checkpointloadersimple".to_string()]
    );

    // Editor nodes win; type truthiness skips empty/zero/false; String() +
    // toLowerCase() covers numeric types; at most five distinct tags.
    let editor = json!({
        "nodes": [
            {"type": ""},
            {"type": 0},
            {"type": false},
            {"type": "A"},
            {"type": "B"},
            {"type": "C"},
            {"type": "D"},
            {"type": "E"},
            {"type": "F"},
            {"type": "A"}
        ]
    });
    assert_eq!(count_nodes(&editor), 10);
    assert_eq!(extract_tags(&editor), vec!["a", "b", "c", "d", "e"]);

    // Not a document at all -> zero nodes, no tags, no input fields.
    assert_eq!(count_nodes(&json!("text")), 0);
    assert_eq!(count_nodes(&json!({"prompt": false})), 0);
    assert!(extract_tags(&json!(null)).is_empty());
    assert_eq!(
        typecrate_comfy::store::workflow::extract_input_fields(&json!({
            "extra": {"inputFields": ["ok", 4, null]}
        })),
        vec!["ok".to_string()]
    );
}

#[tokio::test]
async fn workflow_display_name_and_document_presence_helpers() {
    let root = TempRoot::new("workflow-helpers");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let created = store
        .create_workflow(CreateWorkflowInput {
            name: "Display Name".to_string(),
            description: None,
            raw: json!({"nodes": []}),
        })
        .await
        .unwrap();

    assert_eq!(
        store.workflow_display_name(&created.id).await.unwrap(),
        Some("Display Name".to_string())
    );
    assert!(store.workflow_document_exists(&created.id).await.unwrap());
    assert!(
        !store
            .workflow_document_exists("20990101-000000")
            .await
            .unwrap()
    );

    // A blank / non-string name yields None (the bare-timestamp fallback path).
    let folder = root.path().join("comfy-workflows").join(&created.id);
    let mut meta = read_json(&folder.join(WORKFLOW_META_FILE));
    meta["name"] = json!("   ");
    write_json(&folder.join(WORKFLOW_META_FILE), &meta);
    assert_eq!(
        store.workflow_display_name(&created.id).await.unwrap(),
        None
    );
    meta["name"] = json!(42);
    write_json(&folder.join(WORKFLOW_META_FILE), &meta);
    assert_eq!(
        store.workflow_display_name(&created.id).await.unwrap(),
        None
    );
}

#[tokio::test]
async fn clock_iso_millis_is_exactly_to_iso_string() {
    // A store pinned to a UTC instant produces the literal toISOString form,
    // three fractional digits included, independent of the local time zone.
    use chrono::{TimeZone, Utc};
    use typecrate_comfy::store::ComfyStore;
    use typecrate_comfy::time::FixedClock;

    let root = TempRoot::new("clock-iso");
    let utc =
        Utc.with_ymd_and_hms(2026, 8, 6, 12, 34, 56).unwrap() + chrono::Duration::milliseconds(789);
    let store = ComfyStore::with_clock(root.path(), Arc::new(FixedClock::from_utc(utc)));
    assert_eq!(store.now_iso(), "2026-08-06T12:34:56.789Z");
    // The trait import above is only needed for `Clock` methods on the dyn.
    let _: &Arc<dyn Clock> = store.clock();
}
