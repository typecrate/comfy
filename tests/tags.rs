//! Per-result tags + global tag search (R2) and the short generation stamp
//! (R5) - end to end.
//!
//! Contract under test (confirmed with the user; the dashboard is written
//! against it):
//!   * `PUT /v1/comfy/workflows/{id}/generate/{generate_id}/result/{index}/tags`
//!     replaces one image's whole tag set (`{"tags": []}` clears), terminal
//!     generations only (non-terminal -> 409), normalized (trim / drop empties
//!     / case-insensitive dedupe preserving first spelling / max 16 tags of at
//!     most 64 Unicode scalars, no control characters, no commas);
//!   * `GET /v1/comfy/results/search?tags=a,b` is a GLOBAL (all workflows)
//!     AND-search over stored image result items, case-insensitive, missing or
//!     blank query -> 400, deterministic order (`createdDate` descending, then
//!     workflowId/generationId/resultIndex ascending), and each match carries a
//!     servable root-relative result URL (never an internal path or a heavy
//!     inline payload);
//!   * tags live inside the generation json (`result[i].tags`), so they are
//!     durable, survive a fresh store, project into list summaries, and a
//!     legacy record without tags reads as untagged with no migration;
//!   * generation fallback ids end in the LOCAL `DDHHMMSS` stamp; workflow ids
//!     are unchanged.
//!
//! Every assertion is an exact value (full response bodies, exact on-disk
//! members), never a subset check.

mod http_support;
mod store_support;

use std::path::Path;
use std::sync::Arc;

use serde_json::{Value, json};
use typecrate_comfy::model::{Field, GenerationPatch, GenerationStatus};
use typecrate_comfy::store::ComfyStore;
use typecrate_comfy::store::generation::{CreateGenerationInput, TagUpdateOutcome};
use typecrate_comfy::tags::{TagError, normalize_tags};
use typecrate_comfy::time::generation_timestamp_id;

use http_support::{TestServer, expect_error, expect_json, pinned_clock, seed_workflow};
use store_support::{TempRoot, read_json, store_at, write_json};

const ALPHA: &str = "wf-alpha";
const BETA: &str = "wf-beta";

// ---------------------------------------------------------------------------
// Fixtures.
// ---------------------------------------------------------------------------

/// One generation json exactly as it would sit on disk. `id` is the record id
/// (also the file base name).
fn generation(id: &str, created: &str, status: &str, title: Option<&str>, results: Value) -> Value {
    let mut document = json!({
        "id": id,
        "status": status,
        "createdDate": created,
        "completedDate": if status == "pending" { Value::Null } else { json!(created) },
        "generatedTime": if status == "pending" { Value::Null } else { json!("0.1s") },
        "error": null,
        "prompt": {"text": "seeded"},
        "result": results
    });
    if let Some(title) = title {
        document["title"] = json!(title);
    }
    document
}

/// One result item (tags omitted entirely when the slice is empty, matching the
/// backward-compatible wire shape).
fn item(kind: &str, url: &str, mime: &str, size: u64, node: &str, tags: &[&str]) -> Value {
    let mut value = json!({
        "type": kind,
        "url": url,
        "mimeType": mime,
        "size": size,
        "nodeId": node
    });
    if !tags.is_empty() {
        value["tags"] = json!(tags);
    }
    value
}

/// Write one generation record under `<root>/comfy-workflows/<workflow_id>/
/// generation/<id>.json`.
fn seed_generation(root: &Path, workflow_id: &str, document: &Value) {
    let generation_id = document["id"].as_str().expect("fixture carries an id");
    write_json(
        &root
            .join("comfy-workflows")
            .join(workflow_id)
            .join("generation")
            .join(format!("{generation_id}.json")),
        document,
    );
}

/// Seed the workflow folders the search sweep walks (`meta.json` makes them
/// look like rows `list_workflows` would also serve).
fn seed_folder(root: &Path, workflow_id: &str) {
    seed_workflow(
        root,
        workflow_id,
        &json!({
            "id": workflow_id,
            "name": workflow_id,
            "nodeCount": 0,
            "createdDate": "2026-08-01T00:00:00.000Z",
            "modifiedDate": "2026-08-01T00:00:00.000Z",
            "tags": [],
            "inputFields": []
        }),
        &json!({"nodes": [], "links": []}),
    );
}

// ---------------------------------------------------------------------------
// R5: generation stamp.
// ---------------------------------------------------------------------------

/// The fallback id is the SHORT local `DDHHMMSS` stamp (day-hour-minute-second,
/// no year/month); the prefix behavior and collision suffix are unchanged, and
/// workflow folder ids keep the full `YYYYMMDD-HHMMSS` shape.
#[tokio::test]
async fn generation_fallback_ids_use_the_short_local_stamp() {
    let root = TempRoot::new("tags-stamp");
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    seed_folder(root.path(), ALPHA);

    // The helper's exact rendering for the pinned wall clock.
    assert_eq!(generation_timestamp_id(&local), "06123456");

    let bare = store
        .create_generation(ALPHA, CreateGenerationInput::new(Default::default()))
        .await
        .expect("bare create");
    assert_eq!(bare.id, "06123456");
    assert!(
        root.path()
            .join("comfy-workflows")
            .join(ALPHA)
            .join("generation/06123456.json")
            .exists(),
        "the short stamp is the file base"
    );

    let prefixed = store
        .create_generation(
            ALPHA,
            CreateGenerationInput::new(Default::default()).with_name_prefix("Default"),
        )
        .await
        .expect("prefixed create");
    assert_eq!(prefixed.id, "Default_06123456");

    let collided = store
        .create_generation(
            ALPHA,
            CreateGenerationInput::new(Default::default()).with_name_prefix("Default"),
        )
        .await
        .expect("collision create");
    assert_eq!(collided.id, "Default_06123456-01");

    // Workflow folder ids are NOT part of this uplift.
    let workflow = store
        .create_workflow(typecrate_comfy::model::CreateWorkflowInput {
            name: "wf".to_string(),
            description: None,
            raw: json!({"nodes": []}),
        })
        .await
        .expect("workflow create");
    assert_eq!(workflow.id, "20260806-123456");
}

// ---------------------------------------------------------------------------
// Store: durability, projection, legacy shape.
// ---------------------------------------------------------------------------

/// Whole-set replacement + clear are durable, visible to a FRESH store over the
/// same root, projected into summaries, and never invent a `tags` member for
/// untagged items or legacy records.
#[tokio::test]
async fn tag_updates_are_durable_projected_and_backward_compatible() {
    let root = TempRoot::new("tags-durable");
    seed_folder(root.path(), ALPHA);
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "g-durable",
            "2026-08-05T10:00:00.000Z",
            "completed",
            None,
            json!([
                item(
                    "image",
                    "file:0.png",
                    "image/png",
                    10,
                    "7",
                    &["Portrait", "night"]
                ),
                // Legacy item: no tags member at all.
                item("image", "file:1.png", "image/png", 11, "8", &[]),
            ]),
        ),
    );

    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let replaced = store
        .update_result_tags(
            ALPHA,
            "g-durable",
            1,
            normalize_tags(&[
                "  sunset ".to_string(),
                "Dusk".to_string(),
                "sunset".to_string(),
            ])
            .unwrap(),
        )
        .await
        .expect("tag update");
    assert_eq!(
        replaced,
        TagUpdateOutcome::Updated(typecrate_comfy::model::GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: "file:1.png".to_string(),
            mime_type: "image/png".to_string(),
            size: 11,
            node_id: "8".to_string(),
            tags: vec!["sunset".to_string(), "Dusk".to_string()],
            extra: serde_json::Map::new(),
        })
    );

    // On disk: the first item keeps its stored tags spelling/order, the second
    // carries the normalized replacement, and no item gained an empty member.
    let stored = read_json(
        &root
            .path()
            .join("comfy-workflows")
            .join(ALPHA)
            .join("generation/g-durable.json"),
    );
    assert_eq!(
        stored["result"],
        json!([
            {"type":"image","url":"file:0.png","mimeType":"image/png","size":10,"nodeId":"7","tags":["Portrait","night"]},
            {"type":"image","url":"file:1.png","mimeType":"image/png","size":11,"nodeId":"8","tags":["sunset","Dusk"]}
        ])
    );

    // A FRESH store over the same root reads the tags back exactly.
    let fresh = ComfyStore::new(root.path());
    let reread = fresh
        .read_generation(ALPHA, "g-durable")
        .await
        .expect("fresh read")
        .expect("record exists");
    assert_eq!(
        reread.result[1].tags,
        vec!["sunset".to_string(), "Dusk".to_string()]
    );

    // Summary projection carries the tags for both items (the legacy no-tags
    // projection is asserted on the second seed below).
    let summaries = fresh.list_generations(ALPHA).await.expect("list");
    assert_eq!(summaries.len(), 1);
    assert_eq!(
        serde_json::to_value(&summaries[0].result_items).unwrap(),
        json!([
            {"type":"image","mimeType":"image/png","size":10,"nodeId":"7","tags":["Portrait","night"]},
            {"type":"image","mimeType":"image/png","size":11,"nodeId":"8","tags":["sunset","Dusk"]}
        ])
    );

    // Clearing stores exactly `[]` (omitted on the wire/disk again) and reads
    // back as empty.
    let cleared = store
        .update_result_tags(ALPHA, "g-durable", 1, Vec::new())
        .await
        .expect("clear tags");
    assert_eq!(
        cleared,
        TagUpdateOutcome::Updated(typecrate_comfy::model::GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: "file:1.png".to_string(),
            mime_type: "image/png".to_string(),
            size: 11,
            node_id: "8".to_string(),
            tags: Vec::new(),
            extra: serde_json::Map::new(),
        })
    );
    let cleared_disk = read_json(
        &root
            .path()
            .join("comfy-workflows")
            .join(ALPHA)
            .join("generation/g-durable.json"),
    );
    assert_eq!(
        cleared_disk["result"][1],
        json!({"type":"image","url":"file:1.png","mimeType":"image/png","size":11,"nodeId":"8"})
    );
    let summaries = fresh.list_generations(ALPHA).await.expect("list again");
    assert_eq!(
        serde_json::to_value(&summaries[0].result_items).unwrap(),
        json!([
            {"type":"image","mimeType":"image/png","size":10,"nodeId":"7","tags":["Portrait","night"]},
            {"type":"image","mimeType":"image/png","size":11,"nodeId":"8"}
        ])
    );

    // Legacy record with NO tags anywhere: reads as untagged, untouched shape.
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "g-legacy",
            "2026-08-04T10:00:00.000Z",
            "completed",
            None,
            json!([item("image", "file:0.png", "image/png", 3, "1", &[])]),
        ),
    );
    let legacy = fresh
        .read_generation(ALPHA, "g-legacy")
        .await
        .expect("legacy read")
        .expect("record exists");
    assert_eq!(legacy.result[0].tags, Vec::<String>::new());
    assert_eq!(
        serde_json::to_value(&legacy.result[0]).unwrap(),
        json!({"type":"image","url":"file:0.png","mimeType":"image/png","size":3,"nodeId":"1"})
    );
}

/// Resource errors are distinct from conflicts: missing generation, missing
/// workflow and out-of-range index answer their own outcomes, a non-terminal
/// record is refused, and invalid ids stay storage errors.
#[tokio::test]
async fn tag_updates_report_missing_resources_and_refuse_non_terminal_rows() {
    let root = TempRoot::new("tags-errors");
    seed_folder(root.path(), ALPHA);
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "g-done",
            "2026-08-05T10:00:00.000Z",
            "completed",
            None,
            json!([item("image", "file:0.png", "image/png", 1, "1", &[])]),
        ),
    );
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "g-pending",
            "2026-08-05T11:00:00.000Z",
            "pending",
            None,
            json!([item("image", "file:0.png", "image/png", 1, "1", &[])]),
        ),
    );
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    assert_eq!(
        store
            .update_result_tags(ALPHA, "missing", 0, vec!["a".to_string()])
            .await
            .expect("missing generation is an outcome, not an error"),
        TagUpdateOutcome::MissingGeneration
    );
    assert_eq!(
        store
            .update_result_tags("wf-unknown", "g-done", 0, vec!["a".to_string()])
            .await
            .expect("unknown workflow is a missing record"),
        TagUpdateOutcome::MissingGeneration
    );
    assert_eq!(
        store
            .update_result_tags(ALPHA, "g-done", 3, vec!["a".to_string()])
            .await
            .expect("out-of-range is an outcome"),
        TagUpdateOutcome::IndexOutOfRange { count: 1 }
    );
    assert_eq!(
        store
            .update_result_tags(ALPHA, "g-pending", 0, vec!["a".to_string()])
            .await
            .expect("non-terminal is an outcome"),
        TagUpdateOutcome::NonTerminal {
            status: GenerationStatus::Pending
        }
    );
    // The refused write really wrote nothing.
    let pending = store
        .read_generation(ALPHA, "g-pending")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.result[0].tags, Vec::<String>::new());

    // Path-unsafe ids keep the documented storage error (HTTP maps it to 400).
    assert!(matches!(
        store
            .update_result_tags(ALPHA, "a/b", 0, vec!["a".to_string()])
            .await,
        Err(typecrate_comfy::store::StoreError::InvalidGenerationId(id)) if id == "a/b"
    ));
}

/// The tag write and every other generation write share the SAME per-record
/// lock: a concurrent title patch and a set of concurrent whole-set tag
/// replacements are all applied, never lost or interleaved into a mixed set.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tag_writes_share_the_generation_lock_with_other_patches() {
    let root = TempRoot::new("tags-lock");
    seed_folder(root.path(), ALPHA);
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "g-lock",
            "2026-08-05T10:00:00.000Z",
            "completed",
            None,
            json!([
                item("image", "file:0.png", "image/png", 1, "1", &[]),
                item("image", "file:1.png", "image/png", 2, "2", &[]),
            ]),
        ),
    );
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let store = Arc::new(store);

    let mut tasks = Vec::new();
    for index in 0..8u64 {
        let store = Arc::clone(&store);
        tasks.push(tokio::spawn(async move {
            store
                .update_result_tags(ALPHA, "g-lock", 0, vec![format!("tag{index}")])
                .await
                .expect("tag write");
        }));
    }
    let patcher = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            store
                .patch_generation(
                    ALPHA,
                    "g-lock",
                    GenerationPatch {
                        title: Field::Value("locked".to_string()),
                        ..GenerationPatch::default()
                    },
                )
                .await
                .expect("title patch");
        })
    };
    for task in tasks {
        task.await.expect("tag task joins");
    }
    patcher.await.expect("patch task joins");

    let entry = store
        .read_generation(ALPHA, "g-lock")
        .await
        .expect("reread")
        .expect("record exists");
    // The title patch is never lost to a tag read-modify-write.
    assert_eq!(entry.title.as_deref(), Some("locked"));
    // Last-writer-wins over whole sets: the final value is exactly ONE of the
    // eight written sets (never a merge/interleave), and the sibling item is
    // untouched.
    let expected_sets: Vec<Vec<String>> =
        (0..8u64).map(|index| vec![format!("tag{index}")]).collect();
    assert!(
        expected_sets.contains(&entry.result[0].tags),
        "final tags {:?} must be one of the written sets",
        entry.result[0].tags
    );
    assert_eq!(entry.result[1].tags, Vec::<String>::new());
}

// ---------------------------------------------------------------------------
// Store: global search.
// ---------------------------------------------------------------------------

/// Search spans every workflow, is image-only, requires ALL tags on ONE item
/// (sibling items never combine), and orders deterministically.
#[tokio::test]
async fn global_search_matches_all_tags_on_one_image_across_workflows() {
    let root = TempRoot::new("tags-search");
    seed_folder(root.path(), ALPHA);
    seed_folder(root.path(), BETA);

    // ALPHA: one old generation with a matching image, a matching VIDEO (must
    // not be returned) and a sibling that only has one of the tags.
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "ga-old",
            "2026-08-01T00:00:00.000Z",
            "completed",
            None,
            json!([
                item(
                    "image",
                    "file:0.png",
                    "image/png",
                    1,
                    "1",
                    &["portrait", "night"]
                ),
                item(
                    "video",
                    "file:1.mp4",
                    "video/mp4",
                    2,
                    "2",
                    &["portrait", "night"]
                ),
                item("image", "file:2.png", "image/png", 3, "3", &["portrait"]),
            ]),
        ),
    );
    // ALPHA: a newer generation that ties with BETA's `gb`; workflowId breaks
    // the tie (alpha < beta).
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "ga-new",
            "2026-08-05T00:00:00.000Z",
            "completed",
            None,
            json!([item(
                "image",
                "file:0.png",
                "image/png",
                4,
                "7",
                &["Night", "Portrait", "neon"]
            )]),
        ),
    );
    // BETA: matching image on index 1, a split pair (portrait-only + night-only
    // siblings, which must NOT combine), and a tagged audio item.
    seed_generation(
        root.path(),
        BETA,
        &generation(
            "gb",
            "2026-08-05T00:00:00.000Z",
            "completed",
            None,
            json!([
                item("image", "file:0.png", "image/png", 5, "8", &["portrait"]),
                item(
                    "image",
                    "file:1.png",
                    "image/png",
                    6,
                    "9",
                    &["portrait", "night"]
                ),
                item(
                    "audio",
                    "file:2.mp3",
                    "audio/mpeg",
                    7,
                    "10",
                    &["portrait", "night"]
                ),
            ]),
        ),
    );
    let split_dir = root
        .path()
        .join("comfy-workflows")
        .join(BETA)
        .join("generation");
    write_json(
        &split_dir.join("gb-split.json"),
        &generation(
            "gb-split",
            "2026-08-06T00:00:00.000Z",
            "completed",
            None,
            json!([
                item("image", "file:0.png", "image/png", 8, "11", &["portrait"]),
                item("image", "file:1.png", "image/png", 9, "12", &["night"]),
            ]),
        ),
    );

    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let tags = normalize_tags(&["Portrait".to_string(), "NIGHT".to_string()]).unwrap();
    let matches = store.search_results_by_tags(&tags).await.expect("search");

    // Exact global order: createdDate descending; the 08-05 tie breaks by
    // workflowId ascending, then generationId; resultIndex ascending.
    let order: Vec<(&str, &str, usize)> = matches
        .iter()
        .map(|matched| {
            (
                matched.workflow_id.as_str(),
                matched.generation_id.as_str(),
                matched.result_index,
            )
        })
        .collect();
    assert_eq!(
        order,
        vec![(ALPHA, "ga-new", 0), (BETA, "gb", 1), (ALPHA, "ga-old", 0),]
    );
    // The matched item rides along with its stored tags, url and metadata.
    assert_eq!(
        matches[0].result,
        typecrate_comfy::model::GenerationResultItem {
            kind: typecrate_comfy::model::GenerationResultKind::Image,
            url: "file:0.png".to_string(),
            mime_type: "image/png".to_string(),
            size: 4,
            node_id: "7".to_string(),
            tags: vec![
                "Night".to_string(),
                "Portrait".to_string(),
                "neon".to_string()
            ],
            extra: serde_json::Map::new(),
        }
    );
    assert_eq!(matches[0].created_date, "2026-08-05T00:00:00.000Z");

    // Case-insensitive in both directions: lowercase query, mixed stored case.
    let folded = normalize_tags(&["portrait".to_string(), "night".to_string()]).unwrap();
    let folded_matches = store.search_results_by_tags(&folded).await.unwrap();
    assert_eq!(folded_matches.len(), 3);

    // Single-tag query widens: ga-old index 2 and gb index 0 join, while the
    // split pair still contributes nothing.
    let single = normalize_tags(&["portrait".to_string()]).unwrap();
    let single_matches = store.search_results_by_tags(&single).await.unwrap();
    let single_order: Vec<(&str, &str, usize)> = single_matches
        .iter()
        .map(|matched| {
            (
                matched.workflow_id.as_str(),
                matched.generation_id.as_str(),
                matched.result_index,
            )
        })
        .collect();
    assert_eq!(
        single_order,
        vec![
            // gb-split's image index 0 (08-06) has only `portrait`; the split
            // pair is never counted as a combined match.
            (BETA, "gb-split", 0),
            (ALPHA, "ga-new", 0),
            (BETA, "gb", 0),
            (BETA, "gb", 1),
            (ALPHA, "ga-old", 0),
            (ALPHA, "ga-old", 2),
        ]
    );

    // No requested tag -> empty list, never every tagged item.
    assert_eq!(store.search_results_by_tags(&[]).await.unwrap(), Vec::new());

    // A missing database root is an empty search, not an error.
    let empty = ComfyStore::new(root.path().join("no-such-root"));
    assert_eq!(
        empty.search_results_by_tags(&tags).await.unwrap(),
        Vec::new()
    );
}

/// Identical generation ids are legal in different workflow folders (the folder
/// scopes the id). Search rows therefore stay distinct by
/// `(workflowId, generationId, resultIndex)` even when the generation ids and
/// `createdDate` match exactly.
#[tokio::test]
async fn search_distinguishes_identical_generation_ids_in_different_workflows() {
    let root = TempRoot::new("tags-search-same-id");
    seed_folder(root.path(), ALPHA);
    seed_folder(root.path(), BETA);
    let created = "2026-08-05T00:00:00.000Z";
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "same-id",
            created,
            "completed",
            None,
            json!([item(
                "image",
                "file:0.png",
                "image/png",
                1,
                "1",
                &["portrait"]
            )]),
        ),
    );
    seed_generation(
        root.path(),
        BETA,
        &generation(
            "same-id",
            created,
            "completed",
            None,
            json!([item(
                "image",
                "file:0.png",
                "image/png",
                2,
                "2",
                &["portrait"]
            )]),
        ),
    );

    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let matches = store
        .search_results_by_tags(&normalize_tags(&["portrait".to_string()]).unwrap())
        .await
        .expect("search");
    let rows: Vec<(&str, &str, usize, &str)> = matches
        .iter()
        .map(|matched| {
            (
                matched.workflow_id.as_str(),
                matched.generation_id.as_str(),
                matched.result_index,
                matched.result.node_id.as_str(),
            )
        })
        .collect();
    // Same createdDate: workflowId ascending breaks the tie; each row carries
    // its own workflow's item (nodeId differs), so they are not conflated.
    assert_eq!(
        rows,
        vec![(ALPHA, "same-id", 0, "1"), (BETA, "same-id", 0, "2"),]
    );
}

/// A tag edit is immediately searchable (and a clear removes the item); search
/// also sees tags on non-terminal records (only MUTATION is terminal-only).
#[tokio::test]
async fn search_reflects_tag_edits_and_reads_non_terminal_records() {
    let root = TempRoot::new("tags-edit");
    seed_folder(root.path(), ALPHA);
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "g-edit",
            "2026-08-05T00:00:00.000Z",
            "completed",
            None,
            json!([item("image", "file:0.png", "image/png", 1, "1", &[])]),
        ),
    );
    seed_generation(
        root.path(),
        ALPHA,
        &generation(
            "g-pending",
            "2026-08-06T00:00:00.000Z",
            "pending",
            None,
            json!([item(
                "image",
                "file:0.png",
                "image/png",
                2,
                "2",
                &["portrait"]
            )]),
        ),
    );
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let tags = normalize_tags(&["portrait".to_string()]).unwrap();
    assert_eq!(
        store
            .search_results_by_tags(&tags)
            .await
            .unwrap()
            .iter()
            .map(|matched| (matched.generation_id.as_str(), matched.result_index))
            .collect::<Vec<_>>(),
        vec![("g-pending", 0)]
    );

    store
        .update_result_tags(
            ALPHA,
            "g-edit",
            0,
            normalize_tags(&["Portrait".to_string()]).unwrap(),
        )
        .await
        .expect("edit");
    assert_eq!(
        store
            .search_results_by_tags(&tags)
            .await
            .unwrap()
            .iter()
            .map(|matched| (matched.generation_id.as_str(), matched.result_index))
            .collect::<Vec<_>>(),
        vec![("g-pending", 0), ("g-edit", 0)]
    );

    store
        .update_result_tags(ALPHA, "g-edit", 0, Vec::new())
        .await
        .expect("clear");
    assert_eq!(
        store
            .search_results_by_tags(&tags)
            .await
            .unwrap()
            .iter()
            .map(|matched| (matched.generation_id.as_str(), matched.result_index))
            .collect::<Vec<_>>(),
        vec![("g-pending", 0)]
    );
}

// ---------------------------------------------------------------------------
// HTTP: tag mutation route.
// ---------------------------------------------------------------------------

/// Start a gateway-shaped TestServer (the real `workflow_router`, i.e. gateway
/// routes + collection route) with the pinned clock and the shared seed.
async fn start_tags_server() -> TestServer {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("tags-http", clock).await;
    seed_folder(server.root.path(), ALPHA);
    seed_generation(
        server.root.path(),
        ALPHA,
        &generation(
            "g-tags",
            "2026-08-05T10:00:00.000Z",
            "completed",
            Some("Tagged run"),
            json!([
                item("image", "file:0.png", "image/png", 10, "7", &[]),
                item("image", "file:1.png", "image/png", 11, "8", &[]),
            ]),
        ),
    );
    seed_generation(
        server.root.path(),
        ALPHA,
        &generation(
            "g-pending",
            "2026-08-05T11:00:00.000Z",
            "pending",
            None,
            json!([item("image", "file:0.png", "image/png", 1, "1", &[])]),
        ),
    );
    server
}

/// PUT replaces/clears the set, answers the normalized set, and the change is
/// visible on the record, in the summary projection and on disk.
#[tokio::test]
async fn put_result_tags_route_replaces_clears_and_projects() {
    let server = start_tags_server().await;
    let url = format!("/v1/comfy/workflows/{ALPHA}/generate/g-tags/result/0/tags");

    expect_json(
        server
            .put_json(
                &url,
                &json!({"tags": [" Portrait ", "night", "portrait"], "ignored": true}),
            )
            .await,
        200,
        json!({"generationId": "g-tags", "resultIndex": 0, "tags": ["Portrait", "night"]}),
    )
    .await;

    // Full record: the first item carries the normalized tags, the untouched
    // sibling omits the member entirely.
    expect_json(
        server
            .get(&format!("/v1/comfy/workflows/{ALPHA}/generate/g-tags"))
            .await,
        200,
        json!({"generation": {
            "id": "g-tags",
            "title": "Tagged run",
            "status": "completed",
            "createdDate": "2026-08-05T10:00:00.000Z",
            "completedDate": "2026-08-05T10:00:00.000Z",
            "generatedTime": "0.1s",
            "error": null,
            "prompt": {"text": "seeded"},
            "result": [
                {"type":"image","url":"file:0.png","mimeType":"image/png","size":10,"nodeId":"7","tags":["Portrait","night"]},
                {"type":"image","url":"file:1.png","mimeType":"image/png","size":11,"nodeId":"8"}
            ]
        }}),
    )
    .await;

    // Summary projection.
    expect_json(
        server
            .get(&format!("/v1/comfy/workflows/{ALPHA}/generate"))
            .await,
        200,
        json!({"generations": [
            // g-pending sorts first (newer createdDate), then g-tags.
            {
                "id": "g-pending",
                "status": "pending",
                "createdDate": "2026-08-05T11:00:00.000Z",
                "completedDate": null,
                "generatedTime": null,
                "error": null,
                "resultCount": 1,
                "resultItems": [
                    {"type":"image","mimeType":"image/png","size":1,"nodeId":"1"}
                ]
            },
            {
                "id": "g-tags",
                "title": "Tagged run",
                "status": "completed",
                "createdDate": "2026-08-05T10:00:00.000Z",
                "completedDate": "2026-08-05T10:00:00.000Z",
                "generatedTime": "0.1s",
                "error": null,
                "resultCount": 2,
                "resultItems": [
                    {"type":"image","mimeType":"image/png","size":10,"nodeId":"7","tags":["Portrait","night"]},
                    {"type":"image","mimeType":"image/png","size":11,"nodeId":"8"}
                ]
            }
        ]}),
    )
    .await;

    // Clear.
    expect_json(
        server.put_json(&url, &json!({"tags": []})).await,
        200,
        json!({"generationId": "g-tags", "resultIndex": 0, "tags": []}),
    )
    .await;
    let stored = read_json(
        &server
            .root
            .path()
            .join("comfy-workflows")
            .join(ALPHA)
            .join("generation/g-tags.json"),
    );
    assert_eq!(
        stored["result"][0],
        json!({"type":"image","url":"file:0.png","mimeType":"image/png","size":10,"nodeId":"7"})
    );
}

/// Every refusal answers its exact envelope: 400 validation, 400 index syntax,
/// 404 missing generation/index/workflow, 409 non-terminal.
#[tokio::test]
async fn put_result_tags_route_maps_every_refusal() {
    let server = start_tags_server().await;
    let base = format!("/v1/comfy/workflows/{ALPHA}/generate");

    // 400 body shape.
    expect_error(
        server
            .put_json(&format!("{base}/g-tags/result/0/tags"), &json!({}))
            .await,
        400,
        TagError::BodyShape.message(),
    )
    .await;
    expect_error(
        server
            .put_json(
                &format!("{base}/g-tags/result/0/tags"),
                &json!({"tags": "portrait"}),
            )
            .await,
        400,
        TagError::BodyShape.message(),
    )
    .await;
    expect_error(
        server
            .put_json(
                &format!("{base}/g-tags/result/0/tags"),
                &json!({"tags": [5]}),
            )
            .await,
        400,
        TagError::NotAString.message(),
    )
    .await;
    // 400 bounds/characters.
    let seventeen = (0..17)
        .map(|index| format!("tag{index}"))
        .collect::<Vec<_>>();
    expect_error(
        server
            .put_json(
                &format!("{base}/g-tags/result/0/tags"),
                &json!({"tags": seventeen}),
            )
            .await,
        400,
        TagError::TooMany.message(),
    )
    .await;
    expect_error(
        server
            .put_json(
                &format!("{base}/g-tags/result/0/tags"),
                &json!({"tags": ["a".repeat(65)]}),
            )
            .await,
        400,
        TagError::TooLong.message(),
    )
    .await;
    expect_error(
        server
            .put_json(
                &format!("{base}/g-tags/result/0/tags"),
                &json!({"tags": ["line\nbreak"]}),
            )
            .await,
        400,
        TagError::ControlCharacter.message(),
    )
    .await;
    // Commas are the agreed search/UI separator: a stored comma could never be
    // addressed by the query grammar, so the mutation is refused. The normal
    // multi-tag search (comma-separated query) is covered by the search tests.
    expect_error(
        server
            .put_json(
                &format!("{base}/g-tags/result/0/tags"),
                &json!({"tags": ["night,sky"]}),
            )
            .await,
        400,
        TagError::Comma.message(),
    )
    .await;

    // 400 index syntax (the result route's exact copy).
    expect_error(
        server
            .put_json(
                &format!("{base}/g-tags/result/nope/tags"),
                &json!({"tags": []}),
            )
            .await,
        400,
        "index must be a non-negative integer",
    )
    .await;

    // 404 missing generation / out-of-range index / unknown workflow.
    expect_error(
        server
            .put_json(
                &format!("{base}/missing/result/0/tags"),
                &json!({"tags": ["a"]}),
            )
            .await,
        404,
        "Generation 'missing' not found",
    )
    .await;
    expect_error(
        server
            .put_json(
                &format!("{base}/g-tags/result/9/tags"),
                &json!({"tags": ["a"]}),
            )
            .await,
        404,
        "Result index 9 not found — generation 'g-tags' has 2 result(s)",
    )
    .await;
    expect_error(
        server
            .put_json(
                "/v1/comfy/workflows/wf-unknown/generate/g-tags/result/0/tags",
                &json!({"tags": ["a"]}),
            )
            .await,
        404,
        "Generation 'g-tags' not found",
    )
    .await;

    // 409 non-terminal (mutation is refused; search still sees such records).
    expect_error(
        server
            .put_json(&format!("{base}/g-pending/result/0/tags"), &json!({"tags": ["a"]}))
            .await,
        409,
        "Generation 'g-pending' is not finished (status: pending) — tags can only be edited on a terminal generation",
    )
    .await;
}

// ---------------------------------------------------------------------------
// HTTP: global search route.
// ---------------------------------------------------------------------------

/// Seed the two-workflow search fixture used by the search assertions.
fn seed_search_fixture(server: &TestServer) {
    seed_folder(server.root.path(), ALPHA);
    seed_folder(server.root.path(), BETA);
    seed_generation(
        server.root.path(),
        ALPHA,
        &generation(
            "ga",
            "2026-08-02T00:00:00.000Z",
            "completed",
            Some("Alpha run"),
            json!([
                item(
                    "image",
                    "file:0.png",
                    "image/png",
                    10,
                    "7",
                    &["Portrait", "night"]
                ),
                item("image", "file:1.png", "image/png", 11, "8", &["portrait"]),
            ]),
        ),
    );
    seed_generation(
        server.root.path(),
        BETA,
        &generation(
            "gb",
            "2026-08-01T00:00:00.000Z",
            "completed",
            None,
            json!([
                item(
                    "image",
                    "https://cdn.example.com/b.png",
                    "image/jpeg",
                    20,
                    "9",
                    &["portrait", "night"]
                ),
                item("image", "file:1.png", "image/png", 21, "10", &["portrait"]),
            ]),
        ),
    );
    // Newer NON-terminal record with a matching image: searchable, even though
    // mutation on it answers 409.
    seed_generation(
        server.root.path(),
        BETA,
        &generation(
            "gp",
            "2026-08-04T00:00:00.000Z",
            "pending",
            None,
            json!([item(
                "image",
                "file:0.png",
                "image/png",
                30,
                "11",
                &["portrait", "night"]
            )]),
        ),
    );
    // Same createdDate as `ga` on the OTHER workflow: the workflowId tie-break
    // must be observable, so give this one a matching item too.
    seed_generation(
        server.root.path(),
        BETA,
        &generation(
            "gc",
            "2026-08-02T00:00:00.000Z",
            "completed",
            None,
            json!([
                item(
                    "image",
                    "file:0.png",
                    "image/png",
                    40,
                    "12",
                    &["portrait", "night"]
                ),
                // Sibling pair that must never combine.
                item("image", "file:1.png", "image/png", 41, "13", &["portrait"]),
                item("image", "file:2.png", "image/png", 42, "14", &["night"]),
                // Tagged video: never returned by the image-only search.
                item(
                    "video",
                    "file:3.mp4",
                    "video/mp4",
                    43,
                    "15",
                    &["portrait", "night"]
                ),
            ]),
        ),
    );
}

/// The search route answers the exact global AND-set, with servable root-
/// relative URLs, case-insensitive matching, deterministic ordering, sibling
/// isolation and image-only results.
#[tokio::test]
async fn search_route_returns_the_exact_global_and_set() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("tags-search-http", clock).await;
    seed_search_fixture(&server);

    expect_json(
        server
            .get("/v1/comfy/results/search?tags=portrait,night")
            .await,
        200,
        json!({"results": [
            // Newest first: the pending 08-04 record is searchable even though
            // its tags cannot be mutated.
            {
                "workflowId": BETA,
                "generationId": "gp",
                "resultIndex": 0,
                "createdDate": "2026-08-04T00:00:00.000Z",
                "result": {
                    "type": "image",
                    "url": "/v1/comfy/workflows/wf-beta/generate/gp/result/0",
                    "mimeType": "image/png",
                    "size": 30,
                    "nodeId": "11",
                    "tags": ["portrait", "night"]
                }
            },
            // 08-02 tie: workflowId ascending puts wf-alpha before wf-beta.
            {
                "workflowId": ALPHA,
                "generationId": "ga",
                "resultIndex": 0,
                "title": "Alpha run",
                "createdDate": "2026-08-02T00:00:00.000Z",
                "result": {
                    "type": "image",
                    // Root-relative result-serving path, never the stored url.
                    "url": "/v1/comfy/workflows/wf-alpha/generate/ga/result/0",
                    "mimeType": "image/png",
                    "size": 10,
                    "nodeId": "7",
                    "tags": ["Portrait", "night"]
                }
            },
            {
                "workflowId": BETA,
                "generationId": "gc",
                "resultIndex": 0,
                "createdDate": "2026-08-02T00:00:00.000Z",
                "result": {
                    "type": "image",
                    "url": "/v1/comfy/workflows/wf-beta/generate/gc/result/0",
                    "mimeType": "image/png",
                    "size": 40,
                    "nodeId": "12",
                    "tags": ["portrait", "night"]
                }
            },
            // Oldest match. The stored remote url is replaced by the result
            // path; the split sibling pair and the tagged video never match.
            {
                "workflowId": BETA,
                "generationId": "gb",
                "resultIndex": 0,
                "createdDate": "2026-08-01T00:00:00.000Z",
                "result": {
                    "type": "image",
                    "url": "/v1/comfy/workflows/wf-beta/generate/gb/result/0",
                    "mimeType": "image/jpeg",
                    "size": 20,
                    "nodeId": "9",
                    "tags": ["portrait", "night"]
                }
            }
        ]}),
    )
    .await;
}

/// The search URL is directly usable: the file-backed match 302s to the static
/// media mount; the remote stored url 302s upstream. Search itself never serves
/// or embeds the bytes.
#[tokio::test]
async fn search_result_urls_are_servable_result_paths() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("tags-search-url", clock).await;
    seed_search_fixture(&server);

    let body: Value = serde_json::from_str(
        &server
            .get("/v1/comfy/results/search?tags=portrait,night")
            .await
            .text()
            .await
            .unwrap(),
    )
    .unwrap();
    let results = body["results"].as_array().unwrap();
    let alpha = results
        .iter()
        .find(|row| row["generationId"] == "ga")
        .expect("alpha match is present");
    let url = alpha["result"]["url"].as_str().unwrap().to_string();
    assert_eq!(url, "/v1/comfy/workflows/wf-alpha/generate/ga/result/0");

    let file_backed = server.get(&url).await;
    assert_eq!(file_backed.status().as_u16(), 302);
    assert_eq!(
        http_support::header(&file_backed, "location"),
        "/v1/comfy/media/comfy-workflows/wf-alpha/generation/ga/0.png"
    );

    // BETA's stored remote url: the result path redirects upstream.
    let beta = results
        .iter()
        .find(|row| row["generationId"] == "gb")
        .expect("beta match is present");
    let remote_url = beta["result"]["url"].as_str().unwrap().to_string();
    let remote = server.get(&remote_url).await;
    assert_eq!(remote.status().as_u16(), 302);
    assert_eq!(
        http_support::header(&remote, "location"),
        "https://cdn.example.com/b.png"
    );
}

/// Missing/blank/invalid queries are 400 with exact envelopes; a repeated
/// `tags` parameter follows the first-occurrence convention; a tag edit is
/// reflected immediately.
#[tokio::test]
async fn search_query_and_edit_behavior_is_exact() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("tags-search-query", clock).await;
    seed_search_fixture(&server);

    // Missing / blank / separator-only / whitespace-only -> 400.
    for query in [
        "/v1/comfy/results/search",
        "/v1/comfy/results/search?tags=",
        "/v1/comfy/results/search?tags=%20%2C%20%2C",
        "/v1/comfy/results/search?tags=%20%20",
    ] {
        expect_error(
            server.get(query).await,
            400,
            TagError::MissingQuery.message(),
        )
        .await;
    }
    // Invalid tag values -> 400 with the same copy as the mutation route.
    expect_error(
        server
            .get("/v1/comfy/results/search?tags=line%0Abreak")
            .await,
        400,
        TagError::ControlCharacter.message(),
    )
    .await;
    let too_long = "a".repeat(65);
    expect_error(
        server
            .get(&format!("/v1/comfy/results/search?tags={too_long}"))
            .await,
        400,
        TagError::TooLong.message(),
    )
    .await;
    // The same 16-tag cap as the mutation route.
    let too_many = (0..17)
        .map(|index| format!("tag{index}"))
        .collect::<Vec<_>>()
        .join(",");
    expect_error(
        server
            .get(&format!("/v1/comfy/results/search?tags={too_many}"))
            .await,
        400,
        TagError::TooMany.message(),
    )
    .await;

    // Repeated `tags`: only the FIRST occurrence counts (here `portrait`), so
    // the AND set is not widened by the second parameter.
    let repeated: Value = serde_json::from_str(
        &server
            .get("/v1/comfy/results/search?tags=portrait&tags=night")
            .await
            .text()
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        repeated["results"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| (
                row["generationId"].as_str().unwrap(),
                row["resultIndex"].as_u64().unwrap()
            ))
            .collect::<Vec<_>>(),
        vec![
            // createdDate descending; the 08-02 tie is wf-alpha (ga) before
            // wf-beta (gc), each with resultIndex ascending.
            ("gp", 0),
            ("ga", 0),
            ("ga", 1),
            ("gc", 0),
            ("gc", 1),
            ("gb", 0),
            ("gb", 1),
        ]
    );

    // Editing through the mutation route changes the search answer at once:
    // BETA/gb index 1 gains `night`, so the AND query now returns it too.
    expect_json(
        server
            .put_json(
                &format!("/v1/comfy/workflows/{BETA}/generate/gb/result/1/tags"),
                &json!({"tags": ["portrait", "night"]}),
            )
            .await,
        200,
        json!({"generationId": "gb", "resultIndex": 1, "tags": ["portrait", "night"]}),
    )
    .await;
    let after_edit: Value = serde_json::from_str(
        &server
            .get("/v1/comfy/results/search?tags=portrait,night")
            .await
            .text()
            .await
            .unwrap(),
    )
    .unwrap();
    let edited_order: Vec<(String, String, u64)> = after_edit["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| {
            (
                row["workflowId"].as_str().unwrap().to_string(),
                row["generationId"].as_str().unwrap().to_string(),
                row["resultIndex"].as_u64().unwrap(),
            )
        })
        .collect();
    // `gp` (pending, newest) first, then the 08-02 tie (wf-alpha ga before
    // wf-beta gc), then gb (08-01). `gc` index 0 is returned exactly once even
    // though its two sibling items plus the video also carry both tags.
    assert_eq!(
        edited_order,
        vec![
            (BETA.to_string(), "gp".to_string(), 0),
            (ALPHA.to_string(), "ga".to_string(), 0),
            (BETA.to_string(), "gc".to_string(), 0),
            (BETA.to_string(), "gb".to_string(), 0),
            (BETA.to_string(), "gb".to_string(), 1),
        ]
    );

    // Clearing removes it again.
    expect_json(
        server
            .put_json(
                &format!("/v1/comfy/workflows/{BETA}/generate/gb/result/1/tags"),
                &json!({"tags": []}),
            )
            .await,
        200,
        json!({"generationId": "gb", "resultIndex": 1, "tags": []}),
    )
    .await;
    let after_clear: Value = serde_json::from_str(
        &server
            .get("/v1/comfy/results/search?tags=portrait,night")
            .await
            .text()
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        after_clear["results"].as_array().unwrap().len(),
        4,
        "clear removes gb index 1 from the AND set"
    );
}
