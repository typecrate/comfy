//! Global result list (`GET /v1/comfy/results`) + unchanged tag-search
//! regression - end to end over the real Axum router.
//!
//! Contract under test (R2/R3/R5/R6 backend read endpoint):
//!   * `GET /v1/comfy/results` is a GLOBAL, paginated inventory of generated
//!     result items across every workflow, including untagged items and every
//!     supported media kind. Items stay identified by
//!     `(workflowId, generationId, resultIndex)`.
//!   * Optional filters: `tags` (blank/absent = none; non-blank = normalized
//!     case-insensitive AND on the same item), `q` (trimmed case-insensitive
//!     substring over workflowId, generationId, generation title, nodeId,
//!     stored tags, mimeType), `type` (exact image/video/audio).
//!   * Pagination: `limit` default 100 max 200, `offset` default 0, structured
//!     400 for invalid values, `total` before pagination, deterministic order
//!     (`createdDate` descending then workflowId/generationId/resultIndex
//!     ascending).
//!   * Each entry reuses the search DTO and carries a servable root-relative
//!     result-serving URL. Reads never reconcile/migrate/write.
//!   * `GET /v1/comfy/results/search` still rejects blank tags and stays
//!     image-only with its existing `{results}` envelope.

mod http_support;

use std::path::Path;

use serde_json::{Value, json};
use typecrate_comfy::tags::TagError;

use http_support::{TestServer, expect_error, expect_json, header, pinned_clock, seed_workflow};

const ALPHA: &str = "wf-alpha";
const BETA: &str = "wf-beta";
const GAMMA: &str = "wf-gamma";

// ---------------------------------------------------------------------------
// Fixture + exact expected values.
// ---------------------------------------------------------------------------

/// One generation json exactly as stored on disk.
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

/// One result item (`tags` omitted when empty, matching the stored legacy shape).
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

fn seed_generation(root: &Path, workflow_id: &str, document: &Value) {
    let generation_id = document["id"].as_str().expect("fixture carries an id");
    let path = root
        .join("comfy-workflows")
        .join(workflow_id)
        .join("generation")
        .join(format!("{generation_id}.json"));
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("fixture directory is creatable");
    }
    std::fs::write(
        path,
        serde_json::to_vec_pretty(document).expect("fixture serializes"),
    )
    .expect("fixture json is writable");
}

/// One expected `results[]` entry. Mirrors the response DTO exactly: `title`
/// is omitted when unset; `tags` is always present (empty array when untagged)
/// and `url` is always the root-relative result-serving path.
// Passing each response field explicitly keeps the expected fixture literal
// readable and makes any field mismatch a compile-time argument error.
#[allow(clippy::too_many_arguments)]
fn entry(
    workflow: &str,
    generation_id: &str,
    result_index: usize,
    title: Option<&str>,
    created_date: &str,
    kind: &str,
    mime: &str,
    size: u64,
    node: &str,
    tags: &[&str],
) -> Value {
    let mut value = json!({
        "workflowId": workflow,
        "generationId": generation_id,
        "resultIndex": result_index,
        "createdDate": created_date,
        "result": {
            "type": kind,
            "url": format!(
                "/v1/comfy/workflows/{workflow}/generate/{generation_id}/result/{result_index}"
            ),
            "mimeType": mime,
            "size": size,
            "nodeId": node,
            "tags": tags
        }
    });
    if let Some(title) = title {
        value["title"] = json!(title);
    }
    value
}

/// Every expected entry in deterministic order:
/// 1-2: ALPHA g-alpha-new (08-04, pending; title; tagged image + untagged audio)
/// 3-4: ALPHA g-alpha-tie (08-02; untagged image + tagged video)
/// 5-7: BETA g-beta-tie (08-02 tie; ALPHA sorts first; remote image, tagged
///      video, lone-night image)
/// 8-9: GAMMA g-gamma-old (08-01; tagged audio + tagged image)
fn expected_entries() -> Vec<Value> {
    vec![
        entry(
            ALPHA,
            "g-alpha-new",
            0,
            Some("Neon Harbor"),
            "2026-08-04T00:00:00.000Z",
            "image",
            "image/png",
            10,
            "node-alpha-7",
            &["Portrait", "night"],
        ),
        entry(
            ALPHA,
            "g-alpha-new",
            1,
            Some("Neon Harbor"),
            "2026-08-04T00:00:00.000Z",
            "audio",
            "audio/wav",
            11,
            "audio-node-8",
            &[],
        ),
        entry(
            ALPHA,
            "g-alpha-tie",
            0,
            None,
            "2026-08-02T00:00:00.000Z",
            "image",
            "image/png",
            30,
            "node-alpha-12",
            &[],
        ),
        entry(
            ALPHA,
            "g-alpha-tie",
            1,
            None,
            "2026-08-02T00:00:00.000Z",
            "video",
            "video/webm",
            31,
            "video-node-13",
            &["Hero"],
        ),
        entry(
            BETA,
            "g-beta-tie",
            0,
            None,
            "2026-08-02T00:00:00.000Z",
            "image",
            "image/jpeg",
            20,
            "node-beta-9",
            &["portrait", "night"],
        ),
        entry(
            BETA,
            "g-beta-tie",
            1,
            None,
            "2026-08-02T00:00:00.000Z",
            "video",
            "video/mp4",
            21,
            "video-node-10",
            &["portrait", "night"],
        ),
        entry(
            BETA,
            "g-beta-tie",
            2,
            None,
            "2026-08-02T00:00:00.000Z",
            "image",
            "image/png",
            22,
            "node-beta-11",
            &["night"],
        ),
        entry(
            GAMMA,
            "g-gamma-old",
            0,
            Some("Quiet Dawn"),
            "2026-08-01T00:00:00.000Z",
            "audio",
            "audio/mpeg",
            40,
            "node-gamma-14",
            &["Ambient"],
        ),
        entry(
            GAMMA,
            "g-gamma-old",
            1,
            Some("Quiet Dawn"),
            "2026-08-01T00:00:00.000Z",
            "image",
            "image/webp",
            41,
            "node-gamma-15",
            &["Ambient"],
        ),
    ]
}

/// Exact page envelope selecting the given full-order indices.
fn page_at(indices: &[usize], total: usize, limit: usize, offset: usize) -> Value {
    let all = expected_entries();
    let results = indices
        .iter()
        .map(|index| all[*index].clone())
        .collect::<Vec<_>>();
    json!({
        "results": results,
        "total": total,
        "limit": limit,
        "offset": offset
    })
}

fn seed_result_fixture(server: &TestServer) {
    seed_folder(server.root.path(), ALPHA);
    seed_folder(server.root.path(), BETA);
    seed_folder(server.root.path(), GAMMA);
    seed_generation(
        server.root.path(),
        ALPHA,
        &generation(
            "g-alpha-new",
            "2026-08-04T00:00:00.000Z",
            "pending",
            Some("Neon Harbor"),
            json!([
                item(
                    "image",
                    "file:0.png",
                    "image/png",
                    10,
                    "node-alpha-7",
                    &["Portrait", "night"]
                ),
                item("audio", "file:1.wav", "audio/wav", 11, "audio-node-8", &[]),
            ]),
        ),
    );
    seed_generation(
        server.root.path(),
        ALPHA,
        &generation(
            "g-alpha-tie",
            "2026-08-02T00:00:00.000Z",
            "completed",
            None,
            json!([
                item("image", "file:0.png", "image/png", 30, "node-alpha-12", &[]),
                item(
                    "video",
                    "file:1.webm",
                    "video/webm",
                    31,
                    "video-node-13",
                    &["Hero"]
                ),
            ]),
        ),
    );
    seed_generation(
        server.root.path(),
        BETA,
        &generation(
            "g-beta-tie",
            "2026-08-02T00:00:00.000Z",
            "completed",
            None,
            json!([
                item(
                    "image",
                    "https://cdn.example.com/remote.png",
                    "image/jpeg",
                    20,
                    "node-beta-9",
                    &["portrait", "night"]
                ),
                item(
                    "video",
                    "file:1.mp4",
                    "video/mp4",
                    21,
                    "video-node-10",
                    &["portrait", "night"]
                ),
                item(
                    "image",
                    "file:2.png",
                    "image/png",
                    22,
                    "node-beta-11",
                    &["night"]
                ),
            ]),
        ),
    );
    seed_generation(
        server.root.path(),
        GAMMA,
        &generation(
            "g-gamma-old",
            "2026-08-01T00:00:00.000Z",
            "completed",
            Some("Quiet Dawn"),
            json!([
                item(
                    "audio",
                    "file:0.mp3",
                    "audio/mpeg",
                    40,
                    "node-gamma-14",
                    &["Ambient"]
                ),
                item(
                    "image",
                    "file:1.png",
                    "image/webp",
                    41,
                    "node-gamma-15",
                    &["Ambient"]
                ),
            ]),
        ),
    );
}

// ---------------------------------------------------------------------------
// Default listing, ordering, URL serving.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn results_default_lists_every_workflow_item_including_untagged_and_non_image_and_urls_are_servable()
 {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("result-list-default", clock).await;
    seed_result_fixture(&server);

    expect_json(
        server.get("/v1/comfy/results").await,
        200,
        page_at(&[0, 1, 2, 3, 4, 5, 6, 7, 8], 9, 100, 0),
    )
    .await;

    // The served URLs are real result-serving paths: file-backed items 302 to
    // the static media mount, remote items 302 upstream.
    let served = server.get("/v1/comfy/results").await;
    let body: Value = serde_json::from_str(&served.text().await.unwrap()).unwrap();
    let file_url = body["results"][0]["result"]["url"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        file_url,
        "/v1/comfy/workflows/wf-alpha/generate/g-alpha-new/result/0"
    );
    let file_response = server.get(&file_url).await;
    assert_eq!(file_response.status().as_u16(), 302);
    assert_eq!(
        header(&file_response, "location"),
        "/v1/comfy/media/comfy-workflows/wf-alpha/generation/g-alpha-new/0.png"
    );

    let remote_url = body["results"][4]["result"]["url"]
        .as_str()
        .unwrap()
        .to_string();
    assert_eq!(
        remote_url,
        "/v1/comfy/workflows/wf-beta/generate/g-beta-tie/result/0"
    );
    let remote_response = server.get(&remote_url).await;
    assert_eq!(remote_response.status().as_u16(), 302);
    assert_eq!(
        header(&remote_response, "location"),
        "https://cdn.example.com/remote.png"
    );
}

// ---------------------------------------------------------------------------
// Optional tag filter.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn results_tag_filter_is_optional_case_insensitive_and_on_one_item_across_media_kinds() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("result-list-tags", clock).await;
    seed_result_fixture(&server);

    // Full AND set: ALPHA image + BETA image + BETA VIDEO all carry both tags on
    // the same item; the sibling-only `night` image never matches.
    expect_json(
        server.get("/v1/comfy/results?tags=portrait,night").await,
        200,
        page_at(&[0, 4, 5], 3, 100, 0),
    )
    .await;
    // Case-insensitive, comma-separated, empties dropped; matches the tagged
    // AUDIO + image pair on GAMMA (tag filtering is NOT image-only here).
    expect_json(
        server
            .get("/v1/comfy/results?tags=%20AMBIENT%20,,%20ambient%20")
            .await,
        200,
        page_at(&[7, 8], 2, 100, 0),
    )
    .await;
    // Repeated `tags`: first occurrence only (`ambient`), not widened by second.
    expect_json(
        server
            .get("/v1/comfy/results?tags=ambient&tags=portrait")
            .await,
        200,
        page_at(&[7, 8], 2, 100, 0),
    )
    .await;

    // Missing/blank/whitespace-only/separator-only tags mean NO tag filter.
    for path in [
        "/v1/comfy/results?tags=",
        "/v1/comfy/results?tags=%20%20",
        "/v1/comfy/results?tags=%20%2C%20%2C",
    ] {
        expect_json(
            server.get(path).await,
            200,
            page_at(&[0, 1, 2, 3, 4, 5, 6, 7, 8], 9, 100, 0),
        )
        .await;
    }
}

// ---------------------------------------------------------------------------
// Text filter (`q`).
// ---------------------------------------------------------------------------

#[tokio::test]
async fn results_text_filter_matches_documented_metadata_fields_case_insensitively() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("result-list-q", clock).await;
    seed_result_fixture(&server);

    // Generation title, trimmed and case-insensitive.
    expect_json(
        server.get("/v1/comfy/results?q=%20NEON%20HARBOR%20").await,
        200,
        page_at(&[0, 1], 2, 100, 0),
    )
    .await;
    // workflowId.
    expect_json(
        server.get("/v1/comfy/results?q=WF-GAMMA").await,
        200,
        page_at(&[7, 8], 2, 100, 0),
    )
    .await;
    // generationId.
    expect_json(
        server.get("/v1/comfy/results?q=ALPHA-TIE").await,
        200,
        page_at(&[2, 3], 2, 100, 0),
    )
    .await;
    // nodeId.
    expect_json(
        server.get("/v1/comfy/results?q=NODE-BETA-11").await,
        200,
        page_at(&[6], 1, 100, 0),
    )
    .await;
    // Stored tag (and the matched item may be a non-image).
    expect_json(
        server.get("/v1/comfy/results?q=hero").await,
        200,
        page_at(&[3], 1, 100, 0),
    )
    .await;
    // mimeType (`/` percent-encoded).
    expect_json(
        server.get("/v1/comfy/results?q=audio%2Fwav").await,
        200,
        page_at(&[1], 1, 100, 0),
    )
    .await;
    // Metadata of an UNTAGGED item is searchable too.
    expect_json(
        server.get("/v1/comfy/results?q=audio-node-8").await,
        200,
        page_at(&[1], 1, 100, 0),
    )
    .await;
    // Blank q = no text filter (full unfiltered page).
    for path in ["/v1/comfy/results?q=", "/v1/comfy/results?q=%20%20"] {
        expect_json(
            server.get(path).await,
            200,
            page_at(&[0, 1, 2, 3, 4, 5, 6, 7, 8], 9, 100, 0),
        )
        .await;
    }
    // No match: empty page, real total 0, effective pagination echoed.
    expect_json(
        server.get("/v1/comfy/results?q=does-not-exist").await,
        200,
        page_at(&[], 0, 100, 0),
    )
    .await;
}

// ---------------------------------------------------------------------------
// Media-kind filter and combined filters.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn results_type_filter_and_combined_filters_are_exact() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("result-list-type", clock).await;
    seed_result_fixture(&server);

    expect_json(
        server.get("/v1/comfy/results?type=image").await,
        200,
        page_at(&[0, 2, 4, 6, 8], 5, 100, 0),
    )
    .await;
    expect_json(
        server.get("/v1/comfy/results?type=video").await,
        200,
        page_at(&[3, 5], 2, 100, 0),
    )
    .await;
    expect_json(
        server.get("/v1/comfy/results?type=audio").await,
        200,
        page_at(&[1, 7], 2, 100, 0),
    )
    .await;

    // Combined AND: only BETA's tagged video has both tags + video kind.
    expect_json(
        server
            .get("/v1/comfy/results?type=video&tags=portrait,night")
            .await,
        200,
        page_at(&[5], 1, 100, 0),
    )
    .await;
    // Combined AND: title text + image kind excludes the same generation's audio.
    expect_json(
        server.get("/v1/comfy/results?type=image&q=neon").await,
        200,
        page_at(&[0], 1, 100, 0),
    )
    .await;
    // Combined AND with empty result.
    expect_json(
        server
            .get("/v1/comfy/results?type=audio&tags=portrait,night")
            .await,
        200,
        page_at(&[], 0, 100, 0),
    )
    .await;
    // Repeated `type`: first occurrence only.
    expect_json(
        server.get("/v1/comfy/results?type=video&type=audio").await,
        200,
        page_at(&[3, 5], 2, 100, 0),
    )
    .await;
}

// ---------------------------------------------------------------------------
// Pagination.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn results_pagination_returns_exact_slices_with_pre_pagination_total_and_first_occurrence() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("result-list-pages", clock).await;
    seed_result_fixture(&server);

    expect_json(
        server.get("/v1/comfy/results?limit=3&offset=2").await,
        200,
        page_at(&[2, 3, 4], 9, 3, 2),
    )
    .await;
    expect_json(
        server.get("/v1/comfy/results?limit=2&offset=8").await,
        200,
        page_at(&[8], 9, 2, 8),
    )
    .await;
    // Offset past total: empty page, real total, effective pagination echoed.
    expect_json(
        server.get("/v1/comfy/results?limit=5&offset=9").await,
        200,
        page_at(&[], 9, 5, 9),
    )
    .await;
    // Filtered pagination: total is the FILTERED count before pagination.
    expect_json(
        server
            .get("/v1/comfy/results?type=image&limit=2&offset=1")
            .await,
        200,
        page_at(&[2, 4], 5, 2, 1),
    )
    .await;
    // Repeated limit: first occurrence only.
    expect_json(
        server.get("/v1/comfy/results?limit=2&limit=3").await,
        200,
        page_at(&[0, 1], 9, 2, 0),
    )
    .await;
    // Explicit max limit accepted.
    expect_json(
        server.get("/v1/comfy/results?limit=200").await,
        200,
        page_at(&[0, 1, 2, 3, 4, 5, 6, 7, 8], 9, 200, 0),
    )
    .await;
}

#[tokio::test]
async fn results_default_limit_is_100_and_offset_walks_beyond_it() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("result-list-default-limit", clock).await;
    seed_folder(server.root.path(), ALPHA);
    let results = (0..105)
        .map(|index| {
            item(
                "image",
                &format!("file:{index}.png"),
                "image/png",
                1,
                &format!("node-{index}"),
                &[],
            )
        })
        .collect::<Vec<_>>();
    seed_generation(
        server.root.path(),
        ALPHA,
        &generation(
            "g-many",
            "2026-08-03T00:00:00.000Z",
            "completed",
            Some("Many"),
            Value::Array(results),
        ),
    );

    let first: Value =
        serde_json::from_str(&server.get("/v1/comfy/results").await.text().await.unwrap()).unwrap();
    assert_eq!(first["total"], json!(105));
    assert_eq!(first["limit"], json!(100));
    assert_eq!(first["offset"], json!(0));
    let first_indices = first["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["resultIndex"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(first_indices, (0..100).collect::<Vec<_>>());
    // Every entry is untagged; tags is an explicit empty array.
    assert_eq!(first["results"][0]["result"]["tags"], json!([]));

    let second: Value = serde_json::from_str(
        &server
            .get("/v1/comfy/results?offset=100")
            .await
            .text()
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(second["total"], json!(105));
    assert_eq!(second["limit"], json!(100));
    assert_eq!(second["offset"], json!(100));
    let second_indices = second["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["resultIndex"].as_u64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(second_indices, (100..105).collect::<Vec<_>>());
}

// ---------------------------------------------------------------------------
// Invalid query values.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn results_invalid_query_values_return_structured_400_errors() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("result-list-invalid", clock).await;
    seed_result_fixture(&server);

    for path in [
        "/v1/comfy/results?limit=0",
        "/v1/comfy/results?limit=201",
        "/v1/comfy/results?limit=-1",
        "/v1/comfy/results?limit=abc",
        "/v1/comfy/results?limit=",
        "/v1/comfy/results?limit=1.5",
        "/v1/comfy/results?limit=%2B10",
        "/v1/comfy/results?limit=99999999999999999999999999999999999999",
    ] {
        expect_error(
            server.get(path).await,
            400,
            "Query parameter \"limit\" must be an integer between 1 and 200",
        )
        .await;
    }

    for path in [
        "/v1/comfy/results?offset=-1",
        "/v1/comfy/results?offset=abc",
        "/v1/comfy/results?offset=",
        "/v1/comfy/results?offset=1.5",
        "/v1/comfy/results?offset=%2B1",
        "/v1/comfy/results?offset=99999999999999999999999999999999999999",
    ] {
        expect_error(
            server.get(path).await,
            400,
            "Query parameter \"offset\" must be a non-negative integer",
        )
        .await;
    }

    for path in [
        "/v1/comfy/results?type=",
        "/v1/comfy/results?type=gif",
        "/v1/comfy/results?type=IMAGE",
        "/v1/comfy/results?type=image%20",
    ] {
        expect_error(
            server.get(path).await,
            400,
            "Query parameter \"type\" must be one of image, video, audio",
        )
        .await;
    }

    // Non-blank invalid tags reuse the exact tag-route validation copy.
    expect_error(
        server.get("/v1/comfy/results?tags=line%0Abreak").await,
        400,
        TagError::ControlCharacter.message(),
    )
    .await;
    let too_long = "a".repeat(65);
    expect_error(
        server
            .get(&format!("/v1/comfy/results?tags={too_long}"))
            .await,
        400,
        TagError::TooLong.message(),
    )
    .await;
    let too_many = (0..17)
        .map(|index| format!("tag{index}"))
        .collect::<Vec<_>>()
        .join(",");
    expect_error(
        server
            .get(&format!("/v1/comfy/results?tags={too_many}"))
            .await,
        400,
        TagError::TooMany.message(),
    )
    .await;

    // Invalid values are validated before the store sweep, even when a valid
    // page would otherwise match; unknown parameters are ignored.
    expect_json(
        server.get("/v1/comfy/results?unknown=value&limit=1").await,
        200,
        page_at(&[0], 9, 1, 0),
    )
    .await;
}

// ---------------------------------------------------------------------------
// Read-only tolerance (no reconciliation/migration) and tag-search regression.
// ---------------------------------------------------------------------------

#[tokio::test]
async fn results_read_is_tolerant_and_never_writes_or_migrates_records() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("result-list-readonly", clock).await;
    seed_folder(server.root.path(), ALPHA);
    // Corrupt generation record: skipped, never fails the whole list.
    let corrupt = server.generation_dir(ALPHA).join("corrupt.json");
    std::fs::create_dir_all(corrupt.parent().unwrap()).unwrap();
    std::fs::write(&corrupt, b"{not-json").unwrap();

    // Valid legacy inline-base64 record: the list returns it with its serving
    // URL but must NOT migrate it to an asset file or rewrite the json.
    let legacy = server.generation_dir(ALPHA).join("g-legacy.json");
    let legacy_bytes = br#"{
  "id": "g-legacy",
  "status": "completed",
  "createdDate": "2026-08-05T00:00:00.000Z",
  "completedDate": "2026-08-05T00:00:00.000Z",
  "generatedTime": "0.1s",
  "error": null,
  "prompt": {},
  "result": [
    {"type":"image","url":"data:image/png;base64,AAECAw==","mimeType":"image/png","size":4,"nodeId":"n1"}
  ]
}"#;
    std::fs::write(&legacy, legacy_bytes).unwrap();

    expect_json(
        server.get("/v1/comfy/results").await,
        200,
        json!({
            "results": [{
                "workflowId": ALPHA,
                "generationId": "g-legacy",
                "resultIndex": 0,
                "createdDate": "2026-08-05T00:00:00.000Z",
                "result": {
                    "type": "image",
                    "url": "/v1/comfy/workflows/wf-alpha/generate/g-legacy/result/0",
                    "mimeType": "image/png",
                    "size": 4,
                    "nodeId": "n1",
                    "tags": []
                }
            }],
            "total": 1,
            "limit": 100,
            "offset": 0
        }),
    )
    .await;

    // The json is byte-identical (no migration/rewrite) and no asset folder or
    // asset file was created; the corrupt record and its bytes are untouched.
    assert_eq!(std::fs::read(&legacy).unwrap(), legacy_bytes);
    assert!(!server.generation_dir(ALPHA).join("g-legacy").exists());
    assert_eq!(std::fs::read(&corrupt).unwrap(), b"{not-json");
}

#[tokio::test]
async fn tag_search_regression_rejects_blank_tags_and_stays_image_only() {
    let (_local, clock) = pinned_clock();
    let server = TestServer::start("tag-search-regression", clock).await;
    seed_result_fixture(&server);

    // Existing envelope + required non-blank tags contract is unchanged.
    for path in [
        "/v1/comfy/results/search",
        "/v1/comfy/results/search?tags=",
        "/v1/comfy/results/search?tags=%20%2C%20%2C",
        "/v1/comfy/results/search?tags=%20%20",
    ] {
        expect_error(
            server.get(path).await,
            400,
            TagError::MissingQuery.message(),
        )
        .await;
    }

    // Image-only: `ambient` matches GAMMA's audio + image in /results, but the
    // tag search returns only the image, inside the `{results}` envelope.
    expect_json(
        server.get("/v1/comfy/results/search?tags=ambient").await,
        200,
        json!({"results": [expected_entries()[8].clone()]}),
    )
    .await;
    // `portrait,night` excludes the tagged video on BETA while /results includes
    // it: only the two matching IMAGES come back.
    expect_json(
        server
            .get("/v1/comfy/results/search?tags=portrait,night")
            .await,
        200,
        json!({"results": [
            expected_entries()[0].clone(),
            expected_entries()[4].clone()
        ]}),
    )
    .await;
}
