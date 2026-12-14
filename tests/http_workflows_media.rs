//! Result-serving and media-mount integration tests: the 302 chain, the raw
//! percent-encoded `OriginalUri` tail, streaming/HEAD/ranges/416, legacy data
//! migration and the decode fallback when the asset write is blocked.
//!
//! Expected values come from `workflow-result.ts` (endpoint) and `media.ts` /
//! `src/media.rs` (mount). The client never follows redirects, so every hop is
//! asserted independently.

mod http_support;

use base64::Engine as _;
use serde_json::json;
use typecrate_comfy::media::MEDIA_CACHE_CONTROL;

use http_support::{
    TestServer, expect_error, pinned_clock, seed_generation, write_bytes, write_text,
};

const WF: &str = "wf-media";
const GEN: &str = "gen-media";
const BYTES_SIZE: usize = 8192;

fn payload() -> Vec<u8> {
    (0..BYTES_SIZE).map(|index| (index % 251) as u8).collect()
}

fn media_url(workflow: &str, generation: &str, file: &str) -> String {
    format!("/v1/comfy/media/comfy-workflows/{workflow}/generation/{generation}/{file}")
}

fn result_url(workflow: &str, generation: &str, index: &str) -> String {
    format!("/v1/comfy/workflows/{workflow}/generate/{generation}/result/{index}")
}

/// Seed one completed generation with a single result item.
fn seed_result(server: &TestServer, workflow: &str, generation: &str, url: &str, mime: &str) {
    seed_generation(
        server.root.path(),
        workflow,
        generation,
        &json!({
            "id": generation,
            "status": "completed",
            "createdDate": "2026-08-01T00:00:00.000Z",
            "completedDate": "2026-08-01T00:00:10.000Z",
            "generatedTime": "10.0s",
            "error": null,
            "prompt": {},
            "result": [{
                "type": "video",
                "url": url,
                "mimeType": mime,
                "size": BYTES_SIZE,
                "nodeId": "9"
            }]
        }),
    );
}

#[tokio::test]
async fn file_result_redirects_then_media_streams_full_ranges_and_head() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("media-stream", clock).await;
    let bytes = payload();
    seed_result(&server, WF, GEN, "file:0.mp4", "video/mp4");
    write_bytes(&server.generation_dir(WF).join(GEN).join("0.mp4"), &bytes);

    // 1. The endpoint NEVER touches the bytes: root-relative 302 + cache + CORS.
    let redirect = server.get(&result_url(WF, GEN, "0")).await;
    assert_eq!(redirect.status().as_u16(), 302);
    assert_eq!(
        http_support::header(&redirect, "location"),
        media_url(WF, GEN, "0.mp4")
    );
    assert_eq!(
        http_support::header(&redirect, "cache-control"),
        "private, max-age=3600"
    );
    assert_eq!(
        http_support::header(&redirect, "access-control-allow-origin"),
        "*"
    );
    assert!(redirect.bytes().await.unwrap().is_empty());

    // 2. The mount streams the exact bytes with its immutable cache policy.
    let media = server.get(&media_url(WF, GEN, "0.mp4")).await;
    assert_eq!(media.status().as_u16(), 200);
    assert_eq!(http_support::header(&media, "content-type"), "video/mp4");
    assert_eq!(
        http_support::header(&media, "content-length"),
        BYTES_SIZE.to_string()
    );
    assert_eq!(http_support::header(&media, "accept-ranges"), "bytes");
    assert_eq!(
        http_support::header(&media, "cache-control"),
        MEDIA_CACHE_CONTROL
    );
    assert_eq!(
        http_support::header(&media, "access-control-allow-origin"),
        "*"
    );
    assert_eq!(
        http_support::header(&media, "access-control-allow-private-network"),
        "true"
    );
    assert_eq!(media.bytes().await.unwrap().as_ref(), bytes.as_slice());

    // 3. An explicit range is the exact slice.
    let range = server
        .get_with_range(&media_url(WF, GEN, "0.mp4"), "bytes=100-199")
        .await;
    assert_eq!(range.status().as_u16(), 206);
    assert_eq!(
        http_support::header(&range, "content-range"),
        format!("bytes 100-199/{BYTES_SIZE}")
    );
    assert_eq!(http_support::header(&range, "content-length"), "100");
    assert_eq!(http_support::header(&range, "content-type"), "video/mp4");
    assert_eq!(http_support::header(&range, "accept-ranges"), "bytes");
    assert_eq!(
        http_support::header(&range, "access-control-allow-origin"),
        "*"
    );
    assert_eq!(range.bytes().await.unwrap().as_ref(), &bytes[100..=199]);

    // 4. HEAD stats only and still advertises the full length; Range is ignored.
    let head = server.head(&media_url(WF, GEN, "0.mp4")).await;
    assert_eq!(head.status().as_u16(), 200);
    assert_eq!(http_support::header(&head, "content-type"), "video/mp4");
    assert_eq!(
        http_support::header(&head, "content-length"),
        BYTES_SIZE.to_string()
    );
    assert!(head.bytes().await.unwrap().is_empty());
    let head_ranged = server
        .client
        .head(server.url(&media_url(WF, GEN, "0.mp4")))
        .header(reqwest::header::RANGE, "bytes=0-1")
        .send()
        .await
        .unwrap();
    assert_eq!(head_ranged.status().as_u16(), 200);
    assert_eq!(
        http_support::header(&head_ranged, "content-length"),
        BYTES_SIZE.to_string()
    );

    // 5. Unsatisfiable range -> 416 with `bytes */size` and an empty body.
    let unsatisfiable = server
        .get_with_range(&media_url(WF, GEN, "0.mp4"), "bytes=8192-")
        .await;
    assert_eq!(unsatisfiable.status().as_u16(), 416);
    assert_eq!(
        http_support::header(&unsatisfiable, "content-range"),
        format!("bytes */{BYTES_SIZE}")
    );
    assert_eq!(http_support::header(&unsatisfiable, "content-length"), "0");
    assert_eq!(
        http_support::header(&unsatisfiable, "content-type"),
        "video/mp4"
    );
    assert_eq!(
        http_support::header(&unsatisfiable, "accept-ranges"),
        "bytes"
    );
    assert_eq!(
        http_support::header(&unsatisfiable, "access-control-allow-origin"),
        "*"
    );
    assert!(unsatisfiable.bytes().await.unwrap().is_empty());
}

#[tokio::test]
async fn media_refuses_unknown_extensions_traversal_and_encoded_slashes() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("media-refusals", clock).await;
    let bytes = payload();
    let asset = server.generation_dir(WF).join(GEN).join("0.png");
    write_bytes(&asset, &bytes);

    // Extension allow-list: json siblings are never served.
    let json_asset = server
        .get(&media_url(WF, GEN, &format!("{GEN}.json")))
        .await;
    assert_eq!(json_asset.status().as_u16(), 404);
    assert_eq!(
        http_support::header(&json_asset, "content-type"),
        "text/plain; charset=UTF-8"
    );
    // The refusal carries NO CORS/PNA/cache headers (media.ts contract).
    assert_eq!(
        http_support::header(&json_asset, "access-control-allow-origin"),
        ""
    );
    assert_eq!(http_support::header(&json_asset, "cache-control"), "");
    assert_eq!(json_asset.text().await.unwrap(), "Not found");

    // A raw `%2F` stays literal in the decodeURI path: it names ONE segment and
    // therefore cannot reach the existing nested file. If Axum's decoded `Path`
    // had been used, this request would have resolved successfully.
    let encoded_slash = server
        .get("/v1/comfy/media/comfy-workflows/wf-media%2Fgeneration%2Fgen-media/0.png")
        .await;
    assert_eq!(encoded_slash.status().as_u16(), 404);

    // Dot segments / backslashes / encoded correct bytes still refuse.
    for path in [
        "/v1/comfy/media/comfy-workflows/wf-media/generation/gen-media/%2E%2E/0.png",
        "/v1/comfy/media/comfy-workflows/wf-media/generation/gen-media/%5C0.png",
        "/v1/comfy/media/comfy-workflows/wf-media/generation/gen-media/0.gif",
    ] {
        assert_eq!(server.get(path).await.status().as_u16(), 404);
    }

    // A workflow id containing an encoded SPACE is served (decodeURI decodes
    // non-reserved escapes), and the result endpoint encodes it back.
    let spaced = "wf media";
    seed_result(&server, spaced, GEN, "file:0.png", "image/png");
    write_bytes(
        &server.generation_dir(spaced).join(GEN).join("0.png"),
        &bytes,
    );
    let encoded = server
        .get("/v1/comfy/media/comfy-workflows/wf%20media/generation/gen-media/0.png")
        .await;
    assert_eq!(encoded.status().as_u16(), 200);
    assert_eq!(encoded.bytes().await.unwrap().as_ref(), bytes.as_slice());
}

#[tokio::test]
async fn file_references_redirect_with_encoded_ids_and_no_extension() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("media-encoded-location", clock).await;
    let spaced_workflow = "wf media";
    let spaced_generation = "gen test";
    seed_result(
        &server,
        spaced_workflow,
        spaced_generation,
        "file:2.webm",
        "video/webm",
    );
    write_bytes(
        &server
            .generation_dir(spaced_workflow)
            .join(spaced_generation)
            .join("2.webm"),
        &payload(),
    );

    let redirect = server
        .get(&result_url("wf%20media", "gen%20test", "0"))
        .await;
    assert_eq!(redirect.status().as_u16(), 302);
    assert_eq!(
        http_support::header(&redirect, "location"),
        "/v1/comfy/media/comfy-workflows/wf%20media/generation/gen%20test/2.webm"
    );

    // The redirect target is directly serviceable (space escapes round-trip).
    let media = server
        .get("/v1/comfy/media/comfy-workflows/wf%20media/generation/gen%20test/2.webm")
        .await;
    assert_eq!(media.status().as_u16(), 200);

    // Extensionless `file:` references are VALID for the result endpoint (the
    // guard accepts `<index>`) and redirect, but the mount's extension
    // allow-list refuses the extensionless target exactly like `media.ts`.
    seed_result(
        &server,
        spaced_workflow,
        "gen-no-ext",
        "file:3",
        "video/webm",
    );
    let extensionless = server
        .get(&result_url("wf%20media", "gen-no-ext", "0"))
        .await;
    assert_eq!(extensionless.status().as_u16(), 302);
    assert_eq!(
        http_support::header(&extensionless, "location"),
        "/v1/comfy/media/comfy-workflows/wf%20media/generation/gen-no-ext/3"
    );
    assert_eq!(
        server
            .get("/v1/comfy/media/comfy-workflows/wf%20media/generation/gen-no-ext/3")
            .await
            .status()
            .as_u16(),
        404
    );
}

#[tokio::test]
async fn legacy_data_payload_is_migrated_to_a_file_then_redirected() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("media-migration", clock).await;
    let bytes = payload();
    let data_url = format!(
        "data:video/mp4;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(&bytes)
    );
    seed_result(&server, WF, GEN, &data_url, "video/mp4");

    let redirect = server.get(&result_url(WF, GEN, "0")).await;
    assert_eq!(redirect.status().as_u16(), 302);
    assert_eq!(
        http_support::header(&redirect, "location"),
        media_url(WF, GEN, "0.mp4")
    );

    // The payload now lives on disk, and the json carries only the reference.
    assert_eq!(
        std::fs::read(server.generation_dir(WF).join(GEN).join("0.mp4")).unwrap(),
        bytes
    );
    let stored = http_support::read_json(&server.generation_dir(WF).join(format!("{GEN}.json")));
    assert_eq!(stored["result"][0]["url"], "file:0.mp4");
    assert_eq!(stored["result"][0]["mimeType"], "video/mp4");
    assert_eq!(stored["result"][0]["size"], BYTES_SIZE);
    assert!(
        !stored["result"][0]["url"]
            .as_str()
            .unwrap()
            .contains("base64")
    );

    // The migrated asset serves through the mount.
    let media = server.get(&media_url(WF, GEN, "0.mp4")).await;
    assert_eq!(media.status().as_u16(), 200);
    assert_eq!(media.bytes().await.unwrap().as_ref(), bytes.as_slice());

    // A Range request after migration is still just a redirect (the mount
    // handles the range on the next hop).
    let ranged = server
        .get_with_range(&result_url(WF, GEN, "0"), "bytes=100-199")
        .await;
    assert_eq!(ranged.status().as_u16(), 302);
}

#[tokio::test]
async fn data_decode_fallback_serves_full_206_and_416_when_write_fails() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("media-fallback", clock).await;
    let bytes = payload();
    let data_url = format!(
        "data:video/mp4;base64,{}",
        base64::engine::general_purpose::STANDARD.encode(&bytes)
    );
    // Block the assets DIRECTORY with a same-named file so every write fails.
    seed_result(&server, WF, GEN, &data_url, "video/mp4");
    write_text(&server.generation_dir(WF).join(GEN), "blocked");

    let full = server.get(&result_url(WF, GEN, "0")).await;
    assert_eq!(full.status().as_u16(), 200);
    assert_eq!(http_support::header(&full, "content-type"), "video/mp4");
    assert_eq!(http_support::header(&full, "accept-ranges"), "bytes");
    assert_eq!(
        http_support::header(&full, "cache-control"),
        "private, max-age=3600"
    );
    assert_eq!(
        http_support::header(&full, "content-disposition"),
        "inline; filename=\"gen-media-0.mp4\""
    );
    assert_eq!(
        http_support::header(&full, "access-control-allow-origin"),
        "*"
    );
    assert_eq!(
        http_support::header(&full, "content-length"),
        BYTES_SIZE.to_string()
    );
    assert_eq!(full.bytes().await.unwrap().as_ref(), bytes.as_slice());

    let range = server
        .get_with_range(&result_url(WF, GEN, "0"), "bytes=100-199")
        .await;
    assert_eq!(range.status().as_u16(), 206);
    assert_eq!(
        http_support::header(&range, "content-range"),
        format!("bytes 100-199/{BYTES_SIZE}")
    );
    assert_eq!(http_support::header(&range, "content-length"), "100");
    assert_eq!(http_support::header(&range, "content-type"), "video/mp4");
    assert_eq!(http_support::header(&range, "accept-ranges"), "bytes");
    assert_eq!(
        http_support::header(&range, "content-disposition"),
        "inline; filename=\"gen-media-0.mp4\""
    );
    assert_eq!(
        http_support::header(&range, "access-control-allow-origin"),
        "*"
    );
    assert_eq!(range.bytes().await.unwrap().as_ref(), &bytes[100..=199]);

    let suffix = server
        .get_with_range(&result_url(WF, GEN, "0"), "bytes=-10")
        .await;
    assert_eq!(suffix.status().as_u16(), 206);
    assert_eq!(
        http_support::header(&suffix, "content-range"),
        format!("bytes {}-{}/{BYTES_SIZE}", BYTES_SIZE - 10, BYTES_SIZE - 1)
    );
    assert_eq!(
        suffix.bytes().await.unwrap().as_ref(),
        &bytes[BYTES_SIZE - 10..]
    );

    let unsatisfiable = server
        .get_with_range(&result_url(WF, GEN, "0"), "bytes=8192-")
        .await;
    assert_eq!(unsatisfiable.status().as_u16(), 416);
    assert_eq!(
        http_support::header(&unsatisfiable, "content-range"),
        format!("bytes */{BYTES_SIZE}")
    );
    assert_eq!(http_support::header(&unsatisfiable, "content-length"), "0");
    assert_eq!(
        http_support::header(&unsatisfiable, "content-type"),
        "video/mp4"
    );
    assert_eq!(
        http_support::header(&unsatisfiable, "accept-ranges"),
        "bytes"
    );
    assert_eq!(
        http_support::header(&unsatisfiable, "content-disposition"),
        "inline; filename=\"gen-media-0.mp4\""
    );
    assert_eq!(
        http_support::header(&unsatisfiable, "access-control-allow-origin"),
        "*"
    );
    assert!(unsatisfiable.bytes().await.unwrap().is_empty());

    // The migration retries on the next read: the json still holds the payload.
    let stored = http_support::read_json(&server.generation_dir(WF).join(format!("{GEN}.json")));
    assert!(
        stored["result"][0]["url"]
            .as_str()
            .unwrap()
            .starts_with("data:")
    );
}

/// T18A: the result endpoint's legacy `data:` fallback uses the SAME lenient
/// Node `Buffer.from` decoder as store/tracking. A malformed-but-Node-decodable
/// payload serves its decoded bytes instead of the 422 refusal (which remains
/// for structurally non-`data:` URLs). The blocked assets directory forces the
/// fallback path instead of the migration redirect.
#[tokio::test]
async fn malformed_base64_legacy_payload_serves_node_decoded_bytes() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("media-node-base64", clock).await;
    seed_result(&server, WF, GEN, "data:image/png;base64,AAAAA", "image/png");
    write_text(&server.generation_dir(WF).join(GEN), "blocked");

    let response = server.get(&result_url(WF, GEN, "0")).await;
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(http_support::header(&response, "content-type"), "image/png");
    assert_eq!(http_support::header(&response, "content-length"), "3");
    assert_eq!(
        http_support::header(&response, "content-disposition"),
        "inline; filename=\"gen-media-0.png\""
    );
    assert_eq!(response.bytes().await.unwrap().as_ref(), &[0u8, 0, 0]);
}

#[tokio::test]
async fn result_errors_index_validation_missing_rows_and_malformed_refs() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("result-errors", clock).await;
    seed_result(&server, WF, GEN, "file:0.mp4", "video/mp4");
    write_bytes(
        &server.generation_dir(WF).join(GEN).join("0.mp4"),
        &payload(),
    );

    // Index validation runs BEFORE the generation read.
    for missing in ["abc", "-1", "1.5", "NaN"] {
        expect_error(
            server.get(&result_url(WF, "does-not-exist", missing)).await,
            400,
            "index must be a non-negative integer",
        )
        .await;
    }

    // Unknown generation, then out-of-range index with the exact count message.
    expect_error(
        server.get(&result_url(WF, "does-not-exist", "0")).await,
        404,
        "Generation 'does-not-exist' not found",
    )
    .await;
    expect_error(
        server.get(&result_url(WF, GEN, "3")).await,
        404,
        "Result index 3 not found — generation 'gen-media' has 1 result(s)",
    )
    .await;

    // Malformed/foreign file references and unsupported url formats are 422.
    for (index, url) in [
        "file:../../secret.png",
        "file:evil.png",
        "file:0/../1.png",
        "file:sub/0.png",
        "data:text/plain,hello",
        "ftp://example.com/clip.mp4",
    ]
    .into_iter()
    .enumerate()
    {
        let generation = format!("bad-{index}");
        seed_result(&server, WF, &generation, url, "image/png");
        let expected = if url.starts_with("file:") {
            "Result file reference is malformed"
        } else {
            "Result payload is not servable (unsupported url format)"
        };
        expect_error(
            server.get(&result_url(WF, &generation, "0")).await,
            422,
            expected,
        )
        .await;
    }

    // JS Number/Number.isInteger semantics: "1.0" and "0x1" both index 1.
    seed_generation(
        server.root.path(),
        WF,
        "two-results",
        &json!({
            "id": "two-results",
            "status": "completed",
            "createdDate": "2026-08-01T00:00:00.000Z",
            "completedDate": null,
            "generatedTime": null,
            "error": null,
            "prompt": {},
            "result": [
                {"type": "image", "url": "file:0.png", "mimeType": "image/png", "size": 1, "nodeId": "1"},
                {"type": "image", "url": "file:1.png", "mimeType": "image/png", "size": 1, "nodeId": "2"}
            ]
        }),
    );
    for index in ["1.0", "0x1"] {
        let redirect = server.get(&result_url(WF, "two-results", index)).await;
        assert_eq!(redirect.status().as_u16(), 302);
        assert!(http_support::header(&redirect, "location").ends_with("/1.png"));
    }

    // HEAD is not a registered result method: the origin's handler-not-found.
    assert_eq!(
        server
            .head(&result_url(WF, GEN, "0"))
            .await
            .status()
            .as_u16(),
        400
    );
}

#[tokio::test]
async fn remote_result_urls_redirect_without_asset_headers() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("result-remote", clock).await;
    seed_result(
        &server,
        WF,
        "remote",
        "https://cdn.example.com/video/clip.mp4",
        "video/mp4",
    );

    let redirect = server.get(&result_url(WF, "remote", "0")).await;
    assert_eq!(redirect.status().as_u16(), 302);
    assert_eq!(
        http_support::header(&redirect, "location"),
        "https://cdn.example.com/video/clip.mp4"
    );
    // Response.redirect() carries neither the result cache nor CORS headers.
    assert_eq!(http_support::header(&redirect, "cache-control"), "");
    assert_eq!(
        http_support::header(&redirect, "access-control-allow-origin"),
        ""
    );

    // The scheme check is case-insensitive; like `Response.redirect()`, the
    // URL is parsed and SERIALIZED (scheme/host lowercased) into Location.
    seed_result(
        &server,
        WF,
        "remote-upper",
        "HTTP://EXAMPLE.COM/CLIP.MP4",
        "video/mp4",
    );
    let upper = server.get(&result_url(WF, "remote-upper", "0")).await;
    assert_eq!(upper.status().as_u16(), 302);
    assert_eq!(
        http_support::header(&upper, "location"),
        "http://example.com/CLIP.MP4"
    );
}

#[tokio::test]
async fn media_wrong_method_falls_through_to_the_plain_404() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("media-methods", clock).await;
    let response = server
        .client
        .post(server.url(&media_url(WF, GEN, "0.png")))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 404);
    assert_eq!(
        http_support::header(&response, "content-type"),
        "text/plain; charset=UTF-8"
    );
    assert_eq!(response.text().await.unwrap(), "Not found");
}
