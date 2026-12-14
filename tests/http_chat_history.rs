//! Chat-history HTTP contract: durable per-chatbox dialog revisions under
//! `/v1/comfy/workflows/{id}/chat/{chatboxKey}` (GET/PUT), served by the real
//! `workflow_router` on an ephemeral port.
//!
//! The contract is this port's own (the dashboard's text boxes had no durable
//! history in the TypeScript origin): ONE `chat-history.json` per workflow holds
//! every chatbox, `messages` is the client-owned array, and a "revision" is
//! simply an `assistant`-role entry - so every test asserts the exact arrays
//! verbatim, including order.
//!
//! Fixed points:
//!   * status codes: 200 read/write, 400 invalid body/key, 404 unknown workflow;
//!   * `updatedDate` is the store clock's `iso_millis` (the
//!     `GenerationEntry.createdDate` format), pinned here by `pinned_clock`;
//!   * caps: 0..=200 messages, content <= 100_000 chars, key <= 200 chars.

mod http_support;

use serde_json::{Value, json};
use typecrate_comfy::store::ComfyStore;

use http_support::{
    TestServer, default_iso, expect_error, expect_json, pinned_clock, read_json, seed_workflow,
    workflow_meta,
};

const WORKFLOWS: &str = "/v1/comfy/workflows";
const WF: &str = "wf-chat";

/// Product copy the endpoint answers (kept literal: the frontend branches on
/// the status code, but these strings are still part of the served contract).
const KEY_ERROR: &str =
    "chatboxKey must be a non-empty single path segment of at most 200 characters";
const BODY_ERROR: &str = "Request body must be an object with a messages array";
const LIMIT_ERROR: &str = "messages must contain at most 200 entries";
const ROLE_ERROR: &str = "Message role must be \"assistant\" or \"user\"";
const CONTENT_ERROR: &str = "Message content must be a string";
const CONTENT_LIMIT_ERROR: &str = "Message content must be at most 100000 characters";

fn seed_chat_workflow(server: &TestServer) {
    seed_workflow(
        server.root.path(),
        WF,
        &workflow_meta(WF, "Chat Workflow", None, "2026-08-01T00:00:00.000Z", &[]),
        &json!({"nodes": [], "version": 1}),
    );
}

fn chat_path(workflow_id: &str, key: &str) -> String {
    format!("{WORKFLOWS}/{workflow_id}/chat/{key}")
}

/// A URL whose LAST segment is percent-encoded from the raw key, exactly like
/// the dashboard's `encodeURIComponent` (`:` may stay literal - it is a valid
/// path-segment character - unicode is UTF-8 percent-encoded).
fn encoded_chat_url(server: &TestServer, workflow_id: &str, key: &str) -> reqwest::Url {
    let mut url = reqwest::Url::parse(&format!("http://{}", server.address)).expect("server url");
    url.path_segments_mut()
        .expect("http URLs have a path")
        .extend(["v1", "comfy", "workflows", workflow_id, "chat", key]);
    url
}

#[tokio::test]
async fn chat_history_roundtrip_is_per_chatbox_and_overwrites_in_place() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("chat-roundtrip", clock).await;
    let iso = default_iso();
    seed_chat_workflow(&server);

    // No saved history yet: the empty state, not a 404 (the workflow exists).
    expect_json(
        server.get(&chat_path(WF, "17:9")).await,
        200,
        json!({"chatboxKey": "17:9", "messages": [], "updatedDate": null}),
    )
    .await;

    // PUT the whole array; the response echoes it with the save timestamp.
    let dialogue = json!([
        {"role": "user", "content": "draw a cat"},
        {"role": "assistant", "content": "cat v1"},
        {"role": "assistant", "content": "cat v2"},
    ]);
    expect_json(
        server
            .put_json(&chat_path(WF, "17:9"), &json!({"messages": dialogue}))
            .await,
        200,
        json!({"chatboxKey": "17:9", "messages": dialogue, "updatedDate": iso}),
    )
    .await;

    // Reading back on reopen returns the same array (the reset bug is gone).
    expect_json(
        server.get(&chat_path(WF, "17:9")).await,
        200,
        json!({"chatboxKey": "17:9", "messages": dialogue, "updatedDate": iso}),
    )
    .await;

    // A second chatbox of the SAME workflow is independent.
    let other_dialogue = json!([{"role": "assistant", "content": "second box"}]);
    expect_json(
        server
            .put_json(
                &chat_path(WF, "17:10"),
                &json!({"messages": other_dialogue}),
            )
            .await,
        200,
        json!({"chatboxKey": "17:10", "messages": other_dialogue, "updatedDate": iso}),
    )
    .await;
    expect_json(
        server.get(&chat_path(WF, "17:9")).await,
        200,
        json!({"chatboxKey": "17:9", "messages": dialogue, "updatedDate": iso}),
    )
    .await;
    expect_json(
        server.get(&chat_path(WF, "17:10")).await,
        200,
        json!({"chatboxKey": "17:10", "messages": other_dialogue, "updatedDate": iso}),
    )
    .await;

    // One document holds both chatboxes, keyed by the raw `chatboxKey`.
    let document = read_json(&server.workflow_dir(WF).join("chat-history.json"));
    assert_eq!(
        document,
        json!({
            "version": 1,
            "chats": {
                "17:10": {"messages": other_dialogue, "updatedDate": iso},
                "17:9": {"messages": dialogue, "updatedDate": iso},
            }
        })
    );

    // A PUT REPLACES the array (0 messages clears the box) and re-stamps the
    // write time; with the pinned clock that is the same ISO string.
    let cleared = json!([]);
    expect_json(
        server
            .put_json(&chat_path(WF, "17:9"), &json!({"messages": cleared}))
            .await,
        200,
        json!({"chatboxKey": "17:9", "messages": cleared, "updatedDate": iso}),
    )
    .await;
    expect_json(
        server.get(&chat_path(WF, "17:9")).await,
        200,
        json!({"chatboxKey": "17:9", "messages": cleared, "updatedDate": iso}),
    )
    .await;

    // The other chatbox survived the rewrite of the shared document.
    expect_json(
        server.get(&chat_path(WF, "17:10")).await,
        200,
        json!({"chatboxKey": "17:10", "messages": other_dialogue, "updatedDate": iso}),
    )
    .await;
}

#[tokio::test]
async fn chatbox_keys_travel_url_encoded_and_roundtrip_verbatim() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("chat-encoded-keys", clock).await;
    let iso = default_iso();
    seed_chat_workflow(&server);

    // The dashboard format with a literal `:`, sent percent-encoded end to end.
    let dialogue = json!([{"role": "user", "content": "hello"}]);
    let url = encoded_chat_url(&server, WF, "17:9");
    let put = server
        .client
        .put(url.clone())
        .json(&json!({"messages": dialogue}))
        .send()
        .await
        .unwrap();
    expect_json(
        put,
        200,
        json!({"chatboxKey": "17:9", "messages": dialogue, "updatedDate": iso}),
    )
    .await;
    let get = server.client.get(url).send().await.unwrap();
    expect_json(
        get,
        200,
        json!({"chatboxKey": "17:9", "messages": dialogue, "updatedDate": iso}),
    )
    .await;

    // A non-ASCII key survives the UTF-8 percent-encoding roundtrip unchanged.
    let unicode_key = "节点:9";
    let unicode_url = encoded_chat_url(&server, WF, unicode_key);
    let unicode_dialogue = json!([{"role": "assistant", "content": "你好"}]);
    let put = server
        .client
        .put(unicode_url.clone())
        .json(&json!({"messages": unicode_dialogue}))
        .send()
        .await
        .unwrap();
    expect_json(
        put,
        200,
        json!({"chatboxKey": unicode_key, "messages": unicode_dialogue, "updatedDate": iso}),
    )
    .await;
    let get = server.client.get(unicode_url).send().await.unwrap();
    expect_json(
        get,
        200,
        json!({"chatboxKey": unicode_key, "messages": unicode_dialogue, "updatedDate": iso}),
    )
    .await;

    // Stored under the DECODED key, exactly once.
    let document = read_json(&server.workflow_dir(WF).join("chat-history.json"));
    assert_eq!(
        document,
        json!({
            "version": 1,
            "chats": {
                "17:9": {"messages": dialogue, "updatedDate": iso},
                "节点:9": {"messages": unicode_dialogue, "updatedDate": iso},
            }
        })
    );
}

#[tokio::test]
async fn chat_history_is_durable_across_store_instances_on_one_root() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("chat-persistence", clock.clone()).await;
    let iso = default_iso();
    seed_chat_workflow(&server);

    let dialogue = json!([
        {"role": "user", "content": "persist me"},
        {"role": "assistant", "content": "revision one"},
    ]);
    expect_json(
        server
            .put_json(&chat_path(WF, "17:9"), &json!({"messages": dialogue}))
            .await,
        200,
        json!({"chatboxKey": "17:9", "messages": dialogue, "updatedDate": iso}),
    )
    .await;

    // A FRESH store over the same root (a server restart) sees the history; no
    // in-memory cache participates.
    let restarted = ComfyStore::with_clock(server.root.path(), clock);
    let record = restarted
        .read_chat(WF, "17:9")
        .await
        .expect("the read succeeds")
        .expect("the chatbox is stored");
    assert_eq!(
        serde_json::to_value(&record).unwrap(),
        json!({"messages": dialogue, "updatedDate": iso})
    );

    // A write through the fresh store is served back by the HTTP surface: the
    // two instances really share the on-disk document.
    let appended = json!([
        {"role": "user", "content": "persist me"},
        {"role": "assistant", "content": "revision one"},
        {"role": "assistant", "content": "revision two"},
    ]);
    restarted
        .write_chat(
            WF,
            "17:9",
            vec![
                typecrate_comfy::model::ChatMessage {
                    role: typecrate_comfy::model::ChatRole::User,
                    content: "persist me".to_string(),
                },
                typecrate_comfy::model::ChatMessage {
                    role: typecrate_comfy::model::ChatRole::Assistant,
                    content: "revision one".to_string(),
                },
                typecrate_comfy::model::ChatMessage {
                    role: typecrate_comfy::model::ChatRole::Assistant,
                    content: "revision two".to_string(),
                },
            ],
        )
        .await
        .expect("the fresh store writes the document");
    expect_json(
        server.get(&chat_path(WF, "17:9")).await,
        200,
        json!({"chatboxKey": "17:9", "messages": appended, "updatedDate": iso}),
    )
    .await;
}

#[tokio::test]
async fn chat_history_status_codes_and_body_validation() {
    let (_, clock) = pinned_clock();
    let server = TestServer::start("chat-validation", clock).await;
    seed_chat_workflow(&server);

    // Unknown workflow: both methods answer the same 404 envelope.
    expect_error(
        server.get(&chat_path("missing", "17:9")).await,
        404,
        "Workflow 'missing' not found",
    )
    .await;
    expect_error(
        server
            .put_json(
                &chat_path("missing", "17:9"),
                &json!({"messages": [{"role": "user", "content": "x"}]}),
            )
            .await,
        404,
        "Workflow 'missing' not found",
    )
    .await;

    // Body shape: object with a `messages` array.
    expect_error(
        server.put_json(&chat_path(WF, "17:9"), &json!({})).await,
        400,
        BODY_ERROR,
    )
    .await;
    expect_error(
        server
            .put_json(&chat_path(WF, "17:9"), &json!({"messages": "nope"}))
            .await,
        400,
        BODY_ERROR,
    )
    .await;
    expect_error(
        server
            .put_json(&chat_path(WF, "17:9"), &json!({"messages": [1]}))
            .await,
        400,
        "Each message must be an object with a role and content",
    )
    .await;

    // Per-message rules.
    expect_error(
        server
            .put_json(
                &chat_path(WF, "17:9"),
                &json!({"messages": [{"role": "system", "content": "x"}]}),
            )
            .await,
        400,
        ROLE_ERROR,
    )
    .await;
    expect_error(
        server
            .put_json(
                &chat_path(WF, "17:9"),
                &json!({"messages": [{"role": "assistant"}]}),
            )
            .await,
        400,
        CONTENT_ERROR,
    )
    .await;
    expect_error(
        server
            .put_json(
                &chat_path(WF, "17:9"),
                &json!({"messages": [{"role": "assistant", "content": 5}]}),
            )
            .await,
        400,
        CONTENT_ERROR,
    )
    .await;

    // Message-count cap: 201 entries rejected, the 200-entry boundary accepted.
    let messages_201: Vec<Value> = (0..201)
        .map(|index| json!({"role": "assistant", "content": format!("m{index}")}))
        .collect();
    expect_error(
        server
            .put_json(&chat_path(WF, "17:9"), &json!({"messages": messages_201}))
            .await,
        400,
        LIMIT_ERROR,
    )
    .await;
    let messages_200: Vec<Value> = (0..200)
        .map(|index| json!({"role": "assistant", "content": format!("m{index}")}))
        .collect();
    expect_json(
        server
            .put_json(&chat_path(WF, "17:9"), &json!({"messages": messages_200}))
            .await,
        200,
        json!({
            "chatboxKey": "17:9",
            "messages": messages_200,
            "updatedDate": default_iso(),
        }),
    )
    .await;

    // Content cap: exactly 100_000 characters accepted, 100_001 rejected. The
    // cap is characters, not bytes (a multi-byte body under the cap passes).
    let max_content = "é".repeat(100_000);
    expect_json(
        server
            .put_json(
                &chat_path(WF, "17:9"),
                &json!({"messages": [{"role": "user", "content": max_content}]}),
            )
            .await,
        200,
        json!({
            "chatboxKey": "17:9",
            "messages": [{"role": "user", "content": max_content}],
            "updatedDate": default_iso(),
        }),
    )
    .await;
    let over_content = "x".repeat(100_001);
    expect_error(
        server
            .put_json(
                &chat_path(WF, "17:9"),
                &json!({"messages": [{"role": "user", "content": over_content}]}),
            )
            .await,
        400,
        CONTENT_LIMIT_ERROR,
    )
    .await;

    // Key shape: empty, too long, and (via an encoded separator) multi-segment
    // all answer the key 400; the 200-character boundary is accepted.
    expect_error(
        server.get(&format!("{WORKFLOWS}/{WF}/chat/")).await,
        400,
        KEY_ERROR,
    )
    .await;
    expect_error(
        server
            .put_json(&format!("{WORKFLOWS}/{WF}/chat/"), &json!({"messages": []}))
            .await,
        400,
        KEY_ERROR,
    )
    .await;
    let key_200 = "k".repeat(200);
    expect_json(
        server
            .put_json(&chat_path(WF, &key_200), &json!({"messages": []}))
            .await,
        200,
        json!({"chatboxKey": key_200, "messages": [], "updatedDate": default_iso()}),
    )
    .await;
    let key_201 = "k".repeat(201);
    expect_error(
        server
            .put_json(&chat_path(WF, &key_201), &json!({"messages": []}))
            .await,
        400,
        KEY_ERROR,
    )
    .await;
    let split_key = server
        .client
        .get(encoded_chat_url(&server, WF, "17/9"))
        .send()
        .await
        .unwrap();
    expect_error(split_key, 400, KEY_ERROR).await;

    // Unknown members (top level and per message) are ignored, like every
    // other PATCH/PUT handler on this surface.
    expect_json(
        server
            .put_json(
                &chat_path(WF, "17:9"),
                &json!({
                    "extra": true,
                    "messages": [{"role": "user", "content": "kept", "id": "m1"}],
                }),
            )
            .await,
        200,
        json!({
            "chatboxKey": "17:9",
            "messages": [{"role": "user", "content": "kept"}],
            "updatedDate": default_iso(),
        }),
    )
    .await;
}
