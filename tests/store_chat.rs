//! Chat-history store contract (`store::chat`): the per-workflow
//! `chat-history.json` document, its exact on-disk shape, per-chatbox
//! independence, concurrent writes, tolerant reads and deletion cleanup.
//!
//! This subsystem has no TypeScript origin; the expectations are the design
//! fixed for this port:
//!   * one document per workflow, `{version: 1, chats: {<key>: {messages,
//!     updatedDate}}}` with `BTreeMap` (sorted) keys and the store's canonical
//!     two-space pretty JSON, no trailing newline;
//!   * `updatedDate` is the store clock's `iso_millis`;
//!   * a missing/corrupt document reads as empty history and is replaced by the
//!     next write;
//!   * writes to different chatboxes of one workflow serialize on the document
//!     lock, so concurrent PUTs never lose data;
//!   * `delete_workflow` removes the chat document with the folder.

mod store_support;

use std::collections::BTreeMap;

use serde_json::json;

use store_support::{TempRoot, iso_of, read_json, store_at, write_json};
use typecrate_comfy::model::{ChatMessage, ChatRole};
use typecrate_comfy::store::StoreError;

const WORKFLOW: &str = "wf-chat-store";

/// Seed the parent `workflow.json` + `meta.json` (the write path requires the
/// workflow document to exist).
fn seed_workflow(root: &std::path::Path) {
    let dir = root.join("comfy-workflows").join(WORKFLOW);
    write_json(
        &dir.join("meta.json"),
        &json!({"id": WORKFLOW, "modifiedDate": "2026-08-01T00:00:00.000Z"}),
    );
    write_json(&dir.join("workflow.json"), &json!({"nodes": []}));
}

fn message(role: ChatRole, content: &str) -> ChatMessage {
    ChatMessage {
        role,
        content: content.to_string(),
    }
}

/// The chat document path of the fixture workflow.
fn chat_file(root: &std::path::Path) -> std::path::PathBuf {
    root.join("comfy-workflows")
        .join(WORKFLOW)
        .join("chat-history.json")
}

#[tokio::test]
async fn write_chat_persists_the_exact_document_shape() {
    let root = TempRoot::new("chat-shape");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    let record = store
        .write_chat(
            WORKFLOW,
            "17:9",
            vec![
                message(ChatRole::User, "draw a cat"),
                message(ChatRole::Assistant, "cat v1"),
            ],
        )
        .await
        .expect("the chat write succeeds");
    assert_eq!(record.messages.len(), 2);
    assert_eq!(record.updated_date.as_deref(), Some(iso.as_str()));

    // The file text is the canonical pretty form with the schema version and
    // the raw `:`-carrying key; no trailing newline.
    let expected = json!({
        "version": 1,
        "chats": {
            "17:9": {
                "messages": [
                    {"role": "user", "content": "draw a cat"},
                    {"role": "assistant", "content": "cat v1"},
                ],
                "updatedDate": iso,
            }
        }
    });
    let text = std::fs::read_to_string(chat_file(root.path())).expect("chat-history.json exists");
    assert_eq!(text, serde_json::to_string_pretty(&expected).unwrap());
    assert!(!text.ends_with('\n'));
    assert_eq!(read_json(&chat_file(root.path())), expected);

    // A read through a FRESH store over the same root returns the same record.
    let restarted = store_at(root.path(), 2026, 8, 6, 12, 34, 56).0;
    let reread = restarted
        .read_chat(WORKFLOW, "17:9")
        .await
        .expect("the read succeeds")
        .expect("the chatbox is stored");
    assert_eq!(reread, record);
    // And an unstored key stays absent.
    assert_eq!(restarted.read_chat(WORKFLOW, "17:10").await.unwrap(), None);
}

#[tokio::test]
async fn chatboxes_of_one_workflow_stay_independent() {
    let root = TempRoot::new("chat-independent");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    store
        .write_chat(WORKFLOW, "a", vec![message(ChatRole::User, "first")])
        .await
        .unwrap();
    store
        .write_chat(WORKFLOW, "b", vec![message(ChatRole::Assistant, "second")])
        .await
        .unwrap();

    // Both entries live in the ONE document, sorted by key (BTreeMap).
    let expected = json!({
        "version": 1,
        "chats": {
            "a": {
                "messages": [{"role": "user", "content": "first"}],
                "updatedDate": iso,
            },
            "b": {
                "messages": [{"role": "assistant", "content": "second"}],
                "updatedDate": iso,
            },
        }
    });
    assert_eq!(read_json(&chat_file(root.path())), expected);

    // Overwriting `a` never touches `b`.
    store
        .write_chat(
            WORKFLOW,
            "a",
            vec![message(ChatRole::Assistant, "replaced")],
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::to_value(store.read_chat(WORKFLOW, "a").await.unwrap()).unwrap(),
        json!({
            "messages": [{"role": "assistant", "content": "replaced"}],
            "updatedDate": iso,
        })
    );
    assert_eq!(
        serde_json::to_value(store.read_chat(WORKFLOW, "b").await.unwrap()).unwrap(),
        json!({
            "messages": [{"role": "assistant", "content": "second"}],
            "updatedDate": iso,
        })
    );
}

#[tokio::test]
async fn concurrent_writes_to_different_chatboxes_do_not_lose_data() {
    let root = TempRoot::new("chat-concurrent");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);
    let store = std::sync::Arc::new(store);

    // 16 chatboxes written concurrently: each write rewrites the SHARED
    // document, so any lost update would drop a key here.
    let writes = (0..16).map(|index| {
        let store = std::sync::Arc::clone(&store);
        async move {
            store
                .write_chat(
                    WORKFLOW,
                    &format!("box-{index}"),
                    vec![message(ChatRole::Assistant, &format!("revision {index}"))],
                )
                .await
                .expect("each concurrent write succeeds");
        }
    });
    futures_util::future::join_all(writes).await;

    let document = read_json(&chat_file(root.path()));
    let chats = document["chats"].as_object().expect("chats is an object");
    assert_eq!(chats.len(), 16);
    for index in 0..16 {
        assert_eq!(
            chats[&format!("box-{index}")],
            json!({
                "messages": [{"role": "assistant", "content": format!("revision {index}")}],
                "updatedDate": iso,
            })
        );
    }
    assert_eq!(document["version"], 1);
}

#[tokio::test]
async fn concurrent_writes_to_one_chatbox_leave_one_complete_record() {
    let root = TempRoot::new("chat-same-key");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);
    let store = std::sync::Arc::new(store);

    let first = vec![message(ChatRole::User, "one")];
    let second = vec![message(ChatRole::Assistant, "two")];
    let writes = [first.clone(), second.clone()].map(|messages| {
        let store = std::sync::Arc::clone(&store);
        async move {
            store
                .write_chat(WORKFLOW, "17:9", messages)
                .await
                .expect("each concurrent write succeeds");
        }
    });
    futures_util::future::join_all(writes).await;

    // Serialization means last-writer-wins with ONE complete array - never a
    // merged/truncated value.
    let record = store.read_chat(WORKFLOW, "17:9").await.unwrap().unwrap();
    assert_eq!(record.updated_date.as_deref(), Some(iso.as_str()));
    assert!(record.messages == first || record.messages == second);
    let document = read_json(&chat_file(root.path()));
    assert_eq!(document["chats"].as_object().unwrap().len(), 1);
}

#[tokio::test]
async fn missing_and_corrupt_documents_read_as_empty_and_are_replaced() {
    let root = TempRoot::new("chat-tolerant");
    seed_workflow(root.path());
    let (store, local) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    let iso = iso_of(&local);

    // No document: empty history, no error.
    assert_eq!(
        store.read_chat_document(WORKFLOW).await.unwrap().chats,
        BTreeMap::new()
    );
    assert_eq!(store.read_chat(WORKFLOW, "17:9").await.unwrap(), None);

    // A hand-corrupted document is ALSO empty history (the chat surface must
    // answer), and the next write replaces the file wholesale.
    std::fs::write(chat_file(root.path()), b"{ not json").unwrap();
    assert_eq!(store.read_chat(WORKFLOW, "17:9").await.unwrap(), None);
    store
        .write_chat(WORKFLOW, "17:9", vec![message(ChatRole::User, "repaired")])
        .await
        .unwrap();
    assert_eq!(
        read_json(&chat_file(root.path())),
        json!({
            "version": 1,
            "chats": {
                "17:9": {
                    "messages": [{"role": "user", "content": "repaired"}],
                    "updatedDate": iso,
                }
            }
        })
    );

    // Tolerant member reads: an unknown role is dropped, a non-array messages
    // member reads empty, and a future schema version is preserved as readable
    // data; the next write stamps version 1.
    write_json(
        &chat_file(root.path()),
        &json!({
            "version": 7,
            "chats": {
                "future": {
                    "messages": [
                        {"role": "system", "content": "dropped"},
                        {"role": "assistant", "content": "kept"},
                    ],
                    "updatedDate": "2026-08-05T00:00:00.000Z",
                },
                "broken": {"messages": "nope"},
            }
        }),
    );
    let document = store.read_chat_document(WORKFLOW).await.unwrap();
    assert_eq!(document.version, 7);
    assert_eq!(
        document.chats["future"].messages,
        vec![message(ChatRole::Assistant, "kept")]
    );
    assert_eq!(document.chats["broken"].messages, vec![]);
    assert_eq!(document.chats["broken"].updated_date, None);

    store
        .write_chat(
            WORKFLOW,
            "17:9",
            vec![message(ChatRole::User, "after future")],
        )
        .await
        .unwrap();
    let rewritten = read_json(&chat_file(root.path()));
    assert_eq!(rewritten["version"], 1);
    // The tolerated chatboxes survive the rewrite untouched.
    assert_eq!(
        rewritten["chats"]["future"],
        json!({
            "messages": [{"role": "assistant", "content": "kept"}],
            "updatedDate": "2026-08-05T00:00:00.000Z",
        })
    );
}

#[tokio::test]
async fn writes_require_the_workflow_and_bad_ids_stay_refused() {
    let root = TempRoot::new("chat-guards");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    // No workflow folder: a chat write must not resurrect it.
    assert!(matches!(
        store
            .write_chat("missing", "17:9", vec![message(ChatRole::User, "x")])
            .await,
        Err(StoreError::WorkflowNotFound(id)) if id == "missing"
    ));
    assert!(!root.path().join("comfy-workflows").join("missing").exists());

    // A folder without `workflow.json` is not a usable workflow either.
    std::fs::create_dir_all(root.path().join("comfy-workflows").join("inert")).unwrap();
    assert!(matches!(
        store
            .write_chat("inert", "17:9", vec![message(ChatRole::User, "x")])
            .await,
        Err(StoreError::WorkflowNotFound(id)) if id == "inert"
    ));
    assert!(
        !root
            .path()
            .join("comfy-workflows")
            .join("inert")
            .join("chat-history.json")
            .exists()
    );

    // Workflow ids still go through the path-component guard.
    assert!(matches!(
        store.chat_history_path("../escape"),
        Err(StoreError::InvalidWorkflowId(_))
    ));
    assert!(matches!(
        store.read_chat("../escape", "17:9").await,
        Err(StoreError::InvalidWorkflowId(_))
    ));
}

#[tokio::test]
async fn delete_workflow_removes_the_chat_document_with_the_folder() {
    let root = TempRoot::new("chat-delete");
    seed_workflow(root.path());
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);

    store
        .write_chat(WORKFLOW, "17:9", vec![message(ChatRole::User, "gone soon")])
        .await
        .unwrap();
    assert!(chat_file(root.path()).exists());

    assert!(store.delete_workflow(WORKFLOW).await.unwrap());
    assert!(!chat_file(root.path()).exists());
    // The workflow is gone for chat reads/writes too.
    assert_eq!(store.read_chat(WORKFLOW, "17:9").await.unwrap(), None);
    assert!(matches!(
        store
            .write_chat(WORKFLOW, "17:9", vec![message(ChatRole::User, "x")])
            .await,
        Err(StoreError::WorkflowNotFound(_))
    ));
    assert!(!root.path().join("comfy-workflows").join(WORKFLOW).exists());
}
