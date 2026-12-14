//! Durable per-chatbox dialog history: `<workflow>/chat-history.json`.
//!
//! This subsystem has NO TypeScript origin. The dashboard's prompt/generation
//! text boxes used to lose their dialog whenever the workflow was reopened, so
//! the Rust server owns one JSON document per workflow holding every chatbox's
//! message array. The frontend owns the messages; this layer only persists the
//! exact array it is handed and reports the write time.
//!
//! WHAT A "REVISION" IS: an `assistant`-role message inside a chatbox's stored
//! array. There is no separate revision resource: a text box with three
//! assistant messages renders three selectable revisions from `messages`.
//!
//! CONCURRENCY (matches the rest of the store):
//!   * every read-modify-write of the document is serialized through the
//!     per-path lock (`lock_path`) on `chat-history.json`, so two PUTs to
//!     DIFFERENT chatboxes of one workflow never lose each other's entry
//!     (each rewrite carries the full document).
//!   * the write is `atomic_write`, so a concurrent reader sees the old or the
//!     new complete document, never a truncated file.
//!   * the document lives inside the workflow folder, so `delete_workflow`'s
//!     `remove_dir_all` cleans it up with no extra bookkeeping.
//!
//! MISSING/CORRUPT FILES: a missing file is "no history yet" (empty document).
//! A corrupt file is ALSO read as empty instead of an error - the chat surface
//! must always answer, and the next successful PUT replaces the file wholesale.
//! The file is server-owned, so the only way to corrupt it is hand-editing.

use serde_json::Value;
use tokio::fs;

use super::{ComfyStore, StoreError, atomic_write};
use crate::model::{CHAT_DOCUMENT_VERSION, ChatDocument, ChatMessage, ChatRecord};

impl ComfyStore {
    /// Read the WHOLE chat document of one workflow.
    ///
    /// Missing/unreadable/invalid-JSON files are an empty document
    /// ([`ChatDocument::empty`]); an invalid workflow id is
    /// [`StoreError::InvalidWorkflowId`]. The workflow's own existence is NOT
    /// checked here - the HTTP layer answers 404 for unknown workflows, and a
    /// direct caller can combine this with
    /// [`ComfyStore::workflow_document_exists`].
    pub async fn read_chat_document(&self, workflow_id: &str) -> Result<ChatDocument, StoreError> {
        let path = self.chat_history_path(workflow_id)?;
        let Ok(bytes) = fs::read(&path).await else {
            return Ok(ChatDocument::empty());
        };
        let Ok(value) = serde_json::from_slice::<Value>(&bytes) else {
            return Ok(ChatDocument::empty());
        };
        Ok(ChatDocument::from_json(&value))
    }

    /// One chatbox's saved record. `Ok(None)` when the document or the key is
    /// absent (both mean "this text box has no saved history").
    pub async fn read_chat(
        &self,
        workflow_id: &str,
        chatbox_key: &str,
    ) -> Result<Option<ChatRecord>, StoreError> {
        let mut document = self.read_chat_document(workflow_id).await?;
        Ok(document.chats.remove(chatbox_key))
    }

    /// Replace one chatbox's messages and stamp `updatedDate` with the store
    /// clock (`iso_millis` - the `GenerationEntry.createdDate` format).
    ///
    /// The whole document is rewritten atomically under the per-file lock, so
    /// concurrent writes to other chatboxes of the same workflow are preserved.
    /// `Err(StoreError::WorkflowNotFound)` when the workflow folder/document is
    /// gone: a chat write must never resurrect a deleted workflow.
    pub async fn write_chat(
        &self,
        workflow_id: &str,
        chatbox_key: &str,
        messages: Vec<ChatMessage>,
    ) -> Result<ChatRecord, StoreError> {
        let workflow = self.workflow_paths(workflow_id)?;
        let path = self.chat_history_path(workflow_id)?;

        // The lock key is the document path, so the read-modify-write of the
        // SHARED document (all chatboxes) is one critical section.
        let _guard = self.lock_path(&path).await;

        // Re-check existence INSIDE the lock: `delete_workflow` only holds the
        // meta-file lock, so this narrows (does not fully close) the race with
        // a delete; without it a write after delete would recreate the folder
        // containing a lone chat document.
        if !self.workflow_document_exists(workflow_id).await? {
            return Err(StoreError::WorkflowNotFound(workflow_id.to_string()));
        }

        let mut document = self.read_chat_document(workflow_id).await?;
        // Always persist the current schema version, even when the read
        // tolerated an older/unknown one.
        document.version = CHAT_DOCUMENT_VERSION;
        let record = ChatRecord {
            messages,
            updated_date: Some(self.now_iso()),
        };
        document
            .chats
            .insert(chatbox_key.to_string(), record.clone());

        let bytes = serde_json::to_vec_pretty(&document)?;
        fs::create_dir_all(&workflow.dir).await?;
        atomic_write(&path, &bytes).await?;
        Ok(record)
    }
}

/// The transport-level `chatboxKey` rule: one non-empty path segment, at most
/// [`crate::model::CHATBOX_KEY_MAX_CHARS`] characters.
///
/// The key is only ever a map key, so this is shape validation (not path
/// safety): `/`/`\` are refused because a decoded `%2F` would mean the client
/// sent more than one segment, and control characters are refused because no
/// UI can produce them. `:` IS allowed - the dashboard's own format is
/// `{nodeId}:{widgetIndex}`.
pub fn validate_chatbox_key(chatbox_key: &str) -> bool {
    !chatbox_key.is_empty()
        && chatbox_key.chars().count() <= crate::model::CHATBOX_KEY_MAX_CHARS
        && !chatbox_key
            .chars()
            .any(|character| matches!(character, '/' | '\\') || character.is_control())
}
