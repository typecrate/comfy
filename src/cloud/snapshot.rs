//! `GET /v1/comfy/cloud` snapshot DTOs. Pure data: T9 serializes these;
//! nothing here contacts a pod.
//!
//! TypeScript origins: `endpoints/cloud/pod-socket.ts:356-469`
//! (`PodQueueEntry`, `PodSocketInfo`) and `cloud.ts:60-70` (`listCloudPods`).
//! Swagger: `CloudPodListEntry` / `CloudPodQueueEntry`.
//!
//! Field presence matches `JSON.stringify` of the origin objects:
//! `gpu`/`name` disappear when unknown, `workflow_id`/`generation_id`
//! disappear when the submission carried no extra_data ids, while `number`
//! and `startedAt` are nullable and ALWAYS present.

use serde::Serialize;

/// Lifecycle of one prompt on a pod: `queued` = accepted, awaiting execution;
/// `running` = the pod's socket delivered `execution_start`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum PodQueueStatus {
    /// Accepted onto the pod, awaiting execution.
    Queued,
    /// `execution_start` has been observed for this prompt.
    Running,
}

/// One prompt queued on a pod - the server's authoritative queue record.
///
/// Lifetime follows the POD's execution (created at subscribe, drained at the
/// terminal event), never consumer subscription churn.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PodQueueEntry {
    /// ComfyUI prompt_id - the routing AND queue key.
    pub prompt_id: String,
    /// ComfyUI queue position from the POST /prompt ack, when numeric.
    pub number: Option<i64>,
    /// queued/running lifecycle status.
    pub status: PodQueueStatus,
    /// Dashboard workflow id lifted from `extra_data` (server-side mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workflow_id: Option<String>,
    /// Dashboard generation id lifted from `extra_data` (server-side mode).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation_id: Option<String>,
    /// ISO timestamp when the server registered the prompt on this pod.
    #[serde(rename = "queuedAt")]
    pub queued_at: String,
    /// ISO timestamp of the queued -> running flip (null while queued).
    #[serde(rename = "startedAt")]
    pub started_at: Option<String>,
}

/// One active pod with its queue, as published by `GET /v1/comfy/cloud`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PodSocketInfo {
    /// Normalized pod URL - the registry key (`URL.toString()` form).
    #[serde(rename = "pod_url")]
    pub pod_url: String,
    /// GPU the pod was spawned on, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub gpu: Option<String>,
    /// Optional spawn-time pod name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// 32-char hex id shared by the websocket and every POST /prompt.
    #[serde(rename = "client_id")]
    pub client_id: String,
    /// The pod's server-managed websocket is currently open (false while the
    /// bounded reconnect loop runs).
    pub active: bool,
    /// Queue length + prompt submissions still being registered.
    pub prompts: usize,
    /// The pod's queue, insertion-ordered.
    pub queue: Vec<PodQueueEntry>,
    /// ISO timestamp when the persistent websocket connected.
    #[serde(rename = "connectedAt")]
    pub connected_at: String,
}
