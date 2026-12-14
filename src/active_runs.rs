//! Process-local registry of server-owned workflow runs currently executing in
//! THIS process.
//!
//! TypeScript origin: `packages/underload/comfy/src/server/jobs/active-runs.ts`
//! (40 lines) plus the rule it feeds in `generation-reconcile.ts`.
//!
//! `POST /v1/comfy/workflows/:id/run` answers 202 as soon as the generation
//! record is durable AND this registry entry exists; pod placement, spawning,
//! submission and event tracking happen afterwards. The registry is
//! deliberately process-local: a restart forgets every run, and the
//! generation list/get paths reconcile those orphaned records to `failed`
//! (see [`crate::store::generation::ComfyStore::reconcile_generation_run`])
//! instead of leaving eternal pending/processing ghosts.
//!
//! KEY SHAPE is `root|workflowId|generationId`. The root participates so two
//! databases hosted by one process (tests, multi-tenant mounts) never collide.
//!
//! THREADING: a plain `std::sync::RwLock<HashSet<..>>`. Every operation is a
//! single short set mutation; no filesystem or network call ever runs while
//! the guard is held, so this can never block a tokio worker. Poisoning is
//! ignored (`into_inner`) because the set has no invariant a panicking
//! registrant could break.

use std::collections::HashSet;
use std::path::Path;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Stable error text the UI can key on / display for restart-orphaned runs
/// (`generation-reconcile.ts:19`). Persisted verbatim as the generation's
/// `error` field and into the `.log` trail.
pub const SERVER_RESTARTED_RUN_ERROR: &str =
    "Server restarted before the run completed — the generation was orphaned and marked failed";

/// The process-local active-run set.
#[derive(Debug, Default)]
pub struct ActiveRuns {
    runs: RwLock<HashSet<String>>,
}

impl ActiveRuns {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Stable composite key for one generation run
    /// (`activeRunKey`): `root|workflowId|generationId`.
    pub fn key(root: &Path, workflow_id: &str, generation_id: &str) -> String {
        format!("{}|{workflow_id}|{generation_id}", root.display())
    }

    /// Register a run before its 202 response is sent.
    pub fn register(&self, root: &Path, workflow_id: &str, generation_id: &str) {
        self.write()
            .insert(Self::key(root, workflow_id, generation_id));
    }

    /// Remove a run when it reaches a terminal state (or fails unexpectedly).
    pub fn unregister(&self, root: &Path, workflow_id: &str, generation_id: &str) {
        self.write()
            .remove(&Self::key(root, workflow_id, generation_id));
    }

    /// Whether this process still owns the run (reconciliation keeps it).
    pub fn is_active(&self, root: &Path, workflow_id: &str, generation_id: &str) -> bool {
        self.read()
            .contains(&Self::key(root, workflow_id, generation_id))
    }

    /// Test/teardown helper - clear all process-local run registrations.
    /// Not needed in production (the set dies with the process).
    pub fn clear(&self) {
        self.write().clear();
    }

    /// Number of live registrations (diagnostics and tests).
    pub fn len(&self) -> usize {
        self.read().len()
    }

    /// Whether the registry is empty.
    pub fn is_empty(&self) -> bool {
        self.read().is_empty()
    }

    /// A copy of the registration keys (diagnostics/tests), stable for one
    /// call. Unsorted: the set is unordered by design.
    pub fn snapshot(&self) -> Vec<String> {
        self.read().iter().cloned().collect()
    }

    fn write(&self) -> RwLockWriteGuard<'_, HashSet<String>> {
        self.runs
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn read(&self) -> RwLockReadGuard<'_, HashSet<String>> {
        self.runs
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}
