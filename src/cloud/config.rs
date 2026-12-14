//! Cloud-local configuration: the ordered GPU -> spawner registry and the pod
//! socket timing knobs.
//!
//! TypeScript origins:
//!   * `endpoints/cloud/cloud.ts:28-42` - `COMFY_CLOUD_SERVICE_ENDPOINTS as
//!     Record<string, Record<string, string>>`, whose key order is the
//!     `available_gpus` list published by `GET /v1/comfy/cloud`;
//!   * `endpoints/cloud/pod-socket.ts:125-331` - every `POD_*` timing constant
//!     plus its `setPod*` runtime override;
//!   * `endpoints/cloud/direct-comfy.ts:35-41` - the 10 s `/system_stats`
//!     probe budget.
//!
//! This module deliberately does NOT import the foundation config
//! (`crate::config::ComfyVault`): T8 must compile and ship independently of
//! the concurrently-authored modules. T9/T10 convert the foundation vault into
//! [`SpawnerRegistry`] at wiring time.
//!
//! Runtime tuning: the TypeScript origin used module-level `let`s mutated by
//! `setPod*Ms` helpers. Rust's equivalent is a per-registry [`CloudTimings`]
//! value: tests and operators build a registry with custom timings instead of
//! mutating process globals, which also keeps parallel tests race-free. The
//! production environment variable (`COMFY_DASHBOARD_POD_IDLE_TIMEOUT_MS`) is
//! still honoured once, by [`CloudTimings::from_env`] / [`Default`].

use std::collections::BTreeMap;
use std::env;
use std::time::Duration;

use serde_json::Value;

// ── Spawner registry ──────────────────────────────────────────────────────

/// A GPU-keyed spawner registry in DECLARATION order.
///
/// `entries` is a `Vec` rather than a map because `available_gpus` must
/// preserve the configuration's insertion order verbatim - that array is the
/// dashboard's New-pod picker, and numeric-looking GPU keys would otherwise be
/// re-sorted by a map. Each chain is `(serverName, spawnerUrl)` in the order
/// the create endpoint tries them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SpawnerRegistry {
    entries: Vec<(String, Vec<(String, String)>)>,
}

impl SpawnerRegistry {
    /// Build a registry from ordered `(gpu, [(server, url), ...])` entries.
    pub fn new(entries: impl IntoIterator<Item = (String, Vec<(String, String)>)>) -> Self {
        Self {
            entries: entries.into_iter().collect(),
        }
    }

    /// Build from the exported vault JSON shape
    /// (`{ "<gpu>": { "<server>": "<url>", ... }, ... }`).
    ///
    /// Non-object GPU values and non-string server URLs are ignored so a
    /// malformed drift-checked artifact degrades to an empty/short registry
    /// instead of panicking. `serde_json` is built with `preserve_order`, so
    /// both the GPU order and each chain's order survive the round-trip.
    pub fn from_json(value: &Value) -> Self {
        let mut entries = Vec::new();
        if let Some(gpus) = value.as_object() {
            for (gpu, chain) in gpus {
                let Some(servers) = chain.as_object() else {
                    continue;
                };
                let chain = servers
                    .iter()
                    .filter_map(|(server, url)| {
                        url.as_str().map(|url| (server.clone(), url.to_string()))
                    })
                    .collect::<Vec<_>>();
                entries.push((gpu.clone(), chain));
            }
        }
        Self { entries }
    }

    /// The configuration's GPU keys, in declaration order (`available_gpus`).
    /// Returns a copy, so a response consumer can never mutate the registry.
    pub fn available_gpus(&self) -> Vec<String> {
        self.entries.iter().map(|(gpu, _)| gpu.clone()).collect()
    }

    /// One GPU's spawner chain in try order. `None` is the origin's
    /// `SPAWNER_BY_GPU[gpu]` miss that drives the 400 unknown-GPU answer.
    pub fn spawners(&self, gpu: &str) -> Option<&[(String, String)]> {
        self.entries
            .iter()
            .find_map(|(key, chain)| (key == gpu).then_some(chain.as_slice()))
    }

    /// All entries in declaration order (diagnostics / conversion helpers).
    pub fn entries(&self) -> &[(String, Vec<(String, String)>)] {
        &self.entries
    }

    /// Alphabetical view for callers that need lookup rather than publish
    /// order. The publishable order is always [`Self::available_gpus`].
    pub fn by_gpu(&self) -> BTreeMap<String, Vec<(String, String)>> {
        self.entries.iter().cloned().collect()
    }

    /// Whether the registry declares no GPUs at all.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

// ── Timing knobs ──────────────────────────────────────────────────────────

/// How long the fresh-pod handshake may take before creation is declared
/// failed. Freshly spawned pods can still be booting ComfyUI when the
/// spawner's 302 lands. TS: `POD_WS_OPEN_TIMEOUT_MS`.
pub const POD_WS_OPEN_TIMEOUT_MS: u64 = 60_000;
/// Retry cadence while waiting for a freshly spawned pod's websocket to come
/// up. TS: `POD_WS_CONNECT_RETRY_MS`.
pub const POD_WS_CONNECT_RETRY_MS: u64 = 2_000;
/// Protocol ping cadence on the persistent socket. TS: `POD_WS_HEARTBEAT_MS`.
pub const POD_WS_HEARTBEAT_MS: u64 = 10_000;
/// Post-drop reconnect budget before the pod is declared dead. TS:
/// `POD_WS_RECONNECT_TIMEOUT_MS`.
pub const POD_WS_RECONNECT_TIMEOUT_MS: u64 = 30_000;
/// Pause between reconnect handshakes. TS: `POD_WS_RECONNECT_RETRY_MS`.
pub const POD_WS_RECONNECT_RETRY_MS: u64 = 2_000;
/// How long an ack-lost prompt is probed for. TS: `POD_PROMPT_RECOVERY_WINDOW_MS`.
pub const POD_PROMPT_RECOVERY_WINDOW_MS: u64 = 10_000;
/// Cadence between recovery probes. TS: `POD_PROMPT_RECOVERY_PROBE_MS`.
pub const POD_PROMPT_RECOVERY_PROBE_MS: u64 = 1_000;
/// Per-probe HTTP budget. TS: `POD_PROMPT_RECOVERY_PROBE_TIMEOUT_MS`.
pub const POD_PROMPT_RECOVERY_PROBE_TIMEOUT_MS: u64 = 3_000;
/// How long reliable submission keeps re-attempting a prompt while the pod is
/// reachable. TS: `POD_PROMPT_SUBMIT_RETRY_WINDOW_MS`.
pub const POD_PROMPT_SUBMIT_RETRY_WINDOW_MS: u64 = 30_000;
/// Pause between submission retry cycles. TS: `POD_PROMPT_SUBMIT_RETRY_PAUSE_MS`.
pub const POD_PROMPT_SUBMIT_RETRY_PAUSE_MS: u64 = 2_000;
/// Default idle grace period. TS: `POD_IDLE_TIMEOUT_DEFAULT_MS`.
pub const POD_IDLE_TIMEOUT_DEFAULT_MS: i64 = 120_000;
/// Per-request budget for the `/system_stats` / root health probes. TS:
/// `DIRECT_STATS_PROBE_TIMEOUT_MS`.
pub const DIRECT_STATS_PROBE_TIMEOUT_MS: u64 = 10_000;
/// Environment variable that overrides the idle timeout at process start.
pub const POD_IDLE_TIMEOUT_ENV: &str = "COMFY_DASHBOARD_POD_IDLE_TIMEOUT_MS";

/// Every timing the cloud subsystem reads, in milliseconds.
///
/// `idle_timeout_ms <= 0` DISABLES idle termination (the origin's documented
/// `setPodIdleTimeoutMs` behaviour); every other value is clamped to at least
/// 1 ms at use time so a zero cadence cannot spin a task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CloudTimings {
    /// Total budget for one fresh handshake loop (default 60 s).
    pub connect_timeout_ms: u64,
    /// Per-attempt handshake budget / cadence (default 2 s).
    pub connect_retry_ms: u64,
    /// Protocol ping cadence (default 10 s).
    pub heartbeat_ms: u64,
    /// Post-drop reconnect budget (default 30 s).
    pub reconnect_timeout_ms: u64,
    /// Post-drop reconnect cadence (default 2 s).
    pub reconnect_retry_ms: u64,
    /// Ack-loss probe window (default 10 s).
    pub recovery_window_ms: u64,
    /// Ack-loss probe cadence (default 1 s).
    pub recovery_probe_ms: u64,
    /// Per recovery-probe HTTP budget (default 3 s).
    pub recovery_probe_timeout_ms: u64,
    /// Reliable-submission retry budget (default 30 s).
    pub submit_retry_window_ms: u64,
    /// Pause between submission retry cycles (default 2 s).
    pub submit_retry_pause_ms: u64,
    /// Idle grace period; `<= 0` disables idle termination (default 120 s).
    pub idle_timeout_ms: i64,
    /// Root / `/system_stats` probe budget (default 10 s).
    pub health_probe_timeout_ms: u64,
}

impl CloudTimings {
    /// The literal production defaults, WITHOUT reading the environment.
    /// Tests should start here so a developer's shell env cannot leak in.
    pub const fn production_defaults() -> Self {
        Self {
            connect_timeout_ms: POD_WS_OPEN_TIMEOUT_MS,
            connect_retry_ms: POD_WS_CONNECT_RETRY_MS,
            heartbeat_ms: POD_WS_HEARTBEAT_MS,
            reconnect_timeout_ms: POD_WS_RECONNECT_TIMEOUT_MS,
            reconnect_retry_ms: POD_WS_RECONNECT_RETRY_MS,
            recovery_window_ms: POD_PROMPT_RECOVERY_WINDOW_MS,
            recovery_probe_ms: POD_PROMPT_RECOVERY_PROBE_MS,
            recovery_probe_timeout_ms: POD_PROMPT_RECOVERY_PROBE_TIMEOUT_MS,
            submit_retry_window_ms: POD_PROMPT_SUBMIT_RETRY_WINDOW_MS,
            submit_retry_pause_ms: POD_PROMPT_SUBMIT_RETRY_PAUSE_MS,
            idle_timeout_ms: POD_IDLE_TIMEOUT_DEFAULT_MS,
            health_probe_timeout_ms: DIRECT_STATS_PROBE_TIMEOUT_MS,
        }
    }

    /// Production defaults with the idle timeout resolved from
    /// `COMFY_DASHBOARD_POD_IDLE_TIMEOUT_MS` (finite positive wins,
    /// otherwise the 120 s default).
    pub fn from_env() -> Self {
        let mut timings = Self::production_defaults();
        timings.idle_timeout_ms = Self::idle_timeout_from_env();
        timings
    }

    /// Read + validate the idle-timeout environment variable.
    pub fn idle_timeout_from_env() -> i64 {
        Self::parse_idle_timeout(env::var(POD_IDLE_TIMEOUT_ENV).ok().as_deref())
    }

    /// Pure, testable env parse: a finite positive number wins; everything
    /// else (unset, blank, NaN, infinite, zero, negative) is the default.
    /// A positive sub-millisecond value still yields 1 ms rather than
    /// accidentally disabling the timeout through truncation.
    pub fn parse_idle_timeout(raw: Option<&str>) -> i64 {
        let Some(text) = raw else {
            return POD_IDLE_TIMEOUT_DEFAULT_MS;
        };
        let Ok(value) = text.trim().parse::<f64>() else {
            return POD_IDLE_TIMEOUT_DEFAULT_MS;
        };
        if !value.is_finite() || value <= 0.0 {
            return POD_IDLE_TIMEOUT_DEFAULT_MS;
        }
        (value as i64).max(1)
    }

    /// Builder: fresh-handshake budget/cadence (tests).
    pub fn with_connect(mut self, timeout_ms: u64, retry_ms: u64) -> Self {
        self.connect_timeout_ms = timeout_ms;
        self.connect_retry_ms = retry_ms;
        self
    }

    /// Builder: post-drop reconnect budget/cadence (tests).
    pub fn with_reconnect(mut self, timeout_ms: u64, retry_ms: u64) -> Self {
        self.reconnect_timeout_ms = timeout_ms;
        self.reconnect_retry_ms = retry_ms;
        self
    }

    /// Builder: heartbeat cadence (tests).
    pub fn with_heartbeat(mut self, heartbeat_ms: u64) -> Self {
        self.heartbeat_ms = heartbeat_ms;
        self
    }

    /// Builder: ack-loss probe window/cadence/per-probe budget (tests).
    pub fn with_recovery(mut self, window_ms: u64, probe_ms: u64, probe_timeout_ms: u64) -> Self {
        self.recovery_window_ms = window_ms;
        self.recovery_probe_ms = probe_ms;
        self.recovery_probe_timeout_ms = probe_timeout_ms;
        self
    }

    /// Builder: reliable-submission budget/pause (tests).
    pub fn with_submit_retry(mut self, window_ms: u64, pause_ms: u64) -> Self {
        self.submit_retry_window_ms = window_ms;
        self.submit_retry_pause_ms = pause_ms;
        self
    }

    /// Builder: idle grace period; `<= 0` disables idle termination.
    pub fn with_idle_timeout(mut self, idle_timeout_ms: i64) -> Self {
        self.idle_timeout_ms = idle_timeout_ms;
        self
    }

    /// Builder: health-probe budget.
    pub fn with_health_probe_timeout(mut self, timeout_ms: u64) -> Self {
        self.health_probe_timeout_ms = timeout_ms;
        self
    }

    /// One millisecond value as a `Duration`, clamped to 1 ms at use sites.
    pub(crate) fn duration(value: u64) -> Duration {
        Duration::from_millis(value.max(1))
    }

    /// The idle grace as a duration, or `None` when disabled (`<= 0`).
    pub(crate) fn idle_duration(idle_timeout_ms: i64) -> Option<Duration> {
        (idle_timeout_ms > 0).then(|| Duration::from_millis(idle_timeout_ms as u64))
    }
}

/// `CloudTimings::from_env()` - the production constructor. Keeping `Default`
/// environment-aware matches the TypeScript module, which resolved the env var
/// once at import time; tests use [`CloudTimings::production_defaults`] to opt
/// out.
impl Default for CloudTimings {
    fn default() -> Self {
        Self::from_env()
    }
}

// ── Injectable clock ──────────────────────────────────────────────────────

/// UTC ISO-millis timestamp source for registry/queue snapshots.
///
/// `toISOString()` parity: exactly three fractional digits and a trailing
/// `Z` (`2026-08-05T10:15:30.000Z`). Injectable so transport tests can assert
/// exact `connectedAt` / `queuedAt` / `startedAt` values instead of
/// `expect.any(String)`.
pub trait CloudClock: Send + Sync {
    /// Current UTC instant as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
    fn now_iso(&self) -> String;
}

/// Production clock: `new Date().toISOString()`.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemCloudClock;

impl CloudClock for SystemCloudClock {
    fn now_iso(&self) -> String {
        chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Millis, true)
    }
}
