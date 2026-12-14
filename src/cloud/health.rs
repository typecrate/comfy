//! Health/status probing DTOs for a pod whose persistent websocket is already
//! held by the registry.
//!
//! TypeScript origin: `endpoints/cloud/direct-comfy.ts:104-151`
//! (`probeDirectHealth`). The registry socket is authoritative; the root HTTP
//! check is diagnostic only and `/system_stats` is best-effort enrichment.
//! Neither failure ever fails the status query.
//!
//! Swagger shapes reproduced here: `ComfyHealthResponse`,
//! `CloudPodStatusResponse` (`health` + always-empty `models_dir` + empty
//! `models` object). T9 maps these documents into the HTTP responses; no Axum
//! types belong in this module.

use serde::{Serialize, Serializer};
use serde_json::{Map, Value};
use url::Url;

use super::config::CloudTimings;
use super::url::server_route;

/// The `checked` object of a pod health document.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct HealthChecked {
    /// The pod's root URL answered successfully (diagnostic only).
    #[serde(rename = "http_ok")]
    pub http_ok: bool,
    /// The registry holds the pod's websocket (always `true` for this DTO).
    pub websocket: bool,
}

/// `ComfyHealthResponse`: the websocket is authoritative
/// (`healthy: true`), `/system_stats` is attached when it answered.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PodHealth {
    /// Always `true`: the caller reached this DTO only through a live socket.
    pub healthy: bool,
    /// Individual probe signals.
    pub checked: HealthChecked,
    /// Verbatim `GET /system_stats` body, forwarded with extra keys intact.
    /// Omitted entirely when the probe did not answer.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub system_stats: Option<Value>,
}

/// `CloudPodStatusResponse`: health + the native pod's empty model listing.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct PodStatusDocument {
    /// Health document (websocket authoritative).
    pub health: PodHealth,
    /// Always empty for native ComfyUI pods (historical field).
    #[serde(rename = "models_dir")]
    pub models_dir: String,
    /// Always an empty object for native ComfyUI pods.
    pub models: ModelsListing,
}

/// A model listing keyed by top-level model folder. Serializes as `{}` for
/// native ComfyUI pods but keeps the Swagger shape (`additionalProperties:
/// array<string>`), so later gateways can fill it without a type change.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelsListing {
    /// Folder name -> sorted file names.
    pub folders: std::collections::BTreeMap<String, Vec<String>>,
}

impl Serialize for ModelsListing {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        self.folders.serialize(serializer)
    }
}

impl ModelsListing {
    /// The native pod's listing: empty.
    pub fn empty() -> Self {
        Self::default()
    }
}

impl PodStatusDocument {
    /// Assemble a status document around an already-checked health result.
    pub fn new(health: PodHealth) -> Self {
        Self {
            health,
            models_dir: String::new(),
            models: ModelsListing::empty(),
        }
    }
}

/// Probe a pod that already holds its persistent websocket.
///
/// 1. `GET <pod>/` with `Accept: text/html` -> `checked.http_ok` (swallowed
///    on error; the origin logged and continued).
/// 2. `GET <pod>/system_stats` with `Accept: application/json` -> copied
///    verbatim when 2xx and parseable; a non-2xx/parse failure simply omits
///    `system_stats` (the origin's `await upstream.json().catch()`).
///
/// Both requests are bounded by [`CloudTimings::health_probe_timeout_ms`]
/// per request so a hung pod cannot stall the endpoint on reqwest's default.
/// Never returns an error.
pub async fn probe_pod_health(
    http: &reqwest::Client,
    pod_url: &Url,
    timings: &CloudTimings,
) -> PodStatusDocument {
    let timeout = CloudTimings::duration(timings.health_probe_timeout_ms);

    // Root HTTP check - diagnostic only, may fail independently of the socket.
    let mut http_ok = false;
    match http
        .get(server_route(pod_url, "/"))
        .header(reqwest::header::ACCEPT, "text/html")
        .timeout(timeout)
        .send()
        .await
    {
        Ok(response) => http_ok = response.status().is_success(),
        Err(error) => {
            tracing::warn!(pod = %pod_url, error = %error, "Direct pod root probe failed");
        }
    }

    // `/system_stats` enrichment - verbatim JSON when it answers.
    let mut system_stats = None;
    match http
        .get(server_route(pod_url, "/system_stats"))
        .header(reqwest::header::ACCEPT, "application/json")
        .timeout(timeout)
        .send()
        .await
    {
        Ok(response) if response.status().is_success() => {
            match response.json::<Value>().await {
                Ok(value) => system_stats = Some(value),
                // Non-JSON 200: the origin's `.catch(() => undefined)`.
                Err(error) => {
                    tracing::warn!(pod = %pod_url, error = %error, "Direct pod /system_stats body was not JSON");
                }
            }
        }
        Ok(response) => {
            tracing::warn!(
                pod = %pod_url,
                status = %response.status(),
                "Direct pod /system_stats returned a non-success status"
            );
        }
        Err(error) => {
            tracing::warn!(pod = %pod_url, error = %error, "Direct pod /system_stats probe failed");
        }
    }

    PodStatusDocument::new(PodHealth {
        healthy: true,
        checked: HealthChecked {
            http_ok,
            websocket: true,
        },
        system_stats,
    })
}

/// Empty JSON object helper for downstream response assembly (the origin's
/// `models: {}`).
pub fn empty_models_value() -> Value {
    Value::Object(Map::new())
}
