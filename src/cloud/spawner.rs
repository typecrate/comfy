//! Cloud-pod spawner calls: GET a spawner, expect a 301/302 with a `Location`
//! pointing at the newly created native ComfyUI pod, and try the configured
//! servers IN ORDER.
//!
//! TypeScript origin: `endpoints/cloud/cloud.ts:308-361`
//! (`SpawnCandidate`, `SpawnAttempt`, `SpawnResult`, `spawnFromCandidates`,
//! `requestSpawn`). The spawner GET MUST NOT follow redirects: the redirect's
//! Location is the pod URL itself (`redirect: 'manual'`).
//!
//! This module is transport-only. GPU validation, the spawner override, socket
//! adoption and the typed `SpawnCloudPodError` mapping live in
//! [`super::registry`]; T9 maps the error kinds to HTTP statuses.

use std::fmt;

use reqwest::StatusCode;
use serde::Serialize;
use url::Url;

use super::url::set_query_param;

/// One spawn candidate: a named server from the selected GPU's registry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpawnCandidate {
    /// Registry server name (`'override'` for an operator spawner URL).
    pub server: String,
    /// The spawner URL whose redirect creates a pod.
    pub url: String,
}

/// One failed spawn attempt, kept in try order so a capacity error identifies
/// every server that was attempted.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct SpawnAttempt {
    /// Server name from the registry.
    pub server: String,
    /// Human-readable failure (transport message or spawner HTTP error).
    pub error: String,
}

/// Outcome of walking a candidate list: the first usable redirect, the server
/// that produced it, and every earlier failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpawnResult {
    /// `Location` from the winning spawner, or `None` when all failed.
    pub location: Option<String>,
    /// Winning server name.
    pub server: Option<String>,
    /// Failed attempts, in order.
    pub attempts: Vec<SpawnAttempt>,
}

/// Why one spawner request did not yield a pod URL.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RequestSpawnError {
    /// The spawner registry entry is not a valid URL (`new URL` throw).
    InvalidUrl(String),
    /// A 301/302 without a usable `Location` header.
    RedirectWithoutLocation(u16),
    /// Any other HTTP status. `body` is the response text hint the origin
    /// appended (spawners commonly explain capacity/auth failures as text).
    HttpStatus {
        /// Upstream status code.
        status: u16,
        /// Response body hint (may be empty).
        body: String,
    },
    /// Transport-level failure (DNS, connection refused, TLS, ...).
    Transport(String),
}

impl fmt::Display for RequestSpawnError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidUrl(url) => write!(formatter, "Invalid spawner URL: {url}"),
            Self::RedirectWithoutLocation(status) => {
                write!(
                    formatter,
                    "Spawner returned {status} but no Location header"
                )
            }
            Self::HttpStatus { status, body } => {
                // Byte-for-byte the origin's message, body hint included only
                // when the spawner actually sent one.
                write!(
                    formatter,
                    "Spawner returned HTTP {status} (expected 302 redirect)"
                )?;
                if !body.is_empty() {
                    write!(formatter, ": {body}")?;
                }
                Ok(())
            }
            Self::Transport(message) => formatter.write_str(message),
        }
    }
}

impl std::error::Error for RequestSpawnError {}

/// Request one spawner URL WITHOUT following its redirect.
///
/// A 301/302 with `Location` is success; the raw header value is returned
/// verbatim (the origin never resolved or normalized it). Any other status is
/// an error carrying the body hint. `name`, when present, replaces the
/// `name` query parameter (`URLSearchParams.set` semantics) while preserving
/// every other parameter.
///
/// The caller MUST pass a client built with `redirect(Policy::none())`;
/// [`super::registry::PodRegistry`] owns one.
pub async fn request_spawn(
    http: &reqwest::Client,
    spawner_url: &str,
    pod_name: Option<&str>,
) -> Result<String, RequestSpawnError> {
    let mut url = Url::parse(spawner_url)
        .map_err(|_| RequestSpawnError::InvalidUrl(spawner_url.to_string()))?;
    if let Some(name) = pod_name {
        set_query_param(&mut url, "name", name);
    }

    let response = http
        .get(url)
        .send()
        .await
        .map_err(|error| RequestSpawnError::Transport(error.to_string()))?;
    let status = response.status();
    if status == StatusCode::MOVED_PERMANENTLY || status == StatusCode::FOUND {
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|value| value.to_str().ok())
            .filter(|value| !value.is_empty())
            .map(str::to_string);
        return location.ok_or(RequestSpawnError::RedirectWithoutLocation(status.as_u16()));
    }

    // The origin read the body only on the error path; a text hint makes the
    // 503 attempts trail actionable.
    let body = response.text().await.unwrap_or_default();
    Err(RequestSpawnError::HttpStatus {
        status: status.as_u16(),
        body,
    })
}

/// Walk candidates in registration order and stop at the first usable
/// redirect. Every earlier failure is recorded in the returned attempts list;
/// `location` is `None` only after the list is exhausted. Never errors - a
/// per-candidate failure is data, not control flow.
pub async fn spawn_from_candidates(
    http: &reqwest::Client,
    candidates: &[SpawnCandidate],
    pod_name: Option<&str>,
) -> SpawnResult {
    let mut attempts = Vec::new();
    for candidate in candidates {
        match request_spawn(http, &candidate.url, pod_name).await {
            Ok(location) => {
                return SpawnResult {
                    location: Some(location),
                    server: Some(candidate.server.clone()),
                    attempts,
                };
            }
            Err(error) => {
                tracing::error!(
                    server = %candidate.server,
                    url = %candidate.url,
                    error = %error,
                    "Cloud spawner failed"
                );
                attempts.push(SpawnAttempt {
                    server: candidate.server.clone(),
                    error: error.to_string(),
                });
            }
        }
    }
    SpawnResult {
        location: None,
        server: None,
        attempts,
    }
}
