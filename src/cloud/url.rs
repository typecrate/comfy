//! Pod URL normalization and native ComfyUI route builders.
//!
//! TypeScript origins:
//!   * `endpoints/cloud/pod-socket.ts:474-479` - `podKey` = `new URL(String(x))`
//!     `.toString()`, so a bare host normalizes to its trailing-slash form and
//!     one pod can never be registered twice under two spellings;
//!   * `endpoints/cloud/direct-comfy.ts:43-60` - `serverRoute` preserves a pod
//!     URL's prefix path (gateways mounting ComfyUI below a non-root path) and
//!     `websocketUrl` swaps http(s) -> ws(s) + appends `?clientId=`;
//!   * `endpoints/cloud/direct-comfy.ts:99-102` - `newDirectClientId` is
//!     `randomUUID().replace(/-/g, '')`: 32 lowercase hex characters, the id
//!     shape ComfyUI's `sid` routing expects.
//!
//! Everything here is pure and synchronous; the registry and submission paths
//! share these builders so wire URLs can never drift.

use url::Url;
use uuid::Uuid;

/// A pod URL string that `url::Url` (and therefore `new URL`) rejects.
///
/// The origin's status endpoint answers 400 with
/// `Invalid pod_url: <input>`; T9 can relay either the inner parse error or
/// this message verbatim.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("Invalid pod_url: {input}")]
pub struct PodUrlError {
    /// The raw input that failed to parse.
    pub input: String,
}

/// Parse a pod URL exactly the way `new URL(input)` did.
///
/// Normalization is whatever `Url::parse` produces: lowercase scheme/host,
/// `/` path for an empty path, default ports elided. The result's string form
/// is the registry key ([`pod_key`]).
pub fn normalize_pod_url(input: &str) -> Result<Url, PodUrlError> {
    Url::parse(input).map_err(|_| PodUrlError {
        input: input.to_string(),
    })
}

/// The registry key for a parsed pod URL: `URL.toString()`.
///
/// `Url` already normalizes a bare special-scheme host to a trailing-slash
/// path, which is the property `podKey` relied on.
pub fn pod_key(pod_url: &Url) -> String {
    pod_url.as_str().to_string()
}

/// Append a native ComfyUI route while preserving the pod URL's prefix path.
///
/// Mirrors `direct-comfy.ts::serverRoute` byte for byte: strip trailing
/// slashes from the current path, then concatenate the route (always a
/// leading-slash literal such as `/prompt`). Query and fragment survive, as
/// they did through `new URL(podUrl.toString())` + `pathname = ...`.
pub fn server_route(pod_url: &Url, route: &str) -> Url {
    let mut result = pod_url.clone();
    let base_path = result.path().trim_end_matches('/');
    result.set_path(&format!("{base_path}{route}"));
    result
}

/// Convert an HTTP pod URL into the native websocket URL bound to the pod's
/// shared client id (`direct-comfy.ts::websocketUrl`).
///
/// Protocol mapping is `https -> wss`, everything else -> `ws` (the origin's
/// exact ternary). `clientId` uses `URLSearchParams.set` semantics: replace an
/// existing value, keep every other query parameter.
///
/// NOTE (manifest-owned gap): `tokio-tungstenite` is pinned without a TLS
/// feature in this crate, so a `wss` URL fails at runtime until the manifest
/// enables `rustls-tls-*`; this function still produces the correct URL so
/// the transport change is a manifest-only edit.
pub fn websocket_url(pod_url: &Url, client_id: &str) -> String {
    let mut result = server_route(pod_url, "/ws");
    let scheme = if result.scheme() == "https" {
        "wss"
    } else {
        "ws"
    };
    // set_scheme only fails when the URL is not special; pod URLs are http(s)
    // by definition, so the swap is infallible in practice. Leaving the
    // original scheme is the least surprising degradation if it ever fails.
    let _ = result.set_scheme(scheme);
    set_query_param(&mut result, "clientId", client_id);
    result.to_string()
}

/// Replace (or append) one query parameter with `URLSearchParams.set`
/// semantics, preserving the order of the other parameters.
pub(crate) fn set_query_param(url: &mut Url, key: &str, value: &str) {
    let existing: Vec<(String, String)> = url
        .query_pairs()
        .filter(|(name, _)| name.as_ref() != key)
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect();
    let mut query = url.query_pairs_mut();
    query.clear();
    for (name, value) in existing {
        query.append_pair(&name, &value);
    }
    query.append_pair(key, value);
}

/// Fresh ComfyUI client id: 32 lowercase hex characters
/// (`randomUUID().replace(/-/g, '')`).
pub fn new_client_id() -> String {
    Uuid::new_v4().simple().to_string()
}
