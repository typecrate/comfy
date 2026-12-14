//! The three-listener transport: gateway 9000, cloud worker 9300, workflows
//! worker 9350 on one host, plus the browser-facing CORS/PNA policy and the
//! gateway's exact-path 307 redirect tier.
//!
//! The Rust defaults are the TypeScript origin's 5000/5300/5350 offset by +4000
//! so both implementations can run concurrently; the origin citations below
//! keep the TypeScript port values they document.
//!
//! TypeScript origins (the specification this module reproduces):
//!   * `packages/underload/service/src/server/start.ts:707` - `startServer`
//!     defaults `host = '0.0.0.0'` and `port = 5000`; the topology comment at
//!     `start.ts:52-75` is the gateway/worker split.
//!   * `start.ts:917-944` - the identical permissive CORS policy on the gateway
//!     AND every worker (`origin: '*'`, `allowMethods: ['*']`,
//!     `allowHeaders: ['*']`) plus the unconditional
//!     `Access-Control-Allow-Private-Network: true` middleware that wraps
//!     `cors()` so the header lands on the 204 preflight, the 307 redirect and
//!     every endpoint response. Like the services gateway, this port also adds
//!     `Access-Control-Expose-Headers: *` on every response so a browser can read
//!     `Content-Range`/`Content-Disposition` (not CORS-safelisted), validates and
//!     echoes the requested header names on a preflight (Fetch's `*` does not
//!     authorise `Authorization`), and never emits
//!     `Access-Control-Allow-Credentials` next to its wildcard origin.
//!   * `start.ts:1078-1131` - the gateway redirect tier: one `app.all(route)`
//!     per endpoint that owns a worker port, a 307 Temporary Redirect (so the
//!     client replays the SAME method and body), and a Location built by
//!     rewriting ONLY the port of the absolute request URL.
//!   * `packages/underload/comfy/src/server/endpoints/cloud/service-route.ts:5-6`,
//!     `.../cloud/service-route-prompt.ts:5-6`,
//!     `.../workflows/service-route.ts:6-7` - the only three routes that hop:
//!     `/v1/comfy/cloud`, `/v1/comfy/cloud/prompt` -> 5300 and
//!     `/v1/comfy/workflows` -> 5350.
//!   * `packages/underload/service/src/server/start.test.ts:674-707` - the
//!     real-socket PNA assertions this module's tests mirror.
//!
//! # Why the redirect table is exact, never a prefix/wildcard
//!
//! The gateway keeps the item routes (`/v1/comfy/workflows/{id}`), the
//! generation routes and the whole media mount (`/v1/comfy/media/{*rest}`).
//! The origin registers those local endpoints before the redirect tier; a
//! catch-all here would shadow them. Axum cannot register two handlers for one
//! path either, so this module registers exactly the three collection paths
//! and expects the composer to hand in a gateway router that does NOT own them
//! (see `crate::workflow_http::workflow_gateway_routes`, which excludes the
//! collection route by design).
//!
//! # Body handling on the redirect hop
//!
//! The redirect handlers poll and discard the whole request body BEFORE
//! answering. A browser that is still uploading a large body when the 307
//! arrives can surface `TypeError: Failed to fetch` (the connection is reset
//! with the unconsumed upload); draining first lets the upload finish, and the
//! client then re-issues the same method + body at the Location exactly as 307
//! requires. This is what keeps large workflow clones (multi-megabyte
//! documents) working through the gateway.
//!
//! # Public integration contract (final bin composer)
//!
//! * [`ListenerConfig`] resolves host/ports from defaults, environment and
//!   argv, and converts an existing [`crate::config::ComfyConfig`] losslessly.
//!   Defaults: host `0.0.0.0`, ports 9000/9300/9350 (the origin's
//!   5000/5300/5350 plus 4000, so both servers can bind concurrently).
//! * [`BoundListeners::bind`] binds all three sockets up front and fails fast;
//!   on any error the already-bound sockets are dropped before returning.
//! * [`BoundListeners::serve`] takes the three PRECOMPOSED routers and a
//!   cloneable [`Shutdown`] handle, applies [`with_browser_headers`] to each
//!   router (so workers and errors cannot miss CORS/PNA), and serves all three
//!   concurrently. A listener error triggers a graceful shutdown of the other
//!   two and is returned to the caller.
//! * [`redirect_routes`] is the mergeable redirect tier;
//!   [`gateway_with_redirects`] merges it onto a local gateway router.
//!
//! `src/lib.rs` is owned by the concurrent HTTP integration worker, so this
//! module is not exported yet. The tests under `tests/transport*` include it by
//! path until that worker (or the final composer) adds `pub mod transport;`.

use std::fmt;
use std::io;
use std::net::SocketAddr;

use axum::Router;
use axum::body::Body;
use axum::extract::{OriginalUri, Request, State};
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, header};
use axum::middleware::{self, Next};
use axum::response::Response;
use axum::routing::any;
use futures_util::StreamExt;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinSet;

use crate::config::{
    ComfyConfig, DEFAULT_CLOUD_PORT, DEFAULT_GATEWAY_PORT, DEFAULT_WORKFLOWS_PORT,
};

// ---------------------------------------------------------------------------
// Listener topology
// ---------------------------------------------------------------------------

/// The origin always binds `0.0.0.0` for LAN use (`start.ts:707`): the
/// dashboard can be served from a public page and must dial a private address
/// such as `http://192.168.50.109:9000`.
///
/// Re-exported from [`crate::config::DEFAULT_HOST`] so the foundation topology
/// defaults and the transport resolver cannot drift: both name the same
/// LAN-compatible value. A caller that already built a [`ComfyConfig`] keeps its
/// host verbatim via [`ListenerConfig::from_comfy`].
pub use crate::config::DEFAULT_HOST as DEFAULT_BIND_HOST;

/// Gateway port: the only origin a client dials.
pub const GATEWAY_PORT: u16 = DEFAULT_GATEWAY_PORT;
/// Cloud worker port (`/v1/comfy/cloud`, `/v1/comfy/cloud/prompt`).
pub const CLOUD_PORT: u16 = DEFAULT_CLOUD_PORT;
/// Workflows collection worker port (`GET`/`POST /v1/comfy/workflows`).
pub const WORKFLOWS_PORT: u16 = DEFAULT_WORKFLOWS_PORT;

/// Environment variable for the bind host (preferred name).
pub const HOST_ENV: &str = "COMFY_HOST";
/// Generic host variable accepted when [`HOST_ENV`] is absent, matching the
/// host/`PORT` convention the Node entry used.
pub const LEGACY_HOST_ENV: &str = "HOST";
/// Gateway port override (preferred name).
pub const GATEWAY_PORT_ENV: &str = "COMFY_GATEWAY_PORT";
/// Generic port variable accepted when [`GATEWAY_PORT_ENV`] is absent; the
/// gateway is the only origin clients dial (`start.ts:707`'s `port`).
pub const LEGACY_PORT_ENV: &str = "PORT";
/// Cloud worker port override.
pub const CLOUD_PORT_ENV: &str = "COMFY_CLOUD_PORT";
/// Workflows worker port override.
pub const WORKFLOWS_PORT_ENV: &str = "COMFY_WORKFLOWS_PORT";

/// CLI flag for the bind host.
pub const HOST_FLAG: &str = "--host";
/// CLI flag for the gateway port.
pub const GATEWAY_PORT_FLAG: &str = "--gateway-port";
/// CLI alias for the gateway port, matching `startServer`'s historical `port`.
pub const GATEWAY_PORT_ALIAS: &str = "--port";
/// CLI flag for the cloud worker port.
pub const CLOUD_PORT_FLAG: &str = "--cloud-port";
/// CLI flag for the workflows worker port.
pub const WORKFLOWS_PORT_FLAG: &str = "--workflows-port";

/// One of the three listeners in the origin's topology.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ListenerName {
    /// Gateway 9000: local endpoints, media and the redirect tier.
    Gateway,
    /// Cloud worker 9300.
    Cloud,
    /// Workflows collection worker 9350.
    Workflows,
}

impl ListenerName {
    /// All listeners in startup/error-message order (gateway first, like
    /// `startServer` binding the origin after the workers are ready).
    pub const ALL: [Self; 3] = [Self::Gateway, Self::Cloud, Self::Workflows];

    /// Stable label used in diagnostics and test assertions.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Gateway => "gateway",
            Self::Cloud => "cloud",
            Self::Workflows => "workflows",
        }
    }
}

impl fmt::Display for ListenerName {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Host + the three ports every listener agrees on.
///
/// Construction precedence used by [`ListenerConfig::resolve_with`]:
/// defaults < environment < CLI. Unknown CLI flags are ignored so the final
/// binary can mix this helper with its own data-root/vault flags; recognized
/// flags with missing or malformed values are hard errors (operator typos must
/// not silently move a listener).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListenerConfig {
    /// Bind host shared by all three listeners.
    pub host: String,
    /// Gateway port.
    pub gateway_port: u16,
    /// Cloud worker port.
    pub cloud_port: u16,
    /// Workflows worker port.
    pub workflows_port: u16,
}

impl Default for ListenerConfig {
    fn default() -> Self {
        Self {
            host: DEFAULT_BIND_HOST.to_string(),
            gateway_port: GATEWAY_PORT,
            cloud_port: CLOUD_PORT,
            workflows_port: WORKFLOWS_PORT,
        }
    }
}

impl ListenerConfig {
    /// The default topology (LAN host + 9000/9300/9350).
    pub fn new() -> Self {
        Self::default()
    }

    /// Copy an existing [`ComfyConfig`]'s host/ports losslessly. The caller has
    /// already chosen those values (CLI, vault bootstrap, test fixture), so
    /// this helper never rewrites the host.
    pub fn from_comfy(config: &ComfyConfig) -> Self {
        Self {
            host: config.host.clone(),
            gateway_port: config.gateway_port,
            cloud_port: config.cloud_port,
            workflows_port: config.workflows_port,
        }
    }

    /// Builder: bind host.
    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    /// Builder: all three ports.
    pub fn with_ports(mut self, gateway: u16, cloud: u16, workflows: u16) -> Self {
        self.gateway_port = gateway;
        self.cloud_port = cloud;
        self.workflows_port = workflows;
        self
    }

    /// Builder: one port by listener name.
    pub fn with_port(mut self, listener: ListenerName, port: u16) -> Self {
        match listener {
            ListenerName::Gateway => self.gateway_port = port,
            ListenerName::Cloud => self.cloud_port = port,
            ListenerName::Workflows => self.workflows_port = port,
        }
        self
    }

    /// The configured port for one listener.
    pub fn port(&self, listener: ListenerName) -> u16 {
        match listener {
            ListenerName::Gateway => self.gateway_port,
            ListenerName::Cloud => self.cloud_port,
            ListenerName::Workflows => self.workflows_port,
        }
    }

    /// Resolve from the process environment (preferred prefixed names first,
    /// then the generic `HOST`/`PORT` pair). Invalid port strings are ignored
    /// so a stale shell variable cannot stop a server boot; an explicitly
    /// malformed CLI flag still fails via [`Self::resolve_with`].
    pub fn from_env() -> Self {
        Self::from_env_with(|key| std::env::var(key).ok())
    }

    /// Resolve from an injected environment lookup (deterministic tests never
    /// mutate the process environment).
    pub fn from_env_with(env: impl Fn(&str) -> Option<String>) -> Self {
        let defaults = Self::default();
        Self {
            host: env_text(&env, &[HOST_ENV, LEGACY_HOST_ENV]).unwrap_or(defaults.host),
            gateway_port: env_port(&env, &[GATEWAY_PORT_ENV, LEGACY_PORT_ENV])
                .unwrap_or(defaults.gateway_port),
            cloud_port: env_port(&env, &[CLOUD_PORT_ENV]).unwrap_or(defaults.cloud_port),
            workflows_port: env_port(&env, &[WORKFLOWS_PORT_ENV])
                .unwrap_or(defaults.workflows_port),
        }
    }

    /// Resolve from the real process argv (`args[1..]`) and environment.
    pub fn resolve() -> Result<Self, ConfigError> {
        Self::resolve_with(std::env::args().skip(1), |key| std::env::var(key).ok())
    }

    /// Resolve with injected argv and environment.
    ///
    /// `args` should NOT include the program name. Both `--flag value` and
    /// `--flag=value` are accepted for every recognized flag. Unrecognized
    /// arguments are left untouched (they may belong to the binary's other
    /// flags); recognized flags are validated strictly.
    pub fn resolve_with<I, S>(
        args: I,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, ConfigError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut config = Self::from_env_with(env);
        let mut args = args
            .into_iter()
            .map(|argument| argument.as_ref().to_string());

        while let Some(argument) = args.next() {
            // Split once so a host value containing '=' still works.
            let (flag, inline) = match argument.split_once('=') {
                Some((flag, value)) => (flag.to_string(), Some(value.to_string())),
                None => (argument, None),
            };

            match flag.as_str() {
                HOST_FLAG => {
                    let value = flag_value(HOST_FLAG, inline, &mut args)?;
                    let value = value.trim();
                    if value.is_empty() {
                        return Err(ConfigError::MissingValue { flag: HOST_FLAG });
                    }
                    config.host = value.to_string();
                }
                GATEWAY_PORT_FLAG => {
                    let value = flag_value(GATEWAY_PORT_FLAG, inline, &mut args)?;
                    config.gateway_port = parse_port(GATEWAY_PORT_FLAG, value)?;
                }
                GATEWAY_PORT_ALIAS => {
                    let value = flag_value(GATEWAY_PORT_ALIAS, inline, &mut args)?;
                    config.gateway_port = parse_port(GATEWAY_PORT_ALIAS, value)?;
                }
                CLOUD_PORT_FLAG => {
                    let value = flag_value(CLOUD_PORT_FLAG, inline, &mut args)?;
                    config.cloud_port = parse_port(CLOUD_PORT_FLAG, value)?;
                }
                WORKFLOWS_PORT_FLAG => {
                    let value = flag_value(WORKFLOWS_PORT_FLAG, inline, &mut args)?;
                    config.workflows_port = parse_port(WORKFLOWS_PORT_FLAG, value)?;
                }
                // Foreign/positional argument: the final binary owns it.
                _ => {}
            }
        }

        Ok(config)
    }
}

impl From<&ComfyConfig> for ListenerConfig {
    fn from(config: &ComfyConfig) -> Self {
        Self::from_comfy(config)
    }
}

/// A malformed recognized CLI flag. Environment values are lenient (ignored);
/// explicit operator flags are not.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigError {
    /// The flag was present but no value followed (or `--flag=` was empty).
    MissingValue {
        /// Flag spelling that failed, e.g. `--gateway-port`.
        flag: &'static str,
    },
    /// The value was present but is not a `u16` port.
    InvalidPort {
        /// Flag spelling that failed.
        flag: &'static str,
        /// Raw value as supplied.
        value: String,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingValue { flag } => write!(formatter, "{flag} requires a value"),
            Self::InvalidPort { flag, value } => write!(
                formatter,
                "{flag} expects a port number (0-65535), got {value:?}"
            ),
        }
    }
}

impl std::error::Error for ConfigError {}

// Environment helpers: first key with a non-empty (for text) or parseable (for
// ports) value wins, so a prefixed variable always beats the generic alias.
fn env_text(env: &impl Fn(&str) -> Option<String>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        env(key)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    })
}

fn env_port(env: &impl Fn(&str) -> Option<String>, keys: &[&str]) -> Option<u16> {
    keys.iter()
        .find_map(|key| env(key).and_then(|value| value.trim().parse::<u16>().ok()))
}

// CLI value helpers. A following token that starts with `--` is treated as the
// next flag (not as a value), which catches `--host --gateway-port 9000`
// instead of silently assigning `"--gateway-port"` as the host.
fn flag_value(
    flag: &'static str,
    inline: Option<String>,
    args: &mut impl Iterator<Item = String>,
) -> Result<String, ConfigError> {
    if let Some(value) = inline {
        if value.is_empty() {
            return Err(ConfigError::MissingValue { flag });
        }
        return Ok(value);
    }
    match args.next() {
        Some(value) if !value.is_empty() && !value.starts_with("--") => Ok(value),
        _ => Err(ConfigError::MissingValue { flag }),
    }
}

fn parse_port(flag: &'static str, value: String) -> Result<u16, ConfigError> {
    value
        .trim()
        .parse::<u16>()
        .map_err(|_| ConfigError::InvalidPort { flag, value })
}

// ---------------------------------------------------------------------------
// Browser policy: CORS + Private Network Access
// ---------------------------------------------------------------------------

/// `Access-Control-Allow-Origin` value on every response (`start.ts:936-940`).
pub const CORS_ALLOW_ORIGIN: &str = "*";
/// `Access-Control-Allow-Methods` value on preflight (`allowMethods: ['*']`).
pub const CORS_ALLOW_METHODS: &str = "*";
/// `Access-Control-Allow-Headers` FALLBACK value on preflight (`allowHeaders: ['*']`).
///
/// A preflight that names `Access-Control-Request-Headers` replaces this with the
/// validated, de-duplicated echo from [`requested_headers`]; the wildcard remains
/// only when no legal name was requested. See that function for the
/// `Authorization` caveat Fetch's wildcard carries.
pub const CORS_ALLOW_HEADERS: &str = "*";
/// `Access-Control-Expose-Headers` value on EVERY response.
///
/// `*` is applied unconditionally (actual responses, 307 redirects and errors
/// alike), so a non-credentialed page can read every response header. The two
/// headers this matters for today are `Content-Range` and `Content-Disposition`,
/// which are not CORS-safelisted and would otherwise be invisible to a browser
/// consuming the media mount.
pub const CORS_EXPOSE_HEADERS: &str = "*";
/// `Authorization` is the one request header Fetch's wildcard explicitly does not
/// cover: `Access-Control-Allow-Headers: *` never authorises it, so a preflight
/// has to name it. Lowercase because `HeaderName` normalises to lowercase and
/// this string is compared after that normalisation.
pub const AUTHORIZATION_HEADER_NAME: &str = "authorization";
/// Private Network Access header (hono's `cors()` does not emit it, so
/// `start.ts:925-935` wraps every app with a middleware that does).
pub const PRIVATE_NETWORK_HEADER: &str = "access-control-allow-private-network";
/// Private Network Access value.
pub const PRIVATE_NETWORK_VALUE: &str = "true";
/// Preflight responses mirror hono's `Vary` append for a wildcard allow-list.
///
/// Like the services gateway, the preflight now varies on the requested header
/// list (the echo below is request-derived), so the token is required for a
/// shared cache to keep two handshakes apart.
pub const PREFLIGHT_VARY: &str = "Access-Control-Request-Headers";

const PRIVATE_NETWORK_NAME: HeaderName = HeaderName::from_static(PRIVATE_NETWORK_HEADER);

/// Apply the browser policy to a precomposed router.
///
/// This is the Rust equivalent of `start.ts`'s `createApp()`: the CORS/PNA
/// middleware wraps every route (local endpoints, redirects, workers) and every
/// error response, and answers OPTIONS itself with 204 before routing, exactly
/// like hono's `cors()` (`start.ts:917-944`). [`BoundListeners::serve`] applies
/// it to all three routers unconditionally, so a worker router cannot forget it.
pub fn with_browser_headers(router: Router) -> Router {
    router.layer(middleware::from_fn(browser_headers))
}

async fn browser_headers(request: axum::extract::Request, next: Next) -> Response {
    // hono's cors() handles EVERY OPTIONS request (it does not require
    // Access-Control-Request-Method), so the redirect tier and local handlers
    // never see a preflight.
    if request.method() == Method::OPTIONS {
        return preflight_response(&request);
    }

    // All non-preflight responses (200, 206, 307, 4xx, 5xx and the router's
    // default 404) leave through here; only the common origin/expose/PNA headers
    // are added, matching hono's non-OPTIONS branch plus the services gateway's
    // `Access-Control-Expose-Headers: *` addition.
    let mut response = next.run(request).await;
    put_common_headers(response.headers_mut());
    response
}

/// The headers every response carries (successes, ranges, redirects, errors):
/// wildcard origin, wildcard expose, and the unconditional PNA allowance.
///
/// `Allow-Credentials` is REMOVED rather than merely unset: Fetch forbids
/// combining it with a `*` origin, and this transport has no authentication that
/// credentials would protect, so a handler must not be able to opt the listener
/// into a credentialed policy.
fn put_common_headers(headers: &mut HeaderMap) {
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static(CORS_ALLOW_ORIGIN),
    );
    // Expose `*` on every actual response: non-credentialed requests may read
    // `Content-Range`, `Content-Disposition` and any other non-safelisted
    // response header the media/generation routes return.
    headers.insert(
        header::ACCESS_CONTROL_EXPOSE_HEADERS,
        HeaderValue::from_static(CORS_EXPOSE_HEADERS),
    );
    // Unconditional (not echoed from the request) exactly like start.ts:934:
    // harmless for non-PNA clients and keeps 307/error responses complete.
    headers.insert(
        PRIVATE_NETWORK_NAME,
        HeaderValue::from_static(PRIVATE_NETWORK_VALUE),
    );
    headers.remove(header::ACCESS_CONTROL_ALLOW_CREDENTIALS);
}

/// The preflight's requested header names, validated and echoed back in request
/// order.
///
/// * every candidate is parsed as a [`HeaderName`], which both validates the
///   field-name grammar and normalises it to lowercase; an invalid name is skipped
///   rather than reflected;
/// * duplicates collapse, so the echoed list is stable;
/// * `authorization` is appended when the browser omitted it, because Fetch's
///   `Access-Control-Allow-Headers: *` wildcard explicitly does NOT cover
///   `Authorization`;
/// * `None` (no header, or no legal name at all) keeps the wildcard `*`.
///
/// This is the same policy the services gateway applies in
/// `packages/typecrate/services/src/server/mod.rs`; copying it here keeps a
/// standalone Comfy listener answerable to the same browser preflight.
fn requested_headers(request: &Request) -> Option<String> {
    let raw = request
        .headers()
        .get(header::ACCESS_CONTROL_REQUEST_HEADERS)?
        .to_str()
        .ok()?;

    let mut names: Vec<String> = Vec::new();
    for candidate in raw.split(',') {
        let candidate = candidate.trim();
        // An empty segment is the normal trailing case (`"a, b,"`), never a name.
        if candidate.is_empty() {
            continue;
        }
        let Ok(name) = HeaderName::from_bytes(candidate.as_bytes()) else {
            continue;
        };
        let name = name.as_str().to_owned();
        if !names.contains(&name) {
            names.push(name);
        }
    }

    if names.is_empty() {
        return None;
    }
    if !names
        .iter()
        .any(|name| name.as_str() == AUTHORIZATION_HEADER_NAME)
    {
        names.push(AUTHORIZATION_HEADER_NAME.to_owned());
    }

    Some(names.join(", "))
}

fn preflight_response(request: &Request) -> Response {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::NO_CONTENT;
    let headers = response.headers_mut();
    put_common_headers(headers);
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_METHODS,
        HeaderValue::from_static(CORS_ALLOW_METHODS),
    );
    // Start from the wildcard, then replace it with the validated echo when the
    // browser actually listed headers. `requested_headers` only returns ASCII
    // header-name tokens (plus the static `authorization`), so this conversion is
    // infallible; the fallback keeps the wildcard rather than panicking.
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_HEADERS,
        HeaderValue::from_static(CORS_ALLOW_HEADERS),
    );
    // Collapsed `if let ... && let` (clippy::collapsible_if on the pinned
    // 1.99 toolchain): same behavior - an unusable requested-headers value keeps
    // the wildcard installed above.
    if let Some(value) = requested_headers(request)
        && let Ok(value) = HeaderValue::from_str(&value)
    {
        headers.insert(header::ACCESS_CONTROL_ALLOW_HEADERS, value);
    }
    // hono appends rather than replaces, so a route-level Vary survives.
    headers.append(header::VARY, HeaderValue::from_static(PREFLIGHT_VARY));
    response
}

// ---------------------------------------------------------------------------
// Gateway redirect tier
// ---------------------------------------------------------------------------

/// Exact collection route that belongs to the workflows worker (9350).
pub const WORKFLOWS_REDIRECT_ROUTE: &str = "/v1/comfy/workflows";
/// Exact pod-management route that belongs to the cloud worker (9300).
pub const CLOUD_REDIRECT_ROUTE: &str = "/v1/comfy/cloud";
/// Exact prompt-submission route that belongs to the cloud worker (9300).
pub const CLOUD_PROMPT_REDIRECT_ROUTE: &str = "/v1/comfy/cloud/prompt";

/// The three exact ALL-method redirect routes, mergeable into any stateless
/// gateway router.
///
/// Registration is deliberately `any` (every method, including HEAD and
/// non-preflight OPTIONS) and exact (no `{id}`/`{*rest}`), matching
/// `app.all(config.route)` on the origin. The composer must not also register
/// these three paths locally or Axum will panic on the merge; the production
/// gateway router (`workflow_http::workflow_gateway_routes`) already excludes
/// the collection route.
pub fn redirect_routes(cloud_port: u16, workflows_port: u16) -> Router {
    Router::new()
        .route(WORKFLOWS_REDIRECT_ROUTE, any(redirect_workflows))
        .route(CLOUD_REDIRECT_ROUTE, any(redirect_cloud))
        .route(CLOUD_PROMPT_REDIRECT_ROUTE, any(redirect_cloud))
        .with_state(RedirectTargets {
            cloud_port,
            workflows_port,
        })
}

/// Merge the redirect tier onto a locally-composed gateway router. The result
/// is still a plain [`Router`]; [`BoundListeners::serve`] adds the browser
/// policy.
pub fn gateway_with_redirects(gateway: Router, cloud_port: u16, workflows_port: u16) -> Router {
    gateway.merge(redirect_routes(cloud_port, workflows_port))
}

/// Ports captured by the redirect handlers.
#[derive(Clone, Copy, Debug)]
struct RedirectTargets {
    cloud_port: u16,
    workflows_port: u16,
}

async fn redirect_workflows(
    State(targets): State<RedirectTargets>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    request: Request,
) -> Response {
    drain_body(request).await;
    redirect_response(&uri, &headers, targets.workflows_port)
}

async fn redirect_cloud(
    State(targets): State<RedirectTargets>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    request: Request,
) -> Response {
    drain_body(request).await;
    redirect_response(&uri, &headers, targets.cloud_port)
}

/// Read and discard the whole request body before answering a redirect.
///
/// A browser that is still uploading a large body when it receives the 307 can
/// surface `TypeError: Failed to fetch` (the connection is reset with the
/// unconsumed body). Draining first lets the upload finish; the client then
/// replays the body to the worker as 307 requires.
async fn drain_body(request: Request) {
    let mut stream = request.into_body().into_data_stream();
    while stream.next().await.is_some() {}
}

/// Build the 307 response: absolute URL = request scheme + request authority
/// (Host header, or the absolute-form URI) + exact request path/query, with
/// ONLY the port replaced (`start.ts:1120-1128`).
///
/// The caller drains the request body first (see [`drain_body`]). If the
/// Location cannot be encoded as a header value (unreachable for a parsed HTTP
/// request), a 500 is returned rather than a redirect with no Location.
fn redirect_response(uri: &Uri, headers: &HeaderMap, port: u16) -> Response {
    // A TLS-terminating front (reverse proxy, tunnel, or a TLS listener that
    // forwards `X-Forwarded-Proto`) sends an origin-form request whose URI has
    // no scheme. Rebuilding the Location as `http` there would turn the 307 hop
    // into mixed content on an HTTPS page (and downgrade the worker hop), so
    // the forwarded scheme wins before the absolute-form URI's own scheme and
    // the plain-http default.
    let scheme = forwarded_scheme(headers)
        .or_else(|| uri.scheme_str())
        .unwrap_or("http");
    let authority = uri
        .authority()
        .map(|authority| authority.as_str())
        .or_else(|| {
            headers
                .get(header::HOST)
                .and_then(|value| value.to_str().ok())
        })
        // An HTTP/1.0 request may omit Host. Node's URL constructor always had
        // a host (the server's own), so use a stable local placeholder instead
        // of failing the redirect.
        .unwrap_or("localhost");
    let path_and_query = uri
        .path_and_query()
        .map(|path_and_query| path_and_query.as_str())
        .unwrap_or("/");
    let location = format!(
        "{scheme}://{}{path_and_query}",
        rewrite_authority_port(authority, scheme, port)
    );

    match HeaderValue::from_str(&location) {
        Ok(value) => {
            let mut response = Response::new(Body::empty());
            *response.status_mut() = StatusCode::TEMPORARY_REDIRECT;
            response.headers_mut().insert(header::LOCATION, value);
            response
        }
        Err(_) => {
            let mut response = Response::new(Body::from("invalid redirect target"));
            *response.status_mut() = StatusCode::INTERNAL_SERVER_ERROR;
            response
        }
    }
}

/// The client-facing scheme a reverse proxy states in `X-Forwarded-Proto`.
///
/// Only the FIRST comma-separated token is the client's value (later hops
/// append theirs); only the two schemes this server can emit are accepted.
/// Any other value (including a missing/non-UTF-8 header) returns `None`, so
/// the caller keeps the URI's own scheme or the plain-http default rather than
/// putting a header-supplied scheme into a Location unvalidated.
fn forwarded_scheme(headers: &HeaderMap) -> Option<&'static str> {
    let first = headers
        .get("x-forwarded-proto")?
        .to_str()
        .ok()?
        .split(',')
        .next()?
        .trim();
    if first.eq_ignore_ascii_case("https") {
        Some("https")
    } else if first.eq_ignore_ascii_case("http") {
        Some("http")
    } else {
        None
    }
}

/// Replace (or add) the port in an authority while preserving the hostname
/// verbatim. Bracketed IPv6 literals and optional userinfo are kept intact.
fn rewrite_authority_port(authority: &str, scheme: &str, port: u16) -> String {
    let host = authority_host_verbatim(authority);
    if default_port(scheme) == Some(port) {
        // URL serialization omits the scheme's default port; mirror it.
        host.to_string()
    } else {
        format!("{host}:{port}")
    }
}

fn authority_host_verbatim(authority: &str) -> &str {
    // Keep any `user@` prefix (absolute-form proxy URIs may carry one).
    let start = authority.rfind('@').map(|index| index + 1).unwrap_or(0);
    let rest = &authority[start..];
    let host_end = if rest.starts_with('[') {
        // IPv6: the port, if any, follows the closing bracket.
        rest.find(']').map(|index| index + 1).unwrap_or(rest.len())
    } else {
        rest.rfind(':').unwrap_or(rest.len())
    };
    &authority[..start + host_end]
}

fn default_port(scheme: &str) -> Option<u16> {
    if scheme.eq_ignore_ascii_case("http") {
        Some(80)
    } else if scheme.eq_ignore_ascii_case("https") {
        Some(443)
    } else {
        None
    }
}

// ---------------------------------------------------------------------------
// Bound listeners + concurrent serve
// ---------------------------------------------------------------------------

/// The three precomposed routers served by [`BoundListeners::serve`].
#[derive(Clone)]
pub struct ListenerRouters {
    /// Gateway 9000 router (local endpoints + redirect tier).
    pub gateway: Router,
    /// Cloud worker 9300 router.
    pub cloud: Router,
    /// Workflows worker 9350 router.
    pub workflows: Router,
}

impl ListenerRouters {
    /// Construct from the three routers in topology order.
    pub fn new(gateway: Router, cloud: Router, workflows: Router) -> Self {
        Self {
            gateway,
            cloud,
            workflows,
        }
    }

    /// Borrow one router by listener name.
    pub fn router(&self, listener: ListenerName) -> &Router {
        match listener {
            ListenerName::Gateway => &self.gateway,
            ListenerName::Cloud => &self.cloud,
            ListenerName::Workflows => &self.workflows,
        }
    }
}

/// All three sockets bound and ready, before any request is accepted.
///
/// Binding is the fail-fast step: if any listener cannot bind, the earlier
/// sockets are dropped on the error path and the caller sees one `io::Error`
/// naming the failed listener.
#[derive(Debug)]
pub struct BoundListeners {
    host: String,
    gateway: BoundListener,
    cloud: BoundListener,
    workflows: BoundListener,
}

#[derive(Debug)]
struct BoundListener {
    name: ListenerName,
    listener: TcpListener,
    local_addr: SocketAddr,
}

impl BoundListeners {
    /// Bind all three listeners on `config.host`. Port 0 is accepted and
    /// resolved by the OS; read the assigned ports back with [`Self::port`]
    /// (the tests use this) before composing redirect targets.
    pub async fn bind(config: &ListenerConfig) -> io::Result<Self> {
        // Sequential binding is intentional: the first failure aborts before
        // any serve task exists, and the already-bound sockets drop here.
        let gateway =
            bind_listener(ListenerName::Gateway, &config.host, config.gateway_port).await?;
        let cloud = bind_listener(ListenerName::Cloud, &config.host, config.cloud_port).await?;
        let workflows =
            bind_listener(ListenerName::Workflows, &config.host, config.workflows_port).await?;

        Ok(Self {
            host: config.host.clone(),
            gateway,
            cloud,
            workflows,
        })
    }

    /// The configured bind host.
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The actual bound address (port 0 was resolved by the OS).
    pub fn local_addr(&self, listener: ListenerName) -> SocketAddr {
        self.bound(listener).local_addr
    }

    /// The actual bound port shortcut.
    pub fn port(&self, listener: ListenerName) -> u16 {
        self.local_addr(listener).port()
    }

    /// The actual gateway address.
    pub fn gateway_addr(&self) -> SocketAddr {
        self.gateway.local_addr
    }

    /// The actual cloud worker address.
    pub fn cloud_addr(&self) -> SocketAddr {
        self.cloud.local_addr
    }

    /// The actual workflows worker address.
    pub fn workflows_addr(&self) -> SocketAddr {
        self.workflows.local_addr
    }

    fn bound(&self, listener: ListenerName) -> &BoundListener {
        match listener {
            ListenerName::Gateway => &self.gateway,
            ListenerName::Cloud => &self.cloud,
            ListenerName::Workflows => &self.workflows,
        }
    }

    /// Serve all three routers concurrently with one shared shutdown trigger.
    ///
    /// [`with_browser_headers`] is applied here, not by the caller, so the
    /// gateway AND both workers carry the identical CORS/PNA policy on every
    /// response (including 404/405/500 and the 307 tier). The returned future
    /// resolves after all three listeners have stopped: `Ok(())` for a clean
    /// graceful shutdown, or the first listener `io::Error` (the others are
    /// asked to shut down gracefully before the error is returned).
    pub async fn serve(self, routers: ListenerRouters, shutdown: Shutdown) -> io::Result<()> {
        let Self {
            host: _,
            gateway,
            cloud,
            workflows,
        } = self;

        let mut tasks = JoinSet::new();
        for (bound, router) in [
            (gateway, routers.gateway),
            (cloud, routers.cloud),
            (workflows, routers.workflows),
        ] {
            let shutdown = shutdown.clone();
            tasks.spawn(async move {
                let name = bound.name;
                // Apply the browser policy inside each task so a slow bind
                // cannot race a request against an unlayered router.
                let router = with_browser_headers(router);
                axum::serve(bound.listener, router)
                    .with_graceful_shutdown(shutdown.wait_owned())
                    .await
                    .map_err(|error| {
                        io::Error::new(error.kind(), format!("{name} listener failed: {error}"))
                    })
            });
        }

        let mut first_error = None;
        while let Some(joined) = tasks.join_next().await {
            match joined {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    if first_error.is_none() {
                        first_error = Some(error);
                    }
                    // A broken listener must stop its siblings gracefully
                    // rather than leave a half-serving process behind.
                    shutdown.trigger();
                }
                Err(error) => {
                    if first_error.is_none() {
                        first_error =
                            Some(io::Error::other(format!("listener task failed: {error}")));
                    }
                    shutdown.trigger();
                }
            }
        }

        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

async fn bind_listener(name: ListenerName, host: &str, port: u16) -> io::Result<BoundListener> {
    let listener = TcpListener::bind((host, port)).await.map_err(|error| {
        io::Error::new(
            error.kind(),
            format!("failed to bind {name} listener on {host}:{port}: {error}"),
        )
    })?;
    let local_addr = listener.local_addr()?;
    Ok(BoundListener {
        name,
        listener,
        local_addr,
    })
}

// ---------------------------------------------------------------------------
// Graceful shutdown trigger
// ---------------------------------------------------------------------------

/// A cloneable one-shot shutdown trigger shared by the three listeners.
///
/// The server owns a clone for the whole serve call, so dropping a caller's
/// handle cannot accidentally stop it. `trigger()` is idempotent and safe
/// before any listener subscribes (the value is stored, not broadcast to
/// existing receivers only).
#[derive(Clone, Debug)]
pub struct Shutdown {
    sender: watch::Sender<bool>,
}

impl Default for Shutdown {
    fn default() -> Self {
        Self::new()
    }
}

impl Shutdown {
    /// A fresh, untriggered handle.
    pub fn new() -> Self {
        let (sender, _receiver) = watch::channel(false);
        Self { sender }
    }

    /// Ask every listener to stop accepting and drain in-flight requests.
    pub fn trigger(&self) {
        // `send` would fail with no receivers; `send_replace` always stores
        // the value, which makes a pre-triggered handle deterministic.
        self.sender.send_replace(true);
    }

    /// Whether the trigger has fired.
    pub fn is_triggered(&self) -> bool {
        *self.sender.borrow()
    }

    /// Resolve once the trigger fires. Used by tests and by the final binary's
    /// own orchestration.
    pub async fn wait(&self) {
        let mut receiver = self.sender.subscribe();
        if *receiver.borrow() {
            return;
        }
        // The sender is either held by the server or by the caller; a closed
        // channel means no one can trigger anymore, so returning is safe.
        let _ = receiver.changed().await;
    }

    /// Owned variant for `with_graceful_shutdown`, whose future must be
    /// `'static`.
    pub async fn wait_owned(self) {
        self.wait().await;
    }

    /// Wire the process termination signals (Ctrl-C on every platform, SIGTERM
    /// on Unix) to a fresh shutdown handle. Requires a Tokio runtime; the final
    /// binary calls this before [`BoundListeners::serve`].
    pub fn on_signal() -> Self {
        let shutdown = Self::new();
        let trigger = shutdown.clone();
        tokio::spawn(async move {
            wait_for_termination().await;
            trigger.trigger();
        });
        shutdown
    }
}

#[cfg(unix)]
async fn wait_for_termination() {
    use tokio::signal::unix::{SignalKind, signal};

    // If SIGTERM cannot be registered, still honour Ctrl-C. Registration
    // failure is not fatal: the server keeps running until interrupted.
    let mut terminate = match signal(SignalKind::terminate()) {
        Ok(signal) => signal,
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
            return;
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

#[cfg(not(unix))]
async fn wait_for_termination() {
    let _ = tokio::signal::ctrl_c().await;
}
