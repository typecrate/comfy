//! Host the standalone `/v1/comfy` routers inside the `typecrate-services` process.
//!
//! The standalone `typecrate-comfy-server` owns its three sockets and one
//! [`crate::server::Runtime`]. The services host is the opposite shape: it already
//! owns the sockets, so a discovered route file
//! (`endpoint/comfy/comfy-route.rs`) only needs to hand requests to the exact
//! same routers.
//!
//! This module is that hand-off:
//!
//! * one [`ComfyService`] per database root, so every listener of one services
//!   process shares the same store, pod registry and run service (the same
//!   invariant as [`crate::server::BoundServer`]);
//! * the gateway/cloud/workflows routers are composed from
//!   [`crate::server::Runtime::routers`], i.e. the same function the standalone
//!   binary uses;
//! * [`dispatch`] forwards a request to the router for the requested listener.
//!   The services route bridge passes its own `AppState.database_root`, so the
//!   embedded host reads and writes exactly the data root the services binary
//!   was started with.
//! * the host's own matched path parameters are dropped before the listener
//!   router matches ([`ComfyService::handle`]): the bridge mounts this crate
//!   behind a catch-all (`/v1/comfy/{*rest}`), and Axum APPENDS a route's params
//!   to the ones already in the request, so leaving the host's capture in place
//!   makes every `Path<T>` handler on an item route fail with
//!   `Wrong number of path arguments for Path`. See
//!   `without_host_path_params` for the exact mechanism.
//!
//! The cache is keyed by the data root because tests (and multiple embedded
//! hosts in one process) must not share a store. Building a host is synchronous
//! and cheap (Arc allocations plus HTTP clients); no background task is started
//! until a pod is actually spawned.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

use axum::Router;
use axum::extract::Request;
use axum::http::Extensions;
use axum::response::Response;
use tower::ServiceExt;

use crate::config::{self, ComfyConfig};
use crate::server::Runtime;
use crate::transport::{ListenerName, ListenerRouters};

/// The three routers of one embedded Comfy host.
pub struct ComfyService {
    /// Gateway (9000), cloud worker (9300) and workflows worker (9350), composed
    /// by [`Runtime::routers`] from one shared runtime.
    routers: ListenerRouters,
}

impl ComfyService {
    /// Build a host rooted at `data_root`, with the default 9000/9300/9350
    /// topology and the exported spawner registry when the artifact is present.
    ///
    /// The registry is generated (`config/vault/generated/comfy-dashboard.json`),
    /// not compiled in: `COMFY_CLOUD_SERVICE_ENDPOINTS` changes with the
    /// deployment. A missing or invalid artifact leaves the host with an empty
    /// registry and logs the regeneration command through `tracing`, because a
    /// services process also serves unrelated routes and must still start.
    pub fn new(data_root: impl Into<PathBuf>) -> Self {
        let mut config = ComfyConfig::new(data_root);
        match config::load_default_vault() {
            Ok(vault) => config = config.with_vault(vault),
            Err(error) => tracing::warn!(
                target: "typecrate_comfy::service",
                "embedded Comfy host starts without spawner URLs: {error}"
            ),
        }
        Self::with_config(&config)
    }

    /// Build a host from an explicit config (primarily for tests and future
    /// deployment wiring).
    pub fn with_config(config: &ComfyConfig) -> Self {
        let runtime = Runtime::build(config);
        Self {
            routers: runtime.routers(config.cloud_port, config.workflows_port),
        }
    }

    /// The router for one listener. The clone is cheap (the router is an `Arc`
    /// tree), and `oneshot` below needs to own its service.
    pub fn router(&self, listener: ListenerName) -> Router {
        match listener {
            ListenerName::Gateway => self.routers.gateway.clone(),
            ListenerName::Cloud => self.routers.cloud.clone(),
            ListenerName::Workflows => self.routers.workflows.clone(),
        }
    }

    /// Dispatch one request through the listener's router.
    pub async fn handle(&self, listener: ListenerName, request: Request) -> Response {
        // The host router (the services bridge) matched its own catch-all first;
        // that capture must not reach this router's `Path` extractors. See
        // `without_host_path_params`.
        let request = without_host_path_params(request);
        // `Router<()>` has `Error = Infallible`, so the only possible branch is
        // the one that cannot happen.
        match self.router(listener).oneshot(request).await {
            Ok(response) => response,
            Err(never) => match never {},
        }
    }
}

/// Hand the request to a listener router with an empty extension map.
///
/// # Why the host's extension map is dropped
///
/// Axum stores the path parameters of the matched route in the request
/// extensions (`axum::routing::url_params::UrlParams`), and every later match
/// **extends** that list instead of replacing it (axum-0.8.9
/// `src/routing/url_params.rs:40-45`). The `typecrate-services` bridge mounts
/// this whole crate behind a catch-all (`/v1/comfy/{*rest}`, see
/// `endpoint/comfy/comfy-route.rs`), so a request that reaches [`dispatch`]
/// already carries the bridge's `rest` parameter. Matching the listener route
/// then appends `{id}`, and a handler whose extractor is `Path<String>` sees
/// two parameters and answers status 500 with
///
/// ```text
/// Wrong number of path arguments for `Path`. Expected 1 but got 2. Note that
/// multiple parameters must be extracted with a tuple `Path<(_, _)>` or a
/// struct `Path<YourParams>`
/// ```
///
/// (and, for the two/three-parameter generation/result routes, the matching
/// `Expected 2 but got 3` / `Expected 3 but got 4`). That breaks every item
/// route when the crate is embedded, even though the same router is correct
/// when served standalone.
///
/// `UrlParams` is crate-private in axum, so the only way to discard the host's
/// capture is to replace the extension map. Nothing in the `/v1/comfy` contract
/// reads an extension inserted by the host: `OriginalUri` falls back to the
/// untouched request URI (the bridge never strips a prefix), state comes from
/// the router, and no handler extracts `Extension<T>`. The listener router
/// inserts its own `MatchedPath`/`OriginalUri` while matching. A future route
/// that needs a hyper-level `OnUpgrade` token must re-insert it here
/// explicitly.
fn without_host_path_params(request: Request) -> Request {
    let (mut parts, body) = request.into_parts();
    parts.extensions = Extensions::new();
    Request::from_parts(parts, body)
}

/// Process-wide cache: database root -> the one Comfy state shared by every
/// request that root serves.
static SERVICES: OnceLock<Mutex<HashMap<PathBuf, Arc<ComfyService>>>> = OnceLock::new();

/// The cache, created on first use. A poisoned lock is recovered rather than
/// turning one failed request into a permanently dead server.
fn services() -> &'static Mutex<HashMap<PathBuf, Arc<ComfyService>>> {
    SERVICES.get_or_init(|| Mutex::new(HashMap::new()))
}

/// The [`ComfyService`] for `data_root`, created on first use.
pub fn for_data_root(data_root: &Path) -> Arc<ComfyService> {
    let mut services = services()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    services
        .entry(data_root.to_path_buf())
        .or_insert_with(|| Arc::new(ComfyService::new(data_root)))
        .clone()
}

/// Forward one request to the embedded Comfy host for `data_root`.
///
/// `listener` is the service listener the request arrived on: the discovered
/// route bridge declares the same 9000/9300/9350 ports as the standalone
/// server, so this maps one-to-one onto the three routers.
pub async fn dispatch(listener: ListenerName, data_root: &Path, request: Request) -> Response {
    for_data_root(data_root).handle(listener, request).await
}
