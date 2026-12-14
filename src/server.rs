//! The production server composition: one runtime (store + pod registry + run
//! service) shared by the gateway (9000), cloud worker (9300) and workflows
//! collection worker (9350), bound and served together. The TypeScript origin's
//! ports (5000/5300/5350) are offset by +4000 so both can run concurrently.
//!
//! TypeScript origin: `packages/underload/service/src/server/start.ts` builds
//! one endpoint registry, binds every declared `config.port` up front and then
//! registers the gateway's 307 tier against the resolved worker ports. This
//! module is the Rust equivalent for the `/v1/comfy` endpoint group:
//!
//! * [`Runtime`] is the process-wide state. It is constructed exactly once
//!   from a [`ComfyConfig`] (data root, host/ports, vault, operator spawner
//!   override) via [`Runtime::build`]. `build` is the only production wiring
//!   path: one [`ComfyStore`], one [`PodRegistry`] built from the vault's GPU
//!   entries (as a [`SpawnerRegistry`]) with [`CloudTimings::from_env`], and
//!   one [`RunService`] carrying the production [`NativeRunTracker`] plus the
//!   same operator spawner override the registry holds. Tests that must stay
//!   off the process environment use [`RuntimeOptions`] /
//!   [`Runtime::build_with`] to inject timings, a store clock or a tracker
//!   client.
//!
//! * [`BoundServer`] binds all three sockets BEFORE any router exists
//!   ([`BoundListeners::bind`]), so ephemeral port `0` resolves to real ports
//!   that the gateway redirect tier and the startup banner can name. Router
//!   composition then follows the T12/T13 split exactly:
//!
//!   | listener    | routes                                                          |
//!   |-------------|-----------------------------------------------------------------|
//!   | gateway     | `workflow_gateway_routes` + `run_router` + 307 redirect tier     |
//!   | cloud       | `cloud_router` (`/v1/comfy/cloud`, `/v1/comfy/cloud/prompt`)     |
//!   | workflows   | `workflow_collection_routes` (`GET`/`POST /v1/comfy/workflows`)  |
//!
//!   The gateway deliberately does NOT merge `workflow_router` (that would
//!   register the collection route locally and panic when the redirect tier
//!   registers the same path). The redirect tier is merged afterwards through
//!   [`gateway_with_redirects`] using the RESOLVED cloud/workflows ports.
//!
//! * [`BoundListeners::serve`] applies [`crate::transport::with_browser_headers`]
//!   to every listener (so CORS/PNA lands on 307s, worker responses, 404s and
//!   500s alike) and serves all three with one [`Shutdown`] trigger. A listener
//!   error shuts the siblings down and is returned; a clean trigger resolves
//!   `Ok(())` after every listener drains.
//!
//! `src/bin/server.rs` is the CLI over this module: it parses flags/env into a
//! [`ComfyConfig`], calls [`bind`], prints the actual listener/root/GPU state,
//! wires Ctrl-C/SIGTERM through [`Shutdown::on_signal`] and serves.
//!
//! # Why one store/registry/service for all three listeners
//!
//! The origin ran the gateway and both workers in one Node process over one
//! database root and one in-memory pod registry. The dashboard relies on that:
//! a workflow created through the 307'd collection route must be visible on
//! the gateway's item/media routes, and a pod adopted through either cloud
//! listener must be the same registry entry the run path reuses. [`Runtime`]
//! guarantees that by construction (all handles are cheap clones of the same
//! `Arc`/registry/service) instead of leaving the composer to rebuild state
//! per listener.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

use crate::cloud::{CloudTimings, PodRegistry, PodRegistryOptions, SpawnerRegistry};
use crate::cloud_http::cloud_router;
use crate::config::ComfyConfig;
use crate::native_tracker::NativeRunTracker;
use crate::run::RunService;
use crate::run_http::run_router;
use crate::store::ComfyStore;
use crate::time::Clock;
use crate::transport::{
    BoundListeners, ListenerConfig, ListenerName, ListenerRouters, Shutdown, gateway_with_redirects,
};
use crate::workflow_http::{workflow_collection_routes, workflow_gateway_routes};

/// Injection points for [`Runtime::build_with`].
///
/// Production ([`Self::production`]) reads [`CloudTimings::from_env`] and lets
/// the tracker/store pick their own defaults. Composition tests replace the
/// timings with fast deterministic values, pin the store clock and inject a
/// `no_proxy` tracker client so no assertion depends on the test host's
/// environment or timezone.
pub struct RuntimeOptions {
    /// Cloud pod timing knobs (connect/submit/recovery/heartbeat budgets).
    pub timings: CloudTimings,
    /// Result-download HTTP client for [`NativeRunTracker`]. `None` builds the
    /// adapter's own shared client (one connection pool for the process).
    pub tracker_http_client: Option<reqwest::Client>,
    /// Store clock. `None` uses [`ComfyStore::new`]'s system clock; tests pin a
    /// [`crate::time::FixedClock`] so ids and timestamps are exact.
    pub store_clock: Option<Arc<dyn Clock>>,
}

impl RuntimeOptions {
    /// Options with the supplied timings and production defaults for the
    /// tracker client and store clock.
    pub fn new(timings: CloudTimings) -> Self {
        Self {
            timings,
            tracker_http_client: None,
            store_clock: None,
        }
    }

    /// The production wiring: timings from the process environment
    /// (`POD_*`/`COMFY_DASHBOARD_POD_IDLE_TIMEOUT_MS` as T8 defines).
    pub fn production() -> Self {
        Self::new(CloudTimings::from_env())
    }

    /// Builder: replace the timing knobs.
    pub fn with_timings(mut self, timings: CloudTimings) -> Self {
        self.timings = timings;
        self
    }

    /// Builder: inject the tracker's result-download client.
    pub fn with_tracker_http_client(mut self, client: reqwest::Client) -> Self {
        self.tracker_http_client = Some(client);
        self
    }

    /// Builder: inject the store clock.
    pub fn with_store_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.store_clock = Some(clock);
        self
    }
}

/// Process-wide `/v1/comfy` state: one store, one pod registry, one run
/// service.
///
/// Build it once per process ([`Self::build`]) and share it through
/// [`BoundServer`]; [`Self::store`], [`Self::registry`] and [`Self::service`]
/// hand out the same handles every listener router is composed from.
#[derive(Clone)]
pub struct Runtime {
    store: Arc<ComfyStore>,
    registry: PodRegistry,
    service: RunService,
}

impl Runtime {
    /// Production runtime: store at `config.data_root`, pod registry from
    /// `config.vault`, `CloudTimings::from_env`, the native tracker and the
    /// operator spawner override applied to BOTH the registry (spawn fallback)
    /// and the run service (synchronous validation).
    pub fn build(config: &ComfyConfig) -> Self {
        Self::build_with(config, RuntimeOptions::production())
    }

    /// [`Self::build`] with injected timing/clock/HTTP options (tests).
    pub fn build_with(config: &ComfyConfig, options: RuntimeOptions) -> Self {
        let RuntimeOptions {
            timings,
            tracker_http_client,
            store_clock,
        } = options;

        // (1) One store over the shared database root. Every listener gets a
        // clone of this Arc, so per-file locks and the active-run registry are
        // process-wide (the origin had exactly one in-memory registry).
        let store = Arc::new(match store_clock {
            Some(clock) => ComfyStore::with_clock(config.data_root.clone(), clock),
            None => ComfyStore::new(config.data_root.clone()),
        });

        // (2) One pod registry. The vault's ordered `(gpu, chain)` pairs are
        // the same shape `SpawnerRegistry` consumes; cloning preserves the
        // declaration order the cloud list publishes as `available_gpus`.
        // `PodRegistry::with_options` also builds this process's ONE pod HTTP
        // client (health/queue probes) and ONE spawner client (302-only
        // redirect policy), reusing the connection pools across every spawn.
        let registry = PodRegistry::with_options(PodRegistryOptions {
            spawners: SpawnerRegistry::new(config.vault.cloud_service_endpoints.clone()),
            timings,
            spawner_url_override: config.spawner_url_override.clone(),
            connector: None,
            clock: None,
        });

        // (3) One tracker around one reqwest client. Downloads of `/view`
        // results reuse that pool for every generation instead of building a
        // client per tracking call.
        let tracker = Arc::new(match tracker_http_client {
            Some(client) => NativeRunTracker::with_http_client(client),
            None => NativeRunTracker::new(),
        });

        // (4) One run service. The spawner override is passed here as well as
        // to the registry: `start_run` validates `placement: 'new'` without a
        // GPU synchronously against the service copy, while the actual spawn
        // falls back to the registry copy (both come from the same config).
        let service = RunService::new(Arc::clone(&store), registry.clone())
            .with_tracker(tracker)
            .with_spawner_override(config.spawner_url_override.clone());

        Self {
            store,
            registry,
            service,
        }
    }

    /// The one shared store.
    pub fn store(&self) -> &Arc<ComfyStore> {
        &self.store
    }

    /// The one shared pod registry.
    pub fn registry(&self) -> &PodRegistry {
        &self.registry
    }

    /// The one shared run service (used by BOTH the cloud and run routers).
    pub fn service(&self) -> &RunService {
        &self.service
    }

    /// Compose the production listener routers from this runtime and the resolved
    /// cloud/workflows ports.
    ///
    /// Split out of [`BoundServer::routers`] so an embedder that already owns a
    /// [`Runtime`] (for example the `typecrate-services` route bridge) composes the
    /// exact same three routers without re-creating the state or duplicating the
    /// gateway/redirect wiring.
    pub fn routers(&self, cloud_port: u16, workflows_port: u16) -> ListenerRouters {
        let store = Arc::clone(&self.store);
        let service = self.service.clone();

        // Local gateway surface first, then the /run route, then redirects.
        // Merging `workflow_router` here would localize the collection route
        // and panic when the redirect tier registers the same path.
        let gateway =
            workflow_gateway_routes(Arc::clone(&store)).merge(run_router(service.clone()));
        let gateway = gateway_with_redirects(gateway, cloud_port, workflows_port);

        ListenerRouters::new(
            gateway,
            cloud_router(service),
            workflow_collection_routes(store),
        )
    }
}

/// The three sockets bound and the runtime built, before a single request is
/// accepted.
///
/// This is the test-friendly handle: [`Self::port`] reports the OS-resolved
/// port for a `0` bind, [`Self::routers`] exposes the exact production router
/// tree, and [`Self::serve`] runs it. The binary uses the same type so a
/// startup banner can name real ports.
pub struct BoundServer {
    runtime: Runtime,
    listeners: BoundListeners,
}

/// Build the production runtime and bind all three listeners on the config's
/// host/ports.
///
/// Port `0` is valid for every listener; callers read the resolved ports back
/// from the returned [`BoundServer`]. Bind failures are returned before any
/// serve task exists (the already-bound sockets are dropped by
/// [`BoundListeners::bind`]).
pub async fn bind(config: &ComfyConfig) -> io::Result<BoundServer> {
    BoundServer::bind(config, Runtime::build(config)).await
}

/// [`bind`] with injected runtime options (tests).
pub async fn bind_with(config: &ComfyConfig, options: RuntimeOptions) -> io::Result<BoundServer> {
    BoundServer::bind(config, Runtime::build_with(config, options)).await
}

impl BoundServer {
    /// Bind the listeners for `config` around an already-built runtime. Split
    /// out so a caller may inspect/build the runtime first; production callers
    /// use [`bind`], which builds the runtime from the same config.
    pub async fn bind(config: &ComfyConfig, runtime: Runtime) -> io::Result<Self> {
        // Bind EVERY socket before composing routers: ephemeral ports are only
        // known now, and the gateway redirect tier must name the actual worker
        // ports (not the prebind `0`s from the config).
        let listeners = BoundListeners::bind(&ListenerConfig::from_comfy(config)).await?;
        Ok(Self { runtime, listeners })
    }

    /// The shared runtime (store/registry/service).
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }

    /// The shared store, for diagnostics/tests.
    pub fn store(&self) -> &Arc<ComfyStore> {
        self.runtime.store()
    }

    /// The shared run service, for diagnostics/tests.
    pub fn service(&self) -> &RunService {
        self.runtime.service()
    }

    /// The OS-resolved address of one listener (port `0` is meaningful here).
    pub fn local_addr(&self, listener: ListenerName) -> SocketAddr {
        self.listeners.local_addr(listener)
    }

    /// The OS-resolved port of one listener.
    pub fn port(&self, listener: ListenerName) -> u16 {
        self.listeners.port(listener)
    }

    /// The actual gateway address.
    pub fn gateway_addr(&self) -> SocketAddr {
        self.listeners.gateway_addr()
    }

    /// The actual cloud worker address.
    pub fn cloud_addr(&self) -> SocketAddr {
        self.listeners.cloud_addr()
    }

    /// The actual workflows worker address.
    pub fn workflows_addr(&self) -> SocketAddr {
        self.listeners.workflows_addr()
    }

    /// Compose the production router tree from the SHARED runtime and the
    /// RESOLVED ports.
    ///
    /// The gateway owns the item/generation/media/preference routes and the run
    /// route, and gains the exact 307 tier for the three collection paths. The
    /// cloud worker serves pod management + prompt; the workflows worker serves
    /// only the collection route. All three read the same store/registry/run
    /// service, so a request that hops listeners still sees one state.
    pub fn routers(&self) -> ListenerRouters {
        self.runtime.routers(
            self.listeners.port(ListenerName::Cloud),
            self.listeners.port(ListenerName::Workflows),
        )
    }

    /// Serve all three listeners until `shutdown` fires.
    ///
    /// [`BoundListeners::serve`] adds the browser CORS/PNA layer to each router
    /// so no listener (and no error/redirect response) can miss it. The future
    /// resolves after all three drained; the first listener error is returned
    /// after its siblings are asked to shut down.
    pub async fn serve(self, shutdown: Shutdown) -> io::Result<()> {
        let routers = self.routers();
        self.listeners.serve(routers, shutdown).await
    }
}
