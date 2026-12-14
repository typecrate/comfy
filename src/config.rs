//! Deployment configuration and the cloud-pod spawner registry (the Rust
//! counterpart of the `@config/vault` slice the Comfy server consumes).
//!
//! TypeScript origins:
//!   * `packages/underload/comfy/src/server/endpoints/cloud/cloud.ts:28-42` -
//!     `COMFY_CLOUD_SERVICE_ENDPOINTS as Record<string, Record<string, string>>`
//!     is the GPU-keyed spawner registry, and its key order is the
//!     `available_gpus` list published by `GET /v1/comfy/cloud`.
//!   * `packages/underload/service/src/server/start.ts` - the gateway/worker
//!     port split: gateway `5000`, cloud worker `5300`, workflows collection
//!     worker `5350`, all sharing ONE database root. The Rust defaults offset
//!     all three ports by +4000 (`9000`/`9300`/`9350`, see the constants below)
//!     so the Rust and TypeScript servers can run concurrently on one host.
//!     The previous gateway port `6000` is an X11 port that Firefox (and other
//!     browsers) refuse, so the whole Rust topology moved to the 9xxx series.
//!   * `runWorkflow`'s optional `spawnerUrl` service variable - an operator
//!     override that bypasses the GPU registry entirely.
//!
//! THE REGISTRY IS LOADED, NEVER EMBEDDED. `config/vault` is the source of
//! record for `COMFY_CLOUD_SERVICE_ENDPOINTS`, and that configuration changes
//! with the deployment (relays are added and retired), so a compiled-in copy
//! would go stale. `@config/vault export -- --consumer comfy-dashboard` writes
//! the snapshot this crate reads at runtime ([`DEFAULT_VAULT_ARTIFACT`]);
//! [`ComfyVault::from_exported_json`] extracts the `modal` vendor's
//! `comfy_cloud_service_endpoints` slot. Operators can override the source with
//! `--vault-path`/`--vault-json` (`COMFY_VAULT_PATH`/`COMFY_VAULT_JSON`), which
//! accept either the exported snapshot or the legacy
//! `{ "<GPU>": { "<server>": "<url>" } }` shape.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde_json::Value;
use url::Url;

/// Default bind host: all interfaces. The origin (`startServer`'s
/// `host = '0.0.0.0'`, `packages/underload/service/src/server/start.ts:707`)
/// exposes the gateway to the LAN so a dashboard served from a public page can
/// dial a private address such as `http://192.168.50.109:9000`. An operator
/// narrows it with `--host`/`COMFY_HOST`; `src/transport.rs`'s resolver defaults
/// to this same value.
pub const DEFAULT_HOST: &str = "0.0.0.0";
/// Gateway listener (the only origin clients dial). The TypeScript origin uses
/// 5000; Rust uses 9000 so both implementations can run at the same time.
pub const DEFAULT_GATEWAY_PORT: u16 = 9000;
/// Cloud endpoint group worker (`/v1/comfy/cloud/**`). TypeScript origin: 5300.
pub const DEFAULT_CLOUD_PORT: u16 = 9300;
/// Workflows collection worker (`/v1/comfy/workflows` GET/POST). TypeScript
/// origin: 5350.
pub const DEFAULT_WORKFLOWS_PORT: u16 = 9350;

/// The command that regenerates [`DEFAULT_VAULT_ARTIFACT`]. It is quoted in
/// every missing/invalid-artifact refusal, so the fix is one copy-paste away.
pub const REGENERATION_COMMAND: &str =
    "yarn workspace @config/vault export -- --consumer comfy-dashboard";

/// The exported vault document loaded when no operator registry is configured.
///
/// Resolved from the crate location at COMPILE time (`env!("CARGO_MANIFEST_DIR")`),
/// so the same binary finds it however far the process was started from. The
/// file is generated and git-ignored: `config/vault/src/services/modal.ts` stays
/// the source of record, and this is its exported, drift-checked view.
pub const DEFAULT_VAULT_ARTIFACT: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../config/vault/generated/comfy-dashboard.json"
);

/// One GPU's spawner chain: server name -> spawner URL, in try order.
pub type SpawnerChain = Vec<(String, String)>;

/// A GPU-keyed spawner registry. A `Vec` of `(gpu, chain)` pairs keeps the
/// declaration order of `COMFY_CLOUD_SERVICE_ENDPOINTS`, which the origin
/// publishes verbatim as `available_gpus`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ComfyVault {
    /// GPU key -> ordered spawner attempts.
    pub cloud_service_endpoints: Vec<(String, SpawnerChain)>,
}

impl ComfyVault {
    /// Build the registry from the exported `@config/vault` document shape
    /// (`{ "vendors": [ ... ] }`, exactly what `export-vault.ts` writes).
    ///
    /// The relevant vendor is `modal` and the relevant slot is
    /// `comfy_cloud_service_endpoints`: each group entry's `label` is the GPU
    /// selector and its `children` are the ordered `(server, URL)` spawners.
    /// Schema version, package identity, nesting and URL shape are validated;
    /// errors name the GPU/server but never a URL (spawner URLs can carry
    /// tokens).
    pub fn from_exported_json(value: &Value) -> Result<Self, VaultError> {
        let schema_version = value.get("schema_version").and_then(Value::as_u64);
        if schema_version != Some(1) {
            let found =
                schema_version.map_or_else(|| "none".to_string(), |found| found.to_string());
            return Err(VaultError::new(format!(
                "the exported vault document must carry schema_version 1 (got {found})"
            )));
        }
        if let Some(package) = value.get("package")
            && package.as_str() != Some("@config/vault")
        {
            return Err(VaultError::new(format!(
                "the exported vault document must name package \"@config/vault\" (got {package:?})"
            )));
        }

        let vendors = value
            .get("vendors")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                VaultError::new("the exported vault document must carry a \"vendors\" array")
            })?;
        let modal = vendors
            .iter()
            .find(|vendor| vendor.get("id").and_then(Value::as_str) == Some("modal"))
            .ok_or_else(|| {
                VaultError::new("the exported vault document declares no \"modal\" vendor")
            })?;
        let slots = modal
            .get("slots")
            .and_then(Value::as_array)
            .ok_or_else(|| VaultError::new("the modal vendor must carry a \"slots\" array"))?;
        let slot = slots
            .iter()
            .find(|slot| {
                slot.get("id").and_then(Value::as_str) == Some("comfy_cloud_service_endpoints")
            })
            .ok_or_else(|| {
                VaultError::new(
                    "the modal vendor declares no \"comfy_cloud_service_endpoints\" slot",
                )
            })?;
        if slot.get("nesting").and_then(Value::as_str) != Some("nested") {
            return Err(VaultError::new(
                "comfy_cloud_service_endpoints must be a nested slot",
            ));
        }
        let entries = slot
            .get("entries")
            .and_then(Value::as_array)
            .ok_or_else(|| {
                VaultError::new("comfy_cloud_service_endpoints must carry an \"entries\" array")
            })?;
        if entries.is_empty() {
            return Err(VaultError::new(
                "comfy_cloud_service_endpoints declares no GPU spawner entries",
            ));
        }

        let mut endpoints = Vec::new();
        for group in entries {
            let gpu = group.get("label").and_then(Value::as_str).ok_or_else(|| {
                VaultError::new(
                    "every comfy_cloud_service_endpoints entry must carry a string \"label\"",
                )
            })?;
            let children = group
                .get("children")
                .and_then(Value::as_array)
                .ok_or_else(|| {
                    VaultError::new(format!("GPU {gpu:?} must carry a \"children\" array"))
                })?;
            if children.is_empty() {
                return Err(VaultError::new(format!("GPU {gpu:?} has no spawner URLs")));
            }

            let mut chain = Vec::new();
            for child in children {
                let server_name = child.get("label").and_then(Value::as_str).ok_or_else(|| {
                    VaultError::new(format!(
                        "a spawner of GPU {gpu:?} must carry a string \"label\""
                    ))
                })?;
                let url = child.get("value").and_then(Value::as_str).ok_or_else(|| {
                    VaultError::new(format!(
                        "spawner {server_name:?} for GPU {gpu:?} must be a URL string"
                    ))
                })?;
                if !is_absolute_http_url(url) {
                    return Err(VaultError::new(format!(
                        "spawner {server_name:?} for GPU {gpu:?} is not an absolute http(s) URL"
                    )));
                }
                chain.push((server_name.to_string(), url.to_string()));
            }
            endpoints.push((gpu.to_string(), chain));
        }

        Ok(Self {
            cloud_service_endpoints: endpoints,
        })
    }

    /// Load a registry from the legacy operator shape
    /// (`{ "<gpu>": { "<server>": "<url>", ... }, ... }`). Non-string values and
    /// non-object GPU entries are ignored so a malformed artifact degrades to an
    /// empty registry instead of panicking. Prefer [`validate_registry`] when a
    /// malformed document must be a loud error.
    pub fn from_json(value: &Value) -> Self {
        let mut endpoints = Vec::new();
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
                endpoints.push((gpu.clone(), chain));
            }
        }
        Self {
            cloud_service_endpoints: endpoints,
        }
    }

    /// The GPU keys, in declaration order (`available_gpus`).
    pub fn available_gpus(&self) -> Vec<String> {
        self.cloud_service_endpoints
            .iter()
            .map(|(gpu, _)| gpu.clone())
            .collect()
    }

    /// One GPU's spawner chain, or `None` for an unknown GPU (the origin's
    /// `SPAWNER_BY_GPU[gpu]` lookup that drives the 400 with the GPU list).
    pub fn spawners(&self, gpu: &str) -> Option<&[(String, String)]> {
        self.cloud_service_endpoints
            .iter()
            .find_map(|(key, chain)| (key == gpu).then_some(chain.as_slice()))
    }

    /// A lookup map for callers that need alphabetical access rather than the
    /// publishable declaration order.
    pub fn by_gpu(&self) -> BTreeMap<String, SpawnerChain> {
        self.cloud_service_endpoints.iter().cloned().collect()
    }
}

/// One spawner-registry load/validation failure.
///
/// The message never includes a spawner URL: URLs can carry access tokens, so
/// failures name the GPU and server instead. It is printable as-is by the
/// binary's startup error path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VaultError {
    message: String,
}

impl VaultError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// The printable reason.
    pub fn message(&self) -> &str {
        &self.message
    }

    fn prefixed(mut self, origin: &str) -> Self {
        if !origin.is_empty() {
            self.message = format!("{origin}: {}", self.message);
        }
        self
    }
}

impl std::fmt::Display for VaultError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for VaultError {}

/// Read [`DEFAULT_VAULT_ARTIFACT`] and build the spawner registry.
///
/// This is the deployment default for both executables: the standalone
/// `typecrate-comfy-server` and the `typecrate-services` bridge. A missing or
/// invalid artifact is an error naming the file and the regeneration command;
/// no static fallback exists, because the vault changes with the deployment.
pub fn load_default_vault() -> Result<ComfyVault, VaultError> {
    let path = Path::new(DEFAULT_VAULT_ARTIFACT);
    let text = fs::read_to_string(path).map_err(|error| {
        VaultError::new(format!(
            "cannot read the vault artifact {}: {error}; regenerate it with `{REGENERATION_COMMAND}`",
            path.display()
        ))
    })?;
    parse_vault_text(&text, &format!("vault artifact {}", path.display())).map_err(|error| {
        VaultError::new(format!(
            "{error}; regenerate it with `{REGENERATION_COMMAND}`"
        ))
    })
}

/// Read one operator-supplied registry file. The exported snapshot shape and
/// the legacy `{ "<GPU>": { "<server>": "<url>" } }` shape are both accepted.
pub fn load_vault_file(path: &Path) -> Result<ComfyVault, VaultError> {
    let text = fs::read_to_string(path).map_err(|error| {
        VaultError::new(format!(
            "cannot read the vault file {}: {error}",
            path.display()
        ))
    })?;
    parse_vault_text(&text, &format!("vault file {}", path.display()))
}

/// Parse registry JSON and validate it. `origin` names the input in errors.
pub fn parse_vault_text(text: &str, origin: &str) -> Result<ComfyVault, VaultError> {
    let value: Value = serde_json::from_str(text)
        .map_err(|error| VaultError::new(format!("{origin} is not valid JSON: {error}")))?;
    validate_registry(&value, origin)
}

/// Validate one registry document and build it.
///
/// An exported `@config/vault` snapshot is detected by its `schema_version` or
/// `vendors` member; anything else is the legacy operator map. Every malformed
/// member is a loud error naming the GPU/server, never the URL text.
pub fn validate_registry(value: &Value, origin: &str) -> Result<ComfyVault, VaultError> {
    if value.get("vendors").is_some() || value.get("schema_version").is_some() {
        ComfyVault::from_exported_json(value).map_err(|error| error.prefixed(origin))
    } else {
        vault_from_map(value, origin)
    }
}

/// Validate the legacy `{ "<GPU>": { "<server>": "<url>" } }` shape.
fn vault_from_map(value: &Value, origin: &str) -> Result<ComfyVault, VaultError> {
    let Some(gpus) = value.as_object() else {
        return Err(VaultError::new(format!(
            "{origin} must be a JSON object shaped \
             {{\"<GPU>\": {{\"<server>\": \"<url>\"}}}}"
        )));
    };
    if gpus.is_empty() {
        return Err(VaultError::new(format!(
            "{origin} declares no GPU spawner entries"
        )));
    }

    let mut endpoints = Vec::new();
    for (gpu, chain) in gpus {
        let Some(servers) = chain.as_object() else {
            return Err(VaultError::new(format!(
                "{origin}: GPU {gpu:?} must be an object of server -> URL entries"
            )));
        };
        if servers.is_empty() {
            return Err(VaultError::new(format!(
                "{origin}: GPU {gpu:?} has no spawner URLs"
            )));
        }

        let mut spawners = Vec::new();
        for (server_name, url) in servers {
            let Some(url) = url.as_str() else {
                return Err(VaultError::new(format!(
                    "{origin}: spawner {server_name:?} for GPU {gpu:?} must be a URL string"
                )));
            };
            if !is_absolute_http_url(url) {
                return Err(VaultError::new(format!(
                    "{origin}: spawner {server_name:?} for GPU {gpu:?} is not an \
                     absolute http(s) URL"
                )));
            }
            spawners.push((server_name.clone(), url.to_string()));
        }
        endpoints.push((gpu.clone(), spawners));
    }

    Ok(ComfyVault {
        cloud_service_endpoints: endpoints,
    })
}

/// Whether a value is an absolute `http`/`https` URL with a host.
fn is_absolute_http_url(value: &str) -> bool {
    Url::parse(value)
        .ok()
        .is_some_and(|url| matches!(url.scheme(), "http" | "https") && url.host().is_some())
}

/// Everything the gateway and both worker listeners must agree on.
///
/// `data_root` is the service-provided database root: the store owns
/// `<data_root>/comfy-workflows/**`, preferences live at
/// `<data_root>/preferences/variables/*.json`, and the media mount serves from
/// the same tree. `src/transport.rs`'s `ListenerConfig` resolves these host/port
/// values and `BoundListeners` binds them; this type only carries the topology.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ComfyConfig {
    /// Database root shared by the gateway and every worker listener.
    pub data_root: PathBuf,
    /// Bind host for every listener.
    pub host: String,
    /// Gateway port (9000 by default; TypeScript origin 5000).
    pub gateway_port: u16,
    /// Cloud worker port (9300 by default; TypeScript origin 5300).
    pub cloud_port: u16,
    /// Workflows worker port (9350 by default; TypeScript origin 5350).
    pub workflows_port: u16,
    /// GPU-keyed cloud spawner registry.
    pub vault: ComfyVault,
    /// Operator spawner override (`variables.spawnerUrl` in the origin): one
    /// candidate independent of GPU, bypassing [`Self::vault`] for placement
    /// `new`/`auto`.
    pub spawner_url_override: Option<String>,
}

impl ComfyConfig {
    /// A config rooted at `data_root` with the default LAN host/ports
    /// (9000/9300/9350) and an EMPTY spawner registry.
    ///
    /// [`ComfyConfig`] is a plain data carrier and never reads the filesystem:
    /// the executable and the embedded service host load the exported registry
    /// with [`load_default_vault`] (or an operator override) and install it with
    /// [`Self::with_vault`]. Keeping this constructor ambient-free is what lets
    /// tests and embedders build an exact topology without depending on the
    /// machine's `config/vault/generated/` state.
    pub fn new(data_root: impl Into<PathBuf>) -> Self {
        Self {
            data_root: data_root.into(),
            host: DEFAULT_HOST.to_string(),
            gateway_port: DEFAULT_GATEWAY_PORT,
            cloud_port: DEFAULT_CLOUD_PORT,
            workflows_port: DEFAULT_WORKFLOWS_PORT,
            vault: ComfyVault::default(),
            spawner_url_override: None,
        }
    }

    /// Override the bind host (builder).
    pub fn with_host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    /// Override the three listener ports (builder).
    pub fn with_ports(mut self, gateway: u16, cloud: u16, workflows: u16) -> Self {
        self.gateway_port = gateway;
        self.cloud_port = cloud;
        self.workflows_port = workflows;
        self
    }

    /// Replace the spawner registry (builder).
    pub fn with_vault(mut self, vault: ComfyVault) -> Self {
        self.vault = vault;
        self
    }

    /// Set the operator spawner override (builder).
    pub fn with_spawner_url_override(mut self, spawner_url: impl Into<String>) -> Self {
        self.spawner_url_override = Some(spawner_url.into());
        self
    }

    /// The database root every listener shares.
    pub fn data_root(&self) -> &Path {
        &self.data_root
    }

    /// The three ports in (gateway, cloud, workflows) order - the listener
    /// bind loop's input.
    pub fn ports(&self) -> [u16; 3] {
        [self.gateway_port, self.cloud_port, self.workflows_port]
    }
}
