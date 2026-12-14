//! `typecrate-comfy-server` - the runnable `/v1/comfy` process.
//!
//! This is the real CLI over [`typecrate_comfy::server`]:
//!
//! 1. parse flags + environment into a [`ComfyConfig`] (listeners resolved by
//!    [`ListenerConfig`] so the gateway/worker topology has ONE resolver);
//! 2. load the spawner vault: the operator's `--vault-path`/`--vault-json` when
//!    supplied, otherwise the exported `@config/vault` artifact
//!    ([`config::DEFAULT_VAULT_ARTIFACT`]) that
//!    `yarn workspace @config/vault export -- --consumer comfy-dashboard`
//!    writes. No registry is compiled in: `COMFY_CLOUD_SERVICE_ENDPOINTS`
//!    changes with the deployment, and a missing/stale artifact is a startup
//!    error naming the regeneration command;
//! 3. bind all three listeners first (port `0` accepted), print the ACTUAL
//!    addresses/root/GPU list, then serve with Ctrl-C/SIGTERM shutdown.
//!
//! TypeScript origins (the Rust listener defaults are these values offset by
//! +4000 - gateway 9000, workers 9300/9350 - so both servers can run
//! concurrently):
//!   * `packages/underload/service/server.ts` - `DATABASE_ROOT =
//!     path.join(ROOT, '..', 'temporary', 'dump')`, host `0.0.0.0`, gateway
//!     `5000`, comfy workers `5300`/`5350`.
//!   * `packages/underload/service/src/server/start.ts:707` - the
//!     host/port defaults; the shutdown handlers the origin installed for
//!     SIGINT/SIGTERM are mirrored by `transport::Shutdown::on_signal`.
//!   * `packages/underload/comfy/src/server/endpoints/cloud/cloud.ts` - the
//!     `spawnerUrl` operator override (`variables.spawnerUrl` here exposed as
//!     `--spawner-url`/`COMFY_SPAWNER_URL` through `ComfyConfig`).
//!
//! # Failure policy
//!
//! No `panic!`/`unwrap` on operator input or listener IO. Every failure prints
//! one line to stderr and exits nonzero:
//!   * exit `2` - argument syntax / recognized-flag value errors (usage);
//!   * exit `1` - vault/config loading, bind and serve failures.
//!
//! Secrets are never echoed: vault/URL validation errors name the GPU/server
//! and the path/origin, never the URL text (spawner URLs can carry tokens), and
//! malformed JSON is reported through serde's line/column message only.
//!
//! `tracing` events from the library modules have no subscriber installed on
//! purpose (the origin's structured console logging is not part of this port);
//! the operator-facing startup/error lines below are plain stdout/stderr.

use std::fmt;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use url::Url;

use typecrate_comfy::config::{self, ComfyConfig, ComfyVault, DEFAULT_HOST};
use typecrate_comfy::server::{self, BoundServer};
use typecrate_comfy::transport::{
    CLOUD_PORT, GATEWAY_PORT, ListenerConfig, Shutdown, WORKFLOWS_PORT,
};

// Environment variable names. The listener variables (COMFY_HOST,
// COMFY_GATEWAY_PORT/PORT, COMFY_CLOUD_PORT, COMFY_WORKFLOWS_PORT) live in
// `transport`; these are the data/vault/override ones this binary owns.
/// Database root override (same meaning as `--database-root`).
const DATABASE_ROOT_ENV: &str = "COMFY_DATABASE_ROOT";
/// Spawner-registry JSON file (same meaning as `--vault-path`).
const VAULT_PATH_ENV: &str = "COMFY_VAULT_PATH";
/// Inline spawner-registry JSON (same meaning as `--vault-json`).
const VAULT_JSON_ENV: &str = "COMFY_VAULT_JSON";
/// Operator spawner override (same meaning as `--spawner-url`).
const SPAWNER_URL_ENV: &str = "COMFY_SPAWNER_URL";

/// Database root flag.
const DATABASE_ROOT_FLAG: &str = "--database-root";
/// Vault file flag.
const VAULT_PATH_FLAG: &str = "--vault-path";
/// Inline vault flag.
const VAULT_JSON_FLAG: &str = "--vault-json";
/// Operator spawner override flag.
const SPAWNER_URL_FLAG: &str = "--spawner-url";
/// Help flag (long form).
const HELP_FLAG: &str = "--help";
/// Help flag (short form).
const HELP_SHORT: &str = "-h";
/// Version flag (long form).
const VERSION_FLAG: &str = "--version";
/// Version flag (short form).
const VERSION_SHORT: &str = "-V";

/// `<repo-parent>/temporary/dump`, the service-owned database boundary.
///
/// Resolved from the crate location at COMPILE time, exactly like the origin's
/// `path.join(__dirname, '..', '..', '..')` host entry: `packages/typecrate/
/// comfy/../../../..` is the repository's parent directory, then
/// `temporary/dump`. No `canonicalize`: the directory usually does not exist on
/// a fresh host and `ComfyStore` creates it lazily on the first write. The
/// lexical normalization only removes `.`/`..` so the startup banner prints
/// `<repo-parent>/temporary/dump` instead of a path full of `..` hops.
fn default_database_root() -> PathBuf {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("..")
        .join("..")
        .join("..")
        .join("temporary")
        .join("dump");
    normalize_lexically(&path)
}

/// Collapse `.`/`..` path components without touching the filesystem.
///
/// `std::path::absolute` does not remove `..` on every platform/version, and
/// `canonicalize` would fail before the data root exists. The input here is
/// always the compile-time absolute manifest path, so a leading `/` is
/// preserved and `..` simply pops the previous normal component.
fn normalize_lexically(path: &Path) -> PathBuf {
    use std::path::Component;

    let mut normalized = PathBuf::new();
    for component in path.components() {
        match component {
            Component::ParentDir => {
                normalized.pop();
            }
            Component::CurDir => {}
            other => normalized.push(other.as_os_str()),
        }
    }
    normalized
}

/// One operator-facing startup failure: message + process exit code.
struct StartupError {
    message: String,
    exit_code: u8,
}

impl StartupError {
    /// Argument syntax / recognized-flag value error (exit 2).
    fn usage(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exit_code: 2,
        }
    }

    /// Configuration loading error: vault file/JSON, invalid override (exit 1).
    fn config(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exit_code: 1,
        }
    }

    /// Bind/serve failure (exit 1).
    fn runtime(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            exit_code: 1,
        }
    }
}

impl fmt::Display for StartupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.message)
    }
}

/// Where the spawner registry comes from.
enum VaultSource {
    /// The exported `@config/vault` artifact (`config::DEFAULT_VAULT_ARTIFACT`).
    DefaultArtifact,
    /// A spawner-registry JSON file (exported snapshot or legacy map).
    File(PathBuf),
    /// Inline spawner-registry JSON (exported snapshot or legacy map).
    Inline(String),
}

/// A fully parsed invocation that needs no further argument inspection.
struct CliConfig {
    listeners: ListenerConfig,
    database_root: PathBuf,
    vault: VaultSource,
    spawner_url: Option<String>,
}

/// What the process should do.
enum Invocation {
    Help,
    Version,
    Run(CliConfig),
}

impl CliConfig {
    /// Load the vault and assemble the immutable [`ComfyConfig`] consumed by
    /// `server::bind`.
    fn into_comfy_config(self) -> Result<ComfyConfig, StartupError> {
        let vault = load_vault(&self.vault)?;
        Ok(ComfyConfig {
            data_root: self.database_root,
            host: self.listeners.host,
            gateway_port: self.listeners.gateway_port,
            cloud_port: self.listeners.cloud_port,
            workflows_port: self.listeners.workflows_port,
            vault,
            spawner_url_override: self.spawner_url,
        })
    }
}

// ---------------------------------------------------------------------------
// Argument + environment parsing
// ---------------------------------------------------------------------------

/// Parse argv (program name excluded) and the environment lookup.
///
/// Precedence is defaults < environment < CLI, matching
/// [`ListenerConfig::from_env_with`] for the listener values. `--help`/`-h`
/// and `--version`/`-V` win over everything (standard CLI convention) and are
/// detected before strict value validation, so `tool --help` never fails.
fn parse_invocation<I, S>(
    args: I,
    env: impl Fn(&str) -> Option<String>,
) -> Result<Invocation, StartupError>
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let args: Vec<String> = args
        .into_iter()
        .map(|argument| argument.as_ref().to_string())
        .collect();

    // (1) Help/version first: a usage error elsewhere must not hide the manual.
    if args
        .iter()
        .any(|argument| argument == HELP_FLAG || argument == HELP_SHORT)
    {
        return Ok(Invocation::Help);
    }
    if args
        .iter()
        .any(|argument| argument == VERSION_FLAG || argument == VERSION_SHORT)
    {
        return Ok(Invocation::Version);
    }

    // (2) This binary's own flags. Listener flags are LEFT for
    // `ListenerConfig::resolve_with` below, which also owns their env
    // precedence and strict value errors. Both `--flag value` and
    // `--flag=value` are accepted.
    let mut database_root_flag: Option<PathBuf> = None;
    let mut vault_path_flag: Option<PathBuf> = None;
    let mut vault_json_flag: Option<String> = None;
    let mut spawner_url_flag: Option<String> = None;

    let mut index = 0;
    while index < args.len() {
        let argument = &args[index];
        let (flag, inline) = match argument.split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_string())),
            None => (argument.as_str(), None),
        };
        match flag {
            DATABASE_ROOT_FLAG => {
                let value = own_flag_value(DATABASE_ROOT_FLAG, inline, &args, &mut index)?;
                database_root_flag = Some(PathBuf::from(value));
            }
            VAULT_PATH_FLAG => {
                let value = own_flag_value(VAULT_PATH_FLAG, inline, &args, &mut index)?;
                vault_path_flag = Some(PathBuf::from(value));
            }
            VAULT_JSON_FLAG => {
                let value = own_flag_value(VAULT_JSON_FLAG, inline, &args, &mut index)?;
                vault_json_flag = Some(value);
            }
            SPAWNER_URL_FLAG => {
                let value = own_flag_value(SPAWNER_URL_FLAG, inline, &args, &mut index)?;
                spawner_url_flag = Some(validate_spawner_url(&value)?);
            }
            // Listener flags and foreign tokens: `resolve_with` decides.
            _ => {}
        }
        index += 1;
    }

    // (3) Vault source: CLI flags win; two CLI sources are ambiguous. Env is
    // only consulted when neither flag is present; an env path beats env JSON
    // (the same precedence the two flags would have if both were typed).
    if vault_path_flag.is_some() && vault_json_flag.is_some() {
        return Err(StartupError::usage(
            "--vault-path and --vault-json are mutually exclusive",
        ));
    }
    let vault = match (vault_path_flag, vault_json_flag) {
        (Some(path), None) => VaultSource::File(path),
        (None, Some(json)) => VaultSource::Inline(json),
        (None, None) => match env_text(&env, &[VAULT_PATH_ENV]) {
            Some(path) => VaultSource::File(PathBuf::from(path)),
            None => match env_text(&env, &[VAULT_JSON_ENV]) {
                Some(json) => VaultSource::Inline(json),
                None => VaultSource::DefaultArtifact,
            },
        },
        // Unreachable: the conflict above returned already.
        (Some(_), Some(_)) => VaultSource::DefaultArtifact,
    };

    // (4) Data root: `--database-root` > `COMFY_DATABASE_ROOT` > the origin's
    // `<repo-parent>/temporary/dump`.
    let database_root = database_root_flag
        .or_else(|| env_text(&env, &[DATABASE_ROOT_ENV]).map(PathBuf::from))
        .unwrap_or_else(default_database_root);

    // (5) Operator spawner override: CLI > env. Validation happens here so a
    // typo fails before any listener is bound, without echoing the value.
    let spawner_url = match spawner_url_flag {
        Some(url) => Some(url),
        None => env_text(&env, &[SPAWNER_URL_ENV])
            .map(|url| validate_spawner_url(&url))
            .transpose()?,
    };

    // (6) Listener host/ports through the shared resolver (defaults + env +
    // flags, with its own strict errors for malformed recognized flags).
    let listeners = ListenerConfig::resolve_with(args.iter(), &env)
        .map_err(|error| StartupError::usage(error.to_string()))?;

    Ok(Invocation::Run(CliConfig {
        listeners,
        database_root,
        vault,
        spawner_url,
    }))
}

/// First non-empty environment value among `keys`.
fn env_text(env: &impl Fn(&str) -> Option<String>, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| {
        env(key)
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
    })
}

/// Read one own-flag value from an inline `--flag=value` or the next token.
///
/// A following token that starts with `--` is treated as the next flag, which
/// turns `--database-root --cloud-port 9000` into a missing-value error instead
/// of storing the flag spelling as a path.
fn own_flag_value(
    flag: &'static str,
    inline: Option<String>,
    args: &[String],
    index: &mut usize,
) -> Result<String, StartupError> {
    if let Some(value) = inline {
        if value.is_empty() {
            return Err(StartupError::usage(format!("{flag} requires a value")));
        }
        return Ok(value);
    }
    match args.get(*index + 1) {
        Some(value) if !value.is_empty() && !value.starts_with("--") => {
            *index += 1;
            Ok(value.clone())
        }
        _ => Err(StartupError::usage(format!("{flag} requires a value"))),
    }
}

/// Validate the operator spawner override as an absolute http(s) URL.
///
/// The value is deliberately NOT included in the error: spawner URLs may carry
/// access tokens (the origin read one from the vault), and a rejected value must
/// not leak into terminal scrollback/log collectors.
fn validate_spawner_url(value: &str) -> Result<String, StartupError> {
    let parsed = Url::parse(value).ok();
    let valid = parsed
        .as_ref()
        .is_some_and(|url| matches!(url.scheme(), "http" | "https") && url.host().is_some());
    if !valid {
        return Err(StartupError::config(
            "the spawner override (--spawner-url / COMFY_SPAWNER_URL) must be an \
             absolute http(s) URL",
        ));
    }
    Ok(value.to_string())
}

// ---------------------------------------------------------------------------
// Vault loading
// ---------------------------------------------------------------------------

/// Resolve the spawner registry from the chosen source.
///
/// The operator sources use the shared validator in [`config`]: it accepts both
/// the exported `@config/vault` snapshot and the legacy
/// `{ "<GPU>": { "<server>": "<url>" } }` map. The default source is the
/// generated `comfy-dashboard` artifact, so the deployment registry is never
/// compiled into this executable.
fn load_vault(source: &VaultSource) -> Result<ComfyVault, StartupError> {
    let loaded = match source {
        VaultSource::DefaultArtifact => config::load_default_vault(),
        VaultSource::File(path) => config::load_vault_file(path),
        VaultSource::Inline(text) => {
            config::parse_vault_text(text, "--vault-json/COMFY_VAULT_JSON")
        }
    };
    loaded.map_err(|error| StartupError::config(error.to_string()))
}

// ---------------------------------------------------------------------------
// Process entry
// ---------------------------------------------------------------------------

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        // Explicit nonzero exit instead of a panic (operator input and listener
        // IO are expected failure modes, not bugs).
        Err(error) => {
            eprintln!("typecrate-comfy-server: {error}");
            ExitCode::from(error.exit_code)
        }
    }
}

async fn run() -> Result<(), StartupError> {
    let invocation = parse_invocation(std::env::args().skip(1), |key| std::env::var(key).ok())?;
    let cli = match invocation {
        Invocation::Help => {
            print!("{}", help_text());
            return Ok(());
        }
        Invocation::Version => {
            println!("typecrate-comfy-server {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Invocation::Run(cli) => cli,
    };

    // Vault/config validation happens before any socket is bound so a bad
    // registry cannot half-start a process.
    let config = cli.into_comfy_config()?;

    // Bind all three listeners first: ephemeral (port 0) values are only known
    // now, and the gateway redirect tier is composed from the resolved ports.
    let bound = server::bind(&config)
        .await
        .map_err(|error| StartupError::runtime(format!("failed to bind listeners: {error}")))?;

    // Install signal handlers BEFORE announcing readiness. `on_signal` spawns
    // the Ctrl-C/SIGTERM watcher and both listeners honour the same trigger.
    let shutdown = Shutdown::on_signal();
    print_banner(&config, &bound)?;

    bound.serve(shutdown).await.map_err(|error| {
        StartupError::runtime(format!("a listener stopped with an error: {error}"))
    })?;
    println!("typecrate-comfy-server: listeners stopped, shutdown complete");
    Ok(())
}

/// Print the actual listening state once, never a pre-bind guess.
///
/// Included: database root, the three resolved addresses and what each serves,
/// the GPU keys in declaration order (`available_gpus`), the spawner count and
/// whether the operator override is set (presence only - the URL may carry a
/// token and is never printed).
fn print_banner(config: &ComfyConfig, bound: &BoundServer) -> Result<(), StartupError> {
    let mut stdout = io::stdout().lock();
    let write = |result: io::Result<()>| {
        result
            .map_err(|error| StartupError::runtime(format!("cannot write startup output: {error}")))
    };

    write(writeln!(
        stdout,
        "typecrate-comfy-server {} - Rust-native /v1/comfy (no TypeScript runtime)",
        env!("CARGO_PKG_VERSION")
    ))?;
    write(writeln!(
        stdout,
        "  database root : {}",
        config.data_root.display()
    ))?;
    write(writeln!(
        stdout,
        "  gateway       : http://{} (local routes + /run + 307 tier)",
        bound.gateway_addr()
    ))?;
    write(writeln!(
        stdout,
        "  cloud         : http://{} (/v1/comfy/cloud, /v1/comfy/cloud/prompt)",
        bound.cloud_addr()
    ))?;
    write(writeln!(
        stdout,
        "  workflows     : http://{} (GET/POST /v1/comfy/workflows)",
        bound.workflows_addr()
    ))?;

    let gpus = config.vault.available_gpus();
    let spawner_count: usize = config
        .vault
        .cloud_service_endpoints
        .iter()
        .map(|(_, chain)| chain.len())
        .sum();
    write(writeln!(
        stdout,
        "  gpus          : {} ({} spawner{})",
        gpus.join(", "),
        spawner_count,
        if spawner_count == 1 { "" } else { "s" }
    ))?;
    write(writeln!(
        stdout,
        "  spawner url   : {}",
        if config.spawner_url_override.is_some() {
            "operator override configured"
        } else {
            "not configured (GPU registry only)"
        }
    ))?;
    write(writeln!(stdout, "  shutdown      : Ctrl-C / SIGTERM"))?;
    write(stdout.flush())
}

/// Usage text. Defaults are rendered from the same constants/config the
/// process uses, so the manual cannot drift from the real topology.
fn help_text() -> String {
    format!(
        "typecrate-comfy-server {version} - Rust-native /v1/comfy gateway (no TypeScript runtime)

USAGE:
    typecrate-comfy-server [OPTIONS]

LISTENERS (env: COMFY_HOST/HOST, COMFY_GATEWAY_PORT/PORT, COMFY_CLOUD_PORT,
           COMFY_WORKFLOWS_PORT):
    --host <HOST>               bind address (default {host})
    --port, --gateway-port <N>  gateway / client port (default {gateway})
    --cloud-port <N>            cloud worker port (default {cloud})
    --workflows-port <N>        workflows collection worker port (default {workflows})

DATA AND CLOUD:
    --database-root <PATH>      database root (default {database_root};
                                env COMFY_DATABASE_ROOT)
    --vault-path <PATH>         spawner-registry JSON file: the exported
                                @config/vault snapshot or the legacy
                                {{\"<GPU>\": {{\"<server>\": \"<url>\"}}}} shape
                                (env COMFY_VAULT_PATH)
    --vault-json <JSON>         inline spawner-registry JSON, same shapes
                                (env COMFY_VAULT_JSON)
    --spawner-url <URL>         operator spawner override; makes placement
                                'new' valid without a GPU (env COMFY_SPAWNER_URL)

MISC:
    -h, --help                  print this help
    -V, --version               print the version

Ports accept 0 to let the OS assign one; the startup banner prints the actual
addresses. Without a vault flag the exported @config/vault artifact at
config/vault/generated/comfy-dashboard.json is loaded; regenerate it with
`yarn workspace @config/vault export -- --consumer comfy-dashboard`.
",
        version = env!("CARGO_PKG_VERSION"),
        host = DEFAULT_HOST,
        gateway = GATEWAY_PORT,
        cloud = CLOUD_PORT,
        workflows = WORKFLOWS_PORT,
        database_root = default_database_root().display(),
    )
}
