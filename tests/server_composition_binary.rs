//! Binary-level smoke tests for `typecrate-comfy-server`.
//!
//! These spawn the REAL compiled executable (Cargo supplies
//! `CARGO_BIN_EXE_typecrate-comfy-server`), never a library shortcut:
//!   * help/version and configuration errors exit with the documented codes and
//!     useful stderr, without leaking spawner URL credentials;
//!   * a full startup on ephemeral ports (flags `0`) prints the resolved
//!     addresses, serves the shared gateway/worker state over real sockets, then
//!     exits 0 on SIGTERM (the graceful-shutdown path).
//!
//! The child's database root is a disposable directory under
//! `<repo>/Temp/typecrate-comfy-t16/` (repository scratch rule; never OS temp).
//! Only the test's own child process is signalled (`kill -TERM <pid>`); no
//! environment variables are mutated and no test relies on the host's
//! COMFY_*/PORT values because every relevant flag is passed explicitly.

#![cfg(unix)]

use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::redirect::Policy;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::process::{Child, ChildStdout, Command};
use tokio::time::timeout;

static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

/// One disposable database root below `<repo>/Temp/typecrate-comfy-t16/`.
struct TempRoot {
    path: PathBuf,
}

impl TempRoot {
    fn new(label: &str) -> Self {
        let sequence = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/typecrate-comfy-t16")
            .join(format!("{}-{sequence}-{label}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("the Temp fixture root is creatable");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// The compiled binary under test.
fn binary() -> &'static str {
    env!("CARGO_BIN_EXE_typecrate-comfy-server")
}

/// A child process kept alive by the fixture; dropped children are killed so a
/// panicking assertion can never leave a listener behind.
struct StartedBinary {
    child: Child,
    stdout: BufReader<ChildStdout>,
    stderr: tokio::task::JoinHandle<String>,
    banner: String,
    _root: TempRoot,
}

impl StartedBinary {
    /// Spawn on 127.0.0.1 with all three ports `0` and wait for the full
    /// startup banner.
    async fn start(root: TempRoot, extra_args: &[&str]) -> Self {
        let mut command = Command::new(binary());
        command
            .args([
                "--host",
                "127.0.0.1",
                "--gateway-port",
                "0",
                "--cloud-port",
                "0",
                "--workflows-port",
                "0",
                "--database-root",
            ])
            .arg(root.path())
            .args(extra_args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        let mut child = command.spawn().expect("the binary starts");
        let stdout = child.stdout.take().expect("stdout is piped");
        let stderr = child.stderr.take().expect("stderr is piped");

        // Drain stderr concurrently so a chatty failure can never fill the pipe.
        let stderr = tokio::spawn(async move {
            let mut buffer = String::new();
            let _ = BufReader::new(stderr).read_to_string(&mut buffer).await;
            buffer
        });

        let mut stdout = BufReader::new(stdout);
        let banner = timeout(Duration::from_secs(15), read_banner(&mut stdout))
            .await
            .expect("the startup banner arrives within the budget");
        Self {
            child,
            stdout,
            stderr,
            banner,
            _root: root,
        }
    }

    /// The actual `host:port` printed for `gateway` / `cloud` / `workflows`.
    fn address(&self, listener: &str) -> String {
        let line = self
            .banner
            .lines()
            .find(|line| line.trim_start().starts_with(listener))
            .unwrap_or_else(|| panic!("startup banner has no {listener} line:\n{}", self.banner));
        line.split("http://")
            .nth(1)
            .unwrap_or_else(|| panic!("{listener} line has no URL: {line}"))
            .split(' ')
            .next()
            .expect("the URL is followed by a description")
            .to_string()
    }

    /// Send SIGTERM to exactly this child, require exit code 0, and require the
    /// graceful-shutdown line on stdout with nothing on stderr.
    async fn stop(mut self) {
        let pid = self
            .child
            .id()
            .expect("the child is still running when stopped");
        let signal = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .await
            .expect("the kill utility runs");
        assert!(signal.success(), "kill -TERM {pid} failed");

        let status = timeout(Duration::from_secs(10), self.child.wait())
            .await
            .expect("SIGTERM shuts the child down within 10s")
            .expect("the child reaps");
        assert_eq!(
            status.code(),
            Some(0),
            "graceful SIGTERM exit code (banner: {})",
            self.banner
        );

        let mut rest = String::new();
        self.stdout
            .read_to_string(&mut rest)
            .await
            .expect("the child's remaining stdout is readable");
        assert!(
            rest.contains("listeners stopped, shutdown complete"),
            "graceful shutdown line missing; tail: {rest}"
        );

        let stderr = self.stderr.await.expect("the stderr drain task joins");
        assert!(stderr.is_empty(), "the binary wrote to stderr: {stderr}");
    }
}

/// Read stdout line by line until the shutdown hint (the banner's last line).
async fn read_banner(reader: &mut BufReader<ChildStdout>) -> String {
    let mut banner = String::new();
    loop {
        let mut line = String::new();
        let read = reader
            .read_line(&mut line)
            .await
            .expect("startup stdout is readable");
        if read == 0 {
            panic!("the binary exited before completing its banner:\n{banner}");
        }
        banner.push_str(&line);
        if line.contains("shutdown      : Ctrl-C / SIGTERM") {
            return banner;
        }
    }
}

async fn run_once(args: &[&str]) -> std::process::Output {
    Command::new(binary())
        .args(args)
        .kill_on_drop(true)
        .output()
        .await
        .expect("the binary runs to completion")
}

fn stdout_text(output: &std::process::Output) -> String {
    String::from_utf8(output.stdout.clone()).expect("stdout is UTF-8")
}

fn stderr_text(output: &std::process::Output) -> String {
    String::from_utf8(output.stderr.clone()).expect("stderr is UTF-8")
}

fn no_redirect_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("the no-redirect client builds")
}

fn following_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(Policy::limited(10))
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("the redirect-following client builds")
}

// ---------------------------------------------------------------------------
// Help / version / configuration errors (no listener is started)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn help_version_and_configuration_errors_use_documented_exit_codes() {
    // Help: success + the real defaults, including the operator flags.
    let help = run_once(&["--help"]).await;
    assert_eq!(help.status.code(), Some(0));
    let help = stdout_text(&help);
    assert!(help.starts_with("typecrate-comfy-server 1.0.2 - Rust-native"));
    assert!(help.contains("USAGE:"));
    assert!(help.contains("--gateway-port <N>"));
    assert!(help.contains("(default 0.0.0.0)"));
    assert!(help.contains("(default 9000)"));
    assert!(help.contains("(default 9300)"));
    assert!(help.contains("(default 9350)"));
    assert!(help.contains("--database-root <PATH>"));
    assert!(help.contains("--vault-path <PATH>"));
    assert!(help.contains("--vault-json <JSON>"));
    assert!(help.contains("--spawner-url <URL>"));
    assert!(help.contains("COMFY_VAULT_PATH"));

    // Version: exact one-line output.
    let version = run_once(&["--version"]).await;
    assert_eq!(version.status.code(), Some(0));
    assert_eq!(stdout_text(&version), "typecrate-comfy-server 1.0.2\n");

    // Malformed inline vault JSON: config error (1), serde position, no echo.
    let malformed = run_once(&["--vault-json", "not-json"]).await;
    assert_eq!(malformed.status.code(), Some(1));
    let stderr = stderr_text(&malformed);
    assert!(
        stderr.contains("--vault-json/COMFY_VAULT_JSON is not valid JSON:"),
        "{stderr}"
    );
    assert!(
        !stderr.contains("not-json"),
        "the raw payload was echoed: {stderr}"
    );

    // Structurally valid JSON that declares no GPUs: loud config error.
    let empty = run_once(&["--vault-json", "{}"]).await;
    assert_eq!(empty.status.code(), Some(1));
    assert!(
        stderr_text(&empty).contains("declares no GPU spawner entries"),
        "{}",
        stderr_text(&empty)
    );

    // A GPU entry that is not a server map is named, not silently dropped.
    let wrong_shape = run_once(&["--vault-json", r#"{"Modal":"not-a-map"}"#]).await;
    assert_eq!(wrong_shape.status.code(), Some(1));
    assert!(
        stderr_text(&wrong_shape)
            .contains("GPU \"Modal\" must be an object of server -> URL entries"),
        "{}",
        stderr_text(&wrong_shape)
    );

    // A non-string URL member is an operator error even next to valid ones.
    let non_string = run_once(&[
        "--vault-json",
        r#"{"GPU":{"good":"http://127.0.0.1:9/x","bad":42}}"#,
    ])
    .await;
    assert_eq!(non_string.status.code(), Some(1));
    assert!(
        stderr_text(&non_string).contains("spawner \"bad\" for GPU \"GPU\" must be a URL string"),
        "{}",
        stderr_text(&non_string)
    );

    // Non-http(s) spawner URL: names GPU/server but never the URL (which may
    // carry a token).
    let secret_url = r#"{"GPU":{"srv":"ftp://user:pass@example.invalid/x"}}"#;
    let rejected = run_once(&["--vault-json", secret_url]).await;
    assert_eq!(rejected.status.code(), Some(1));
    let stderr = stderr_text(&rejected);
    assert!(
        stderr.contains("spawner \"srv\" for GPU \"GPU\" is not an absolute http(s) URL"),
        "{stderr}"
    );
    assert!(
        !stderr.contains("user:pass"),
        "the spawner URL leaked credentials: {stderr}"
    );

    // Two CLI vault sources: usage error (2).
    let conflict = run_once(&[
        "--vault-path",
        "some-file.json",
        "--vault-json",
        r#"{"GPU":{"srv":"http://127.0.0.1:9/x"}}"#,
    ])
    .await;
    assert_eq!(conflict.status.code(), Some(2));
    assert!(
        stderr_text(&conflict).contains("--vault-path and --vault-json are mutually exclusive"),
        "{}",
        stderr_text(&conflict)
    );

    // A recognized flag without a value: usage error (2), not a panic.
    let missing = run_once(&["--database-root"]).await;
    assert_eq!(missing.status.code(), Some(2));
    assert!(
        stderr_text(&missing).contains("--database-root requires a value"),
        "{}",
        stderr_text(&missing)
    );

    // A malformed listener value is still owned by the shared resolver.
    let port = run_once(&["--gateway-port", "not-a-port"]).await;
    assert_eq!(port.status.code(), Some(2));
    assert!(
        stderr_text(&port).contains("--gateway-port expects a port number"),
        "{}",
        stderr_text(&port)
    );
}

// ---------------------------------------------------------------------------
// Real startup / request / graceful shutdown
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_serves_shared_state_with_an_operator_vault_and_stops_on_sigterm() {
    let root = TempRoot::new("binary-vault");
    let server = StartedBinary::start(
        root,
        &[
            "--vault-json",
            r#"{"SmokeGPU":{"local":"http://127.0.0.1:9/spawn"}}"#,
        ],
    )
    .await;

    // The banner reports the typed root, the resolved ports and the registry.
    assert!(
        server.banner.contains(&format!(
            "database root : {}",
            server._root.path().display()
        )),
        "{}",
        server.banner
    );
    assert!(
        server
            .banner
            .contains("gpus          : SmokeGPU (1 spawner)"),
        "{}",
        server.banner
    );
    assert!(
        server
            .banner
            .contains("spawner url   : not configured (GPU registry only)"),
        "{}",
        server.banner
    );

    // Give the signal watcher a beat after the banner (registration happens in
    // a spawned task before the banner, but scheduling is asynchronous).
    tokio::time::sleep(Duration::from_millis(50)).await;

    let gateway = server.address("gateway");
    let cloud = server.address("cloud");
    let workflows = server.address("workflows");
    let gateway_url = format!("http://{gateway}");
    let cloud_url = format!("http://{cloud}");
    let workflows_url = format!("http://{workflows}");

    // 307 from the binary's gateway to the binary's cloud worker.
    let client = no_redirect_client();
    let redirect = client
        .get(format!("{gateway_url}/v1/comfy/cloud"))
        .send()
        .await
        .unwrap();
    assert_eq!(redirect.status().as_u16(), 307);
    assert_eq!(
        redirect
            .headers()
            .get("location")
            .unwrap()
            .to_str()
            .unwrap(),
        format!("{cloud_url}/v1/comfy/cloud")
    );

    // Direct cloud worker: the vault passed on the CLI is the live registry.
    let direct = client
        .get(format!("{cloud_url}/v1/comfy/cloud"))
        .send()
        .await
        .unwrap();
    assert_eq!(direct.status().as_u16(), 200);
    assert_eq!(
        direct.json::<Value>().await.unwrap(),
        json!({"available_gpus": ["SmokeGPU"], "pods": []})
    );

    // Create through the gateway (following the 307) and read it back from the
    // collection worker: one store behind both listeners.
    let follow = following_client();
    let created = follow
        .post(format!("{gateway_url}/v1/comfy/workflows"))
        .json(&json!({
            "name": "binary-smoke",
            "raw": {"nodes": [{"id": 1, "type": "SaveImage"}]},
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status().as_u16(), 200);
    let created = created.json::<Value>().await.unwrap();
    assert_eq!(created["workflow"]["name"], "binary-smoke");
    assert_eq!(created["workflow"]["nodeCount"], 1);
    assert_eq!(
        created["workflow"]["tags"],
        json!(["saveimage"]),
        "{}",
        created
    );

    let worker_list = client
        .get(format!("{workflows_url}/v1/comfy/workflows"))
        .send()
        .await
        .unwrap();
    assert_eq!(worker_list.status().as_u16(), 200);
    assert_eq!(
        worker_list.json::<Value>().await.unwrap(),
        json!({"workflows": [created["workflow"].clone()]})
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_loads_the_exported_snapshot_shape_from_a_vault_file() {
    let root = TempRoot::new("binary-exported-vault");
    let vault_path = root.path().join("comfy-dashboard.json");
    // The document `@config/vault export -- --consumer comfy-dashboard` writes:
    // a modal vendor whose nested comfy slot groups spawners per GPU.
    let artifact = json!({
        "schema_version": 1,
        "package": "@config/vault",
        "consumers": ["comfy-dashboard"],
        "sentinels": {
            "keyless": ["none"],
            "invalid": ["NotAvailable", "error", "null", "undefined"],
            "placeholder": []
        },
        "vendors": [{
            "id": "modal",
            "slots": [{
                "id": "comfy_cloud_service_endpoints",
                "kind": "service_endpoints",
                "secret": false,
                "optional": false,
                "retired": false,
                "nesting": "nested",
                "entries": [{
                    "label": "Modal",
                    "value": null,
                    "validity": "valid",
                    "children": [
                        {"label": "spawner-a", "value": "http://127.0.0.1:9/spawn-a", "validity": "valid"},
                        {"label": "spawner-b", "value": "http://127.0.0.1:9/spawn-b", "validity": "valid"}
                    ]
                }],
                "default": null
            }]
        }]
    });
    std::fs::write(&vault_path, serde_json::to_string(&artifact).unwrap())
        .expect("the snapshot fixture is writable");

    let server = StartedBinary::start(
        root,
        &[
            "--vault-path",
            vault_path.to_str().expect("the fixture path is UTF-8"),
        ],
    )
    .await;

    // The exported shape keeps the GPU/server declaration order.
    assert!(
        server.banner.contains("gpus          : Modal (2 spawners)"),
        "{}",
        server.banner
    );

    tokio::time::sleep(Duration::from_millis(50)).await;
    let cloud = server.address("cloud");
    let response = no_redirect_client()
        .get(format!("http://{cloud}/v1/comfy/cloud"))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status().as_u16(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"available_gpus": ["Modal"], "pods": []})
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_refuses_a_malformed_exported_snapshot_without_echoing_urls() {
    let root = TempRoot::new("binary-bad-snapshot");
    let vault_path = root.path().join("comfy-dashboard.json");
    let artifact = json!({
        "schema_version": 1,
        "package": "@config/vault",
        "vendors": [{
            "id": "modal",
            "slots": [{
                "id": "comfy_cloud_service_endpoints",
                "kind": "service_endpoints",
                "secret": false,
                "optional": false,
                "retired": false,
                "nesting": "nested",
                "entries": [{
                    "label": "Modal",
                    "value": null,
                    "validity": "valid",
                    "children": [{
                        "label": "bad",
                        "value": "ftp://user:pass@example.invalid/x",
                        "validity": "valid"
                    }]
                }],
                "default": null
            }]
        }]
    });
    std::fs::write(&vault_path, serde_json::to_string(&artifact).unwrap())
        .expect("the snapshot fixture is writable");

    let output = run_once(&[
        "--host",
        "127.0.0.1",
        "--gateway-port",
        "0",
        "--cloud-port",
        "0",
        "--workflows-port",
        "0",
        "--database-root",
        root.path().to_str().expect("the fixture path is UTF-8"),
        "--vault-path",
        vault_path.to_str().expect("the fixture path is UTF-8"),
    ])
    .await;
    assert_eq!(output.status.code(), Some(1));
    let stderr = stderr_text(&output);
    assert!(
        stderr.contains("spawner \"bad\" for GPU \"Modal\" is not an absolute http(s) URL"),
        "{stderr}"
    );
    assert!(
        !stderr.contains("user:pass"),
        "the spawner URL leaked credentials: {stderr}"
    );
}
