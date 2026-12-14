//! Resolver + bind-lifecycle tests for the T12 transport.
//!
//! `src/lib.rs` is owned by the concurrent HTTP/run/cloud integration worker
//! and does not export `transport` yet, so `config` and `transport` are
//! compiled by path into this test crate. Once the final composer adds
//! `pub mod transport;`, the two `#[path]` lines can be replaced with
//! `use typecrate_comfy::transport;` without changing any assertion.

#![allow(dead_code)]

#[path = "../src/config.rs"]
mod config;
#[path = "../src/transport.rs"]
mod transport;

use std::collections::HashMap;
use std::io;

use tokio::net::TcpListener;

use config::ComfyConfig;
use transport::{
    BoundListeners, CLOUD_PORT, CLOUD_PORT_ENV, ConfigError, DEFAULT_BIND_HOST, GATEWAY_PORT,
    GATEWAY_PORT_ENV, HOST_ENV, LEGACY_HOST_ENV, LEGACY_PORT_ENV, ListenerConfig, ListenerName,
    WORKFLOWS_PORT, WORKFLOWS_PORT_ENV,
};

fn no_env(_: &str) -> Option<String> {
    None
}

fn env_from(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
    let values: HashMap<String, String> = pairs
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    move |key| values.get(key).cloned()
}

async fn free_port() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("reserve a free port");
    let port = listener.local_addr().expect("reserved addr").port();
    drop(listener);
    port
}

// ---------------------------------------------------------------------------
// Defaults and ComfyConfig compatibility
// ---------------------------------------------------------------------------

#[test]
fn resolver_defaults_match_the_origin_topology() {
    let config = ListenerConfig::default();

    // Rust defaults are the TypeScript origin's startServer topology
    // (`start.ts:707`) offset by +4000 so both servers can run concurrently.
    assert_eq!(DEFAULT_BIND_HOST, "0.0.0.0");
    assert_eq!(config.host, "0.0.0.0");
    assert_eq!(GATEWAY_PORT, 9000);
    assert_eq!(CLOUD_PORT, 9300);
    assert_eq!(WORKFLOWS_PORT, 9350);
    assert_eq!(
        config,
        ListenerConfig {
            host: "0.0.0.0".to_string(),
            gateway_port: 9000,
            cloud_port: 9300,
            workflows_port: 9350,
        }
    );
    assert_eq!(config.port(ListenerName::Gateway), 9000);
    assert_eq!(config.port(ListenerName::Cloud), 9300);
    assert_eq!(config.port(ListenerName::Workflows), 9350);
    assert_eq!(ListenerConfig::new(), config);

    assert_eq!(
        ListenerName::ALL.map(ListenerName::as_str),
        ["gateway", "cloud", "workflows"]
    );
    assert_eq!(ListenerName::Cloud.to_string(), "cloud");
}

#[test]
fn builders_and_comfy_config_round_trip() {
    let custom = ListenerConfig::new()
        .with_host("10.0.0.5")
        .with_ports(7000, 7300, 7350)
        .with_port(ListenerName::Cloud, 7400);
    assert_eq!(
        custom,
        ListenerConfig {
            host: "10.0.0.5".to_string(),
            gateway_port: 7000,
            cloud_port: 7400,
            workflows_port: 7350,
        }
    );

    // Lossless adoption of an already-resolved foundation config (including a
    // non-default host chosen by the caller).
    let comfy = ComfyConfig::new("/database")
        .with_host("192.168.50.109")
        .with_ports(7000, 7300, 7350);
    let listener = ListenerConfig::from_comfy(&comfy);
    assert_eq!(
        listener,
        ListenerConfig {
            host: "192.168.50.109".to_string(),
            gateway_port: 7000,
            cloud_port: 7300,
            workflows_port: 7350,
        }
    );
    assert_eq!(ListenerConfig::from(&comfy), listener);
}

// ---------------------------------------------------------------------------
// Environment precedence
// ---------------------------------------------------------------------------

#[test]
fn environment_prefers_prefixed_names_over_generic_aliases() {
    let env = env_from(&[
        (HOST_ENV, "192.168.50.10"),
        (LEGACY_HOST_ENV, "10.0.0.1"),
        (GATEWAY_PORT_ENV, "7000"),
        (LEGACY_PORT_ENV, "8000"),
        (CLOUD_PORT_ENV, "7300"),
        (WORKFLOWS_PORT_ENV, "7350"),
    ]);

    assert_eq!(
        ListenerConfig::from_env_with(env),
        ListenerConfig {
            host: "192.168.50.10".to_string(),
            gateway_port: 7000,
            cloud_port: 7300,
            workflows_port: 7350,
        }
    );
}

#[test]
fn environment_falls_back_to_generic_names_and_defaults_leniently() {
    // Generic aliases are used when the prefixed names are absent.
    let generic = env_from(&[(LEGACY_HOST_ENV, " 10.0.0.1 "), (LEGACY_PORT_ENV, "7000")]);
    assert_eq!(
        ListenerConfig::from_env_with(generic),
        ListenerConfig {
            host: "10.0.0.1".to_string(),
            gateway_port: 7000,
            cloud_port: 9300,
            workflows_port: 9350,
        }
    );

    // Blank host and malformed/out-of-range ports are ignored, so a stale
    // shell cannot prevent boot; a malformed prefixed port falls through to
    // the generic alias.
    let broken = env_from(&[
        (HOST_ENV, "   "),
        (GATEWAY_PORT_ENV, "not-a-port"),
        (LEGACY_PORT_ENV, "7000"),
        (CLOUD_PORT_ENV, "99999"),
        (WORKFLOWS_PORT_ENV, "-1"),
    ]);
    assert_eq!(
        ListenerConfig::from_env_with(broken),
        ListenerConfig {
            host: "0.0.0.0".to_string(),
            gateway_port: 7000,
            cloud_port: 9300,
            workflows_port: 9350,
        }
    );

    // An empty environment is exactly the origin defaults.
    assert_eq!(
        ListenerConfig::from_env_with(no_env),
        ListenerConfig::default()
    );
}

// ---------------------------------------------------------------------------
// CLI precedence / syntax
// ---------------------------------------------------------------------------

#[test]
fn cli_overrides_environment_and_accepts_both_value_forms() {
    let env = env_from(&[
        (HOST_ENV, "10.1.1.1"),
        (GATEWAY_PORT_ENV, "8000"),
        (CLOUD_PORT_ENV, "8300"),
        (WORKFLOWS_PORT_ENV, "8350"),
    ]);

    let config = ListenerConfig::resolve_with(
        [
            "--host",
            "0.0.0.0",
            "--gateway-port=7000",
            "--cloud-port",
            "7300",
            "--workflows-port=7350",
            // Foreign binary flags are ignored, including their values.
            "--data-root",
            "/database",
        ],
        env,
    )
    .expect("valid CLI");

    assert_eq!(
        config,
        ListenerConfig {
            host: "0.0.0.0".to_string(),
            gateway_port: 7000,
            cloud_port: 7300,
            workflows_port: 7350,
        }
    );
}

#[test]
fn cli_accepts_the_gateway_port_alias_and_ignores_unknown_only_argv() {
    let aliased = ListenerConfig::resolve_with(["--port", "7100"], no_env).expect("alias");
    assert_eq!(aliased.gateway_port, 7100);
    assert_eq!(aliased.cloud_port, 9300);
    assert_eq!(aliased.workflows_port, 9350);

    assert_eq!(
        ListenerConfig::resolve_with(["--data-root", "/database"], no_env)
            .expect("unknown flags ignored"),
        ListenerConfig::default()
    );
}

#[test]
fn malformed_recognized_flags_are_exact_errors() {
    assert_eq!(
        ListenerConfig::resolve_with(["--gateway-port"], no_env),
        Err(ConfigError::MissingValue {
            flag: "--gateway-port"
        })
    );
    assert_eq!(
        ListenerConfig::resolve_with(["--gateway-port", "nope"], no_env),
        Err(ConfigError::InvalidPort {
            flag: "--gateway-port",
            value: "nope".to_string(),
        })
    );
    assert_eq!(
        ListenerConfig::resolve_with(["--cloud-port=70000"], no_env),
        Err(ConfigError::InvalidPort {
            flag: "--cloud-port",
            value: "70000".to_string(),
        })
    );
    // A following flag is not a value.
    assert_eq!(
        ListenerConfig::resolve_with(["--host", "--cloud-port", "9300"], no_env),
        Err(ConfigError::MissingValue { flag: "--host" })
    );
    assert_eq!(
        ListenerConfig::resolve_with(["--host="], no_env),
        Err(ConfigError::MissingValue { flag: "--host" })
    );

    assert_eq!(
        ConfigError::MissingValue { flag: "--host" }.to_string(),
        "--host requires a value"
    );
    assert_eq!(
        ConfigError::InvalidPort {
            flag: "--cloud-port",
            value: "x".to_string(),
        }
        .to_string(),
        "--cloud-port expects a port number (0-65535), got \"x\""
    );
}

// ---------------------------------------------------------------------------
// Bind lifecycle
// ---------------------------------------------------------------------------

#[tokio::test]
async fn bind_conflict_fails_fast_and_releases_earlier_sockets() {
    let gateway = free_port().await;
    let cloud = free_port().await;
    let workflows = free_port().await;
    assert_ne!(gateway, cloud);
    assert_ne!(gateway, workflows);
    assert_ne!(cloud, workflows);

    // Occupy the MIDDLE listener; the gateway socket has already bound when
    // the failure is detected, so it must be released on the error path.
    let occupier = TcpListener::bind(("127.0.0.1", cloud))
        .await
        .expect("occupy cloud port");
    let config = ListenerConfig {
        host: "127.0.0.1".to_string(),
        gateway_port: gateway,
        cloud_port: cloud,
        workflows_port: workflows,
    };

    let error = BoundListeners::bind(&config)
        .await
        .expect_err("cloud port is occupied");
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    let message = error.to_string();
    assert!(message.contains("cloud"), "{message}");
    assert!(message.contains(&cloud.to_string()), "{message}");

    let released = TcpListener::bind(("127.0.0.1", gateway))
        .await
        .expect("gateway socket released after the failure");
    drop(released);

    // With the conflict removed the SAME config binds cleanly, proving the
    // failed attempt leaked neither socket.
    drop(occupier);
    let bound = BoundListeners::bind(&config)
        .await
        .expect("bind after conflict removal");
    assert_eq!(bound.host(), "127.0.0.1");
    assert_eq!(bound.local_addr(ListenerName::Gateway).port(), gateway);
    assert_eq!(bound.local_addr(ListenerName::Cloud).port(), cloud);
    assert_eq!(bound.local_addr(ListenerName::Workflows).port(), workflows);
    assert_eq!(
        bound.gateway_addr(),
        bound.local_addr(ListenerName::Gateway)
    );
    assert_eq!(bound.cloud_addr(), bound.local_addr(ListenerName::Cloud));
    assert_eq!(
        bound.workflows_addr(),
        bound.local_addr(ListenerName::Workflows)
    );
}

#[tokio::test]
async fn duplicate_ports_fail_fast_at_the_second_listener() {
    let port = free_port().await;
    let config = ListenerConfig {
        host: "127.0.0.1".to_string(),
        gateway_port: port,
        cloud_port: port,
        workflows_port: 0,
    };

    let error = BoundListeners::bind(&config)
        .await
        .expect_err("gateway and cloud cannot share a port");
    assert_eq!(error.kind(), io::ErrorKind::AddrInUse);
    assert!(error.to_string().contains("cloud"), "{}", error);

    // The gateway socket bound before the failure is released.
    let released = TcpListener::bind(("127.0.0.1", port))
        .await
        .expect("gateway socket released");
    drop(released);
}

#[tokio::test]
async fn ephemeral_binding_reports_three_distinct_resolved_ports() {
    let config = ListenerConfig {
        host: "127.0.0.1".to_string(),
        gateway_port: 0,
        cloud_port: 0,
        workflows_port: 0,
    };
    let bound = BoundListeners::bind(&config).await.expect("ephemeral bind");

    let mut ports = Vec::new();
    for listener in ListenerName::ALL {
        let address = bound.local_addr(listener);
        assert_eq!(address.ip().to_string(), "127.0.0.1", "{listener}");
        assert_ne!(address.port(), 0, "{listener}");
        ports.push(address.port());
    }
    ports.sort_unstable();
    ports.dedup();
    assert_eq!(ports.len(), 3);
}
