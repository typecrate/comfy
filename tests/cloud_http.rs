//! Real-socket HTTP tests for the cloud worker (`/v1/comfy/cloud*`).
//!
//! Production code under test: `cloud_http` router/handlers, T8's registry /
//! socket / submission, T10's tracker through the production adapter, T6's
//! prompt conversion, T5's store. The ComfyUI pod and spawner are local Axum
//! fakes; every request crosses a real loopback TCP socket.

mod http13_support;

use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::Request;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64;
use serde_json::{Value, json};

use http13_support::{
    FakePod, FakeReply, TINY_PNG_BASE64, TestServer, api_prompt, cloud_clock, connect_pod,
    fast_timings, now_iso, read_generation, read_log, seed_generation, seed_workflow,
    wait_until_async,
};
use typecrate_comfy::cloud::{CloudTimings, PodRegistry, SpawnerRegistry};
use typecrate_comfy::cloud_http::{cloud_router, handle_cloud_prompt};
use typecrate_comfy::run::RunService;
use typecrate_comfy::store::ComfyStore;

fn empty_spawners() -> SpawnerRegistry {
    SpawnerRegistry::default()
}

fn gpu_chain(gpu: &str, servers: &[(&str, String)]) -> SpawnerRegistry {
    SpawnerRegistry::new([(
        gpu.to_string(),
        servers
            .iter()
            .map(|(server, url)| (server.to_string(), url.clone()))
            .collect::<Vec<_>>(),
    )])
}

async fn start_cloud(registry: PodRegistry) -> TestServer {
    TestServer::start("cloud-http", cloud_router, registry).await
}

// ---------------------------------------------------------------------------
// GET /v1/comfy/cloud
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_is_a_pure_registry_snapshot_in_declaration_order() {
    let spawners = SpawnerRegistry::new([
        (
            "4090".to_string(),
            vec![("lancer".to_string(), "http://127.0.0.1:1/spawn".to_string())],
        ),
        (
            "6000".to_string(),
            vec![("backup".to_string(), "http://127.0.0.1:1/spawn".to_string())],
        ),
    ]);
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners,
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let server = start_cloud(registry.clone()).await;

    let response = server.get("/v1/comfy/cloud").await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "available_gpus": ["4090", "6000"],
            "pods": [],
        })
    );

    // A connected pod is reported with its authoritative empty queue. The
    // client id is generated, so it is taken from the live connection and the
    // rest of the document is asserted exactly.
    let fake = FakePod::start().await;
    let connection = registry.connect(fake.base(), None).await.unwrap();
    let response = server.get("/v1/comfy/cloud").await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "available_gpus": ["4090", "6000"],
            "pods": [{
                "pod_url": fake.pod_url(),
                "client_id": connection.client_id(),
                "active": true,
                "prompts": 0,
                "queue": [],
                "connectedAt": now_iso(),
            }],
        })
    );
}

// ---------------------------------------------------------------------------
// POST /v1/comfy/cloud — status / adopt
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn status_adopts_one_socket_and_reports_the_exact_health_document() {
    let fake = FakePod::start().await;
    fake.set_health(200, 200, Some(json!({"system": {"os": "linux"}})));
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let server = start_cloud(registry.clone()).await;

    let response = server
        .post_json("/v1/comfy/cloud", &json!({"pod_url": fake.pod_url()}))
        .await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "health": {
                "healthy": true,
                "checked": {"http_ok": true, "websocket": true},
                "system_stats": {"system": {"os": "linux"}},
            },
            "models_dir": "",
            "models": {},
        })
    );
    assert_eq!(fake.ws_requests(), 1);
    assert_eq!(fake.stats_requests(), 1);
    assert_eq!(registry.list().len(), 1);

    // A second status call reuses the registered socket (no new handshake) and
    // a failed `/system_stats` only omits the enrichment.
    fake.set_health(500, 500, None);
    let response = server
        .post_json("/v1/comfy/cloud", &json!({"pod_url": fake.pod_url()}))
        .await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "health": {
                "healthy": true,
                "checked": {"http_ok": false, "websocket": true},
            },
            "models_dir": "",
            "models": {},
        })
    );
    assert_eq!(fake.ws_requests(), 1);

    let response = server
        .post_json("/v1/comfy/cloud", &json!({"pod_url": "not a url"}))
        .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "Invalid pod_url: not a url"})
    );
}

// ---------------------------------------------------------------------------
// POST /v1/comfy/cloud — create
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_rejects_missing_and_unknown_gpu_with_available_gpus() {
    let spawners = SpawnerRegistry::new([
        (
            "4090".to_string(),
            vec![("lancer".to_string(), "http://127.0.0.1:1/spawn".to_string())],
        ),
        (
            "6000".to_string(),
            vec![("backup".to_string(), "http://127.0.0.1:1/spawn".to_string())],
        ),
    ]);
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners,
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let server = start_cloud(registry).await;

    let response = server.post_json("/v1/comfy/cloud", &json!({})).await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "error": "Missing gpu — specify which GPU to spawn the pod on",
            "available_gpus": ["4090", "6000"],
        })
    );

    let response = server
        .post_json("/v1/comfy/cloud", &json!({"gpu": "9999"}))
        .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "error": "Unknown gpu: 9999",
            "available_gpus": ["4090", "6000"],
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_reports_503_with_every_attempt_in_order() {
    let fake = FakePod::start().await;
    let spawners = gpu_chain(
        "4090",
        &[
            ("lancer", fake.url("spawn-fail")),
            ("backup", fake.url("spawn-fail")),
        ],
    );
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners,
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let server = start_cloud(registry.clone()).await;

    let response = server
        .post_json("/v1/comfy/cloud", &json!({"gpu": "4090"}))
        .await;
    assert_eq!(response.status(), 503);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "error": "No server available to spawn gpu=4090 — every spawner failed",
            "attempts": [
                {"server": "lancer", "error": "Spawner returned HTTP 503 (expected 302 redirect)"},
                {"server": "backup", "error": "Spawner returned HTTP 503 (expected 302 redirect)"},
            ],
        })
    );
    assert_eq!(
        fake.spawn_requests(),
        vec!["/spawn-fail".to_string(), "/spawn-fail".to_string()]
    );
    assert!(registry.list().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_falls_through_to_the_second_spawner_and_reports_health() {
    let fake = FakePod::start().await;
    fake.set_spawn_location(Some(fake.pod_url()));
    fake.set_health(200, 200, Some(json!({"devices": []})));
    let spawners = gpu_chain(
        "4090",
        &[
            ("lancer", fake.url("spawn-fail")),
            ("backup", fake.url("spawn-ok")),
        ],
    );
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners,
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let server = start_cloud(registry.clone()).await;

    let response = server
        .post_json("/v1/comfy/cloud", &json!({"gpu": "4090", "name": "named"}))
        .await;
    assert_eq!(response.status(), 200);
    let body = response.json::<Value>().await.unwrap();
    assert_eq!(
        body,
        json!({
            "pod_url": fake.pod_url(),
            "gpu": "4090",
            "spawner": "backup",
            "health": {
                "healthy": true,
                "checked": {"http_ok": true, "websocket": true},
                "system_stats": {"devices": []},
            },
            "models_dir": "",
            "models": {},
        })
    );
    assert_eq!(
        fake.spawn_requests(),
        vec![
            "/spawn-fail?name=named".to_string(),
            "/spawn-ok?name=named".to_string()
        ]
    );
    assert_eq!(fake.ws_requests(), 1);
    let pods = registry.list();
    assert_eq!(pods.len(), 1);
    assert_eq!(pods[0].pod_url, fake.pod_url());
    assert_eq!(pods[0].gpu.as_deref(), Some("4090"));
    assert_eq!(pods[0].name.as_deref(), Some("named"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn create_socket_refusal_is_502_and_registers_nothing() {
    let fake = FakePod::start().await;
    fake.set_refuse_ws(true);
    fake.set_spawn_location(Some(fake.pod_url()));
    let spawners = gpu_chain("4090", &[("lancer", fake.url("spawn-ok"))]);
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners,
        timings: CloudTimings::production_defaults()
            .with_connect(250, 20)
            .with_idle_timeout(-1)
            .with_health_probe_timeout(500),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let server = start_cloud(registry.clone()).await;

    let response = server
        .post_json("/v1/comfy/cloud", &json!({"gpu": "4090"}))
        .await;
    assert_eq!(response.status(), 502);
    let body = response.json::<Value>().await.unwrap();
    let text = body["error"].as_str().expect("error is a string");
    assert!(
        text.starts_with("Spawned pod refused the direct ComfyUI websocket: "),
        "unexpected copy: {text}"
    );
    assert!(text.contains("503"), "unexpected handshake error: {text}");
    assert!(registry.list().is_empty());
}

// ---------------------------------------------------------------------------
// POST /v1/comfy/cloud/prompt — validation + direct streaming
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn list_reports_the_authoritative_queue_in_insertion_order() {
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "q1", "number": 1, "node_errors": {}}),
    });
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "q2", "number": 2, "node_errors": {}}),
    });
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    // Two open direct streams: the pod queue must show both accepted prompts
    // in ack order with the server-tracked timestamps.
    let _first = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    let _second = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;

    let response = server.get("/v1/comfy/cloud").await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "available_gpus": [],
            "pods": [{
                "pod_url": fake.pod_url(),
                "client_id": connection.client_id(),
                "active": true,
                "prompts": 2,
                "queue": [
                    {
                        "prompt_id": "q1",
                        "number": 1,
                        "status": "queued",
                        "queuedAt": now_iso(),
                        "startedAt": null,
                    },
                    {
                        "prompt_id": "q2",
                        "number": 2,
                        "status": "queued",
                        "queuedAt": now_iso(),
                        "startedAt": null,
                    },
                ],
                "connectedAt": now_iso(),
            }],
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn prompt_common_validation_and_unknown_pod_copy() {
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let server = start_cloud(registry).await;

    let response = server.post_json("/v1/comfy/cloud/prompt", &json!({})).await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "pod_url is required"})
    );

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": "http://127.0.0.1:9/"}),
        )
        .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "prompt object is required"})
    );

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": "nope", "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "Invalid pod_url: nope"})
    );

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": "http://127.0.0.1:9/", "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 502);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "error": "Pod is not connected — no active websocket for http://127.0.0.1:9/ \
                      (spawn or verify it via POST /v1/comfy/cloud first)",
        })
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_stream_is_exact_ndjson_with_chunk_reassembly_and_prompt_done() {
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "p1", "number": 2, "node_errors": {}}),
    });
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 200);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/x-ndjson"
    );
    assert_eq!(response.headers().get("cache-control").unwrap(), "no-cache");
    assert_eq!(response.headers().get("connection").unwrap(), "keep-alive");
    assert_eq!(
        response
            .headers()
            .get("access-control-allow-origin")
            .unwrap(),
        "*"
    );

    fake.send_text(json!({
        "type": "status",
        "data": {"status": {"queue_running": [], "queue_pending": []}, "sid": "abc"},
    }));
    fake.send_text(json!({
        "type": "progress",
        "data": {"value": 1, "max": 20, "prompt_id": "p1", "node": "3"},
    }));
    fake.send_text(json!({
        "type": "server_client_data_chunk",
        "data": {
            "transfer_id": "t1",
            "filename": "out.png",
            "format": "png",
            "chunk_index": 0,
            "total_chunks": 2,
            "data": "QUJD",
            "prompt_id": "p1",
        },
    }));
    fake.send_text(json!({
        "type": "server_client_data_chunk",
        "data": {
            "transfer_id": "t1",
            "filename": "out.png",
            "format": "png",
            "chunk_index": 1,
            "total_chunks": 2,
            "data": "REVG",
            "prompt_id": "p1",
        },
    }));
    fake.send_text(json!({
        "type": "execution_success",
        "data": {"prompt_id": "p1"},
    }));

    let text = response.text().await.unwrap();
    assert_eq!(
        text,
        concat!(
            "{\"type\":\"prompt_queued\",\"data\":{\"prompt_id\":\"p1\",\"number\":2,\"node_errors\":{}}}\n",
            "{\"type\":\"status\",\"data\":{\"status\":{\"queue_running\":[],\"queue_pending\":[]},\"sid\":\"abc\"}}\n",
            "{\"type\":\"progress\",\"data\":{\"value\":1,\"max\":20,\"prompt_id\":\"p1\",\"node\":\"3\"}}\n",
            "{\"type\":\"server_client_data\",\"data\":{\"files\":[{\"filename\":\"out.png\",\"data\":\"QUJDREVG\",\"format\":\"png\"}]}}\n",
            "{\"type\":\"execution_success\",\"data\":{\"prompt_id\":\"p1\"}}\n",
            "{\"type\":\"prompt_done\",\"data\":{}}\n",
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_stream_error_terminates_without_prompt_done() {
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "p2", "number": null, "node_errors": {}}),
    });
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 200);
    fake.send_text(json!({
        "type": "execution_error",
        "data": {"prompt_id": "p2", "exception_message": "boom"},
    }));
    let text = response.text().await.unwrap();
    assert_eq!(
        text,
        concat!(
            "{\"type\":\"prompt_queued\",\"data\":{\"prompt_id\":\"p2\",\"number\":null,\"node_errors\":{}}}\n",
            "{\"type\":\"execution_error\",\"data\":{\"prompt_id\":\"p2\",\"exception_message\":\"boom\"}}\n",
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_stream_null_node_errors_echo_the_empty_object() {
    // T21 parity: TS builds the envelope with `ack.node_errors ?? {}`, so an
    // explicit JSON null (never sent by a real ComfyUI) must still be `{}` in
    // prompt_queued, and the prompt is tracked normally.
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "p-null", "number": null, "node_errors": null}),
    });
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 200);
    fake.send_text(json!({
        "type": "execution_success",
        "data": {"prompt_id": "p-null"},
    }));
    let text = response.text().await.unwrap();
    assert_eq!(
        text,
        concat!(
            "{\"type\":\"prompt_queued\",\"data\":{\"prompt_id\":\"p-null\",\"number\":null,\"node_errors\":{}}}\n",
            "{\"type\":\"execution_success\",\"data\":{\"prompt_id\":\"p-null\"}}\n",
            "{\"type\":\"prompt_done\",\"data\":{}}\n",
        )
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_stream_ack_node_errors_release_and_emit_execution_error() {
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({
            "prompt_id": "bad-1",
            "number": null,
            "node_errors": {"3": "value not in list"},
        }),
    });
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 200);
    let text = response.text().await.unwrap();
    let expected = format!(
        "{}\n{}\n",
        serde_json::to_string(&json!({
            "type": "prompt_queued",
            "data": {
                "prompt_id": "bad-1",
                "number": null,
                "node_errors": {"3": "value not in list"},
            },
        }))
        .unwrap(),
        serde_json::to_string(&json!({
            "type": "execution_error",
            "data": {
                "prompt_id": "bad-1",
                "error": "Prompt validation failed: {\"3\":\"value not in list\"}",
                "node_errors": {"3": "value not in list"},
            },
        }))
        .unwrap(),
    );
    assert_eq!(text, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn direct_stream_relays_upstream_rejection_and_transport_failure() {
    let fake = FakePod::start().await;
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    fake.push_prompt_reply(FakeReply::Json {
        status: 400,
        body: json!({"error": "bad prompt", "node_errors": {"3": "x"}}),
    });
    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "bad prompt", "node_errors": {"3": "x"}})
    );

    fake.push_prompt_reply(FakeReply::Text {
        status: 422,
        body: "nope".to_string(),
    });
    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": fake.pod_url(), "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 422);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "Pod returned HTTP 422"})
    );

    // A vanished pod is the direct-mode transport failure: 502 with the
    // historical prefix.
    let dead = FakePod::start().await;
    let dead_registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _dead_connection = connect_pod(&dead_registry, &dead).await;
    let dead_server = start_cloud(dead_registry).await;
    let dead_url = dead.pod_url();
    dead.stop();
    let response = dead_server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({"pod_url": dead_url, "prompt": api_prompt()}),
        )
        .await;
    assert_eq!(response.status(), 502);
    let body = response.json::<Value>().await.unwrap();
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .starts_with("Failed to reach pod: "),
        "unexpected copy: {body}"
    );
}

// ---------------------------------------------------------------------------
// POST /v1/comfy/cloud/prompt — server-side processing (202 + real tracker)
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_side_prompt_answers_202_then_tracks_terminal_state_log_and_asset() {
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({"prompt_id": "server-p1", "number": 3, "node_errors": {}}),
    });
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    let workflow_id = "wf-cloud";
    let generation_id = "gen-cloud";
    seed_workflow(server.root.path(), workflow_id, &api_prompt());
    seed_generation(
        server.root.path(),
        workflow_id,
        generation_id,
        &api_prompt(),
    );

    let response = server
        .post_json_with_auth(
            "/v1/comfy/cloud/prompt",
            &json!({
                "pod_url": fake.pod_url(),
                "prompt": api_prompt(),
                "workflow_id": workflow_id,
                "generation_id": generation_id,
                "client_id": "ignored-compat-id",
                "extra_data": {"caller": "value"},
                "front": true,
                "number": 9,
            }),
            "Bearer cloud-token",
        )
        .await;
    assert_eq!(response.status(), 202);
    let client_id = fake.ws_client_ids()[0].clone();
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "accepted": true,
            "workflow_id": workflow_id,
            "generation_id": generation_id,
            "client_id": client_id,
            "prompt_id": "server-p1",
        })
    );

    // The submission used the shared socket client id, forwarded Authorization
    // and the caller's EXACT extra_data (no ids injected by this endpoint).
    let captured = fake.prompt_requests();
    assert_eq!(captured.len(), 1);
    assert_eq!(
        captured[0].authorization.as_deref(),
        Some("Bearer cloud-token")
    );
    assert_eq!(
        captured[0].body,
        json!({
            "prompt": api_prompt(),
            "extra_data": {"caller": "value"},
            "front": true,
            "number": 9,
            "client_id": client_id,
        })
    );

    // Wait for the accepted state, then drive the real tracker.
    let root = server.root.path().to_path_buf();
    wait_until_async(|| {
        let root = root.clone();
        async move {
            let record = read_generation(&root, workflow_id, generation_id);
            record["phase"] == "running"
        }
    })
    .await;

    fake.send_text(json!({
        "type": "executed",
        "data": {
            "node": "9",
            "output": {
                "images": [{
                    "filename": "out.png",
                    "subfolder": "",
                    "type": "output",
                }],
            },
            "prompt_id": "server-p1",
        },
    }));
    fake.send_text(json!({
        "type": "execution_success",
        "data": {"prompt_id": "server-p1"},
    }));

    wait_until_async(|| {
        let root = root.clone();
        async move { read_generation(&root, workflow_id, generation_id)["status"] == "completed" }
    })
    .await;

    assert_eq!(
        read_generation(server.root.path(), workflow_id, generation_id),
        json!({
            "id": generation_id,
            "status": "completed",
            "createdDate": now_iso(),
            "completedDate": now_iso(),
            "generatedTime": "0.0s",
            "error": null,
            "prompt": api_prompt(),
            "result": [{
                "type": "image",
                "url": "file:0.png",
                "mimeType": "image/png",
                "size": 70,
                "nodeId": "9",
            }],
            "runRequested": true,
            "phase": "completed",
            "podUrl": fake.pod_url(),
            "promptId": "server-p1",
            "startedDate": now_iso(),
            "attempts": 1,
        })
    );

    let paths = server
        .store
        .generation_paths(workflow_id, generation_id)
        .expect("valid generation paths");
    let asset = std::fs::read(paths.assets.join("0.png")).expect("asset was written");
    assert_eq!(asset, BASE64.decode(TINY_PNG_BASE64).unwrap());
    // The tracker forwarded the request's Authorization to `/view` - the
    // observable proof that `StartedGeneration.authorization` carried through
    // the submission boundary.
    assert_eq!(
        fake.view_requests(),
        vec![(
            "/view?filename=out.png&subfolder=&type=output".to_string(),
            Some("Bearer cloud-token".to_string())
        )]
    );

    let log = read_log(server.root.path(), workflow_id, generation_id);
    let started = format!(
        "[{}] Generation started — submitting to {} (ComfyUI shared websocket, client_id: {}, prompt_id: server-p1)",
        now_iso(),
        fake.pod_url(),
        client_id,
    );
    assert!(log.contains(&started), "missing start line in: {log}");
    assert!(
        log.contains(&format!(
            "[{}] Captured executed output 'out.png' from node 9 (image/png, 70 bytes)",
            now_iso()
        )),
        "missing capture line in: {log}"
    );
    assert!(
        log.contains(&format!(
            "[{}] Generation COMPLETED in 0.0s — 2 event(s), 1 result(s)",
            now_iso()
        )),
        "missing terminal line in: {log}"
    );
}

/// A 2xx ack with nonempty `node_errors` is the server-side equivalent of the
/// `/run` validation failure: 202 accepted, then the real tracker persists the
/// failure without a subscription/queue entry. GET /v1/comfy/cloud must report
/// prompts 0 (pending count released, no queue entry).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_side_prompt_node_errors_fails_the_generation_and_keeps_prompts_at_zero() {
    let fake = FakePod::start().await;
    let node_errors = json!({"5": {"errors": ["bad widget"]}});
    fake.push_prompt_reply(FakeReply::Json {
        status: 200,
        body: json!({
            "prompt_id": "bad-cloud",
            "number": 6,
            "node_errors": node_errors.clone(),
        }),
    });
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    let workflow_id = "wf-node-errors";
    let generation_id = "gen-node-errors";
    seed_workflow(server.root.path(), workflow_id, &api_prompt());
    seed_generation(
        server.root.path(),
        workflow_id,
        generation_id,
        &api_prompt(),
    );

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({
                "pod_url": fake.pod_url(),
                "prompt": api_prompt(),
                "workflow_id": workflow_id,
                "generation_id": generation_id,
            }),
        )
        .await;
    assert_eq!(response.status(), 202);
    let client_id = fake.ws_client_ids()[0].clone();
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({
            "accepted": true,
            "workflow_id": workflow_id,
            "generation_id": generation_id,
            "client_id": client_id,
            "prompt_id": "bad-cloud",
        })
    );

    let root = server.root.path().to_path_buf();
    wait_until_async(|| {
        let root = root.clone();
        async move { read_generation(&root, workflow_id, generation_id)["status"] == "failed" }
    })
    .await;
    assert_eq!(
        read_generation(server.root.path(), workflow_id, generation_id),
        json!({
            "id": generation_id,
            "status": "failed",
            "createdDate": now_iso(),
            "completedDate": now_iso(),
            "generatedTime": "0.0s",
            "error": "Prompt validation failed: {\"5\":{\"errors\":[\"bad widget\"]}}",
            "prompt": api_prompt(),
            "result": [],
            "runRequested": true,
            "phase": "failed",
            "podUrl": fake.pod_url(),
            "promptId": "bad-cloud",
            "startedDate": now_iso(),
            "attempts": 1,
        })
    );

    // GET /v1/comfy/cloud: the accepted-but-rejected prompt left no count.
    let snapshot = server.get("/v1/comfy/cloud").await;
    assert_eq!(snapshot.status(), 200);
    let body = snapshot.json::<Value>().await.unwrap();
    assert_eq!(body["pods"][0]["prompts"], 0);
    assert_eq!(body["pods"][0]["queue"], json!([]));
    let live = connection.snapshot().expect("pod still held");
    assert_eq!(live.prompts, 0);
    assert!(live.queue.is_empty());
}

/// The registrar gate shared by workflow endpoints applies to cloud bodies:
/// a body without a JSON content type is `{}`, so `pod_url` is absent and the
/// historical missing-GPU create-mode error wins over any JSON interpretation.
#[tokio::test]
async fn cloud_body_is_only_parsed_for_json_content_types() {
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let server = start_cloud(registry).await;

    let text = server
        .client
        .post(server.url("/v1/comfy/cloud"))
        .header("content-type", "text/plain")
        .body(r#"{"pod_url":"not a url"}"#)
        .send()
        .await
        .expect("text/plain request reaches the server");
    assert_eq!(text.status(), 400);
    assert_eq!(
        text.json::<Value>().await.unwrap(),
        json!({
            "error": "Missing gpu — specify which GPU to spawn the pod on",
            "available_gpus": [],
        })
    );

    // Positive control: the SAME bytes with application/json are parsed.
    let json_response = server
        .post_json("/v1/comfy/cloud", &json!({"pod_url": "not a url"}))
        .await;
    assert_eq!(json_response.status(), 400);
    assert_eq!(
        json_response.json::<Value>().await.unwrap(),
        json!({"error": "Invalid pod_url: not a url"})
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_side_prompt_relays_a_pod_rejection_and_fails_the_generation() {
    let fake = FakePod::start().await;
    fake.push_prompt_reply(FakeReply::Json {
        status: 400,
        body: json!({"error": "Prompt has no outputs", "node_errors": {}}),
    });
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    let workflow_id = "wf-reject";
    let generation_id = "gen-reject";
    seed_workflow(server.root.path(), workflow_id, &api_prompt());
    seed_generation(
        server.root.path(),
        workflow_id,
        generation_id,
        &api_prompt(),
    );

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({
                "pod_url": fake.pod_url(),
                "prompt": api_prompt(),
                "workflow_id": workflow_id,
                "generation_id": generation_id,
            }),
        )
        .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "Prompt has no outputs", "node_errors": {}})
    );
    let record = read_generation(server.root.path(), workflow_id, generation_id);
    assert_eq!(record["status"], "failed");
    assert_eq!(record["phase"], "failed");
    assert_eq!(record["error"], "Prompt has no outputs");
    assert_eq!(record["attempts"], 1);
}

/// T18A fidelity: a typed `RunError` from the shared submission path must keep
/// its status/body. Conversion failures are 500 `{error}` values here; the old
/// handler flattened every non-502 into the generic `Internal Server Error`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn server_side_prompt_preserves_typed_non_502_run_errors() {
    let fake = FakePod::start().await;
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let _connection = connect_pod(&registry, &fake).await;
    let server = start_cloud(registry).await;

    let response = server
        .post_json(
            "/v1/comfy/cloud/prompt",
            &json!({
                "pod_url": fake.pod_url(),
                "prompt": {"nodes": [null]},
                "workflow_id": "wf-conversion",
                "generation_id": "gen-conversion",
            }),
        )
        .await;
    assert_eq!(response.status(), 500);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "invalid ComfyUI workflow: nodes[0] is not an object"})
    );
    // The conversion failure happened BEFORE any POST /prompt left the server.
    assert!(fake.prompt_requests().is_empty());
}

/// The missing-project-root misconfiguration is a 500 `{error}` body, not the
/// global generic 500. It is produced before any pod/registry access, so a
/// direct handler call with an empty storage root pins it exactly.
#[tokio::test]
async fn server_side_prompt_missing_project_root_keeps_the_configuration_copy() {
    let store = Arc::new(ComfyStore::new(""));
    let registry = PodRegistry::with_options(typecrate_comfy::cloud::PodRegistryOptions {
        spawners: empty_spawners(),
        timings: fast_timings(),
        spawner_url_override: None,
        connector: None,
        clock: Some(cloud_clock()),
    });
    let service = RunService::new(store, registry);
    let body = serde_json::to_vec(&json!({
        "pod_url": "http://127.0.0.1:1/",
        "prompt": {},
        "workflow_id": "wf-root",
        "generation_id": "gen-root",
    }))
    .expect("body serializes");
    let request = Request::builder()
        .method("POST")
        .uri("/v1/comfy/cloud/prompt")
        .header("content-type", "application/json")
        .body(Body::from(body))
        .expect("request builds");
    let response = handle_cloud_prompt(State(service), request).await;
    assert_eq!(response.status(), 500);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body readable");
    assert_eq!(
        serde_json::from_slice::<Value>(&bytes).expect("JSON body"),
        json!({"error": "Server misconfigured: missing project root"})
    );
}
