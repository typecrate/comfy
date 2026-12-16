//! Production composition tests: the real `server::bind`/`serve` path with all
//! three listeners on ephemeral ports, the exact 307 tier composed from the
//! RESOLVED worker ports, one shared store/registry/run service across them, the
//! `/run` gateway route and a full dashboard-shaped request flow through an
//! ordinary redirect-following `reqwest` client.
//!
//! Everything is real: `server::Runtime` builds the production
//! `ComfyStore`/`PodRegistry`/`RunService` (with the native tracker), the
//! production routers are served by `transport::BoundListeners`, and requests
//! cross real loopback sockets. Only the injected timing/clock/client options
//! differ from production so assertions are exact:
//!   * a `FixedClock` pinned to local 2026-08-06 12:34:56 makes every id and
//!     timestamp deterministic (the workflow id is `20260806-123456`);
//!   * fast `CloudTimings` keep the background placement failure immediate
//!     (there is no pod in these tests);
//!   * a `no_proxy` reqwest client removes proxy-environment dependence.
//!
//! Scratch roots live under `<repo>/Temp/typecrate-comfy-t16/` (the repository
//! scratch rule; never OS temp), keyed by pid + a process counter, and are
//! deleted on drop. No external network, secret or signed-in cloud is used.

mod server_composition_support;

use server_composition_support::{
    BASE64, RunningServer, asset_bytes, document, fixed_iso, following_client, header,
    no_redirect_client, wait_for_generation_failure, wait_for_run_release, workflow_meta,
};

use std::sync::Arc;

use base64::Engine as _;
use serde_json::{Value, json};

/// The pinned workflow id (local `YYYYMMDD-HHMMSS` at the fixed instant).
const WORKFLOW_ID: &str = "20260806-123456";
/// The pinned run-generation id: `<sanitized workflow name>_<timestamp>` for a
/// run without an explicit name (T11's pre-uplift dashboard shape).
const RUN_GENERATION_ID: &str = "Composition_flow_06123456";

/// Gateway 307 -> workflows worker for the collection route; item / media /
/// preference routes stay local; cloud hops to the cloud worker; `/run` exists
/// on the gateway and a no-pod run answers 202 then persists its failure.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gateway_workers_share_one_runtime_and_the_exact_redirect_tier() {
    let server = RunningServer::start("wiring").await;
    let gateway = no_redirect_client();
    let follow = following_client();

    // -----------------------------------------------------------------
    // Collection route: exact 307 (method + query preserved) to the worker.
    // -----------------------------------------------------------------
    let collection = server.url(server.gateway, "/v1/comfy/workflows?q=composition&limit=5");
    let redirect = gateway.get(&collection).send().await.unwrap();
    assert_eq!(redirect.status().as_u16(), 307);
    assert_eq!(
        header(&redirect, "location"),
        format!(
            "http://{}/v1/comfy/workflows?q=composition&limit=5",
            server.workflows
        )
    );
    // The browser policy is on the 307 hop itself (T12 wraps every listener).
    assert_eq!(header(&redirect, "access-control-allow-origin"), "*");
    assert_eq!(header(&redirect, "access-control-expose-headers"), "*");
    assert_eq!(
        header(&redirect, "access-control-allow-private-network"),
        "true"
    );
    assert_eq!(
        redirect.headers().get("access-control-allow-credentials"),
        None
    );
    assert!(redirect.bytes().await.unwrap().is_empty());

    // -----------------------------------------------------------------
    // Create through the gateway like the dashboard: the 307 is followed and
    // the workflows worker writes into the SAME store the gateway reads.
    // -----------------------------------------------------------------
    let document = document();
    let expected_meta = workflow_meta("Composition flow", "shared by all listeners", WORKFLOW_ID);
    let created = follow
        .post(server.url(server.gateway, "/v1/comfy/workflows"))
        .json(&json!({
            "name": "Composition flow",
            "description": "shared by all listeners",
            "raw": document,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status().as_u16(), 200);
    let created = created.json::<Value>().await.unwrap();
    assert_eq!(created, json!({ "workflow": expected_meta }));

    // The collection worker is the same store: it already lists the create.
    let worker_list = gateway
        .get(server.url(server.workflows, "/v1/comfy/workflows"))
        .send()
        .await
        .unwrap();
    assert_eq!(worker_list.status().as_u16(), 200);
    assert_eq!(
        worker_list.json::<Value>().await.unwrap(),
        json!({ "workflows": [expected_meta] })
    );

    // -----------------------------------------------------------------
    // Item route: served locally by the gateway (no Location) and it is the
    // same document the worker collected.
    // -----------------------------------------------------------------
    let item_url = server.url(
        server.gateway,
        &format!("/v1/comfy/workflows/{WORKFLOW_ID}"),
    );
    let item = gateway.get(&item_url).send().await.unwrap();
    assert_eq!(item.status().as_u16(), 200);
    assert!(item.headers().get("location").is_none());
    let mut detail = expected_meta.clone();
    detail
        .as_object_mut()
        .unwrap()
        .insert("raw".to_string(), document.clone());
    assert_eq!(
        item.json::<Value>().await.unwrap(),
        json!({ "workflow": detail })
    );

    // The collection worker does NOT own the item route: the gateway keeps it.
    let worker_item = gateway
        .get(server.url(
            server.workflows,
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}"),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(worker_item.status().as_u16(), 404);

    // -----------------------------------------------------------------
    // Preferences and media stay on the gateway (never redirected).
    // -----------------------------------------------------------------
    let preferences_url = server.url(server.gateway, "/v1/preferences/variables?profile=default");
    let preferences = json!({"theme": {"current": "dark", "stable": "dark"}});
    let put = gateway
        .put(&preferences_url)
        .json(&preferences)
        .send()
        .await
        .unwrap();
    assert_eq!(put.status().as_u16(), 200);
    assert!(put.headers().get("location").is_none());
    assert_eq!(put.json::<Value>().await.unwrap(), preferences);
    let get = gateway.get(&preferences_url).send().await.unwrap();
    assert_eq!(get.status().as_u16(), 200);
    assert_eq!(get.json::<Value>().await.unwrap(), preferences);

    let media_url = server.url(
        server.gateway,
        "/v1/comfy/media/comfy-workflows/missing/generation/none/0.png",
    );
    let media = gateway.get(&media_url).send().await.unwrap();
    assert_eq!(media.status().as_u16(), 404);
    assert!(media.headers().get("location").is_none());
    assert_eq!(header(&media, "content-type"), "text/plain; charset=UTF-8");
    assert_eq!(header(&media, "access-control-allow-origin"), "*");
    assert_eq!(header(&media, "access-control-expose-headers"), "*");
    assert_eq!(
        header(&media, "access-control-allow-private-network"),
        "true"
    );
    assert_eq!(
        media.headers().get("access-control-allow-credentials"),
        None
    );
    assert_eq!(media.text().await.unwrap(), "Not found");

    // -----------------------------------------------------------------
    // Cloud: both collection paths hop to the cloud worker, whose registry is
    // the runtime registry built from this test's vault (order preserved).
    // -----------------------------------------------------------------
    let cloud_redirect = gateway
        .get(server.url(server.gateway, "/v1/comfy/cloud"))
        .send()
        .await
        .unwrap();
    assert_eq!(cloud_redirect.status().as_u16(), 307);
    assert_eq!(
        header(&cloud_redirect, "location"),
        format!("http://{}/v1/comfy/cloud", server.cloud)
    );

    let prompt_redirect = gateway
        .post(server.url(server.gateway, "/v1/comfy/cloud/prompt"))
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_eq!(prompt_redirect.status().as_u16(), 307);
    assert_eq!(
        header(&prompt_redirect, "location"),
        format!("http://{}/v1/comfy/cloud/prompt", server.cloud)
    );

    let cloud_snapshot = json!({
        "available_gpus": ["TestGPU", "SecondGPU"],
        "pods": [],
    });
    let direct_cloud = gateway
        .get(server.url(server.cloud, "/v1/comfy/cloud"))
        .send()
        .await
        .unwrap();
    assert_eq!(direct_cloud.status().as_u16(), 200);
    // The worker carries the browser policy too.
    assert_eq!(header(&direct_cloud, "access-control-allow-origin"), "*");
    assert_eq!(header(&direct_cloud, "access-control-expose-headers"), "*");
    assert_eq!(
        header(&direct_cloud, "access-control-allow-private-network"),
        "true"
    );
    assert_eq!(
        direct_cloud
            .headers()
            .get("access-control-allow-credentials"),
        None
    );
    assert_eq!(direct_cloud.json::<Value>().await.unwrap(), cloud_snapshot);

    // The gateway hop lands on exactly that same registry.
    let hopped_cloud = follow
        .get(server.url(server.gateway, "/v1/comfy/cloud"))
        .send()
        .await
        .unwrap();
    assert_eq!(hopped_cloud.status().as_u16(), 200);
    assert_eq!(hopped_cloud.json::<Value>().await.unwrap(), cloud_snapshot);

    // -----------------------------------------------------------------
    // /run exists on the gateway and the run service holds the SAME registry
    // as the cloud worker: the synchronous `new`-without-GPU rejection lists
    // exactly the cloud listener's GPU keys.
    // -----------------------------------------------------------------
    let run_url = server.url(
        server.gateway,
        &format!("/v1/comfy/workflows/{WORKFLOW_ID}/run"),
    );
    let missing_gpu = gateway
        .post(&run_url)
        .json(&json!({"placement": "new"}))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_gpu.status().as_u16(), 400);
    assert_eq!(
        missing_gpu.json::<Value>().await.unwrap(),
        json!({
            "error": "Missing gpu — specify which GPU to spawn the pod on",
            "available_gpus": ["TestGPU", "SecondGPU"],
        })
    );

    // -----------------------------------------------------------------
    // With no pod and no gpu, placement is accepted (202) and fails in the
    // BACKGROUND; the durable record and log are written through the shared
    // store, then the active run is released.
    // -----------------------------------------------------------------
    let run = gateway
        .post(&run_url)
        .json(&json!({"placement": "auto"}))
        .send()
        .await
        .unwrap();
    assert_eq!(run.status().as_u16(), 202);
    assert_eq!(
        run.json::<Value>().await.unwrap(),
        json!({
            "generation": {
                "id": RUN_GENERATION_ID,
                "status": "pending",
                "createdDate": fixed_iso(),
                "completedDate": null,
                "generatedTime": null,
                "error": null,
                "prompt": document,
                "result": [],
                "runRequested": true,
                "phase": "preparing",
            }
        })
    );

    let failure_message = "No ready pod available — supply a gpu for placement 'auto' to spawn one, or use an explicit podUrl";
    let generation_url = server.url(
        server.gateway,
        &format!("/v1/comfy/workflows/{WORKFLOW_ID}/generate/{RUN_GENERATION_ID}"),
    );

    // Wait for the background job to finish (it persists its terminal state
    // BEFORE releasing the registration) before the healing GET. The GET's
    // reconciliation re-reads the record under the per-generation lock and
    // serves an already-terminal state unchanged, so observing the release
    // here makes the following assertion race-free; the old pre-T16 warning
    // about the reconcile-vs-unregister race no longer applies.
    wait_for_run_release(server.service(), WORKFLOW_ID, RUN_GENERATION_ID).await;
    let failed = wait_for_generation_failure(&gateway, &generation_url).await;
    assert_eq!(
        failed,
        json!({
            "generation": {
                "id": RUN_GENERATION_ID,
                "status": "failed",
                "createdDate": fixed_iso(),
                "completedDate": fixed_iso(),
                "generatedTime": null,
                "error": failure_message,
                "prompt": document,
                "result": [],
                "runRequested": true,
                "phase": "failed",
            }
        })
    );

    // The background task wrote the origin's event trail through the same
    // store the gateway reads.
    let log = gateway
        .get(server.url(
            server.gateway,
            &format!("/v1/comfy/workflows/{WORKFLOW_ID}/generate/{RUN_GENERATION_ID}/log"),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(log.status().as_u16(), 200);
    assert_eq!(
        log.json::<Value>().await.unwrap(),
        json!({
            "log": format!(
                "[{}] Generation FAILED at submission: {failure_message}\n",
                fixed_iso()
            )
        })
    );

    // One store and one run service: the service reads through this exact Arc.
    assert!(Arc::ptr_eq(server.store(), server.service().store()));
    assert!(
        !server
            .service()
            .is_run_active(WORKFLOW_ID, RUN_GENERATION_ID)
    );

    server.stop().await;
}

/// The dashboard's ordinary workflow/generation/media flow, driven entirely
/// through the gateway with a redirect-following client exactly like a browser:
/// create -> list -> detail -> patch -> snapshot generation -> result asset
/// PUT -> result redirect -> media range -> delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dashboard_flow_through_the_gateway_end_to_end() {
    let server = RunningServer::start("dashboard").await;
    let client = following_client();
    let gateway = |path: String| server.url(server.gateway, &path);

    // Create (307 is followed by the client) and read the exact meta back.
    let document = document();
    let meta = workflow_meta("Dashboard flow", "end-to-end composition", WORKFLOW_ID);
    let created = client
        .post(gateway("/v1/comfy/workflows".to_string()))
        .json(&json!({
            "name": "Dashboard flow",
            "description": "end-to-end composition",
            "raw": document,
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status().as_u16(), 200);
    assert_eq!(
        created.json::<Value>().await.unwrap(),
        json!({ "workflow": meta })
    );

    // List.
    let list = client
        .get(gateway("/v1/comfy/workflows".to_string()))
        .send()
        .await
        .unwrap();
    assert_eq!(list.status().as_u16(), 200);
    assert_eq!(
        list.json::<Value>().await.unwrap(),
        json!({ "workflows": [meta] })
    );

    // Detail.
    let mut detail = meta.clone();
    detail
        .as_object_mut()
        .unwrap()
        .insert("raw".to_string(), document.clone());
    let get = client
        .get(gateway(format!("/v1/comfy/workflows/{WORKFLOW_ID}")))
        .send()
        .await
        .unwrap();
    assert_eq!(get.status().as_u16(), 200);
    assert_eq!(
        get.json::<Value>().await.unwrap(),
        json!({ "workflow": detail })
    );

    // Patch: the name changes, the document and the derived fields do not. A
    // patch response is the full Workflow record (meta + raw), like GET.
    let mut patched = workflow_meta("Dashboard flow v2", "end-to-end composition", WORKFLOW_ID);
    patched
        .as_object_mut()
        .unwrap()
        .insert("raw".to_string(), document.clone());
    let patch = client
        .patch(gateway(format!("/v1/comfy/workflows/{WORKFLOW_ID}")))
        .json(&json!({"name": "Dashboard flow v2"}))
        .send()
        .await
        .unwrap();
    assert_eq!(patch.status().as_u16(), 200);
    assert_eq!(
        patch.json::<Value>().await.unwrap(),
        json!({ "workflow": patched })
    );

    // Chat history: the gateway serves the per-chatbox dialog itself (these
    // paths are not part of the 307 tier), and the saved array survives a
    // re-read - the dashboard rebuilds its revision dropdown from the
    // assistant entries.
    let chat_dialogue = json!([
        {"role": "user", "content": "draw a dog"},
        {"role": "assistant", "content": "dog v1"},
        {"role": "assistant", "content": "dog v2"},
    ]);
    let chat_url = format!("/v1/comfy/workflows/{WORKFLOW_ID}/chat/17:9");
    let chat_put = client
        .put(gateway(chat_url.clone()))
        .json(&json!({"messages": chat_dialogue}))
        .send()
        .await
        .unwrap();
    assert_eq!(chat_put.status().as_u16(), 200);
    assert_eq!(
        chat_put.json::<Value>().await.unwrap(),
        json!({
            "chatboxKey": "17:9",
            "messages": chat_dialogue,
            "updatedDate": fixed_iso(),
        })
    );
    let chat_get = no_redirect_client()
        .get(gateway(chat_url))
        .send()
        .await
        .unwrap();
    // Served locally by the gateway: a 200, never a Location-bearing 307.
    assert_eq!(chat_get.status().as_u16(), 200);
    assert!(chat_get.headers().get("location").is_none());
    assert_eq!(header(&chat_get, "access-control-expose-headers"), "*");
    assert_eq!(
        chat_get.json::<Value>().await.unwrap(),
        json!({
            "chatboxKey": "17:9",
            "messages": chat_dialogue,
            "updatedDate": fixed_iso(),
        })
    );

    // Snapshot generation: no runRequested/phase on a dashboard snapshot.
    let snapshot = json!({
        "id": "snapshot-1",
        "status": "pending",
        "createdDate": fixed_iso(),
        "completedDate": null,
        "generatedTime": null,
        "error": null,
        "prompt": document,
        "result": [],
    });
    let generation = client
        .post(gateway(format!(
            "/v1/comfy/workflows/{WORKFLOW_ID}/generate"
        )))
        .json(&json!({"name": "snapshot-1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(generation.status().as_u16(), 200);
    assert_eq!(
        generation.json::<Value>().await.unwrap(),
        json!({ "generation": snapshot })
    );

    // Result asset PUT: the inline `data:` payload is persisted as `file:0.png`
    // and the stored size/mime come from the decoded bytes, not the body.
    let asset = asset_bytes();
    let asset_len = asset.len();
    let put = client
        .put(gateway(format!(
            "/v1/comfy/workflows/{WORKFLOW_ID}/generate/snapshot-1"
        )))
        .json(&json!({
            "status": "completed",
            "completedDate": fixed_iso(),
            "generatedTime": "0.5s",
            "result": [{
                "type": "image",
                "url": format!("data:image/png;base64,{}", BASE64.encode(asset)),
                "mimeType": "image/png",
                "size": 999,
                "nodeId": "9",
            }],
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(put.status().as_u16(), 200);
    assert_eq!(
        put.json::<Value>().await.unwrap(),
        json!({
            "generation": {
                "id": "snapshot-1",
                "status": "completed",
                "createdDate": fixed_iso(),
                "completedDate": fixed_iso(),
                "generatedTime": "0.5s",
                "error": null,
                "prompt": document,
                "result": [{
                    "type": "image",
                    "url": "file:0.png",
                    "mimeType": "image/png",
                    "size": asset_len,
                    "nodeId": "9",
                }],
            }
        })
    );

    // Result endpoint: root-relative 302 to the media mount, never the bytes.
    let result_url = gateway(format!(
        "/v1/comfy/workflows/{WORKFLOW_ID}/generate/snapshot-1/result/0"
    ));
    let redirect = no_redirect_client().get(&result_url).send().await.unwrap();
    assert_eq!(redirect.status().as_u16(), 302);
    assert_eq!(
        header(&redirect, "location"),
        format!("/v1/comfy/media/comfy-workflows/{WORKFLOW_ID}/generation/snapshot-1/0.png")
    );
    assert_eq!(header(&redirect, "cache-control"), "private, max-age=3600");
    assert_eq!(header(&redirect, "access-control-allow-origin"), "*");
    assert_eq!(header(&redirect, "access-control-expose-headers"), "*");
    assert!(redirect.bytes().await.unwrap().is_empty());

    // The ordinary client follows that 302 to the media bytes.
    let downloaded = client.get(&result_url).send().await.unwrap();
    assert_eq!(downloaded.status().as_u16(), 200);
    assert_eq!(header(&downloaded, "content-type"), "image/png");
    // Expose `*` is what lets a browser read the media mount's non-safelisted
    // response headers (`Content-Range` below); `Content-Disposition` comes from
    // the generation-result path and is covered by the transport test.
    assert_eq!(header(&downloaded, "access-control-expose-headers"), "*");
    assert_eq!(downloaded.bytes().await.unwrap().as_ref(), asset);

    // Byte ranges are served by the media mount on the gateway.
    let media_url = gateway(format!(
        "/v1/comfy/media/comfy-workflows/{WORKFLOW_ID}/generation/snapshot-1/0.png"
    ));
    let range = client
        .get(&media_url)
        .header(reqwest::header::RANGE, "bytes=3-7")
        .send()
        .await
        .unwrap();
    assert_eq!(range.status().as_u16(), 206);
    assert_eq!(
        header(&range, "content-range"),
        format!("bytes 3-7/{asset_len}")
    );
    assert_eq!(header(&range, "content-length"), "5");
    assert_eq!(header(&range, "access-control-expose-headers"), "*");
    assert_eq!(
        range.headers().get("access-control-allow-credentials"),
        None
    );
    assert_eq!(range.bytes().await.unwrap().as_ref(), &asset[3..=7]);

    // Delete the generation, then the workflow; the asset disappears with it.
    let delete_generation = client
        .delete(gateway(format!(
            "/v1/comfy/workflows/{WORKFLOW_ID}/generate/snapshot-1"
        )))
        .send()
        .await
        .unwrap();
    assert_eq!(delete_generation.status().as_u16(), 200);
    assert_eq!(
        delete_generation.json::<Value>().await.unwrap(),
        json!({ "success": true, "id": "snapshot-1" })
    );
    let missing_asset = client.get(&media_url).send().await.unwrap();
    assert_eq!(missing_asset.status().as_u16(), 404);
    assert_eq!(header(&missing_asset, "access-control-expose-headers"), "*");

    let delete_workflow = client
        .delete(gateway(format!("/v1/comfy/workflows/{WORKFLOW_ID}")))
        .send()
        .await
        .unwrap();
    assert_eq!(delete_workflow.status().as_u16(), 200);
    assert_eq!(
        delete_workflow.json::<Value>().await.unwrap(),
        json!({ "success": true, "id": WORKFLOW_ID })
    );

    let missing_workflow = client
        .get(gateway(format!("/v1/comfy/workflows/{WORKFLOW_ID}")))
        .send()
        .await
        .unwrap();
    assert_eq!(missing_workflow.status().as_u16(), 404);
    assert_eq!(
        header(&missing_workflow, "access-control-expose-headers"),
        "*"
    );
    assert_eq!(
        missing_workflow
            .headers()
            .get("access-control-allow-credentials"),
        None
    );
    assert_eq!(
        missing_workflow.json::<Value>().await.unwrap(),
        json!({ "error": format!("Workflow '{WORKFLOW_ID}' not found") })
    );

    let empty = client
        .get(gateway("/v1/comfy/workflows".to_string()))
        .send()
        .await
        .unwrap();
    assert_eq!(
        empty.json::<Value>().await.unwrap(),
        json!({ "workflows": [] })
    );

    server.stop().await;
}

/// The Rust-only tag routes in the PRODUCTION composition: the gateway (9000,
/// `workflow_gateway_routes` + `/run` + the 307 tier) answers the per-result tag
/// PUT and the global tag search, while the workflows collection worker (9350)
/// does not own the root search route.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tag_routes_are_served_by_the_gateway_listener() {
    let server = RunningServer::start("tags-wiring").await;
    let client = no_redirect_client();
    let gateway = |path: String| server.url(server.gateway, &path);

    // Seed one completed generation directly under the runtime's shared data
    // root (the same store every listener uses), with an untagged image.
    let workflow_dir = server
        .store()
        .data_root()
        .join("comfy-workflows")
        .join(WORKFLOW_ID);
    std::fs::create_dir_all(workflow_dir.join("generation")).unwrap();
    std::fs::write(
        workflow_dir.join("workflow.json"),
        serde_json::to_vec_pretty(&document()).unwrap(),
    )
    .unwrap();
    std::fs::write(
        workflow_dir.join("meta.json"),
        serde_json::to_vec_pretty(&workflow_meta("Tag wiring", "tag routes", WORKFLOW_ID)).unwrap(),
    )
    .unwrap();
    let generation = json!({
        "id": "06123456",
        "status": "completed",
        "createdDate": fixed_iso(),
        "completedDate": fixed_iso(),
        "generatedTime": "0.1s",
        "error": null,
        "prompt": document(),
        "result": [
            {"type":"image","url":"file:0.png","mimeType":"image/png","size":3,"nodeId":"1"}
        ]
    });
    std::fs::write(
        workflow_dir.join("generation/06123456.json"),
        serde_json::to_vec_pretty(&generation).unwrap(),
    )
    .unwrap();

    // Untagged: the global search answers an empty exact body.
    let empty = client
        .get(gateway(
            "/v1/comfy/results/search?tags=portrait".to_string(),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(empty.status().as_u16(), 200);
    assert_eq!(
        empty.json::<Value>().await.unwrap(),
        json!({ "results": [] })
    );

    // Tag the image through the gateway.
    let put = client
        .put(gateway(format!(
            "/v1/comfy/workflows/{WORKFLOW_ID}/generate/06123456/result/0/tags"
        )))
        .json(&json!({ "tags": ["Portrait"] }))
        .send()
        .await
        .unwrap();
    assert_eq!(put.status().as_u16(), 200);
    assert_eq!(
        put.json::<Value>().await.unwrap(),
        json!({"generationId": "06123456", "resultIndex": 0, "tags": ["Portrait"]})
    );

    // The search now finds the image with a root-relative result url.
    let found = client
        .get(gateway(
            "/v1/comfy/results/search?tags=portrait".to_string(),
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(found.status().as_u16(), 200);
    assert_eq!(
        found.json::<Value>().await.unwrap(),
        json!({"results": [{
            "workflowId": WORKFLOW_ID,
            "generationId": "06123456",
            "resultIndex": 0,
            "createdDate": fixed_iso(),
            "result": {
                "type": "image",
                "url": format!("/v1/comfy/workflows/{WORKFLOW_ID}/generate/06123456/result/0"),
                "mimeType": "image/png",
                "size": 3,
                "nodeId": "1",
                "tags": ["Portrait"]
            }
        }]})
    );

    // The collection worker only owns GET/POST /v1/comfy/workflows.
    let worker = client
        .get(server.url(server.workflows, "/v1/comfy/results/search?tags=portrait"))
        .send()
        .await
        .unwrap();
    assert_eq!(worker.status().as_u16(), 404);

    server.stop().await;
}

/// The global result list route in the PRODUCTION composition: the gateway
/// (9000) serves `/v1/comfy/results` locally (exact route, no 307), returns
/// every item including untagged/non-image with the exact page envelope and
/// root-relative serving URL, supports optional filtering, and the workflows
/// collection worker (9350) does not own it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn result_list_route_is_served_by_the_gateway_listener() {
    let server = RunningServer::start("result-list-wiring").await;
    let client = no_redirect_client();
    let gateway = |path: String| server.url(server.gateway, &path);

    // Seed one completed generation under the runtime's shared data root: an
    // untagged image plus a tagged video (both must appear in the default list).
    let workflow_dir = server
        .store()
        .data_root()
        .join("comfy-workflows")
        .join(WORKFLOW_ID);
    std::fs::create_dir_all(workflow_dir.join("generation")).unwrap();
    std::fs::write(
        workflow_dir.join("workflow.json"),
        serde_json::to_vec_pretty(&document()).unwrap(),
    )
    .unwrap();
    std::fs::write(
        workflow_dir.join("meta.json"),
        serde_json::to_vec_pretty(&workflow_meta(
            "Result list wiring",
            "result list",
            WORKFLOW_ID,
        ))
        .unwrap(),
    )
    .unwrap();
    let generation = json!({
        "id": "06123456",
        "status": "completed",
        "createdDate": fixed_iso(),
        "completedDate": fixed_iso(),
        "generatedTime": "0.1s",
        "error": null,
        "prompt": document(),
        "result": [
            {"type":"image","url":"file:0.png","mimeType":"image/png","size":3,"nodeId":"1"},
            {"type":"video","url":"file:1.mp4","mimeType":"video/mp4","size":4,"nodeId":"2","tags":["Portrait"]}
        ]
    });
    std::fs::write(
        workflow_dir.join("generation/06123456.json"),
        serde_json::to_vec_pretty(&generation).unwrap(),
    )
    .unwrap();

    // Unfiltered: gateway answers 200 locally (no Location) with exact body.
    let list = client
        .get(gateway("/v1/comfy/results".to_string()))
        .send()
        .await
        .unwrap();
    assert_eq!(list.status().as_u16(), 200);
    assert!(list.headers().get("location").is_none());
    assert_eq!(
        list.json::<Value>().await.unwrap(),
        json!({
            "results": [
                {
                    "workflowId": WORKFLOW_ID,
                    "generationId": "06123456",
                    "resultIndex": 0,
                    "createdDate": fixed_iso(),
                    "result": {
                        "type": "image",
                        "url": format!("/v1/comfy/workflows/{WORKFLOW_ID}/generate/06123456/result/0"),
                        "mimeType": "image/png",
                        "size": 3,
                        "nodeId": "1",
                        "tags": []
                    }
                },
                {
                    "workflowId": WORKFLOW_ID,
                    "generationId": "06123456",
                    "resultIndex": 1,
                    "createdDate": fixed_iso(),
                    "result": {
                        "type": "video",
                        "url": format!("/v1/comfy/workflows/{WORKFLOW_ID}/generate/06123456/result/1"),
                        "mimeType": "video/mp4",
                        "size": 4,
                        "nodeId": "2",
                        "tags": ["Portrait"]
                    }
                }
            ],
            "total": 2,
            "limit": 100,
            "offset": 0
        })
    );

    // Optional tag filter through the gateway: matches the tagged VIDEO.
    let filtered = client
        .get(gateway("/v1/comfy/results?tags=portrait".to_string()))
        .send()
        .await
        .unwrap();
    assert_eq!(filtered.status().as_u16(), 200);
    let filtered = filtered.json::<Value>().await.unwrap();
    assert_eq!(filtered["total"], json!(1));
    assert_eq!(filtered["limit"], json!(100));
    assert_eq!(filtered["offset"], json!(0));
    assert_eq!(
        filtered["results"][0]["result"]["url"],
        json!(format!(
            "/v1/comfy/workflows/{WORKFLOW_ID}/generate/06123456/result/1"
        ))
    );

    // The collection worker only owns GET/POST /v1/comfy/workflows.
    let worker = client
        .get(server.url(server.workflows, "/v1/comfy/results"))
        .send()
        .await
        .unwrap();
    assert_eq!(worker.status().as_u16(), 404);

    server.stop().await;
}
