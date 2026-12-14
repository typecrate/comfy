//! Real-socket tests for the T12 transport: gateway redirect tier, browser
//! CORS/PNA policy on every listener, exact-path boundaries and graceful
//! shutdown.
//!
//! `src/lib.rs` is owned by the concurrent HTTP/run/cloud integration worker
//! and does not export `transport` yet, so the module (and its config
//! dependency) is compiled by path into this test crate. Once the final
//! composer adds `pub mod transport;`, the two `#[path]` lines can be replaced
//! with `use typecrate_comfy::transport;` without changing any assertion.
//!
//! Every test drives a REAL Axum listener on an ephemeral 127.0.0.1 port with a
//! no-redirect, no-proxy reqwest client (or a raw TCP request when byte-exact
//! query/header preservation matters).

#![allow(dead_code)]

#[path = "../src/config.rs"]
mod config;
#[path = "../src/transport.rs"]
mod transport;

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::to_bytes;
use axum::extract::Request;
use axum::http::{Method, StatusCode, header};
use axum::routing::{get, post};
use reqwest::redirect::Policy;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::timeout;

use transport::{
    BoundListeners, CLOUD_PORT, ListenerConfig, ListenerRouters, Shutdown, WORKFLOWS_PORT,
    gateway_with_redirects,
};

// ---------------------------------------------------------------------------
// Real listener fixture
// ---------------------------------------------------------------------------

struct TestServer {
    gateway: SocketAddr,
    cloud: SocketAddr,
    workflows: SocketAddr,
    slow_started: Arc<Notify>,
    shutdown: Shutdown,
    task: JoinHandle<io::Result<()>>,
}

impl TestServer {
    async fn start() -> Self {
        // Port 0 lets the OS assign all three; redirect targets are composed
        // AFTER bind from the actual worker ports, exactly like a production
        // fixed-port boot.
        let config = ListenerConfig::new()
            .with_host("127.0.0.1")
            .with_ports(0, 0, 0);
        let bound = BoundListeners::bind(&config)
            .await
            .expect("bind three listeners");
        let gateway = bound.gateway_addr();
        let cloud = bound.cloud_addr();
        let workflows = bound.workflows_addr();

        let slow_started = Arc::new(Notify::new());
        let gateway_local = gateway_local_router(slow_started.clone());
        let routers = ListenerRouters::new(
            gateway_with_redirects(gateway_local, cloud.port(), workflows.port()),
            cloud_router(),
            workflows_router(),
        );

        let shutdown = Shutdown::new();
        let task = tokio::spawn(bound.serve(routers, shutdown.clone()));
        Self {
            gateway,
            cloud,
            workflows,
            slow_started,
            shutdown,
            task,
        }
    }

    fn url(&self, address: SocketAddr, path_and_query: &str) -> String {
        format!("http://{address}{path_and_query}")
    }

    async fn stop(self) {
        self.shutdown.trigger();
        let joined = timeout(Duration::from_secs(5), self.task)
            .await
            .expect("all listeners stop after shutdown");
        joined
            .expect("listener task joins")
            .expect("clean shutdown");
    }
}

fn client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("test client")
}

fn header_of(response: &reqwest::Response, name: &str) -> Option<String> {
    response
        .headers()
        .get(name)
        .map(|value| value.to_str().expect("ascii header").to_string())
}

/// Asserts the complete browser policy on one non-preflight response: wildcard
/// origin, wildcard expose, the unconditional PNA allowance, and NO
/// `Access-Control-Allow-Credentials` (Fetch forbids it beside a `*` origin).
///
/// Every response class this transport can emit must carry the same set, so one
/// helper is used by the success, range, 307, 4xx, 5xx and worker assertions.
fn assert_browser_policy(response: &reqwest::Response, context: &str) {
    assert_eq!(
        header_of(response, "access-control-allow-origin").as_deref(),
        Some("*"),
        "allow-origin on {context}"
    );
    assert_eq!(
        header_of(response, "access-control-expose-headers").as_deref(),
        Some("*"),
        "expose-headers on {context}"
    );
    assert_eq!(
        header_of(response, "access-control-allow-private-network").as_deref(),
        Some("true"),
        "allow-private-network on {context}"
    );
    assert_eq!(
        header_of(response, "access-control-allow-credentials"),
        None,
        "allow-credentials must never be emitted on {context}"
    );
}

// The gateway owns every non-collection route; these markers prove the
// transport never shadows item/media/local endpoints with a redirect.
fn gateway_local_router(slow_started: Arc<Notify>) -> Router {
    let slow = move || {
        let started = slow_started.clone();
        async move {
            started.notify_one();
            tokio::time::sleep(Duration::from_millis(200)).await;
            "slow-done"
        }
    };

    Router::new()
        .route(
            "/v1/comfy/workflows/{id}",
            get(|| async { "gateway-workflow-item" }),
        )
        .route("/v1/comfy/media/{*rest}", get(|| async { "gateway-media" }))
        .route(
            "/v1/gateway-local",
            get(|| async { "gateway-local" }).post(echo_body),
        )
        .route(
            "/v1/boom",
            get(|| async { (StatusCode::INTERNAL_SERVER_ERROR, "boom") }),
        )
        .route(
            // A synthetic media-shaped response: partial content with the two
            // non-CORS-safelisted headers a browser can only read because the
            // transport publishes `Access-Control-Expose-Headers: *`.
            "/v1/range-media",
            get(|| async {
                (
                    StatusCode::PARTIAL_CONTENT,
                    [
                        (header::CONTENT_TYPE, "image/png"),
                        (header::CONTENT_RANGE, "bytes 0-3/10"),
                        (
                            header::CONTENT_DISPOSITION,
                            "inline; filename=\"probe.png\"",
                        ),
                    ],
                    "PNG!",
                )
            }),
        )
        .route("/v1/slow", get(slow))
}

fn cloud_router() -> Router {
    Router::new()
        .route(
            "/v1/comfy/cloud",
            get(|| async { "cloud-list" }).post(echo_body),
        )
        .route("/v1/comfy/cloud/prompt", post(echo_body))
}

fn workflows_router() -> Router {
    Router::new().route(
        "/v1/comfy/workflows",
        get(|| async { "workflows-list" }).post(echo_body),
    )
}

async fn echo_body(request: Request) -> String {
    let bytes = to_bytes(request.into_body(), 1024 * 1024)
        .await
        .expect("request body");
    String::from_utf8(bytes.to_vec()).expect("utf8 body")
}

// Raw HTTP helper: reqwest/url normalizes some query encodings, while the
// redirect contract is byte-exact path+query preservation.
async fn raw_http(address: SocketAddr, request: &str) -> String {
    let mut stream = TcpStream::connect(address).await.expect("raw connect");
    stream
        .write_all(request.as_bytes())
        .await
        .expect("raw write");
    let mut buffer = Vec::new();
    stream.read_to_end(&mut buffer).await.expect("raw read");
    String::from_utf8(buffer).expect("utf8 response")
}

fn raw_status(response: &str) -> u16 {
    response
        .split_whitespace()
        .nth(1)
        .and_then(|value| value.parse().ok())
        .expect("status line")
}

fn raw_header(response: &str, name: &str) -> Option<String> {
    let (head, _) = response.split_once("\r\n\r\n")?;
    head.lines().find_map(|line| {
        let (key, value) = line.split_once(':')?;
        key.eq_ignore_ascii_case(name)
            .then(|| value.trim().to_string())
    })
}

// ---------------------------------------------------------------------------
// Redirect tier
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn workflows_collection_redirect_preserves_exact_query() {
    let server = TestServer::start().await;

    // The Host header is intentionally the production default (9000), not the
    // ephemeral test port: only the port is rewritten, the dialed host stays.
    let response = raw_http(
        server.gateway,
        "GET /v1/comfy/workflows?limit=2&q=a%20b&empty=&x=1 HTTP/1.1\r\n\
         Host: 127.0.0.1:9000\r\n\
         Connection: close\r\n\r\n",
    )
    .await;

    assert_eq!(raw_status(&response), 307);
    assert_eq!(
        raw_header(&response, "location").as_deref(),
        Some(
            format!(
                "http://127.0.0.1:{}/v1/comfy/workflows?limit=2&q=a%20b&empty=&x=1",
                server.workflows.port()
            )
            .as_str()
        )
    );
    assert_eq!(
        raw_header(&response, "access-control-allow-origin").as_deref(),
        Some("*")
    );
    assert_eq!(
        raw_header(&response, "access-control-expose-headers").as_deref(),
        Some("*")
    );
    assert_eq!(
        raw_header(&response, "access-control-allow-private-network").as_deref(),
        Some("true")
    );
    assert_eq!(
        raw_header(&response, "access-control-allow-credentials"),
        None
    );

    // The worker really serves the redirected request.
    let followed = client()
        .get(format!(
            "http://{}/v1/comfy/workflows?limit=2&q=a%20b&empty=&x=1",
            server.workflows
        ))
        .send()
        .await
        .expect("follow redirect");
    assert_eq!(followed.status(), StatusCode::OK);
    assert_eq!(
        followed.text().await.expect("worker body"),
        "workflows-list"
    );

    server.stop().await;
}

// The production redirect tier is composed from the DEFAULT worker ports
// (9300/9350). Serve the bare tier on an ephemeral socket so the emitted
// Location values can be asserted without binding those default ports.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn default_redirect_targets_pin_the_rust_worker_ports() {
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind ephemeral redirect tier");
    let address = listener.local_addr().expect("redirect tier addr");
    let router = gateway_with_redirects(Router::new(), CLOUD_PORT, WORKFLOWS_PORT);
    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("redirect tier serves");
    });

    let cloud = raw_http(
        address,
        "GET /v1/comfy/cloud?gpu=Modal HTTP/1.1\r\n\
         Host: 127.0.0.1:9000\r\n\
         Connection: close\r\n\r\n",
    )
    .await;
    assert_eq!(raw_status(&cloud), 307);
    assert_eq!(
        raw_header(&cloud, "location").as_deref(),
        Some("http://127.0.0.1:9300/v1/comfy/cloud?gpu=Modal")
    );

    let workflows = raw_http(
        address,
        "POST /v1/comfy/workflows HTTP/1.1\r\n\
         Host: 127.0.0.1:9000\r\n\
         Connection: close\r\n\r\n",
    )
    .await;
    assert_eq!(raw_status(&workflows), 307);
    assert_eq!(
        raw_header(&workflows, "location").as_deref(),
        Some("http://127.0.0.1:9350/v1/comfy/workflows")
    );

    task.abort();
    let _ = task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forwarded_proto_keeps_https_on_the_redirect_hop() {
    // An HTTPS dashboard talks to the gateway through a TLS-terminating front,
    // so the gateway sees an origin-form request (no scheme). The 307 must keep
    // the client's https scheme: an http Location would be mixed content.
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind ephemeral redirect tier");
    let address = listener.local_addr().expect("redirect tier addr");
    let router = gateway_with_redirects(Router::new(), CLOUD_PORT, WORKFLOWS_PORT);
    let task = tokio::spawn(async move {
        axum::serve(listener, router)
            .await
            .expect("redirect tier serves");
    });

    // The first comma-separated token is the value the client actually used;
    // later hops are proxy hops and must be ignored.
    let forwarded = raw_http(
        address,
        "GET /v1/comfy/workflows?probe=1 HTTP/1.1\r\n\
         Host: 127.0.0.1:9000\r\n\
         X-Forwarded-Proto: https, http\r\n\
         Connection: close\r\n\r\n",
    )
    .await;
    assert_eq!(raw_status(&forwarded), 307);
    assert_eq!(
        raw_header(&forwarded, "location").as_deref(),
        Some("https://127.0.0.1:9350/v1/comfy/workflows?probe=1")
    );

    // A value this server cannot emit is ignored rather than copied into a
    // Location header; the plain-http default remains.
    let invalid = raw_http(
        address,
        "GET /v1/comfy/workflows HTTP/1.1\r\n\
         Host: 127.0.0.1:9000\r\n\
         X-Forwarded-Proto: ftp\r\n\
         Connection: close\r\n\r\n",
    )
    .await;
    assert_eq!(raw_status(&invalid), 307);
    assert_eq!(
        raw_header(&invalid, "location").as_deref(),
        Some("http://127.0.0.1:9350/v1/comfy/workflows")
    );

    task.abort();
    let _ = task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cloud_and_prompt_redirects_are_exact_and_method_independent() {
    let server = TestServer::start().await;
    let client = client();
    let cloud_path = "/v1/comfy/cloud?gpu=Modal";
    let expected_cloud = server.url(server.cloud, cloud_path);

    // EVERY method is redirected for the exact path (app.all on the origin).
    for method in [
        Method::GET,
        Method::POST,
        Method::PUT,
        Method::PATCH,
        Method::DELETE,
    ] {
        let request = client.request(method.clone(), server.url(server.gateway, cloud_path));
        let request = if method == Method::GET || method == Method::DELETE {
            request
        } else {
            request
                .header(header::CONTENT_TYPE, "application/json")
                .body("{\"gpu\":\"Modal\"}")
        };
        let response = request.send().await.expect("redirect request");
        assert_eq!(
            response.status(),
            StatusCode::TEMPORARY_REDIRECT,
            "{method}"
        );
        assert_eq!(
            header_of(&response, "location").as_deref(),
            Some(expected_cloud.as_str())
        );
        assert_browser_policy(&response, &format!("{method} cloud redirect"));
    }

    // HEAD is a method too; the Location must still be present.
    let head = client
        .head(server.url(server.gateway, "/v1/comfy/cloud"))
        .send()
        .await
        .expect("head redirect");
    assert_eq!(head.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        header_of(&head, "location").as_deref(),
        Some(server.url(server.cloud, "/v1/comfy/cloud").as_str())
    );
    assert_browser_policy(&head, "HEAD cloud redirect");

    // The second cloud route hops to the same worker port.
    let prompt = client
        .post(server.url(server.gateway, "/v1/comfy/cloud/prompt"))
        .header(header::CONTENT_TYPE, "application/json")
        .body("{\"prompt\":true}")
        .send()
        .await
        .expect("prompt redirect");
    assert_eq!(prompt.status(), StatusCode::TEMPORARY_REDIRECT);
    assert_eq!(
        header_of(&prompt, "location").as_deref(),
        Some(server.url(server.cloud, "/v1/comfy/cloud/prompt").as_str())
    );
    assert_browser_policy(&prompt, "cloud prompt redirect");

    // Re-issuing the POST at the worker keeps method + body (307 semantics).
    let worker = client
        .post(server.url(server.cloud, "/v1/comfy/cloud/prompt"))
        .header(header::CONTENT_TYPE, "application/json")
        .body("{\"prompt\":true}")
        .send()
        .await
        .expect("prompt worker");
    assert_eq!(worker.status(), StatusCode::OK);
    assert_eq!(
        worker.text().await.expect("prompt body"),
        "{\"prompt\":true}"
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_body_survives_the_workflows_hop_when_the_client_replays_it() {
    let server = TestServer::start().await;
    let client = client();
    let body = "{\"name\":\"preserve-body\"}";

    let gateway = client
        .post(server.url(server.gateway, "/v1/comfy/workflows"))
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .expect("gateway post");
    assert_eq!(gateway.status(), StatusCode::TEMPORARY_REDIRECT);
    let location = header_of(&gateway, "location").expect("location");
    assert_eq!(
        location,
        server.url(server.workflows, "/v1/comfy/workflows")
    );
    // The redirect itself carries no body; the client replays the payload.
    assert!(
        gateway
            .bytes()
            .await
            .expect("empty redirect body")
            .is_empty()
    );

    // The gateway never forwarded the body; the client re-sends it to the
    // worker, which parses the same JSON.
    let worker = client
        .post(location)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .send()
        .await
        .expect("worker post");
    assert_eq!(worker.status(), StatusCode::OK);
    assert_eq!(worker.text().await.expect("echo body"), body);

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redirect_drains_the_request_body_before_answering() {
    let server = TestServer::start().await;
    let mut stream = TcpStream::connect(server.gateway)
        .await
        .expect("raw connect");

    // Announce a 1 MiB body, send the first half, and expect NO response yet:
    // the gateway drains the upload before answering so a browser does not
    // reset the connection mid-upload (`fetch` would then reject with
    // "Failed to fetch", which is what happened for large workflow clones).
    let total = 1024 * 1024;
    let first_half = vec![b'a'; total / 2];
    let second_half = vec![b'b'; total / 2];
    stream
        .write_all(
            format!(
                "POST /v1/comfy/workflows HTTP/1.1\r\n\
                 Host: 127.0.0.1:9000\r\n\
                 Content-Type: application/json\r\n\
                 Content-Length: {total}\r\n\
                 Connection: close\r\n\r\n"
            )
            .as_bytes(),
        )
        .await
        .expect("send headers");
    stream
        .write_all(&first_half)
        .await
        .expect("send first half");

    let early = timeout(Duration::from_millis(200), stream.read(&mut [0_u8; 512])).await;
    assert!(
        early.is_err(),
        "the redirect must wait for the whole body, not answer mid-upload"
    );

    stream
        .write_all(&second_half)
        .await
        .expect("send second half");

    let mut head = Vec::new();
    loop {
        let mut chunk = [0_u8; 512];
        let read = timeout(Duration::from_secs(2), stream.read(&mut chunk))
            .await
            .expect("redirect head arrives after the body")
            .expect("read redirect head");
        if read == 0 {
            break;
        }
        head.extend_from_slice(&chunk[..read]);
        if head.windows(4).any(|window| window == b"\r\n\r\n") {
            break;
        }
    }
    let head = String::from_utf8(head).expect("ascii response head");
    assert!(head.starts_with("HTTP/1.1 307"), "{head}");
    assert!(
        head.to_ascii_lowercase().contains(&format!(
            "location: http://127.0.0.1:{}",
            server.workflows.port()
        )),
        "{head}"
    );
    assert!(
        head.to_ascii_lowercase()
            .contains("access-control-expose-headers: *"),
        "{head}"
    );
    assert!(
        !head
            .to_ascii_lowercase()
            .contains("access-control-allow-credentials"),
        "{head}"
    );

    drop(stream);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redirect_preserves_the_dialed_hostname() {
    let server = TestServer::start().await;

    let response = raw_http(
        server.gateway,
        "GET /v1/comfy/cloud?gpu=Modal HTTP/1.1\r\n\
         Host: dashboard.lan:9000\r\n\
         Connection: close\r\n\r\n",
    )
    .await;

    assert_eq!(raw_status(&response), 307);
    assert_eq!(
        raw_header(&response, "location").as_deref(),
        Some(
            format!(
                "http://dashboard.lan:{}/v1/comfy/cloud?gpu=Modal",
                server.cloud.port()
            )
            .as_str()
        )
    );

    // A Host header without a port gains the worker port.
    let no_port = raw_http(
        server.gateway,
        "GET /v1/comfy/cloud HTTP/1.1\r\n\
         Host: dashboard.lan\r\n\
         Connection: close\r\n\r\n",
    )
    .await;
    assert_eq!(raw_status(&no_port), 307);
    assert_eq!(
        raw_header(&no_port, "location").as_deref(),
        Some(
            format!(
                "http://dashboard.lan:{}/v1/comfy/cloud",
                server.cloud.port()
            )
            .as_str()
        )
    );

    // Bracketed IPv6 authorities keep their brackets and replace only the
    // port (the request itself still travels over IPv4 loopback here).
    let ipv6 = raw_http(
        server.gateway,
        "GET /v1/comfy/cloud HTTP/1.1\r\n\
         Host: [::1]:9000\r\n\
         Connection: close\r\n\r\n",
    )
    .await;
    assert_eq!(raw_status(&ipv6), 307);
    assert_eq!(
        raw_header(&ipv6, "location").as_deref(),
        Some(format!("http://[::1]:{}/v1/comfy/cloud", server.cloud.port()).as_str())
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redirect_preserves_an_absolute_form_scheme() {
    let server = TestServer::start().await;

    // An HTTP proxy may forward absolute-form request targets (scheme +
    // authority). The gateway must keep the client's scheme and hostname and
    // rewrite only the port, like the origin's absolute `context.req.url`.
    let response = raw_http(
        server.gateway,
        "GET https://dashboard.example:443/v1/comfy/cloud?x=1 HTTP/1.1\r\n\
         Host: dashboard.example\r\n\
         Connection: close\r\n\r\n",
    )
    .await;

    assert_eq!(raw_status(&response), 307);
    assert_eq!(
        raw_header(&response, "location").as_deref(),
        Some(
            format!(
                "https://dashboard.example:{}/v1/comfy/cloud?x=1",
                server.cloud.port()
            )
            .as_str()
        )
    );

    server.stop().await;
}

// ---------------------------------------------------------------------------
// Exact-path boundaries: item/media/local/unknown never redirect
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn item_media_and_prefix_neighbours_are_never_redirected() {
    let server = TestServer::start().await;
    let client = client();

    // Item route stays on the gateway.
    let item = client
        .get(server.url(server.gateway, "/v1/comfy/workflows/workflow-1"))
        .send()
        .await
        .expect("item");
    assert_eq!(item.status(), StatusCode::OK);
    assert!(header_of(&item, "location").is_none());
    assert_browser_policy(&item, "gateway item");
    assert_eq!(
        item.text().await.expect("item body"),
        "gateway-workflow-item"
    );

    // Media mount stays on the gateway (the raw dispatcher path is deeper).
    let media = client
        .get(server.url(
            server.gateway,
            "/v1/comfy/media/comfy-workflows/w/generation/g/0.png",
        ))
        .send()
        .await
        .expect("media");
    assert_eq!(media.status(), StatusCode::OK);
    assert!(header_of(&media, "location").is_none());
    assert_browser_policy(&media, "gateway media");
    assert_eq!(media.text().await.expect("media body"), "gateway-media");

    // Exact match only: trailing slash, sibling prefixes and deeper tails are
    // ordinary gateway 404s (with the browser headers) and never 307s.
    for path in [
        "/v1/comfy/workflows/",
        "/v1/comfy/workflows-extra",
        "/v1/comfy/cloud/extra",
        "/v1/comfy/cloud/prompt/extra",
        "/v1/comfy/clouds",
    ] {
        let response = client
            .get(server.url(server.gateway, path))
            .send()
            .await
            .expect("nonredirect request");
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
        assert!(header_of(&response, "location").is_none(), "{path}");
        assert_browser_policy(&response, path);
    }

    server.stop().await;
}

// ---------------------------------------------------------------------------
// CORS / PNA / OPTIONS on every listener and every response class
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn browser_headers_cover_workers_errors_and_method_not_allowed() {
    let server = TestServer::start().await;
    let client = client();

    for (address, path, expected) in [
        (server.cloud, "/v1/comfy/cloud", "cloud-list"),
        (server.workflows, "/v1/comfy/workflows", "workflows-list"),
    ] {
        let response = client
            .get(server.url(address, path))
            .send()
            .await
            .expect("worker response");
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        assert_browser_policy(&response, path);
        assert_eq!(response.text().await.expect("worker body"), expected);
    }

    // A handler error still leaves through the browser middleware.
    let error = client
        .get(server.url(server.gateway, "/v1/boom"))
        .send()
        .await
        .expect("error response");
    assert_eq!(error.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_browser_policy(&error, "handler 500");
    assert_eq!(error.text().await.expect("error body"), "boom");

    // Axum's automatic 405 for an unregistered method is covered too.
    let method_not_allowed = client
        .delete(server.url(server.gateway, "/v1/gateway-local"))
        .send()
        .await
        .expect("method not allowed");
    assert_eq!(method_not_allowed.status(), StatusCode::METHOD_NOT_ALLOWED);
    assert_browser_policy(&method_not_allowed, "automatic 405");

    // A media-shaped 206 proves `Content-Range` and `Content-Disposition` reach a
    // browser on a cross-origin read: neither is CORS-safelisted, so they are
    // readable only because the transport exposes every response header.
    let range = client
        .get(server.url(server.gateway, "/v1/range-media"))
        .send()
        .await
        .expect("range media response");
    assert_eq!(range.status(), StatusCode::PARTIAL_CONTENT);
    assert_browser_policy(&range, "media range 206");
    assert_eq!(
        header_of(&range, "content-range").as_deref(),
        Some("bytes 0-3/10")
    );
    assert_eq!(
        header_of(&range, "content-disposition").as_deref(),
        Some("inline; filename=\"probe.png\"")
    );

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn options_is_204_with_the_full_policy_on_every_listener() {
    let server = TestServer::start().await;
    let client = client();

    // Preflight is answered before routing on every path, including the
    // redirect targets, local item routes and unknown paths. The origin is the
    // literal `null` a sandboxed document sends: the policy never parses or
    // restricts Origin, so `null` gets the same wildcard answer.
    for (address, path) in [
        (server.gateway, "/v1/comfy/workflows"),
        (server.gateway, "/v1/comfy/cloud"),
        (server.gateway, "/v1/comfy/cloud/prompt"),
        (server.gateway, "/v1/comfy/workflows/workflow-1"),
        (server.gateway, "/v1/comfy/media/anything"),
        (server.gateway, "/no/such/route"),
        (server.cloud, "/v1/comfy/cloud"),
        (server.workflows, "/v1/comfy/workflows"),
    ] {
        let response = client
            .request(Method::OPTIONS, server.url(address, path))
            .header(header::ORIGIN, "null")
            .header(header::ACCESS_CONTROL_REQUEST_METHOD, "POST")
            .header(
                header::ACCESS_CONTROL_REQUEST_HEADERS,
                // An invalid name (space) is dropped, a duplicate collapses, and
                // `authorization` is named explicitly because Fetch's `*` does
                // not cover it.
                "authorization, content-type, x-probe, bad header, x-probe",
            )
            .header("access-control-request-private-network", "true")
            .send()
            .await
            .expect("preflight");
        assert_eq!(response.status(), StatusCode::NO_CONTENT, "{path}");
        assert_browser_policy(&response, path);
        assert_eq!(
            header_of(&response, "access-control-allow-methods").as_deref(),
            Some("*"),
            "{path}"
        );
        assert_eq!(
            header_of(&response, "access-control-allow-headers").as_deref(),
            Some("authorization, content-type, x-probe"),
            "{path}"
        );
        assert!(
            header_of(&response, "vary")
                .expect("preflight Vary")
                .contains("Access-Control-Request-Headers"),
            "{path}"
        );
        assert!(
            response.bytes().await.expect("empty body").is_empty(),
            "{path}"
        );
    }

    // A preflight that names no requested headers keeps the wildcard fallback.
    let without_requested_headers = client
        .request(
            Method::OPTIONS,
            server.url(server.gateway, "/v1/comfy/workflows"),
        )
        .header(header::ORIGIN, "null")
        .header(header::ACCESS_CONTROL_REQUEST_METHOD, "GET")
        .send()
        .await
        .expect("preflight without a header list");
    assert_eq!(without_requested_headers.status(), StatusCode::NO_CONTENT);
    assert_browser_policy(&without_requested_headers, "bare preflight");
    assert_eq!(
        header_of(&without_requested_headers, "access-control-allow-headers").as_deref(),
        Some("*")
    );

    server.stop().await;
}

// ---------------------------------------------------------------------------
// Shutdown
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_listeners_serve_concurrently() {
    let server = TestServer::start().await;
    let client = client();
    let routes = [
        (server.gateway, "/v1/gateway-local", "gateway-local"),
        (server.cloud, "/v1/comfy/cloud", "cloud-list"),
        (server.workflows, "/v1/comfy/workflows", "workflows-list"),
    ];

    let mut tasks = Vec::new();
    for _ in 0..20 {
        for (address, path, expected) in routes {
            let client = client.clone();
            let url = server.url(address, path);
            tasks.push(tokio::spawn(async move {
                let response = client.get(url).send().await.expect("concurrent request");
                assert_eq!(response.status(), StatusCode::OK);
                assert_eq!(response.text().await.expect("concurrent body"), expected);
            }));
        }
    }
    for task in tasks {
        task.await.expect("concurrent task");
    }

    server.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_drains_an_in_flight_request_and_closes_every_listener() {
    let server = TestServer::start().await;
    let gateway = server.gateway;
    let cloud = server.cloud;
    let workflows = server.workflows;
    let started = server.slow_started.clone();
    let client = client();
    let slow_url = server.url(server.gateway, "/v1/slow");

    let slow = tokio::spawn(async move {
        client
            .get(slow_url)
            .header(header::CONNECTION, "close")
            .send()
            .await
    });

    // Wait until the handler is provably executing, then ask the three
    // listeners to stop. The in-flight response must still complete.
    started.notified().await;
    assert!(!server.shutdown.is_triggered());
    server.shutdown.trigger();

    let response = timeout(Duration::from_secs(5), slow)
        .await
        .expect("slow request joins")
        .expect("slow task")
        .expect("in-flight response");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.expect("slow body"), "slow-done");

    server.stop().await;

    // All three sockets are released after the clean shutdown.
    for address in [gateway, cloud, workflows] {
        assert!(
            TcpStream::connect(address).await.is_err(),
            "{address} still accepts"
        );
    }
}

#[tokio::test]
async fn shutdown_wait_resolves_even_when_triggered_before_subscription() {
    let shutdown = Shutdown::new();
    assert!(!shutdown.is_triggered());

    // Pre-triggering must store the value (watch::send would fail without a
    // receiver); a later waiter still resolves immediately.
    shutdown.trigger();
    assert!(shutdown.is_triggered());
    timeout(Duration::from_millis(500), shutdown.wait())
        .await
        .expect("pre-triggered wait resolves");

    let fresh = Shutdown::new();
    let waiter = {
        let handle = fresh.clone();
        tokio::spawn(async move { handle.wait().await })
    };
    assert!(!fresh.is_triggered());
    fresh.trigger();
    timeout(Duration::from_millis(500), waiter)
        .await
        .expect("waiter joins")
        .expect("waiter task");
}
