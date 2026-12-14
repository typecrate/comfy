// T10 generation-tracking contract tests.
//
// Sources of record:
//   * `packages/underload/comfy/src/server/endpoints/cloud/generation-tracking.ts`
//     (terminals, logs, results, timing, missing-record abort)
//   * `packages/presource/comfy/src/node/stream-results.ts` (complete-file and
//     chunk protocols, MIME table, byte-size math)
//   * `distribution/comfy-dashboard/src/frontend/features/workflow/
//     WorkflowDashboard.{streamResults,streamChunks}.test.ts` (golden capture
//     and reassembly cases)
//
// Fixtures live ONLY under repo-root `Temp/typecrate-comfy-t10/`; the fake
// ComfyUI server binds 127.0.0.1 and never touches an external network.
//
// Runs as this module's unit-test target (`cargo test --lib`) once the
// crate root exports `pub mod tracking;`. While `lib.rs` is owned by a parallel
// wave, the isolated harness under `Temp/typecrate-comfy-t10/harness/` includes
// the real `src/tracking.rs` (and therefore this file) under the same crate
// shape. Keep it self-contained: no `mod` declarations / relative imports.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::model::{
    GenerationEntry, GenerationPhase, GenerationResultItem, GenerationResultKind, GenerationStatus,
};
use crate::store::ComfyStore;
use crate::time::Clock;
use crate::tracking::ChunkAssembler;
use crate::tracking::{
    CHUNK_TRANSFER_STALE_MS, ClientDataChunkFrame, ExecutedViewDescriptor, MAX_PENDING_TRANSFERS,
    MAX_TRANSFER_CHUNKS, RESULT_DOWNLOAD_CONCURRENCY, STREAM_CLOSED_ERROR, TrackingConfig,
    TrackingEvent, TrackingOutcome, TrackingStatus, base64_byte_size,
    extract_executed_view_descriptors, extract_preview_result, extract_server_client_data_chunk,
    extract_server_client_data_results, fail_generation_submission, format_mime,
    parse_client_data_file, parse_preview_event, stream_result_from_client_data_file,
    summarize_event_data, track_generation, view_url,
};
use axum::Router;
use axum::extract::{Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use base64::Engine as _;
use chrono::{DateTime, Duration as ChronoDuration, Local, TimeZone, Utc};
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

// ---------------------------------------------------------------------------
// Fixtures.
// ---------------------------------------------------------------------------

/// Collision-free fixture folder below `<repo>/Temp/typecrate-comfy-t10/`.
struct TempRoot {
    path: PathBuf,
}

static NEXT_FIXTURE: AtomicU64 = AtomicU64::new(0);

impl TempRoot {
    fn new(label: &str) -> Self {
        let mut dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let base = loop {
            if dir.join("Temp").is_dir() {
                break dir.join("Temp").join("typecrate-comfy-t10");
            }
            // A fresh checkout may not have the git-ignored Temp/ yet: find the
            // repo root by the monorepo layout, then create the scratch dir.
            if dir
                .join("packages")
                .join("typecrate")
                .join("comfy")
                .is_dir()
            {
                break dir.join("Temp").join("typecrate-comfy-t10");
            }
            assert!(dir.pop(), "the repo root with Temp/ was not found");
        };
        std::fs::create_dir_all(&base).expect("the T10 Temp fixture base is creatable");
        let sequence = NEXT_FIXTURE.fetch_add(1, Ordering::Relaxed);
        let path = base.join(format!("{}-{sequence}-{label}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("the T10 Temp fixture root is creatable");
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

const WORKFLOW: &str = "wf-t10";
const GENERATION: &str = "gen-1";

/// 2026-08-06T04:34:56.000Z, built in UTC so the exact ISO literal is
/// independent of the machine's time zone.
fn base_instant() -> DateTime<Local> {
    Utc.with_ymd_and_hms(2026, 8, 6, 4, 34, 56)
        .single()
        .expect("the pinned UTC instant exists")
        .with_timezone(&Local)
}

/// Store clock with an adjustable offset (elapsed-time tests).
struct MockClock {
    base: DateTime<Local>,
    offset_ms: Arc<AtomicI64>,
}

impl MockClock {
    fn new() -> (Self, Arc<AtomicI64>) {
        let offset_ms = Arc::new(AtomicI64::new(0));
        (
            Self {
                base: base_instant(),
                offset_ms: offset_ms.clone(),
            },
            offset_ms,
        )
    }
}

impl Clock for MockClock {
    fn now(&self) -> DateTime<Local> {
        self.base + ChronoDuration::milliseconds(self.offset_ms.load(Ordering::Relaxed))
    }
}

fn store_with_mock_clock(root: &Path) -> (Arc<ComfyStore>, Arc<AtomicI64>) {
    let (clock, offset) = MockClock::new();
    let store = ComfyStore::with_clock(root, Arc::new(clock));
    (Arc::new(store), offset)
}

async fn seed_generation(store: &ComfyStore, workflow: &str, generation: &str) {
    let entry = GenerationEntry {
        id: generation.to_string(),
        title: None,
        status: GenerationStatus::Pending,
        created_date: "2026-08-06T04:34:56.000Z".to_string(),
        completed_date: None,
        generated_time: None,
        error: None,
        prompt: Map::new(),
        result: Vec::new(),
        run_requested: Some(true),
        phase: Some(GenerationPhase::Preparing),
        pod_url: None,
        prompt_id: None,
        started_date: None,
        attempts: None,
    };
    store
        .write_generation(workflow, generation, &entry)
        .await
        .expect("the seeded generation json is writable");
}

fn tracking_config(pod_url: &str, prompt_id: &str) -> TrackingConfig {
    TrackingConfig::new(WORKFLOW, GENERATION, pod_url, prompt_id).with_client_id("client-1")
}

fn b64(bytes: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

fn event(kind: &str, data: Value) -> TrackingEvent {
    TrackingEvent::new(kind, data)
}

fn preview_event(payload: &[u8], mime: &str, node_id: &str, prompt_id: &str) -> TrackingEvent {
    event(
        "imagepreview.update",
        json!({
            "image": format!("data:{mime};base64,{}", b64(payload)),
            "node_id": node_id,
            "prompt_id": prompt_id,
        }),
    )
}

fn chunk_event(
    transfer_id: &str,
    filename: &str,
    format: &str,
    index: u64,
    total: u64,
    payload: &str,
) -> TrackingEvent {
    chunk_event_for(transfer_id, filename, format, index, total, payload, "p-1")
}

fn chunk_event_for(
    transfer_id: &str,
    filename: &str,
    format: &str,
    index: u64,
    total: u64,
    payload: &str,
    prompt_id: &str,
) -> TrackingEvent {
    event(
        "server_client_data_chunk",
        json!({
            "transfer_id": transfer_id,
            "filename": filename,
            "format": format,
            "chunk_index": index,
            "total_chunks": total,
            "data": payload,
            "prompt_id": prompt_id,
        }),
    )
}

async fn read_log(store: &ComfyStore, workflow: &str, generation: &str) -> String {
    let paths = store
        .generation_paths(workflow, generation)
        .expect("the generation id is valid");
    tokio::fs::read_to_string(paths.log)
        .await
        .expect("the tracker flushed the .log trail")
}

/// Non-panicking log read for polling inside `wait_for`.
async fn try_read_log(store: &ComfyStore, workflow: &str, generation: &str) -> Option<String> {
    let paths = store.generation_paths(workflow, generation).ok()?;
    tokio::fs::read_to_string(paths.log).await.ok()
}

async fn wait_for<F, Fut>(mut condition: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        if condition().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the awaited tracker state did not appear within five seconds"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---------------------------------------------------------------------------
// Fake ComfyUI HTTP server (127.0.0.1 only).
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct FakeFile {
    bytes: Vec<u8>,
    content_type: &'static str,
}

#[derive(Clone)]
struct FakeState {
    files: Arc<HashMap<String, FakeFile>>,
    requests: Arc<Mutex<Vec<HashMap<String, String>>>>,
    concurrent: Arc<AtomicUsize>,
    max_concurrent: Arc<AtomicUsize>,
    delay_ms: u64,
}

async fn handle_view(
    State(state): State<FakeState>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    state.requests.lock().unwrap().push(query.clone());
    let current = state.concurrent.fetch_add(1, Ordering::SeqCst) + 1;
    state.max_concurrent.fetch_max(current, Ordering::SeqCst);
    if state.delay_ms > 0 {
        tokio::time::sleep(Duration::from_millis(state.delay_ms)).await;
    }
    let response = match query
        .get("filename")
        .and_then(|filename| state.files.get(filename))
    {
        Some(file) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, file.content_type)],
            file.bytes.clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    };
    state.concurrent.fetch_sub(1, Ordering::SeqCst);
    response
}

struct FakeServer {
    addr: SocketAddr,
    state: FakeState,
    shutdown: Option<oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<()>,
}

impl FakeServer {
    async fn start(files: Vec<(&str, &'static str, Vec<u8>)>, delay_ms: u64) -> Self {
        let files = files
            .into_iter()
            .map(|(name, content_type, bytes)| {
                (
                    name.to_string(),
                    FakeFile {
                        bytes,
                        content_type,
                    },
                )
            })
            .collect::<HashMap<_, _>>();
        let state = FakeState {
            files: Arc::new(files),
            requests: Arc::new(Mutex::new(Vec::new())),
            concurrent: Arc::new(AtomicUsize::new(0)),
            max_concurrent: Arc::new(AtomicUsize::new(0)),
            delay_ms,
        };
        let app = Router::new()
            .route("/view", get(handle_view))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the fake ComfyUI server binds");
        let addr = listener
            .local_addr()
            .expect("the fake server has an address");
        let (shutdown, receiver) = oneshot::channel();
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app)
                .with_graceful_shutdown(async move {
                    let _ = receiver.await;
                })
                .await;
        });
        Self {
            addr,
            state,
            shutdown: Some(shutdown),
            handle,
        }
    }

    fn pod_url(&self) -> String {
        format!("http://{}/", self.addr)
    }

    fn requests(&self) -> Vec<HashMap<String, String>> {
        self.state.requests.lock().unwrap().clone()
    }

    fn max_concurrent(&self) -> usize {
        self.state.max_concurrent.load(Ordering::SeqCst)
    }

    async fn stop(mut self) {
        if let Some(shutdown) = self.shutdown.take() {
            let _ = shutdown.send(());
        }
        let _ = self.handle.await;
    }
}

// ---------------------------------------------------------------------------
// Pure extraction golden cases (stream-results.ts / streamChunks.test.ts).
// ---------------------------------------------------------------------------

#[test]
fn base64_byte_size_matches_the_dashboard_helper() {
    assert_eq!(base64_byte_size("aGVsbG8="), 5);
    assert_eq!(base64_byte_size("aGVsbG8"), 5);
    assert_eq!(base64_byte_size("AAAA"), 3);
    assert_eq!(base64_byte_size(""), 0);
}

#[test]
fn mime_table_is_exactly_the_dashboard_table() {
    assert_eq!(format_mime("png"), Some("image/png"));
    assert_eq!(format_mime("JPG"), Some("image/jpeg"));
    assert_eq!(format_mime("jpeg"), Some("image/jpeg"));
    assert_eq!(format_mime("webp"), Some("image/webp"));
    assert_eq!(format_mime("gif"), Some("image/gif"));
    assert_eq!(format_mime("mp4"), Some("video/mp4"));
    assert_eq!(format_mime("webm"), Some("video/webm"));
    assert_eq!(format_mime("mov"), Some("video/quicktime"));
    assert_eq!(format_mime("mp3"), Some("audio/mpeg"));
    assert_eq!(format_mime("wav"), Some("audio/wav"));
    assert_eq!(format_mime("zip"), None);
    assert_eq!(format_mime("blob"), None);
}

#[test]
fn complete_file_extraction_is_the_legacy_golden_case() {
    let hello = "aGVsbG8="; // "hello"
    let files = extract_server_client_data_results(&event(
        "server_client_data",
        json!({
            "files": [
                {"filename": "Animated_20260731_155729.mp4", "data": hello, "format": "mp4"},
                {"filename": "a.webm", "data": hello, "format": "webm"},
                {"filename": "b.png", "data": hello, "format": "png"},
                {"filename": "c.jpeg", "data": hello, "format": "jpeg"},
                {"filename": "d.gif", "data": hello, "format": "gif"},
                {"filename": "track.mp3", "data": hello, "format": "mp3"},
                {"filename": "tone.wav", "data": hello, "format": "wav"},
                {"filename": "clip.webm", "data": hello},
                {"filename": "IMG.PNG", "data": hello, "format": "PNG"},
                {"filename": "x.png", "data": "data:image/png;base64,aGVsbG8=", "format": "png"},
                {"filename": "test.zip", "data": hello, "format": "zip"},
                {"filename": "blob", "data": hello},
                {"filename": "empty.png", "data": ""},
                null,
                42,
            ],
            "prompt_id": "p-1",
        }),
    ));
    let summary = files
        .iter()
        .map(|file| (file.result.kind, file.result.mime_type.as_str()))
        .collect::<Vec<_>>();
    assert_eq!(
        summary,
        vec![
            (GenerationResultKind::Video, "video/mp4"),
            (GenerationResultKind::Video, "video/webm"),
            (GenerationResultKind::Image, "image/png"),
            (GenerationResultKind::Image, "image/jpeg"),
            (GenerationResultKind::Image, "image/gif"),
            (GenerationResultKind::Audio, "audio/mpeg"),
            (GenerationResultKind::Audio, "audio/wav"),
            (GenerationResultKind::Video, "video/webm"),
            (GenerationResultKind::Image, "image/png"),
            (GenerationResultKind::Image, "image/png"),
        ]
    );
    assert_eq!(files[0].result.url, "data:video/mp4;base64,aGVsbG8=");
    assert_eq!(files[0].result.size, 5);
    assert_eq!(files[0].filename, "Animated_20260731_155729.mp4");
    assert_eq!(files[9].result.url, "data:image/png;base64,aGVsbG8=");
    assert_eq!(files[9].result.size, 5);
}

#[test]
fn complete_file_node_id_comes_from_the_event_payload() {
    let file =
        parse_client_data_file("a.png", "aGVsbG8=", "png", "node-7").expect("viewable file parses");
    assert_eq!(file.node_id, "node-7");
    let event = event(
        "server_client_data",
        json!({"files": [{"filename": "a.png", "data": "aGVsbG8=", "format": "png"}], "node_id": "node-9"}),
    );
    let extracted = extract_server_client_data_results(&event);
    assert_eq!(extracted[0].result.node_id, "node-9");
}

#[test]
fn preview_extraction_matches_the_origin() {
    let payload = b"preview-bytes";
    let image = format!("data:image/png;base64,{}", b64(payload));
    let capture = parse_preview_event(&preview_event(payload, "image/png", "3", "p-1"))
        .expect("a data: preview parses");
    assert_eq!(capture.payload, b64(payload));
    assert_eq!(
        capture.item,
        GenerationResultItem {
            kind: GenerationResultKind::Image,
            url: image,
            mime_type: "image/png".to_string(),
            size: payload.len() as u64,
            node_id: "3".to_string(),
            tags: Vec::new(),
            extra: Map::new(),
        }
    );
    // No node id / no comma / other event types are ignored.
    assert!(
        parse_preview_event(&event(
            "imagepreview.update",
            json!({"image": "data:image/png;base64", "node_id": "3"})
        ))
        .is_none()
    );
    assert!(
        extract_preview_result(&event(
            "executing",
            json!({"image": "data:image/png;base64,AAAA"})
        ))
        .is_none()
    );
    // Missing `;` falls back to image/png, exactly like the regex.
    let fallback = extract_preview_result(&event(
        "imagepreview.update",
        json!({"image": "data:image/png,AAAA", "node_id": 7}),
    ))
    .expect("the malformed meta still captures");
    assert_eq!(fallback.mime_type, "image/png");
    assert_eq!(fallback.node_id, "");
}

#[test]
fn chunk_frame_validation_matches_stream_chunks_test() {
    let valid = extract_server_client_data_chunk(&chunk_event("t", "a.png", "PNG", 0, 2, "aGVs"))
        .expect("a valid frame parses");
    assert_eq!(
        valid,
        ClientDataChunkFrame {
            transfer_id: "t".to_string(),
            filename: "a.png".to_string(),
            format: "png".to_string(),
            chunk_index: 0,
            total_chunks: 2,
            data: "aGVs".to_string(),
            prompt_id: Some("p-1".to_string()),
        }
    );

    let malformed = [
        chunk_event("", "a.png", "png", 0, 2, "aGVs"),
        chunk_event("t", "a.png", "png", 2, 2, "aGVs"),
        chunk_event("t", "a.png", "png", 0, 0, "aGVs"),
        chunk_event("t", "a.png", "png", 0, 2, ""),
    ];
    for event in &malformed {
        assert!(extract_server_client_data_chunk(event).is_none());
    }

    let non_integer = event(
        "server_client_data_chunk",
        json!({"transfer_id":"t","filename":"a.png","format":"png","chunk_index":1.5,"total_chunks":2,"data":"aGVs"}),
    );
    assert!(extract_server_client_data_chunk(&non_integer).is_none());
    let non_integer_total = event(
        "server_client_data_chunk",
        json!({"transfer_id":"t","filename":"a.png","format":"png","chunk_index":0,"total_chunks":"2","data":"aGVs"}),
    );
    assert!(extract_server_client_data_chunk(&non_integer_total).is_none());
    let non_object_data = event("server_client_data_chunk", json!("nope"));
    assert!(extract_server_client_data_chunk(&non_object_data).is_none());

    let missing_prompt = extract_server_client_data_chunk(&event(
        "server_client_data_chunk",
        json!({"transfer_id":"t","filename":"a.png","format":"png","chunk_index":0,"total_chunks":2,"data":"aGVs"}),
    ))
    .expect("a frame without prompt_id is valid");
    assert_eq!(missing_prompt.prompt_id, None);
}

#[test]
fn chunk_assembler_assembles_by_slot_and_tolerates_reordering() {
    let mut assembler = ChunkAssembler::new();
    let frame0 =
        extract_server_client_data_chunk(&chunk_event("t-1", "a.png", "png", 0, 2, "aGVs"))
            .unwrap();
    let frame1 =
        extract_server_client_data_chunk(&chunk_event("t-1", "a.png", "png", 1, 2, "bG8="))
            .unwrap();
    assert_eq!(assembler.push(Some(frame0.clone())), Vec::new());
    let completed = assembler.push(Some(frame1));
    assert_eq!(
        completed,
        vec![crate::tracking::CompletedChunkFile {
            filename: "a.png".to_string(),
            format: "png".to_string(),
            prompt_id: Some("p-1".to_string()),
            data: "aGVsbG8=".to_string(),
            total_chunks: 2,
        }]
    );

    // Reversed arrival order still concatenates in slot order.
    let mut reversed = ChunkAssembler::new();
    let last = extract_server_client_data_chunk(&chunk_event("t-2", "a.png", "png", 1, 2, "bG8="))
        .unwrap();
    let first = extract_server_client_data_chunk(&chunk_event("t-2", "a.png", "png", 0, 2, "aGVs"))
        .unwrap();
    assert!(reversed.push(Some(last)).is_empty());
    let completed = reversed.push(Some(first));
    assert_eq!(completed[0].data, "aGVsbG8=");
    assert_eq!(completed[0].total_chunks, 2);

    // Duplicate slots keep the first payload and never double-complete.
    let mut duplicates = ChunkAssembler::new();
    let frame0 =
        extract_server_client_data_chunk(&chunk_event("t-3", "a.png", "png", 0, 2, "aGVs"))
            .unwrap();
    let frame1 =
        extract_server_client_data_chunk(&chunk_event("t-3", "a.png", "png", 1, 2, "bG8="))
            .unwrap();
    assert!(duplicates.push(Some(frame0.clone())).is_empty());
    assert!(duplicates.push(Some(frame0)).is_empty());
    assert_eq!(duplicates.push(Some(frame1)).len(), 1);
}

#[test]
fn chunk_assembler_keeps_interleaved_transfers_isolated() {
    let mut assembler = ChunkAssembler::new();
    let a0 =
        extract_server_client_data_chunk(&chunk_event("A", "a.png", "png", 0, 2, "aGVs")).unwrap();
    let b0 =
        extract_server_client_data_chunk(&chunk_event("B", "b.gif", "gif", 0, 2, "aGVs")).unwrap();
    let a1 =
        extract_server_client_data_chunk(&chunk_event("A", "a.png", "png", 1, 2, "bG8=")).unwrap();
    let b1 =
        extract_server_client_data_chunk(&chunk_event("B", "b.gif", "gif", 1, 2, "bG8=")).unwrap();
    assert!(assembler.push(Some(a0)).is_empty());
    assert!(assembler.push(Some(b0)).is_empty());
    assert_eq!(assembler.push(Some(a1))[0].filename, "a.png");
    assert_eq!(assembler.push(Some(b1))[0].filename, "b.gif");
}

#[test]
fn chunk_assembler_sweeps_silent_transfers_and_treats_null_as_noop() {
    let start = std::time::Instant::now();
    let mut assembler = ChunkAssembler::with_stale(Duration::from_millis(60_000));
    let frame0 =
        extract_server_client_data_chunk(&chunk_event("swept", "a.png", "png", 0, 2, "aGVs"))
            .unwrap();
    let frame1 =
        extract_server_client_data_chunk(&chunk_event("swept", "a.png", "png", 1, 2, "bG8="))
            .unwrap();
    assert!(assembler.push_at(Some(frame0), start).is_empty());
    assert_eq!(assembler.pending_transfers(), 1);
    // 61 silent seconds: swept.
    assembler.prune_at(start + Duration::from_millis(61_000));
    assert_eq!(assembler.pending_transfers(), 0);
    assert!(
        assembler
            .push_at(Some(frame1), start + Duration::from_millis(61_000))
            .is_empty()
    );

    // A null frame prunes but leaves a live transfer alone.
    let mut live = ChunkAssembler::with_stale(Duration::from_millis(60_000));
    let first =
        extract_server_client_data_chunk(&chunk_event("live", "a.png", "png", 0, 2, "aGVs"))
            .unwrap();
    live.push_at(Some(first), start);
    assert!(
        live.push_at(None, start + Duration::from_millis(50_000))
            .is_empty()
    );
    assert_eq!(live.pending_transfers(), 1);
    assert_eq!(CHUNK_TRANSFER_STALE_MS, 600_000);
}

#[test]
fn chunked_capture_equals_legacy_capture() {
    let hello = "aGVsbG8=";
    let legacy = extract_server_client_data_results(&event(
        "server_client_data",
        json!({"files": [{"filename": "clip.mp4", "data": hello, "format": "mp4"}], "prompt_id": "p-1"}),
    ));
    let mut assembler = ChunkAssembler::new();
    let first =
        extract_server_client_data_chunk(&chunk_event("t", "clip.mp4", "mp4", 0, 2, "aGVs"))
            .unwrap();
    let second =
        extract_server_client_data_chunk(&chunk_event("t", "clip.mp4", "mp4", 1, 2, "bG8="))
            .unwrap();
    assembler.push(Some(first));
    let completed = assembler.push(Some(second));
    let chunked = stream_result_from_client_data_file(
        &completed[0].filename,
        &completed[0].data,
        &completed[0].format,
        "",
    )
    .expect("the assembled file is viewable");
    assert_eq!(legacy[0].filename, "clip.mp4");
    assert_eq!(
        legacy[0].result,
        GenerationResultItem {
            kind: GenerationResultKind::Video,
            url: "data:video/mp4;base64,aGVsbG8=".to_string(),
            mime_type: "video/mp4".to_string(),
            size: 5,
            node_id: String::new(),
            tags: Vec::new(),
            extra: Map::new(),
        }
    );
    assert_eq!(legacy[0].result, chunked);
}

#[test]
fn chunk_protocol_caps_absurd_totals_indexes_and_non_integers() {
    let start = Instant::now();
    let mut assembler = ChunkAssembler::with_stale(Duration::from_millis(60_000));

    // A hostile declared total is malformed at the edge: it never opens a
    // transfer and can never size an allocation (slots are arrival-sized).
    let absurd = event(
        "server_client_data_chunk",
        json!({
            "transfer_id": "absurd",
            "filename": "x.png",
            "format": "png",
            "chunk_index": 0,
            "total_chunks": 4_294_967_296u64,
            "data": "aGVs",
        }),
    );
    assert_eq!(extract_server_client_data_chunk(&absurd), None);
    assert!(
        assembler
            .push_at(extract_server_client_data_chunk(&absurd), start)
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), 0);

    // The ceiling is inclusive; one slot beyond it is malformed.
    let boundary = |total: u64| {
        event(
            "server_client_data_chunk",
            json!({
                "transfer_id": "boundary",
                "filename": "x.png",
                "format": "png",
                "chunk_index": 0,
                "total_chunks": total,
                "data": "aGVs",
            }),
        )
    };
    assert_eq!(
        extract_server_client_data_chunk(&boundary(MAX_TRANSFER_CHUNKS))
            .map(|frame| frame.total_chunks),
        Some(MAX_TRANSFER_CHUNKS)
    );
    assert_eq!(
        extract_server_client_data_chunk(&boundary(MAX_TRANSFER_CHUNKS + 1)),
        None
    );

    // A huge index with a legal total, fractional/negative/string numbers and
    // null are all rejected exactly like `Number.isInteger` would reject them.
    for malformed in [
        json!({"transfer_id": "huge-index", "chunk_index": 4_294_967_296u64, "total_chunks": 3u64, "data": "aGVs"}),
        json!({"transfer_id": "max-index", "chunk_index": u64::MAX, "total_chunks": 3u64, "data": "aGVs"}),
        json!({"transfer_id": "fractional", "chunk_index": 0.5, "total_chunks": 3.0, "data": "aGVs"}),
        json!({"transfer_id": "negative", "chunk_index": -1.0, "total_chunks": 3.0, "data": "aGVs"}),
        json!({"transfer_id": "string", "chunk_index": "0", "total_chunks": 3, "data": "aGVs"}),
        json!({"transfer_id": "null-total", "chunk_index": 0, "total_chunks": null, "data": "aGVs"}),
        json!({"transfer_id": "zero-total", "chunk_index": 0, "total_chunks": 0.0, "data": "aGVs"}),
    ] {
        let malformed = event("server_client_data_chunk", malformed.clone());
        assert_eq!(
            extract_server_client_data_chunk(&malformed),
            None,
            "frame must be rejected: {malformed:?}"
        );
        assert!(
            assembler
                .push_at(extract_server_client_data_chunk(&malformed), start)
                .is_empty()
        );
    }
    assert_eq!(assembler.pending_transfers(), 0);

    // Integer-valued floats ARE valid protocol numbers (`Number.isInteger`),
    // and an out-of-order transfer still completes in slot order.
    let float_open = extract_server_client_data_chunk(&event(
        "server_client_data_chunk",
        json!({
            "transfer_id": "floats",
            "filename": "clip.mp4",
            "format": "MP4",
            "chunk_index": 1.0,
            "total_chunks": 2.0,
            "data": "bG8=",
            "prompt_id": "p-1",
        }),
    ))
    .expect("integer-valued floats are valid");
    assert_eq!(
        float_open,
        ClientDataChunkFrame {
            transfer_id: "floats".to_string(),
            filename: "clip.mp4".to_string(),
            format: "mp4".to_string(),
            chunk_index: 1,
            total_chunks: 2,
            data: "bG8=".to_string(),
            prompt_id: Some("p-1".to_string()),
        }
    );
    assert!(assembler.push_at(Some(float_open), start).is_empty());
    let float_first = extract_server_client_data_chunk(&event(
        "server_client_data_chunk",
        json!({
            "transfer_id": "floats",
            "filename": "clip.mp4",
            "format": "MP4",
            "chunk_index": 0.0,
            "total_chunks": 2.0,
            "data": "aGVs",
            "prompt_id": "p-1",
        }),
    ))
    .unwrap();
    assert_eq!(
        assembler.push_at(Some(float_first), start),
        vec![crate::tracking::CompletedChunkFile {
            filename: "clip.mp4".to_string(),
            format: "mp4".to_string(),
            prompt_id: Some("p-1".to_string()),
            data: "aGVsbG8=".to_string(),
            total_chunks: 2,
        }]
    );
    assert_eq!(assembler.pending_transfers(), 0);

    // `ClientDataChunkFrame` is public: a hand-built absurd frame must also be
    // re-validated by `push_at` and never open a transfer.
    assert!(
        assembler
            .push_at(
                Some(ClientDataChunkFrame {
                    transfer_id: "hand-built".to_string(),
                    filename: "x.bin".to_string(),
                    format: "bin".to_string(),
                    chunk_index: u64::MAX,
                    total_chunks: u64::MAX,
                    data: "aGVs".to_string(),
                    prompt_id: None,
                }),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), 0);
}

#[test]
fn chunk_assembler_caps_pending_transfers_on_the_tracking_path() {
    let start = Instant::now();
    let mut assembler = ChunkAssembler::with_stale(Duration::from_millis(60_000));

    // Fill the cap with opener-only transfers (the tracking adapter must bound
    // per-consumer state exactly like the direct-stream assembler).
    for index in 0..MAX_PENDING_TRANSFERS {
        let transfer_id = format!("cap-{index}");
        assert!(
            assembler
                .push_at(
                    extract_server_client_data_chunk(&chunk_event(
                        &transfer_id,
                        "x.png",
                        "png",
                        0,
                        2,
                        "aGVs",
                    )),
                    start
                )
                .is_empty()
        );
    }
    assert_eq!(assembler.pending_transfers(), MAX_PENDING_TRANSFERS);

    // A NEW transfer id is refused while the cap is reached...
    assert!(
        assembler
            .push_at(
                extract_server_client_data_chunk(&chunk_event(
                    "overflow", "x.png", "png", 0, 2, "aGVs"
                )),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), MAX_PENDING_TRANSFERS);

    // ...while an already-buffered transfer keeps progressing and completes
    // with its exact slot-ordered payload.
    assert_eq!(
        assembler.push_at(
            extract_server_client_data_chunk(&chunk_event("cap-0", "x.png", "png", 1, 2, "bG8=")),
            start
        ),
        vec![crate::tracking::CompletedChunkFile {
            filename: "x.png".to_string(),
            format: "png".to_string(),
            prompt_id: Some("p-1".to_string()),
            data: "aGVsbG8=".to_string(),
            total_chunks: 2,
        }]
    );
    assert_eq!(assembler.pending_transfers(), MAX_PENDING_TRANSFERS - 1);

    // The freed slot lets a new transfer open again.
    assert!(
        assembler
            .push_at(
                extract_server_client_data_chunk(&chunk_event(
                    "after-cap",
                    "x.png",
                    "png",
                    0,
                    2,
                    "aGVs"
                )),
                start
            )
            .is_empty()
    );
    assert_eq!(assembler.pending_transfers(), MAX_PENDING_TRANSFERS);
}

#[tokio::test]
async fn tracker_ignores_hostile_chunk_headers_and_still_completes_a_valid_transfer() {
    let root = TempRoot::new("hostile-chunks");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![
            // Absurd totals/indexes are malformed no-ops on the server-owned
            // tracking path; none may open assembler state.
            event(
                "server_client_data_chunk",
                json!({"transfer_id": "absurd-total", "filename": "bad.png", "format": "png", "chunk_index": 0, "total_chunks": 4_294_967_296u64, "data": "aGVs", "prompt_id": "p-1"}),
            ),
            event(
                "server_client_data_chunk",
                json!({"transfer_id": "absurd-index", "filename": "bad.png", "format": "png", "chunk_index": 4_294_967_296u64, "total_chunks": 3u64, "data": "aGVs", "prompt_id": "p-1"}),
            ),
            event(
                "server_client_data_chunk",
                json!({"transfer_id": "fractional", "filename": "bad.png", "format": "png", "chunk_index": 0.5, "total_chunks": 2.0, "data": "aGVs", "prompt_id": "p-1"}),
            ),
            // A valid float-encoded transfer, delivered out of order, still
            // completes into the SAME legacy result shape.
            event(
                "server_client_data_chunk",
                json!({"transfer_id": "valid", "filename": "out.png", "format": "PNG", "chunk_index": 1.0, "total_chunks": 2.0, "data": "bG8=", "prompt_id": "p-1"}),
            ),
            event(
                "server_client_data_chunk",
                json!({"transfer_id": "valid", "filename": "out.png", "format": "PNG", "chunk_index": 0.0, "total_chunks": 2.0, "data": "aGVs", "prompt_id": "p-1"}),
            ),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;

    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.event_count, 6);
    assert_eq!(outcome.result_count, 1);
    assert!(outcome.persisted);
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        entry.result,
        vec![GenerationResultItem {
            kind: GenerationResultKind::Image,
            url: "file:0.png".to_string(),
            mime_type: "image/png".to_string(),
            size: 5,
            node_id: String::new(),
            tags: Vec::new(),
            extra: Map::new(),
        }]
    );
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert!(
        log.contains(
            "Captured server_client_data file 'out.png' (assembled from 2 chunk frames) \
             (image/png, 5 bytes)"
        ),
        "{log}"
    );
}

#[test]
fn event_summaries_are_the_origin_one_liners() {
    assert_eq!(
        summarize_event_data(&json!({
            "image": "data:image/png;base64,AAAA",
            "node_id": "3",
            "prompt_id": "p-1"
        })),
        "image=<26 chars> node_id=3 prompt_id=p-1"
    );
    assert_eq!(
        summarize_event_data(&json!({
            "files": [
                {"filename": "a.png", "data": "aGVsbG8="},
                {"data": "AAAA"}
            ],
            "prompt_id": "p-1"
        })),
        "files=[a.png <8 chars>, (unnamed) <4 chars>] prompt_id=p-1"
    );
    assert_eq!(
        summarize_event_data(&json!({
            "data": "aGVsbG8=",
            "chunk_index": 0,
            "total_chunks": 2,
            "prompt_id": "p-1"
        })),
        "data=<8 chars> chunk_index=0 total_chunks=2 prompt_id=p-1"
    );
    let long = "x".repeat(90);
    assert_eq!(
        summarize_event_data(&json!({"text": long})),
        format!("text={}…", "x".repeat(80))
    );
    assert_eq!(
        summarize_event_data(&json!({"ok": true, "none": null})),
        "ok=true none=null"
    );
    assert_eq!(
        summarize_event_data(&json!({"output": {"images": []}})),
        "output={\"images\":[]}"
    );
    assert_eq!(summarize_event_data(&json!(["a", "b"])), "0=a 1=b");
    assert_eq!(summarize_event_data(&json!({"empty": ""})), "empty=");
}

#[test]
fn native_descriptors_and_view_urls_are_deterministic() {
    let executed = event(
        "executed",
        json!({
            "node": "9",
            "prompt_id": "p-1",
            "output": {
                "images": [
                    {"filename": "still.webp", "subfolder": "imgs", "type": "output"},
                    {"filename": "preview.png", "subfolder": "", "type": "temp"}
                ],
                "videos": [{"filename": "clip.mp4", "subfolder": "videos", "type": "output"}],
                "audio": [{"filename": "tone.mp3", "subfolder": "", "type": "output"}],
                "text": [{"filename": "not-media.txt"}]
            }
        }),
    );
    let descriptors = extract_executed_view_descriptors(&executed);
    assert_eq!(
        descriptors,
        vec![
            ExecutedViewDescriptor {
                filename: "still.webp".to_string(),
                subfolder: "imgs".to_string(),
                folder_type: "output".to_string(),
                format: None,
                node_id: "9".to_string(),
            },
            ExecutedViewDescriptor {
                filename: "clip.mp4".to_string(),
                subfolder: "videos".to_string(),
                folder_type: "output".to_string(),
                format: None,
                node_id: "9".to_string(),
            },
            ExecutedViewDescriptor {
                filename: "tone.mp3".to_string(),
                subfolder: String::new(),
                folder_type: "output".to_string(),
                format: None,
                node_id: "9".to_string(),
            },
        ]
    );
    assert_eq!(
        view_url("http://pod:8188/", "odd name & x.png", "sub dir", "output"),
        "http://pod:8188/view?filename=odd+name+%26+x.png&subfolder=sub+dir&type=output"
    );
    assert_eq!(
        descriptors[0].view_url("http://pod:8188"),
        "http://pod:8188/view?filename=still.webp&subfolder=imgs&type=output"
    );
    // Missing type defaults to output; missing subfolder to ''.
    let defaults = extract_executed_view_descriptors(&event(
        "executed",
        json!({"node": 4, "output": {"images": [{"filename": "a.png"}]}}),
    ));
    assert_eq!(
        defaults,
        vec![ExecutedViewDescriptor {
            filename: "a.png".to_string(),
            subfolder: String::new(),
            folder_type: "output".to_string(),
            format: None,
            node_id: "4".to_string(),
        }]
    );
}

// ---------------------------------------------------------------------------
// Tracker integration tests.
// ---------------------------------------------------------------------------

async fn run_tracker(
    store: &Arc<ComfyStore>,
    config: TrackingConfig,
    events: Vec<TrackingEvent>,
) -> TrackingOutcome {
    track_generation(
        store.clone(),
        reqwest::Client::new(),
        config,
        futures_util::stream::iter(events),
    )
    .await
}

#[tokio::test]
async fn success_captures_preview_and_native_output_with_exact_json_and_logs() {
    let root = TempRoot::new("success");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let preview_bytes = b"preview-payload";
    let view_bytes = b"view-payload";
    let server = FakeServer::start(vec![("out.png", "image/png", view_bytes.to_vec())], 0).await;
    let pod_url = server.pod_url();

    let preview = preview_event(preview_bytes, "image/png", "3", "p-1");
    let preview_image = preview
        .data
        .get("image")
        .and_then(Value::as_str)
        .unwrap()
        .to_string();
    let output = json!({"images": [{"filename": "out.png", "subfolder": "", "type": "output"}]});
    let events = vec![
        event(
            "prompt_queued",
            json!({"prompt_id": "p-1", "number": 1, "node_errors": {}}),
        ),
        event("executing", json!({"node": "3", "prompt_id": "p-1"})),
        preview,
        event(
            "executed",
            json!({"node": "9", "prompt_id": "p-1", "output": output}),
        ),
        event("execution_success", json!({"prompt_id": "p-1"})),
    ];

    let outcome = run_tracker(&store, tracking_config(&pod_url, "p-1"), events).await;
    assert_eq!(
        outcome,
        TrackingOutcome {
            status: TrackingStatus::Completed,
            error: None,
            event_count: 5,
            result_count: 2,
            generated_time: Some("0.0s".to_string()),
            completed_date: Some("2026-08-06T04:34:56.000Z".to_string()),
            persisted: true,
        }
    );

    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .expect("the generation exists");
    assert_eq!(entry.status, GenerationStatus::Completed);
    assert_eq!(entry.phase, Some(GenerationPhase::Completed));
    assert_eq!(entry.error, None);
    assert_eq!(entry.generated_time.as_deref(), Some("0.0s"));
    assert_eq!(
        entry.completed_date.as_deref(),
        Some("2026-08-06T04:34:56.000Z")
    );
    assert_eq!(entry.run_requested, Some(true));
    assert_eq!(entry.prompt, Map::new());
    assert_eq!(
        entry.result,
        vec![
            GenerationResultItem {
                kind: GenerationResultKind::Image,
                url: "file:0.png".to_string(),
                mime_type: "image/png".to_string(),
                size: preview_bytes.len() as u64,
                node_id: "3".to_string(),
                tags: Vec::new(),
                extra: Map::new(),
            },
            GenerationResultItem {
                kind: GenerationResultKind::Image,
                url: "file:1.png".to_string(),
                mime_type: "image/png".to_string(),
                size: view_bytes.len() as u64,
                node_id: "9".to_string(),
                tags: Vec::new(),
                extra: Map::new(),
            },
        ]
    );

    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    assert_eq!(
        tokio::fs::read(paths.assets.join("0.png")).await.unwrap(),
        preview_bytes
    );
    assert_eq!(
        tokio::fs::read(paths.assets.join("1.png")).await.unwrap(),
        view_bytes
    );
    let json_text = tokio::fs::read_to_string(&paths.json).await.unwrap();
    assert!(
        !json_text.contains("data:"),
        "no base64 survives in the json"
    );
    assert!(json_text.contains("file:0.png"));
    assert!(json_text.contains("file:1.png"));

    let requests = server.requests();
    assert_eq!(
        requests,
        vec![HashMap::from([
            ("filename".to_string(), "out.png".to_string()),
            ("subfolder".to_string(), String::new()),
            ("type".to_string(), "output".to_string()),
        ])]
    );

    let iso = "2026-08-06T04:34:56.000Z";
    let expected = format!(
        concat!(
            "[{iso}] Generation started — submitting to {pod} (ComfyUI shared websocket, client_id: client-1, prompt_id: p-1)\n",
            "[{iso}] Event: prompt_queued prompt_id=p-1 number=1 node_errors={{}}\n",
            "[{iso}] Event: executing node=3 prompt_id=p-1\n",
            "[{iso}] Event: imagepreview.update image=<{image_len} chars> node_id=3 prompt_id=p-1\n",
            "[{iso}] Captured preview image from node 3 (image/png, {preview_len} bytes)\n",
            "[{iso}] Event: executed node=9 prompt_id=p-1 output={output_json}\n",
            "[{iso}] Event: execution_success prompt_id=p-1\n",
            "[{iso}] Captured executed output 'out.png' from node 9 (image/png, {view_len} bytes)\n",
            "[{iso}] Persisted result payload(s) to asset files under generation/{generation}/\n",
            "[{iso}] Generation COMPLETED in 0.0s — 5 event(s), 2 result(s)\n",
        ),
        iso = iso,
        pod = pod_url,
        image_len = preview_image.len(),
        preview_len = preview_bytes.len(),
        output_json = serde_json::to_string(&output).unwrap(),
        view_len = view_bytes.len(),
        generation = GENERATION,
    );
    assert_eq!(read_log(&store, WORKFLOW, GENERATION).await, expected);

    server.stop().await;
}

#[tokio::test]
async fn interrupted_is_a_completion_with_zero_results_and_no_assets_folder() {
    let root = TempRoot::new("interrupted");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![event("execution_interrupted", json!({"prompt_id": "p-1"}))],
    )
    .await;
    assert_eq!(
        outcome,
        TrackingOutcome {
            status: TrackingStatus::Completed,
            error: None,
            event_count: 1,
            result_count: 0,
            generated_time: Some("0.0s".to_string()),
            completed_date: Some("2026-08-06T04:34:56.000Z".to_string()),
            persisted: true,
        }
    );
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.status, GenerationStatus::Completed);
    assert_eq!(entry.phase, Some(GenerationPhase::Completed));
    assert_eq!(entry.error, None);
    assert!(entry.result.is_empty());
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    assert!(
        tokio::fs::metadata(&paths.assets).await.is_err(),
        "a zero-result completion never creates the asset folder"
    );
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert_eq!(
        log,
        concat!(
            "[2026-08-06T04:34:56.000Z] Generation started — submitting to http://127.0.0.1:1/ (ComfyUI shared websocket, client_id: client-1, prompt_id: p-1)\n",
            "[2026-08-06T04:34:56.000Z] Event: execution_interrupted prompt_id=p-1\n",
            "[2026-08-06T04:34:56.000Z] Generation COMPLETED in 0.0s — 1 event(s), 0 result(s)\n",
        )
    );
}

#[tokio::test]
async fn execution_error_persists_the_exact_failure_and_log_trail() {
    let root = TempRoot::new("failure");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![event(
            "execution_error",
            json!({"prompt_id": "p-1", "exception_message": "CUDA out of memory"}),
        )],
    )
    .await;
    assert_eq!(
        outcome,
        TrackingOutcome {
            status: TrackingStatus::Failed,
            error: Some("CUDA out of memory".to_string()),
            event_count: 1,
            result_count: 0,
            generated_time: Some("0.0s".to_string()),
            completed_date: Some("2026-08-06T04:34:56.000Z".to_string()),
            persisted: true,
        }
    );
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.status, GenerationStatus::Failed);
    assert_eq!(entry.phase, Some(GenerationPhase::Failed));
    assert_eq!(entry.error.as_deref(), Some("CUDA out of memory"));
    assert!(entry.result.is_empty());
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert_eq!(
        log,
        concat!(
            "[2026-08-06T04:34:56.000Z] Generation started — submitting to http://127.0.0.1:1/ (ComfyUI shared websocket, client_id: client-1, prompt_id: p-1)\n",
            "[2026-08-06T04:34:56.000Z] Event: execution_error prompt_id=p-1 exception_message=CUDA out of memory\n",
            "[2026-08-06T04:34:56.000Z] Terminal error (execution_error): CUDA out of memory\n",
            "[2026-08-06T04:34:56.000Z] Generation FAILED in 0.0s: CUDA out of memory (1 event(s), 0 result(s))\n",
        )
    );
}

#[tokio::test]
async fn prompt_error_uses_the_error_field_then_the_generic_message() {
    let root = TempRoot::new("prompt-error");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![event("prompt_error", json!({"error": "pod died"}))],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Failed);
    assert_eq!(outcome.error.as_deref(), Some("pod died"));
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.error.as_deref(), Some("pod died"));

    // A terminal without exception_message/error uses the generic text.
    let root = TempRoot::new("prompt-error-generic");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;
    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![event("prompt_error", json!({"prompt_id": "p-1"}))],
    )
    .await;
    assert_eq!(
        outcome.error.as_deref(),
        Some("Generation failed (prompt_error)")
    );
}

#[tokio::test]
async fn missing_generation_aborts_without_recreating_the_record() {
    let root = TempRoot::new("missing");
    let (store, _offset) = store_with_mock_clock(root.path());
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![event("execution_success", json!({"prompt_id": "p-1"}))],
    )
    .await;
    assert_eq!(
        outcome,
        TrackingOutcome {
            status: TrackingStatus::Aborted,
            error: None,
            event_count: 0,
            result_count: 0,
            generated_time: None,
            completed_date: None,
            persisted: false,
        }
    );
    assert!(
        store
            .read_generation(WORKFLOW, GENERATION)
            .await
            .unwrap()
            .is_none()
    );
    assert!(tokio::fs::metadata(&paths.json).await.is_err());
    assert!(tokio::fs::metadata(&paths.assets).await.is_err());
    // The origin still writes the explanatory trail next to the absent json.
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert_eq!(
        log,
        concat!(
            "[2026-08-06T04:34:56.000Z] Generation started — submitting to http://127.0.0.1:1/ (ComfyUI shared websocket, client_id: client-1, prompt_id: p-1)\n",
            "[2026-08-06T04:34:56.000Z] Generation 'gen-1' not found — aborting background processing\n",
        )
    );
}

#[tokio::test]
async fn fail_generation_submission_writes_the_historical_failure_shape() {
    let root = TempRoot::new("fail-submission");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    fail_generation_submission(
        &store,
        WORKFLOW,
        GENERATION,
        "Pod returned HTTP 400",
        Some(2),
    )
    .await;

    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .expect("the generation exists");
    assert_eq!(entry.status, GenerationStatus::Failed);
    assert_eq!(entry.phase, Some(GenerationPhase::Failed));
    assert_eq!(entry.error.as_deref(), Some("Pod returned HTTP 400"));
    assert!(entry.result.is_empty());
    assert_eq!(entry.generated_time, None);
    assert_eq!(
        entry.completed_date.as_deref(),
        Some("2026-08-06T04:34:56.000Z")
    );
    assert_eq!(entry.attempts, Some(2));
    assert_eq!(
        read_log(&store, WORKFLOW, GENERATION).await,
        "[2026-08-06T04:34:56.000Z] Generation FAILED at submission: Pod returned HTTP 400\n"
    );

    // Omitting attempts preserves the field's absence, and a missing record is
    // a silent no-op (never a panic/recreation).
    let root = TempRoot::new("fail-submission-missing");
    let (store, _offset) = store_with_mock_clock(root.path());
    fail_generation_submission(&store, WORKFLOW, GENERATION, "gone", None).await;
    assert!(
        store
            .read_generation(WORKFLOW, GENERATION)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn deletion_mid_run_stops_updates_and_recreates_nothing() {
    let root = TempRoot::new("deleted-mid-run");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();

    let (tx, mut rx) = mpsc::unbounded_channel::<TrackingEvent>();
    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    let handle = tokio::spawn(track_generation(
        store.clone(),
        reqwest::Client::new(),
        tracking_config("http://127.0.0.1:1/", "p-1"),
        stream,
    ));

    // Wait until the tracker has marked the record processing.
    wait_for(|| {
        let store = store.clone();
        async move {
            store
                .read_generation(WORKFLOW, GENERATION)
                .await
                .ok()
                .flatten()
                .map(|entry| entry.status == GenerationStatus::Processing)
                .unwrap_or(false)
        }
    })
    .await;

    tx.send(preview_event(b"preview-payload", "image/png", "3", "p-1"))
        .unwrap();
    // Wait until the captured payload actually materialized (the hidden .part
    // file appears), so deletion races no in-flight write.
    wait_for(|| async {
        let mut entries = match tokio::fs::read_dir(&paths.assets).await {
            Ok(entries) => entries,
            Err(_) => return false,
        };
        entries.next_entry().await.ok().flatten().is_some()
    })
    .await;
    wait_for(|| {
        let store = store.clone();
        async move {
            try_read_log(&store, WORKFLOW, GENERATION)
                .await
                .is_some_and(|log| log.contains("Captured preview"))
        }
    })
    .await;

    assert!(store.delete_generation(WORKFLOW, GENERATION).await.unwrap());
    tx.send(event("execution_success", json!({"prompt_id": "p-1"})))
        .unwrap();

    let outcome = handle.await.expect("the tracker task did not panic");
    assert_eq!(outcome.status, TrackingStatus::Aborted);
    assert!(!outcome.persisted);
    assert_eq!(outcome.result_count, 0);
    assert!(
        store
            .read_generation(WORKFLOW, GENERATION)
            .await
            .unwrap()
            .is_none()
    );
    assert!(tokio::fs::metadata(&paths.json).await.is_err());
    assert!(tokio::fs::metadata(&paths.assets).await.is_err());
    assert!(
        tokio::fs::metadata(&paths.log).await.is_err(),
        "no terminal line may recreate the deleted .log"
    );
}

#[tokio::test]
async fn mixed_complete_chunked_and_preview_results_keep_capture_order() {
    let root = TempRoot::new("mixed-order");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let complete_payload = b"legacy-video";
    let preview_bytes = b"preview-bytes";
    let events = vec![
        event(
            "server_client_data",
            json!({
                "files": [
                    {"filename": "legacy.mp4", "data": b64(complete_payload), "format": "mp4"},
                    {"filename": "skip.zip", "data": b64(b"zip"), "format": "zip"},
                ],
                "prompt_id": "p-1",
            }),
        ),
        // Out-of-order chunk frames: slot 1 first, slot 0 last.
        chunk_event("t-1", "chunked.webm", "webm", 1, 2, "bG8="),
        chunk_event("t-1", "chunked.webm", "webm", 0, 2, "aGVs"),
        preview_event(preview_bytes, "image/png", "5", "p-1"),
        event("execution_success", json!({"prompt_id": "p-1"})),
    ];

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        events,
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.result_count, 3);

    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        entry.result,
        vec![
            GenerationResultItem {
                kind: GenerationResultKind::Video,
                url: "file:0.mp4".to_string(),
                mime_type: "video/mp4".to_string(),
                size: complete_payload.len() as u64,
                node_id: String::new(),
                tags: Vec::new(),
                extra: Map::new(),
            },
            GenerationResultItem {
                kind: GenerationResultKind::Video,
                url: "file:1.webm".to_string(),
                mime_type: "video/webm".to_string(),
                size: 5,
                node_id: String::new(),
                tags: Vec::new(),
                extra: Map::new(),
            },
            GenerationResultItem {
                kind: GenerationResultKind::Image,
                url: "file:2.png".to_string(),
                mime_type: "image/png".to_string(),
                size: preview_bytes.len() as u64,
                node_id: "5".to_string(),
                tags: Vec::new(),
                extra: Map::new(),
            },
        ]
    );
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    assert_eq!(
        tokio::fs::read(paths.assets.join("0.mp4")).await.unwrap(),
        complete_payload
    );
    assert_eq!(
        tokio::fs::read(paths.assets.join("1.webm")).await.unwrap(),
        b"hello"
    );
    assert_eq!(
        tokio::fs::read(paths.assets.join("2.png")).await.unwrap(),
        preview_bytes
    );
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert!(log.contains("Captured server_client_data file 'legacy.mp4' (video/mp4, 12 bytes)"));
    assert!(log.contains(
        "Captured server_client_data file 'chunked.webm' (assembled from 2 chunk frames) (video/webm, 5 bytes)"
    ));
    assert!(log.contains("Captured preview image from node 5 (image/png, 13 bytes)"));
    assert!(log.contains("Generation COMPLETED in 0.0s — 5 event(s), 3 result(s)"));
}

#[tokio::test]
async fn native_image_video_and_audio_outputs_download_in_output_order() {
    let root = TempRoot::new("native-media");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let still = b"webp-bytes";
    let clip = b"mp4-bytes";
    let tone = b"mp3-bytes";
    let server = FakeServer::start(
        vec![
            ("still.webp", "image/webp", still.to_vec()),
            ("clip.mp4", "video/mp4", clip.to_vec()),
            ("tone.mp3", "audio/mpeg", tone.to_vec()),
        ],
        0,
    )
    .await;
    let pod_url = server.pod_url();
    let output = json!({
        "images": [{"filename": "still.webp", "subfolder": "imgs", "type": "output"}],
        "videos": [{"filename": "clip.mp4", "subfolder": "videos", "type": "output"}],
        "audio": [{"filename": "tone.mp3", "subfolder": "", "type": "output"}],
    });
    let outcome = run_tracker(
        &store,
        tracking_config(&pod_url, "p-1"),
        vec![
            event(
                "executed",
                json!({"node": "7", "prompt_id": "p-1", "output": output}),
            ),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.result_count, 3);

    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        entry.result,
        vec![
            GenerationResultItem {
                kind: GenerationResultKind::Image,
                url: "file:0.webp".to_string(),
                mime_type: "image/webp".to_string(),
                size: still.len() as u64,
                node_id: "7".to_string(),
                tags: Vec::new(),
                extra: Map::new(),
            },
            GenerationResultItem {
                kind: GenerationResultKind::Video,
                url: "file:1.mp4".to_string(),
                mime_type: "video/mp4".to_string(),
                size: clip.len() as u64,
                node_id: "7".to_string(),
                tags: Vec::new(),
                extra: Map::new(),
            },
            GenerationResultItem {
                kind: GenerationResultKind::Audio,
                url: "file:2.mp3".to_string(),
                mime_type: "audio/mpeg".to_string(),
                size: tone.len() as u64,
                node_id: "7".to_string(),
                tags: Vec::new(),
                extra: Map::new(),
            },
        ]
    );
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    assert_eq!(
        tokio::fs::read(paths.assets.join("0.webp")).await.unwrap(),
        still
    );
    assert_eq!(
        tokio::fs::read(paths.assets.join("1.mp4")).await.unwrap(),
        clip
    );
    assert_eq!(
        tokio::fs::read(paths.assets.join("2.mp3")).await.unwrap(),
        tone
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 3);
    assert_eq!(
        requests[0],
        HashMap::from([
            ("filename".to_string(), "still.webp".to_string()),
            ("subfolder".to_string(), "imgs".to_string()),
            ("type".to_string(), "output".to_string()),
        ])
    );
    assert_eq!(
        requests[1],
        HashMap::from([
            ("filename".to_string(), "clip.mp4".to_string()),
            ("subfolder".to_string(), "videos".to_string()),
            ("type".to_string(), "output".to_string()),
        ])
    );
    assert_eq!(
        requests[2],
        HashMap::from([
            ("filename".to_string(), "tone.mp3".to_string()),
            ("subfolder".to_string(), String::new()),
            ("type".to_string(), "output".to_string()),
        ])
    );
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert!(
        log.contains("Captured executed output 'still.webp' from node 7 (image/webp, 10 bytes)")
    );
    assert!(log.contains("Captured executed output 'clip.mp4' from node 7 (video/mp4, 9 bytes)"));
    assert!(log.contains("Captured executed output 'tone.mp3' from node 7 (audio/mpeg, 9 bytes)"));

    server.stop().await;
}

#[tokio::test]
async fn native_downloads_are_bounded_and_partial_failures_compact_indices() {
    let root = TempRoot::new("download-bound");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let files = (0..8)
        .map(|index| {
            let name = format!("slow-{index}.png");
            (name, "image/png", vec![index as u8; 4])
        })
        .collect::<Vec<_>>();
    let borrowed = files
        .iter()
        .map(|(name, content_type, bytes)| (name.as_str(), *content_type, bytes.clone()))
        .collect::<Vec<_>>();
    let server = FakeServer::start(borrowed, 60).await;
    let pod_url = server.pod_url();

    let descriptors = files
        .iter()
        .map(|(name, _, _)| json!({"filename": name, "subfolder": "", "type": "output"}))
        .collect::<Vec<_>>();
    let outcome = run_tracker(
        &store,
        tracking_config(&pod_url, "p-1"),
        vec![
            event(
                "executed",
                json!({"node": "1", "prompt_id": "p-1", "output": {"images": descriptors}}),
            ),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.result_count, 8);
    assert_eq!(
        server.max_concurrent(),
        RESULT_DOWNLOAD_CONCURRENCY,
        "downloads must be bounded by RESULT_DOWNLOAD_CONCURRENCY"
    );
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        entry
            .result
            .iter()
            .map(|item| item.url.clone())
            .collect::<Vec<_>>(),
        (0..8)
            .map(|index| format!("file:{index}.png"))
            .collect::<Vec<_>>()
    );
    server.stop().await;

    // Partial failure: the missing native file is omitted and the following
    // preview takes its final index, so every file: name still matches its
    // /result/{index}.
    let root = TempRoot::new("download-partial");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;
    let server = FakeServer::start(vec![("good.png", "image/png", b"good".to_vec())], 0).await;
    let pod_url = server.pod_url();
    let outcome = run_tracker(
        &store,
        tracking_config(&pod_url, "p-1"),
        vec![
            event(
                "executed",
                json!({
                    "node": "2",
                    "prompt_id": "p-1",
                    "output": {"images": [
                        {"filename": "missing.png", "subfolder": "", "type": "output"},
                        {"filename": "good.png", "subfolder": "", "type": "output"}
                    ]}
                }),
            ),
            preview_event(b"after", "image/png", "3", "p-1"),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.result_count, 2);
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.result[0].url, "file:0.png");
    assert_eq!(entry.result[0].size, 4);
    assert_eq!(entry.result[1].url, "file:1.png");
    assert_eq!(entry.result[1].size, 5);
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    assert_eq!(
        tokio::fs::read(paths.assets.join("0.png")).await.unwrap(),
        b"good"
    );
    assert_eq!(
        tokio::fs::read(paths.assets.join("1.png")).await.unwrap(),
        b"after"
    );
    assert!(
        tokio::fs::metadata(paths.assets.join("2.png"))
            .await
            .is_err()
    );
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert!(log.contains("Failed to capture executed output 'missing.png' from node 2: HTTP 404"));
    assert!(log.contains("Captured executed output 'good.png' from node 2 (image/png, 4 bytes)"));
    server.stop().await;
}

#[tokio::test]
async fn cross_protocol_duplicate_filename_is_captured_once() {
    let root = TempRoot::new("dedupe");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let server = FakeServer::start(vec![("same.png", "image/png", b"native".to_vec())], 0).await;
    let pod_url = server.pod_url();
    let outcome = run_tracker(
        &store,
        tracking_config(&pod_url, "p-1"),
        vec![
            event(
                "server_client_data",
                json!({"files": [{"filename": "same.png", "data": b64(b"inline"), "format": "png"}], "prompt_id": "p-1"}),
            ),
            event(
                "executed",
                json!({"node": "4", "prompt_id": "p-1", "output": {"images": [{"filename": "same.png", "subfolder": "", "type": "output"}]}}),
            ),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.result_count, 1);
    assert!(
        server.requests().is_empty(),
        "the already-captured filename must not be downloaded again"
    );
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.result[0].url, "file:0.png");
    assert_eq!(entry.result[0].size, 6);
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    assert_eq!(
        tokio::fs::read(paths.assets.join("0.png")).await.unwrap(),
        b"inline"
    );
    server.stop().await;
}

#[tokio::test]
async fn timing_uses_js_tofixed_semantics_from_tracking_start() {
    let root = TempRoot::new("timing");
    let (store, offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let (tx, mut rx) = mpsc::unbounded_channel::<TrackingEvent>();
    let stream = futures_util::stream::poll_fn(move |cx| rx.poll_recv(cx));
    let handle = tokio::spawn(track_generation(
        store.clone(),
        reqwest::Client::new(),
        tracking_config("http://127.0.0.1:1/", "p-1"),
        stream,
    ));

    wait_for(|| {
        let store = store.clone();
        async move {
            store
                .read_generation(WORKFLOW, GENERATION)
                .await
                .ok()
                .flatten()
                .map(|entry| entry.status == GenerationStatus::Processing)
                .unwrap_or(false)
        }
    })
    .await;
    tx.send(event("executing", json!({"node": "1", "prompt_id": "p-1"})))
        .unwrap();
    wait_for(|| {
        let store = store.clone();
        async move {
            try_read_log(&store, WORKFLOW, GENERATION)
                .await
                .is_some_and(|log| log.contains("Event: executing"))
        }
    })
    .await;

    offset.store(1_500, Ordering::Relaxed);
    tx.send(event("execution_success", json!({"prompt_id": "p-1"})))
        .unwrap();
    let outcome = handle.await.expect("the tracker task did not panic");
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.generated_time.as_deref(), Some("1.5s"));
    assert_eq!(
        outcome.completed_date.as_deref(),
        Some("2026-08-06T04:34:57.500Z")
    );
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.generated_time.as_deref(), Some("1.5s"));
    assert_eq!(
        entry.completed_date.as_deref(),
        Some("2026-08-06T04:34:57.500Z")
    );
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert!(log.contains(
        "[2026-08-06T04:34:57.500Z] Generation COMPLETED in 1.5s — 2 event(s), 0 result(s)\n"
    ));
}

#[tokio::test]
async fn incomplete_and_malformed_chunk_frames_capture_nothing() {
    let root = TempRoot::new("chunk-incomplete");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![
            // Only chunk 0 of a 2-chunk transfer: it must never complete.
            chunk_event("t-1", "partial.png", "png", 0, 2, "aGVs"),
            // Malformed frames are no-ops (expected by the source extractor).
            event(
                "server_client_data_chunk",
                json!({"transfer_id": "", "filename": "bad.png", "format": "png", "chunk_index": 0, "total_chunks": 1, "data": "aGVs"}),
            ),
            event(
                "server_client_data_chunk",
                json!({"transfer_id": "t-2", "filename": "bad.png", "format": "png", "chunk_index": 0, "total_chunks": 1, "data": ""}),
            ),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.event_count, 4);
    assert_eq!(outcome.result_count, 0);
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert!(entry.result.is_empty());
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    assert!(tokio::fs::metadata(&paths.assets).await.is_err());
}

#[tokio::test]
async fn concurrent_generations_do_not_share_results_logs_or_chunks() {
    let root = TempRoot::new("concurrent-generations");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, "gen-a").await;
    seed_generation(&store, WORKFLOW, "gen-b").await;

    let config_a = TrackingConfig::new(WORKFLOW, "gen-a", "http://127.0.0.1:1/", "prompt-a")
        .with_client_id("client-a");
    let config_b = TrackingConfig::new(WORKFLOW, "gen-b", "http://127.0.0.1:1/", "prompt-b")
        .with_client_id("client-b");

    let events_a = vec![
        // Chunk transfer ids are deliberately identical across both runs: the
        // per-generation assembler must keep their slots isolated.
        chunk_event_for("shared-transfer", "a.gif", "gif", 1, 2, "bG8=", "prompt-a"),
        chunk_event_for("shared-transfer", "a.gif", "gif", 0, 2, "aGVs", "prompt-a"),
        preview_event(b"a-preview", "image/png", "1", "prompt-a"),
        event("execution_success", json!({"prompt_id": "prompt-a"})),
    ];
    let events_b = vec![
        chunk_event_for("shared-transfer", "b.gif", "gif", 0, 2, "aGVs", "prompt-b"),
        chunk_event_for("shared-transfer", "b.gif", "gif", 1, 2, "bG8=", "prompt-b"),
        preview_event(b"b-preview", "image/png", "2", "prompt-b"),
        event(
            "execution_error",
            json!({"prompt_id": "prompt-b", "exception_message": "b failed"}),
        ),
    ];

    let (outcome_a, outcome_b) = tokio::join!(
        run_tracker(&store, config_a, events_a),
        run_tracker(&store, config_b, events_b),
    );
    assert_eq!(outcome_a.status, TrackingStatus::Completed);
    assert_eq!(outcome_a.result_count, 2);
    assert_eq!(outcome_b.status, TrackingStatus::Failed);
    assert_eq!(outcome_b.result_count, 2);
    assert_eq!(outcome_b.error.as_deref(), Some("b failed"));

    let entry_a = store
        .read_generation(WORKFLOW, "gen-a")
        .await
        .unwrap()
        .unwrap();
    let entry_b = store
        .read_generation(WORKFLOW, "gen-b")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry_a.status, GenerationStatus::Completed);
    assert_eq!(entry_b.status, GenerationStatus::Failed);
    assert_eq!(
        entry_a
            .result
            .iter()
            .map(|item| (item.url.as_str(), item.size))
            .collect::<Vec<_>>(),
        vec![("file:0.gif", 5), ("file:1.png", 9)]
    );
    assert_eq!(
        entry_b
            .result
            .iter()
            .map(|item| (item.url.as_str(), item.size))
            .collect::<Vec<_>>(),
        vec![("file:0.gif", 5), ("file:1.png", 9)]
    );

    let paths_a = store.generation_paths(WORKFLOW, "gen-a").unwrap();
    let paths_b = store.generation_paths(WORKFLOW, "gen-b").unwrap();
    assert_eq!(
        tokio::fs::read(paths_a.assets.join("0.gif")).await.unwrap(),
        b"hello"
    );
    assert_eq!(
        tokio::fs::read(paths_a.assets.join("1.png")).await.unwrap(),
        b"a-preview"
    );
    assert_eq!(
        tokio::fs::read(paths_b.assets.join("0.gif")).await.unwrap(),
        b"hello"
    );
    assert_eq!(
        tokio::fs::read(paths_b.assets.join("1.png")).await.unwrap(),
        b"b-preview"
    );

    let log_a = read_log(&store, WORKFLOW, "gen-a").await;
    let log_b = read_log(&store, WORKFLOW, "gen-b").await;
    assert!(log_a.contains("prompt_id: prompt-a"));
    assert!(log_a.contains("Captured preview image from node 1"));
    assert!(!log_a.contains("prompt-b"));
    assert!(!log_a.contains("b-preview"));
    assert!(log_b.contains("prompt_id: prompt-b"));
    assert!(log_b.contains("Terminal error (execution_error): b failed"));
    assert!(!log_b.contains("prompt-a"));
    assert!(!log_b.contains("a-preview"));
}

#[tokio::test]
async fn node_errors_fail_immediately_without_waiting_for_an_event() {
    let root = TempRoot::new("node-errors");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let node_errors = json!({"9": {"errors": ["bad widget"]}});
    let config =
        tracking_config("http://127.0.0.1:1/", "p-1").with_node_errors(node_errors.clone());
    let outcome = run_tracker(&store, config, Vec::new()).await;
    let expected_message = format!(
        "Prompt validation failed: {}",
        serde_json::to_string(&node_errors).unwrap()
    );
    assert_eq!(
        outcome,
        TrackingOutcome {
            status: TrackingStatus::Failed,
            error: Some(expected_message.clone()),
            event_count: 0,
            result_count: 0,
            generated_time: Some("0.0s".to_string()),
            completed_date: Some("2026-08-06T04:34:56.000Z".to_string()),
            persisted: true,
        }
    );
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.status, GenerationStatus::Failed);
    assert_eq!(entry.phase, Some(GenerationPhase::Failed));
    assert_eq!(entry.error.as_deref(), Some(expected_message.as_str()));
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert!(log.contains(&format!("[2026-08-06T04:34:56.000Z] {expected_message}\n")));
    assert!(log.contains(&format!(
        "[2026-08-06T04:34:56.000Z] Generation FAILED in 0.0s: {expected_message} (0 event(s), 0 result(s))\n"
    )));
}

#[tokio::test]
async fn only_the_prompts_events_and_broadcasts_participate() {
    let root = TempRoot::new("filter");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![
            preview_event(b"other", "image/png", "9", "other-prompt"),
            // A broadcast preview (no prompt_id) reaches every subscriber.
            event(
                "imagepreview.update",
                json!({"image": format!("data:image/png;base64,{}", b64(b"broadcast")), "node_id": "2"}),
            ),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.event_count, 2);
    assert_eq!(outcome.result_count, 1);
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert!(!log.contains("other-prompt"));
    assert!(log.contains("Captured preview image from node 2 (image/png, 9 bytes)"));
}

#[tokio::test]
async fn a_stream_that_ends_without_a_terminal_fails_like_socket_death() {
    let root = TempRoot::new("stream-ended");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![event("executing", json!({"node": "1", "prompt_id": "p-1"}))],
    )
    .await;
    assert_eq!(
        outcome,
        TrackingOutcome {
            status: TrackingStatus::Failed,
            error: Some(STREAM_CLOSED_ERROR.to_string()),
            event_count: 2,
            result_count: 0,
            generated_time: Some("0.0s".to_string()),
            completed_date: Some("2026-08-06T04:34:56.000Z".to_string()),
            persisted: true,
        }
    );
    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.status, GenerationStatus::Failed);
    assert_eq!(entry.error.as_deref(), Some(STREAM_CLOSED_ERROR));
    let log = read_log(&store, WORKFLOW, GENERATION).await;
    assert!(log.contains(&format!(
        "Event: prompt_error error={STREAM_CLOSED_ERROR}\n"
    )));
    assert!(log.contains(&format!(
        "Terminal error (prompt_error): {STREAM_CLOSED_ERROR}\n"
    )));
}

#[tokio::test]
async fn malformed_legacy_payloads_materialize_with_node_base64_semantics() {
    let root = TempRoot::new("node-base64");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    // Both payloads are malformed by strict RFC 4648 rules yet decodable by
    // Node: a lone trailing symbol is ignored, and '=' stops the decode after
    // the bytes encoded by its quartet prefix. Node bytes: 000000 and 00.
    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![
            event(
                "server_client_data",
                json!({"files": [
                    {"filename": "a.png", "data": "AAAAA", "format": "png"},
                    {"filename": "b.png", "data": "AA=A", "format": "png"},
                ], "prompt_id": "p-1"}),
            ),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.result_count, 2);

    let entry = store
        .read_generation(WORKFLOW, GENERATION)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        entry
            .result
            .iter()
            .map(|item| (item.url.as_str(), item.size))
            .collect::<Vec<_>>(),
        vec![("file:0.png", 3), ("file:1.png", 1)]
    );
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    assert_eq!(
        tokio::fs::read(paths.assets.join("0.png")).await.unwrap(),
        vec![0, 0, 0]
    );
    assert_eq!(
        tokio::fs::read(paths.assets.join("1.png")).await.unwrap(),
        vec![0]
    );
}

#[tokio::test]
async fn complete_file_captures_never_keep_base64_in_the_json() {
    let root = TempRoot::new("no-base64");
    let (store, _offset) = store_with_mock_clock(root.path());
    seed_generation(&store, WORKFLOW, GENERATION).await;

    let payload = vec![0xABu8; 4096];
    let outcome = run_tracker(
        &store,
        tracking_config("http://127.0.0.1:1/", "p-1"),
        vec![
            event(
                "server_client_data",
                json!({"files": [{"filename": "big.png", "data": b64(&payload), "format": "png"}], "prompt_id": "p-1"}),
            ),
            event("execution_success", json!({"prompt_id": "p-1"})),
        ],
    )
    .await;
    assert_eq!(outcome.status, TrackingStatus::Completed);
    assert_eq!(outcome.result_count, 1);
    let paths = store.generation_paths(WORKFLOW, GENERATION).unwrap();
    let json_text = tokio::fs::read_to_string(&paths.json).await.unwrap();
    let encoded = b64(&payload);
    assert!(!json_text.contains("data:"));
    assert!(!json_text.contains(encoded.as_str()));
    assert_eq!(
        tokio::fs::read(paths.assets.join("0.png")).await.unwrap(),
        payload
    );
}
