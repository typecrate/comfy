//! Shared fixture helpers for the typecrate-comfy foundation tests.
//!
//! Fixtures live under the REPO-ROOT `Temp/typecrate-comfy-t5/` directory (the
//! repository scratch rule: never OS temp), keyed by pid + a per-process
//! counter so concurrently running `cargo test` binaries cannot collide. Each
//! [`TempRoot`] deletes itself on drop.
//!
//! The clock is pinned per store so ids/timestamps are exact in any time zone:
//! a LOCAL components constructor is used where the `YYYYMMDD-HHMMSS` id shape
//! is asserted (local fields are the contract), and `FixedClock::from_utc` in
//! src/time.rs's own test where the exact UTC ISO literal is the contract.

#![allow(dead_code)] // each test binary uses a different subset of these helpers

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use chrono::{DateTime, Local, LocalResult, TimeZone, Utc};
use serde_json::Value;
use typecrate_comfy::store::ComfyStore;
use typecrate_comfy::time::FixedClock;

static NEXT_ROOT: AtomicU64 = AtomicU64::new(0);

/// A disposable directory below `<repo>/Temp/typecrate-comfy-t5/`.
pub struct TempRoot {
    path: PathBuf,
}

impl TempRoot {
    /// Create a fresh, empty root. The label only makes failures readable.
    pub fn new(label: &str) -> Self {
        let sequence = NEXT_ROOT.fetch_add(1, Ordering::Relaxed);
        let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../../Temp/typecrate-comfy-t5")
            .join(format!("{}-{sequence}-{label}", std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("the Temp fixture root is creatable");
        Self { path }
    }

    /// The root directory.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

/// A local instant built from wall-clock components - the same construction the
/// origin test uses (`new Date(2026, 7, 6, 12, 34, 56)`). `Ambiguous` picks the
/// earlier offset; `None` means the zone skipped that wall time, which no
/// reasonable test zone does at 12:34:56 - panic loudly if it ever happens.
pub fn local_time(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> DateTime<Local> {
    match Local.with_ymd_and_hms(year, month, day, hour, minute, second) {
        LocalResult::Single(value) => value,
        LocalResult::Ambiguous(earlier, _) => earlier,
        LocalResult::None => panic!(
            "the pinned local test time {year}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02} does not exist in this time zone"
        ),
    }
}

/// The UTC ISO-millis form of a local instant, computed independently of the
/// production formatter (used as the expected `createdDate`/`modifiedDate`).
pub fn iso_of(local: &DateTime<Local>) -> String {
    local
        .with_timezone(&Utc)
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string()
}

/// A `FixedClock` pinned to the local components, shared with the store.
pub fn fixed_clock(
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> (DateTime<Local>, Arc<dyn typecrate_comfy::time::Clock>) {
    let local = local_time(year, month, day, hour, minute, second);
    let clock: Arc<dyn typecrate_comfy::time::Clock> = Arc::new(FixedClock::new(local));
    (local, clock)
}

/// A store over `root` whose clock is pinned to the given local components.
pub fn store_at(
    root: &Path,
    year: i32,
    month: u32,
    day: u32,
    hour: u32,
    minute: u32,
    second: u32,
) -> (ComfyStore, DateTime<Local>) {
    let (local, clock) = fixed_clock(year, month, day, hour, minute, second);
    (ComfyStore::with_clock(root, clock), local)
}

/// Write a JSON document with the store's canonical 2-space formatting.
pub fn write_json(path: &Path, value: &Value) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("fixture directory is creatable");
    }
    std::fs::write(
        path,
        serde_json::to_string_pretty(value).expect("fixture value serializes"),
    )
    .expect("fixture json is writable");
}

/// Read and parse a JSON document from disk.
pub fn read_json(path: &Path) -> Value {
    let bytes = std::fs::read(path).expect("fixture json exists");
    serde_json::from_slice(&bytes).expect("fixture json parses")
}
