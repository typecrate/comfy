//! Clock and timestamp helpers shared by the store, the run orchestrator and
//! the log trail.
//!
//! TypeScript origin: `new Date()` / `Date.prototype.toISOString()` and the
//! LOCAL `YYYYMMDD-HHMMSS` id shape in `workflow-create.ts:13-22` and
//! `generation-store.ts:184-193` (WORKFLOW folders only in this port; the
//! generation fallback id is a Rust-only `DDHHMMSS` - see
//! [`generation_timestamp_id`]).
//!
//! TWO CLOCKS, DELIBERATELY:
//!   * PERSISTED timestamps (`createdDate`, `modifiedDate`, `completedDate`,
//!     `.log` line prefixes) are UTC ISO strings with exactly three fractional
//!     digits - byte-identical to `toISOString()` (`src/time.rs::iso_millis`).
//!   * FILE/ID names are LOCAL wall-clock stamps: workflow folders use
//!     `YYYYMMDD-HHMMSS` ([`timestamp_id`]) and generation fallback ids use
//!     `DDHHMMSS` ([`generation_timestamp_id`]). Local, not UTC:
//!     `vi.setSystemTime(new Date(2026, 7, 6, 12, 34, 56))` in the origin
//!     tests pins exactly the local components.
//!
//! TESTS AND REPLAY: every store takes an `Arc<dyn Clock>`, so a test (or a
//! deterministic replay harness) pins "now" without touching process globals.
//! `SystemClock` is the production implementation.

use chrono::{DateTime, Local, Utc};

/// Injectable clock. Implemented by [`SystemClock`] in production and
/// [`FixedClock`] in deterministic tests.
///
/// Returning `DateTime<Local>` (not UTC) is intentional: the local wall-clock
/// components are load-bearing for the `YYYYMMDD-HHMMSS` / `DDHHMMSS` file ids,
/// and converting a UTC instant back to local at formatting time would use the
/// current zone offset rather than the offset in force at `now`.
pub trait Clock: Send + Sync {
    /// The current instant in the machine's local time zone.
    fn now(&self) -> DateTime<Local>;
}

/// Production clock: `new Date()`.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> DateTime<Local> {
        Local::now()
    }
}

/// A clock pinned to one local instant. Public because the store's integration
/// tests (and any deterministic replay driver) need exact ids/timestamps.
///
/// `Clone` + `Send + Sync`: `DateTime<Local>` carries only the offset, so it is
/// safe to share between the gateway and both worker listeners.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FixedClock {
    local: DateTime<Local>,
}

impl FixedClock {
    /// Pin the clock to a local instant.
    pub fn new(local: DateTime<Local>) -> Self {
        Self { local }
    }

    /// Pin the clock from a UTC instant, preserving the machine's CURRENT local
    /// offset (the same instant `new Date(iso)` represents).
    pub fn from_utc(value: DateTime<Utc>) -> Self {
        Self {
            local: value.with_timezone(&Local),
        }
    }

    /// The pinned instant.
    pub fn instant(&self) -> &DateTime<Local> {
        &self.local
    }
}

impl Clock for FixedClock {
    fn now(&self) -> DateTime<Local> {
        self.local
    }
}

/// Format an instant exactly as `Date.prototype.toISOString()` does:
/// `YYYY-MM-DDTHH:MM:SS.sssZ` in UTC with exactly three fractional digits.
///
/// `chrono`'s `%.3f` truncates sub-millisecond precision, matching the JS Date
/// model (Date stores whole milliseconds only).
pub fn iso_millis(value: &DateTime<Local>) -> String {
    iso_millis_utc(&value.with_timezone(&Utc))
}

/// UTC variant of [`iso_millis`], for helpers that already hold a UTC instant.
pub fn iso_millis_utc(value: &DateTime<Utc>) -> String {
    value.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()
}

/// Format the LOCAL wall clock exactly like the historical
/// `timestampFolder()` / `timestampFile()`: `YYYYMMDD-HHMMSS`, zero-padded.
///
/// Deliberately local: a WORKFLOW created at 12:34:56 local time is named
/// `...-123456` in every zone, which is what the origin tests assert. This is
/// the workflow-folder id shape only; generation fallback ids use the shorter
/// [`generation_timestamp_id`] (see its doc).
pub fn timestamp_id(value: &DateTime<Local>) -> String {
    value.format("%Y%m%d-%H%M%S").to_string()
}

/// Format the LOCAL wall clock as a GENERATION fallback-id stamp:
/// `DDHHMMSS` (day of month, hour, minute, second; zero-padded).
///
/// Rust-only naming change: generation ids no longer carry the month/year, so
/// the dashboard's Result Viewer labels stay short (`Default_06123456`) while
/// workflow folders keep the full `YYYYMMDD-HHMMSS` id. Local, not UTC, for the
/// same reason as [`timestamp_id`]: the id components are the wall-clock
/// components in force when the record was created.
///
/// Collision suffixing (`-01`, `-02`, ...) is unchanged and handled by the
/// store's `reserve_generation_record`; the short stamp only means collisions
/// become reachable within a day rather than within a second.
pub fn generation_timestamp_id(value: &DateTime<Local>) -> String {
    value.format("%d%H%M%S").to_string()
}

/// Format an elapsed duration as the generation record's `generatedTime`
/// (`generation-tracking.ts`: `` `${(elapsedMs / 1000).toFixed(1)}s` ``).
///
/// EXACT ECMAScript `toFixed(1)`, not an integer approximation. The JS
/// algorithm is defined on the exact binary-double value of `ms / 1000`:
/// choose the integer `n` minimising `|n / 10 - x|`, and on an exact tie pick
/// the LARGER `n`. A naive `(ms + 50) / 100` double-rounds through binary:
/// for 150 ms the double `0.15` is just BELOW 0.15, so JS prints `"0.1s"`
/// while integer rounding prints `"0.2s"`; 250 ms is an exact binary tie and
/// JS prints `"0.3s"`. This helper therefore decomposes the double and does
/// the comparison with exact integer arithmetic.
///
/// `milliseconds` is a whole `u64`, so `milliseconds as f64 / 1000.0` is
/// exactly the JS double division (`Number(ms) / 1000`). Values through
/// `u64::MAX` stay below `10^21`, so ECMAScript's exponential fallback for
/// `toFixed` is unreachable and the fixed one-decimal rendering is total.
pub fn format_elapsed_millis(milliseconds: u64) -> String {
    let tenths = round_tenths_half_up(milliseconds as f64 / 1000.0);
    format!("{}.{}s", tenths / 10, tenths % 10)
}

/// Round a non-negative finite f64 to the nearest integer tenth, ties toward
/// the larger integer, as ECMAScript `toFixed(1)` specifies.
///
/// The value is `mantissa * 2^exponent` exactly, so `x * 10` is the rational
/// `mantissa * 10 * 2^exponent`. For the `u64` millisecond domain the exponent
/// is at most +2 (u64::MAX / 1000 is just below 2^55) and at least -62 (1 ms is
/// 0.001 s), so a u128 numerator and at most a 2^62 divisor are exact and
/// cannot overflow.
fn round_tenths_half_up(seconds: f64) -> u128 {
    if seconds == 0.0 {
        return 0;
    }
    let bits = seconds.to_bits();
    let exponent_bits = ((bits >> 52) & 0x7ff) as i32;
    let fraction = bits & ((1u64 << 52) - 1);
    // Normal numbers carry the implicit leading 1; subnormals do not. A
    // nonzero `milliseconds` never produces a subnormal here, but the
    // decomposition stays correct for one anyway.
    let (mantissa, exponent) = if exponent_bits == 0 {
        (fraction as u128, -1074)
    } else {
        ((fraction | (1u64 << 52)) as u128, exponent_bits - 1075)
    };
    let scaled = mantissa * 10;
    if exponent >= 0 {
        // x * 10 is already an integer: no rounding question exists.
        return scaled << exponent as u32;
    }
    let divisor = 1u128 << (-exponent) as u32;
    let quotient = scaled / divisor;
    let remainder = scaled % divisor;
    // remainder/divisor > 1/2 -> up; == 1/2 is the ECMAScript tie and also
    // rounds up; < 1/2 stays. Comparing doubled avoids any division.
    if remainder * 2 >= divisor {
        quotient + 1
    } else {
        quotient
    }
}

/// Parse an ISO-8601 timestamp written by [`iso_millis`] back into a UTC
/// instant. Returns `None` instead of throwing for anything unparseable, so a
/// hand-edited generation json can never break a queue-timing calculation.
pub fn parse_iso_millis(value: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|parsed| parsed.with_timezone(&Utc))
}

#[cfg(test)]
mod tests {
    use super::format_elapsed_millis;

    #[test]
    fn elapsed_format_matches_the_generated_javascript_to_fixed_oracle() {
        // Generated with `yarn vite-node` from the real JS engine (see
        // Temp/typecrate-comfy-t18a/time-oracle.ts during T18A). The fixture
        // carries every millisecond 0..=10_000, every multiple of 50 ms below
        // 50 s (the .05 s tie neighbourhood) and large values up to
        // u64::MAX. Rows are `<exact u64 milliseconds>\t<expected string>`.
        let fixture = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/time-to-fixed-1-corpus.tsv"
        ))
        .expect("the JavaScript toFixed(1) oracle fixture is checked in");
        let mut rows = 0usize;
        for line in fixture.lines() {
            let (milliseconds, expected) = line.split_once('\t').expect("TSV row");
            let milliseconds: u64 = milliseconds.parse().expect("u64 milliseconds");
            assert_eq!(
                format_elapsed_millis(milliseconds),
                expected,
                "milliseconds {milliseconds}"
            );
            rows += 1;
        }
        assert_eq!(rows, 10_828, "the oracle fixture must not silently shrink");
    }

    #[test]
    fn elapsed_format_has_the_exact_ecmascript_tie_and_binary_boundaries() {
        // Binary-double tie fidelity: 250 ms is the exactly representable
        // 0.25, so ECMAScript picks the larger tenth; 150 ms is the double
        // just below 0.15, so it cannot round up even though integer
        // rounding would. 50 ms is the double just above 0.05 and rounds up;
        // 25 ms stays down.
        assert_eq!(format_elapsed_millis(0), "0.0s");
        assert_eq!(format_elapsed_millis(25), "0.0s");
        assert_eq!(format_elapsed_millis(50), "0.1s");
        assert_eq!(format_elapsed_millis(150), "0.1s");
        assert_eq!(format_elapsed_millis(250), "0.3s");
        assert_eq!(format_elapsed_millis(350), "0.3s");
        assert_eq!(format_elapsed_millis(999), "1.0s");
        assert_eq!(format_elapsed_millis(1_000), "1.0s");
        assert_eq!(format_elapsed_millis(9_999), "10.0s");
        assert_eq!(format_elapsed_millis(10_000), "10.0s");
        // Large values are exact integers in this range, and u64::MAX still
        // renders in fixed notation (never ECMAScript's 1e21 fallback).
        assert_eq!(
            format_elapsed_millis(123_456_789_012_345),
            "123456789012.3s"
        );
        assert_eq!(format_elapsed_millis(u64::MAX), "18446744073709552.0s");
    }
}
