//! Static media mount for ComfyUI generation assets — Axum-native and streaming.
//!
//! This is the Rust port of the raw Node dispatcher at
//! `packages/underload/service/src/server/media.ts`; the HTTP behaviour is pinned
//! by that module's `start.test.ts` suite and by the canonical Swagger path
//! `/v1/comfy/media/comfy-workflows/{workflowId}/generation/{generateId}/{fileName}`.
//!
//! ## Integration contract (future transport worker)
//!
//! * Pass the **raw, still percent-encoded** path tail after the mount prefix as
//!   `raw_remainder`. Use `Uri::path()` / `OriginalUri`, never a pre-decoded
//!   `Path<String>` extractor: Axum decodes `%2F` to `/`, while the reference
//!   `decodeURI` keeps escapes of reserved URI characters literal.
//! * `None` means "not GET/HEAD" — fall through to the endpoint layer exactly
//!   like the TS dispatcher returning `false`. Everything else is a `Response`.
//! * The mount root is the database root that contains `comfy-workflows/...`.
//!
//! ## Reliability properties
//!
//! * No global lock, no shared mutable state, no whole-file buffering.
//! * GET opens the file once and streams it; dropping the response body (client
//!   went away) drops the `ReaderStream` and the file handle, stopping disk I/O.
//! * HEAD stats only — the file is never opened.
//! * Missing files, directories, permission/metadata errors and refused path
//!   shapes all collapse to the reference plain-text 404 (`Not found`).

use std::io;
use std::path::{Component, Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use axum::response::Response;
use bytes::{Bytes, BytesMut};
use futures_util::stream::{self, Stream};
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, SeekFrom};

/// Cache policy shared verbatim with the TS dispatcher. Assets are immutable
/// snapshots written once under a unique generation/id name, so a year of
/// `immutable` caching is safe (and removes repeat transfers entirely).
pub const MEDIA_CACHE_CONTROL: &str = "private, max-age=31536000, immutable";

/// Stream read ceiling, matching the reference's 4 MiB `highWaterMark`: each
/// reader poll costs a wake-up, so large media wants big reads. Small files and
/// ranges shrink the buffer to their exact remaining length (see
/// [`streaming_body`]) instead of allocating 4 MiB for a handful of bytes.
const MEDIA_STREAM_CAPACITY: usize = 4 * 1024 * 1024;

/// Reference 404 body — exact bytes, plain text, no newline.
const NOT_FOUND_TEXT: &str = "Not found";
/// Reference 404 content type — capital `UTF-8` is intentional (byte-for-byte
/// parity with `media.ts`; clients normalise the charset token).
const NOT_FOUND_CONTENT_TYPE: &str = "text/plain; charset=UTF-8";

/// Private Network Access allowance, same as the Hono middleware the media
/// mount bypasses (`start.ts`). Chrome blocks public→private fetches without it.
const PRIVATE_NETWORK_HEADER: HeaderName =
    HeaderName::from_static("access-control-allow-private-network");

/// A resolved, inclusive byte range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
    /// First byte offset (0-based, inclusive).
    pub start: u64,
    /// Last byte offset (inclusive).
    pub end: u64,
}

impl ByteRange {
    /// Number of bytes in the range; ranges are always valid (start <= end),
    /// so the count is never zero (`length` avoids a meaningless `is_empty`).
    pub fn length(self) -> u64 {
        self.end - self.start + 1
    }
}

/// Outcome of resolving a `Range` header against a known file size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeResolution {
    /// No header, a malformed header, or a multi-range header: serve the full
    /// body with `200` (the reference deliberately does not implement multipart
    /// ranges — Safari/Chrome only need single ranges for seeking).
    Full,
    /// One valid single range: serve `206` with the clamped inclusive bounds.
    Partial(ByteRange),
    /// Syntactically valid range(s) that no byte of the file can satisfy: `416`.
    Unsatisfiable,
}

/// Parse `Range: bytes=a-b` / `bytes=a-` / `bytes=-N` against a file size.
///
/// Mirrors `parseRange` in `media.ts` including its edge semantics:
///
/// * exactly one `-`, ASCII digits only, optional surrounding whitespace;
/// * `bytes=-0`, `bytes=-` and any range starting at/after EOF are unsatisfiable;
/// * an oversized end or suffix is clamped (`size - 1`, or the whole file);
/// * a multi-range value / any syntax error falls back to `Full` (HTTP 200);
/// * decimal values that overflow `u64` still behave like JS numbers: a huge
///   start is unsatisfiable, a huge end is clamped, a finite huge suffix clamps
///   to the whole file, and a suffix that JS `Number` would turn into `Infinity`
///   is unsatisfiable (the reference rejects non-finite suffixes explicitly).
pub fn resolve_range(header: Option<&str>, size: u64) -> RangeResolution {
    let Some(header) = header else {
        return RangeResolution::Full;
    };
    let Some(spec) = header.trim().strip_prefix("bytes=") else {
        return RangeResolution::Full;
    };
    // The reference regex is `^bytes=(\d*)-(\d*)$`: exactly one hyphen.
    let Some((first, second)) = spec.split_once('-') else {
        return RangeResolution::Full;
    };
    if second.contains('-')
        || !first.bytes().all(|b| b.is_ascii_digit())
        || !second.bytes().all(|b| b.is_ascii_digit())
    {
        return RangeResolution::Full;
    }

    // `bytes=-1` on an empty file has end = -1 in JS; the unsigned equivalent
    // is an explicit refusal. Any range on a zero-length file is unsatisfiable.
    if size == 0 {
        return RangeResolution::Unsatisfiable;
    }

    if first.is_empty() {
        // Suffix range `bytes=-N` → last N bytes. JS Number('') is 0, so a
        // missing N (`bytes=-`) is unsatisfiable just like an explicit -0.
        let suffix = match parse_decimal(second) {
            DecimalValue::Value(value) => value,
            // Finite values beyond u64 are still >= any possible size.
            DecimalValue::Huge => u64::MAX,
            // JS `Number` overflowed to Infinity; the reference rejects it.
            DecimalValue::Infinite => return RangeResolution::Unsatisfiable,
        };
        if suffix == 0 {
            return RangeResolution::Unsatisfiable;
        }
        // sizes are u64, so a suffix >= size clamps to the whole file.
        let start = size.saturating_sub(suffix);
        return RangeResolution::Partial(ByteRange {
            start,
            end: size - 1,
        });
    }

    let start = match parse_decimal(first) {
        DecimalValue::Value(value) => value,
        // Anything beyond u64 is necessarily >= size (size is a u64).
        DecimalValue::Huge | DecimalValue::Infinite => {
            return RangeResolution::Unsatisfiable;
        }
    };
    let end = if second.is_empty() {
        size - 1
    } else {
        match parse_decimal(second) {
            DecimalValue::Value(value) => value.min(size - 1),
            DecimalValue::Huge | DecimalValue::Infinite => size - 1,
        }
    };
    if start >= size || start > end {
        return RangeResolution::Unsatisfiable;
    }
    RangeResolution::Partial(ByteRange { start, end })
}

/// Decimal parsing with JS-number overflow behaviour. Callers guarantee
/// `digits` is non-empty ASCII digits (suffix) or may be empty (regular end).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecimalValue {
    /// Fits in `u64` exactly.
    Value(u64),
    /// Exceeds `u64::MAX` but is still finite in `f64` space.
    Huge,
    /// `f64` parsing overflowed to infinity (or failed); JS `Number` parity.
    Infinite,
}

fn parse_decimal(digits: &str) -> DecimalValue {
    match digits.parse::<u64>() {
        Ok(value) => DecimalValue::Value(value),
        Err(_) => match digits.parse::<f64>() {
            Ok(value) if value.is_finite() => DecimalValue::Huge,
            // Empty string also lands here (`bytes=-`), which yields
            // Unsatisfiable — the same result as JS Number('') == 0.
            _ => DecimalValue::Infinite,
        },
    }
}

/// MIME type for an allow-listed media file name, or `None` (refuse → 404).
///
/// The allow-list is the union of the canonical Swagger media types; `.json`
/// and `.log` siblings never leak. Extension matching is ASCII
/// case-insensitive, mirroring the reference's `ext.toLowerCase()`, and uses
/// `path.posix.extname` shape rules (dotfiles have no extension).
pub fn media_content_type(file_name: &str) -> Option<&'static str> {
    let extension = file_extension(file_name)?;
    if extension.eq_ignore_ascii_case(".png") {
        Some("image/png")
    } else if extension.eq_ignore_ascii_case(".jpg") || extension.eq_ignore_ascii_case(".jpeg") {
        Some("image/jpeg")
    } else if extension.eq_ignore_ascii_case(".webp") {
        Some("image/webp")
    } else if extension.eq_ignore_ascii_case(".gif") {
        Some("image/gif")
    } else if extension.eq_ignore_ascii_case(".mp4") {
        Some("video/mp4")
    } else if extension.eq_ignore_ascii_case(".webm") {
        Some("video/webm")
    } else if extension.eq_ignore_ascii_case(".mov") {
        Some("video/quicktime")
    } else if extension.eq_ignore_ascii_case(".mp3") {
        Some("audio/mpeg")
    } else if extension.eq_ignore_ascii_case(".wav") {
        Some("audio/wav")
    } else {
        None
    }
}

/// `path.posix.extname` shape for one segment: suffix from the last dot, but a
/// leading dot (dotfile) is not an extension and a bare name has none.
/// `"a.b.png"` → `".png"`, `"a."` → `"."`, `".png"` → `None`.
fn file_extension(file_name: &str) -> Option<&str> {
    // Callers pass an already-validated single segment; the rsplit keeps this
    // helper honest if used directly with a path-shaped name.
    let name = file_name.rsplit('/').next().unwrap_or(file_name);
    let dot = name.rfind('.')?;
    if dot == 0 {
        return None;
    }
    Some(&name[dot..])
}

/// Decode the request path tail after the mount prefix into safe segments, or
/// `None` to refuse the request.
///
/// Traversal model (inherited from `safeMediaSegments` in `media.ts`):
///
/// * strip a query string / fragment **before** decoding;
/// * decode like ECMAScript `decodeURI` (single pass, reserved URI escapes stay
///   literal, invalid UTF-8 / malformed `%XX` refuses);
/// * refuse any backslash (covers GHSA-frvp-7c67-39w9: `%5C` resolving as a
///   Windows separator) and any C0 control character/NUL;
/// * strip exactly one leading `/`, then require every `/`-separated segment to
///   be non-empty and neither `.` nor `..`. Spaces, unicode and interior dots
///   in names remain legal.
pub fn safe_media_segments(raw_remainder: &str) -> Option<Vec<String>> {
    // `split('?', 1)[0].split('#', 1)[0]` in the reference: cut at the first of
    // either delimiter, before percent-decoding (so `%3F` is not a query).
    let path_only = raw_remainder.split(['?', '#']).next().unwrap_or("");

    let decoded = decode_uri(path_only)?;

    // Backslashes and C0 controls have no business in a served file name.
    // `ch < ' '` matches the reference exactly (U+0000..=U+001F).
    if decoded.chars().any(|ch| ch == '\\' || ch < ' ') {
        return None;
    }

    let body = decoded.strip_prefix('/').unwrap_or(&decoded);
    if body.is_empty() {
        return None;
    }

    let mut segments = Vec::new();
    for segment in body.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return None;
        }
        segments.push(segment.to_owned());
    }
    Some(segments)
}

/// ECMAScript `decodeURI` clone: all `%XX` bytes are decoded except escapes for
/// the reserved URI characters `; / ? : @ & = + $ , #`, which stay literal.
/// Returns `None` for a malformed escape or invalid UTF-8 (the JS version
/// throws `URIError` in both cases). `%5C` is *not* reserved, so it decodes to
/// `\` and is then refused by [`safe_media_segments`].
fn decode_uri(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            if index + 2 >= bytes.len() {
                return None;
            }
            let high = hex_digit(bytes[index + 1])?;
            let low = hex_digit(bytes[index + 2])?;
            let value = (high << 4) | low;
            if is_uri_reserved(value) {
                // Preserve the original escape text (including letter case),
                // exactly as decodeURI does.
                decoded.extend_from_slice(&bytes[index..index + 3]);
            } else {
                decoded.push(value);
            }
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    // Invalid UTF-8 (e.g. `%FF`, overlong forms, encoded surrogates) refuses.
    String::from_utf8(decoded).ok()
}

fn hex_digit(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// ECMAScript URIReserved set: `; / ? : @ & = + $ , #`.
fn is_uri_reserved(byte: u8) -> bool {
    matches!(
        byte,
        b';' | b'/' | b'?' | b':' | b'@' | b'&' | b'=' | b'+' | b'$' | b',' | b'#'
    )
}

/// Format a `SystemTime` as an RFC 7231 IMF-fixdate, byte-identical to
/// `Date.prototype.toUTCString()` (e.g. `Sun, 09 Sep 2001 01:46:40 GMT`).
///
/// Hand-rolled to keep the module dependency-free; uses Howard Hinnant's
/// civil-from-days algorithm and supports pre-epoch times (negative seconds).
pub fn format_http_date(time: SystemTime) -> String {
    // Whole seconds since the epoch, flooring sub-second values. Pre-epoch
    // times use the error's duration, floor(epoch - d) = -ceil(d).
    let seconds = match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_secs().min(i64::MAX as u64) as i64,
        Err(error) => {
            let duration = error.duration();
            let whole = duration.as_secs().min(i64::MAX as u64) as i64;
            // Saturating arithmetic: `-i64::MAX - 1 == i64::MIN`.
            -whole - i64::from(duration.subsec_nanos() > 0)
        }
    };
    let days = seconds.div_euclid(86_400);
    let second_of_day = seconds.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    let hour = second_of_day / 3_600;
    let minute = (second_of_day % 3_600) / 60;
    let second = second_of_day % 60;
    // 1970-01-01 was a Thursday; with Sunday = 0 that is index 4.
    let weekday = WEEKDAYS[(days + 4).rem_euclid(7) as usize];
    let month_name = MONTHS[month - 1];
    format!("{weekday}, {day:02} {month_name} {year:04} {hour:02}:{minute:02}:{second:02} GMT")
}

const WEEKDAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
const MONTHS: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];

/// Days since 1970-01-01 → (year, month 1..=12, day 1..=31), proleptic
/// Gregorian calendar. Howard Hinnant's `civil_from_days`, with the era
/// correction kept for negative (pre-1970) day counts.
fn civil_from_days(days: i64) -> (i64, usize, u32) {
    let shifted = days + 719_468;
    let era = (if shifted >= 0 {
        shifted
    } else {
        shifted - 146_096
    }) / 146_097;
    let day_of_era = (shifted - era * 146_097) as u64; // 0..=146_096
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era as i64 + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100); // 0..=365
    let month_prime = (5 * day_of_year + 2) / 153; // 0..=11
    let day = (day_of_year - (153 * month_prime + 2) / 5 + 1) as u32;
    let month = if month_prime < 10 {
        month_prime + 3
    } else {
        month_prime - 9
    } as usize;
    if month <= 2 {
        year += 1;
    }
    (year, month, day)
}

/// Serve one media request. Returns:
///
/// * `None` — method is not GET/HEAD (caller falls through, like the reference
///   dispatcher returning `false`);
/// * `Some(200/206/416/404)` — the mount owns the response.
///
/// `root` is the database root containing `comfy-workflows/...`; `raw_remainder`
/// is the raw (still percent-encoded) path after the mount prefix, optionally
/// with a leading slash; `range_header` is the raw `Range` value.
pub async fn serve_media(
    root: &Path,
    raw_remainder: &str,
    method: &Method,
    range_header: Option<&str>,
) -> Option<Response> {
    if method != Method::GET && method != Method::HEAD {
        return None;
    }

    let segments = match safe_media_segments(raw_remainder) {
        Some(segments) => segments,
        None => return Some(not_found_response()),
    };
    let Some(file_name) = segments.last() else {
        // safe_media_segments never returns an empty vec; defensive only.
        return Some(not_found_response());
    };
    // Refuse the extension BEFORE touching the filesystem: `.json` / `.log`
    // siblings are never probed, let alone served.
    let Some(content_type) = media_content_type(file_name) else {
        return Some(not_found_response());
    };
    let Some(file_path) = resolve_file_path(root, &segments) else {
        return Some(not_found_response());
    };

    if method == Method::HEAD {
        // HEAD must not open the file: stat only, then answer with metadata.
        let metadata = match tokio::fs::metadata(&file_path).await {
            Ok(metadata) => metadata,
            Err(_) => return Some(not_found_response()),
        };
        if !metadata.is_file() {
            return Some(not_found_response());
        }
        let headers = base_headers(metadata.len(), content_type, metadata.modified().ok());
        // Range is deliberately ignored on HEAD (reference behaviour) and the
        // body is empty; Content-Length still advertises the full size.
        return Some(build_response(StatusCode::OK, headers, Body::empty()));
    }

    // GET: open once and take metadata from the handle. This both checks
    // `is_file()` (directories on Unix open successfully) and avoids a
    // stat/open race between the announced Content-Length and the bytes sent.
    let mut file = match File::open(&file_path).await {
        Ok(file) => file,
        Err(_) => return Some(not_found_response()),
    };
    let metadata = match file.metadata().await {
        Ok(metadata) => metadata,
        Err(_) => return Some(not_found_response()),
    };
    if !metadata.is_file() {
        return Some(not_found_response());
    }
    let size = metadata.len();
    let mut headers = base_headers(size, content_type, metadata.modified().ok());

    match resolve_range(range_header, size) {
        RangeResolution::Unsatisfiable => {
            // Reference keeps the asset headers but zeroes Content-Length and
            // advertises `bytes */size` so players can retry correctly.
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(0_u64));
            headers.insert(header::CONTENT_RANGE, unsatisfied_content_range(size));
            Some(build_response(
                StatusCode::RANGE_NOT_SATISFIABLE,
                headers,
                Body::empty(),
            ))
        }
        RangeResolution::Full => {
            // `take(size)` caps the stream at the announced Content-Length even
            // if the file is concurrently replaced or grows; `streaming_body`
            // returns an empty body for zero-length files.
            let limited = file.take(size);
            Some(build_response(
                StatusCode::OK,
                headers,
                streaming_body(limited, size),
            ))
        }
        RangeResolution::Partial(range) => {
            if file.seek(SeekFrom::Start(range.start)).await.is_err() {
                // The file disappeared/truncated after fstat; still not ours.
                return Some(not_found_response());
            }
            let length = range.length();
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(length));
            headers.insert(header::CONTENT_RANGE, partial_content_range(range, size));
            let limited = file.take(length);
            Some(build_response(
                StatusCode::PARTIAL_CONTENT,
                headers,
                streaming_body(limited, length),
            ))
        }
    }
}

/// Convenience extractor wrapper for an Axum `Request`: reads the method and
/// `Range` header, then delegates to [`serve_media`]. The caller still supplies
/// the raw mount-relative remainder (see the module docs).
pub async fn serve_media_request(
    root: &Path,
    raw_remainder: &str,
    request: &Request,
) -> Option<Response> {
    let range_header = request
        .headers()
        .get(header::RANGE)
        .and_then(|value| value.to_str().ok());
    serve_media(root, raw_remainder, request.method(), range_header).await
}

/// Join validated segments onto the mount root with a final lexical containment
/// check. Segments were already rejected for `.`/`..`/empties/backslashes; this
/// additionally requires each segment to be exactly one normal path component,
/// which on Windows refuses drive/prefix shapes (`C:...`) that `Path::push`
/// could reinterpret. No filesystem canonicalisation: parity with the lexical
/// check in `media.ts` (symlinks are followed by `open`, like Node's fs).
fn resolve_file_path(root: &Path, segments: &[String]) -> Option<PathBuf> {
    let mut path = root.to_path_buf();
    for segment in segments {
        let mut components = Path::new(segment).components();
        match (components.next(), components.next()) {
            (Some(Component::Normal(_)), None) => {}
            _ => return None,
        }
        path.push(segment);
    }
    if !path.starts_with(root) {
        return None;
    }
    Some(path)
}

/// Headers shared by 200/206/416 responses, exactly the reference `baseHeaders`.
fn base_headers(size: u64, content_type: &'static str, modified: Option<SystemTime>) -> HeaderMap {
    let mut headers = HeaderMap::with_capacity(8);
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(size));
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    // Last-Modified is omitted only if the platform cannot report mtime; the
    // bytes remain valid and the immutable cache policy still applies.
    if let Some(modified) = modified
        && let Ok(value) = HeaderValue::from_str(&format_http_date(modified))
    {
        headers.insert(header::LAST_MODIFIED, value);
    }
    headers.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static(MEDIA_CACHE_CONTROL),
    );
    headers.insert(
        header::ACCESS_CONTROL_ALLOW_ORIGIN,
        HeaderValue::from_static("*"),
    );
    headers.insert(PRIVATE_NETWORK_HEADER, HeaderValue::from_static("true"));
    headers
}

fn partial_content_range(range: ByteRange, size: u64) -> HeaderValue {
    HeaderValue::from_str(&format!("bytes {}-{}/{}", range.start, range.end, size))
        .expect("ASCII digits and separators always form a valid header value")
}

fn unsatisfied_content_range(size: u64) -> HeaderValue {
    HeaderValue::from_str(&format!("bytes */{size}"))
        .expect("ASCII digits and separators always form a valid header value")
}

/// Turn an `AsyncRead` into a `Body`-compatible byte stream. This is the
/// equivalent of `tokio_util::io::ReaderStream` built from `futures-util` and
/// `bytes` (both already dependencies of the comfy crate), so the media module
/// needs no extra `tokio-util` feature beyond what the crate pins.
///
/// `unfold` state is `(reader, reuse_buffer)`: after each chunk the emptied
/// `BytesMut` is handed back (it keeps spare capacity, so large media does not
/// allocate per chunk unless the split consumed the whole allocation), while a
/// read error yields one terminal `Err` and then ends the stream. Dropping the
/// body drops this stream, the reader and the file handle: client cancellation
/// stops disk I/O without any extra task or lock.
fn file_stream<R>(
    reader: R,
    capacity: usize,
) -> impl Stream<Item = io::Result<Bytes>> + Send + 'static
where
    R: AsyncRead + Send + Unpin + 'static,
{
    stream::unfold(
        (Some(reader), BytesMut::with_capacity(capacity)),
        move |(reader, mut buffer)| async move {
            let mut reader = reader?;
            buffer.clear();
            // `split()` may move the whole allocation into the chunk; make sure
            // the next read still has the intended chunk capacity.
            if buffer.capacity() < capacity {
                buffer.reserve(capacity - buffer.capacity());
            }
            match reader.read_buf(&mut buffer).await {
                Ok(0) => None,
                Ok(_) => {
                    let chunk = buffer.split().freeze();
                    Some((Ok::<Bytes, io::Error>(chunk), (Some(reader), buffer)))
                }
                // One error is surfaced to hyper (which aborts the body); the
                // next poll sees `None` and terminates instead of retrying.
                Err(error) => Some((Err(error), (None, buffer))),
            }
        },
    )
}

/// Turn an `AsyncRead` into a streaming response body.
///
/// * zero length → empty body (a zero-capacity stream would look like EOF);
/// * otherwise the read buffer is the exact remaining length capped at 4 MiB,
///   so a tiny range does not allocate a large buffer and large media still
///   reads in big chunks.
fn streaming_body<R>(reader: R, length: u64) -> Body
where
    R: AsyncRead + Send + Unpin + 'static,
{
    if length == 0 {
        return Body::empty();
    }
    let capacity = length.min(MEDIA_STREAM_CAPACITY as u64) as usize;
    Body::from_stream(file_stream(reader, capacity))
}

fn build_response(status: StatusCode, headers: HeaderMap, body: Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

/// Reference refusal: bare `404` + `text/plain; charset=UTF-8` `Not found`.
/// Deliberately no CORS/PNA/cache headers, matching `media.ts` exactly.
fn not_found_response() -> Response {
    let mut response = Response::new(Body::from(NOT_FOUND_TEXT));
    *response.status_mut() = StatusCode::NOT_FOUND;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static(NOT_FOUND_CONTENT_TYPE),
    );
    response
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs::{self, FileTimes};
    use std::path::{Path, PathBuf};
    use std::time::{Duration, UNIX_EPOCH};

    use axum::body::to_bytes;
    use axum::http::Request;

    use super::*;

    const TEST_BYTES: &[u8] = b"0123456789abcdefghij";
    const TEST_SIZE: u64 = TEST_BYTES.len() as u64;
    const MTIME_SECONDS: u64 = 1_000_000_000;
    const MTIME_HTTP: &str = "Sun, 09 Sep 2001 01:46:40 GMT";
    const MEDIA_FILE: &str = "comfy-workflows/wf-1/generation/gen-1/0.png";

    /// Locate the repository root by walking up from the compiling crate. This
    /// works both in the real `packages/typecrate/comfy` crate and in the
    /// isolated `Temp/typecrate-comfy-t7/harness` scratch crate.
    fn repo_root() -> PathBuf {
        let mut directory = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        loop {
            if directory.join("AGENTS.md").is_file() && directory.join("packages").is_dir() {
                return directory;
            }
            if !directory.pop() {
                panic!(
                    "could not locate the repository root from {}",
                    env!("CARGO_MANIFEST_DIR")
                );
            }
        }
    }

    /// Repo-rule fixtures live under root `Temp/typecrate-comfy-t7/` — never
    /// OS temp. Each test owns a unique directory, removed before use so a
    /// previous crashed run cannot influence assertions.
    fn fixture(test_name: &str) -> PathBuf {
        let directory = repo_root()
            .join("Temp/typecrate-comfy-t7/fixtures")
            .join(test_name);
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).expect("fixture directory must be creatable");
        directory
    }

    fn write_file(root: &Path, relative: &str, contents: &[u8]) -> PathBuf {
        let path = root.join(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("fixture parent directory must be creatable");
        }
        fs::write(&path, contents).expect("fixture file must be writable");
        path
    }

    /// Write a fixture and pin its mtime so Last-Modified is deterministic.
    fn write_media_file(root: &Path, relative: &str, contents: &[u8]) -> PathBuf {
        let path = write_file(root, relative, contents);
        set_modified(&path, MTIME_SECONDS);
        path
    }

    fn set_modified(path: &Path, seconds: u64) {
        let file = fs::OpenOptions::new()
            .write(true)
            .open(path)
            .expect("fixture file must be openable for mtime pinning");
        let modified = UNIX_EPOCH + Duration::from_secs(seconds);
        file.set_times(FileTimes::new().set_modified(modified))
            .expect("fixture filesystem must support setting mtime");
    }

    fn remainder(relative: &str) -> String {
        format!("/{relative}")
    }

    /// Drive `serve_media` with the raw leading-slash remainder shape the TS
    /// dispatcher receives.
    async fn issue(root: &Path, relative: &str, method: Method, range: Option<&str>) -> Response {
        serve_media(root, &remainder(relative), &method, range)
            .await
            .expect("GET/HEAD must be handled by the media mount")
    }

    async fn read(response: Response) -> (StatusCode, BTreeMap<String, String>, Vec<u8>) {
        let (parts, body) = response.into_parts();
        let bytes = to_bytes(body, usize::MAX)
            .await
            .expect("test body stream must complete without error");
        let headers = parts
            .headers
            .iter()
            .map(|(name, value)| {
                (
                    name.as_str().to_owned(),
                    value
                        .to_str()
                        .expect("test response headers are ASCII")
                        .to_owned(),
                )
            })
            .collect();
        (parts.status, headers, bytes.to_vec())
    }

    /// Full expected header set for 200/HEAD/416 base headers (the 416 caller
    /// substitutes Content-Length 0 and adds Content-Range).
    fn serving_headers(content_type: &str, length: u64) -> BTreeMap<String, String> {
        BTreeMap::from([
            ("accept-ranges".to_owned(), "bytes".to_owned()),
            ("access-control-allow-origin".to_owned(), "*".to_owned()),
            (
                "access-control-allow-private-network".to_owned(),
                "true".to_owned(),
            ),
            ("cache-control".to_owned(), MEDIA_CACHE_CONTROL.to_owned()),
            ("content-length".to_owned(), length.to_string()),
            ("content-type".to_owned(), content_type.to_owned()),
            ("last-modified".to_owned(), MTIME_HTTP.to_owned()),
        ])
    }

    fn partial_headers(
        content_type: &str,
        length: u64,
        content_range: &str,
    ) -> BTreeMap<String, String> {
        let mut headers = serving_headers(content_type, length);
        headers.insert("content-range".to_owned(), content_range.to_owned());
        headers
    }

    fn not_found_headers() -> BTreeMap<String, String> {
        BTreeMap::from([(
            "content-type".to_owned(),
            "text/plain; charset=UTF-8".to_owned(),
        )])
    }

    async fn assert_not_found(root: &Path, raw_remainder: &str) {
        let response = serve_media(root, raw_remainder, &Method::GET, None)
            .await
            .expect("GET must be handled by the media mount");
        let (status, headers, body) = read(response).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "remainder {raw_remainder:?}");
        assert_eq!(headers, not_found_headers(), "remainder {raw_remainder:?}");
        assert_eq!(body.as_slice(), b"Not found", "remainder {raw_remainder:?}");
    }

    #[tokio::test]
    async fn get_returns_exact_headers_and_streamed_bytes() {
        let root = fixture("get_exact");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        let response = issue(&root, MEDIA_FILE, Method::GET, None).await;
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers, serving_headers("image/png", TEST_SIZE));
        assert_eq!(body.as_slice(), TEST_BYTES);
    }

    #[tokio::test]
    async fn large_file_streams_every_byte_across_multiple_chunks() {
        let root = fixture("large_stream");
        // One byte past the 4 MiB read ceiling forces the custom `file_stream`
        // to hand back its buffer and produce a second chunk.
        let length = MEDIA_STREAM_CAPACITY + 12_345;
        let contents: Vec<u8> = (0..length).map(|index| (index % 251) as u8).collect();
        write_media_file(&root, "media/large.mp4", &contents);

        let response = issue(&root, "media/large.mp4", Method::GET, None).await;
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers, serving_headers("video/mp4", length as u64));
        assert_eq!(body.len(), length);
        assert_eq!(body.as_slice(), contents.as_slice());
    }

    #[tokio::test]
    async fn get_accepts_a_remainder_without_a_leading_slash() {
        let root = fixture("get_without_leading_slash");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        let response = serve_media(&root, MEDIA_FILE, &Method::GET, None)
            .await
            .expect("GET must be handled");
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers, serving_headers("image/png", TEST_SIZE));
        assert_eq!(body.as_slice(), TEST_BYTES);
    }

    #[tokio::test]
    async fn head_returns_metadata_only_and_ignores_range() {
        let root = fixture("head_metadata_only");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        // A range starting at EOF would be a 416 on GET; HEAD must ignore it.
        let response = issue(&root, MEDIA_FILE, Method::HEAD, Some("bytes=20-")).await;
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers, serving_headers("image/png", TEST_SIZE));
        assert!(body.is_empty(), "HEAD must not produce a body");
    }

    #[tokio::test]
    async fn bounded_range_returns_exact_206_bytes() {
        let root = fixture("range_bounded");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        let response = issue(&root, MEDIA_FILE, Method::GET, Some("bytes=2-5")).await;
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers, partial_headers("image/png", 4, "bytes 2-5/20"));
        assert_eq!(body.as_slice(), b"2345");
    }

    #[tokio::test]
    async fn open_ended_range_runs_to_eof() {
        let root = fixture("range_open_ended");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        let response = issue(&root, MEDIA_FILE, Method::GET, Some("bytes=5-")).await;
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers, partial_headers("image/png", 15, "bytes 5-19/20"));
        assert_eq!(body.as_slice(), b"56789abcdefghij");
    }

    #[tokio::test]
    async fn suffix_range_returns_the_last_n_bytes() {
        let root = fixture("range_suffix");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        let response = issue(&root, MEDIA_FILE, Method::GET, Some("bytes=-4")).await;
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers, partial_headers("image/png", 4, "bytes 16-19/20"));
        assert_eq!(body.as_slice(), b"ghij");
    }

    #[tokio::test]
    async fn suffix_larger_than_file_returns_whole_file_as_206() {
        let root = fixture("range_suffix_larger");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        let response = issue(&root, MEDIA_FILE, Method::GET, Some("bytes=-999")).await;
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            headers,
            partial_headers("image/png", TEST_SIZE, "bytes 0-19/20")
        );
        assert_eq!(body.as_slice(), TEST_BYTES);
    }

    #[tokio::test]
    async fn end_past_eof_is_clamped() {
        let root = fixture("range_end_clamped");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        let response = issue(&root, MEDIA_FILE, Method::GET, Some("bytes=18-999")).await;
        let (status, headers, body) = read(response).await;

        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers, partial_headers("image/png", 2, "bytes 18-19/20"));
        assert_eq!(body.as_slice(), b"ij");
    }

    #[tokio::test]
    async fn unsatisfiable_ranges_return_416_with_reference_headers() {
        let root = fixture("range_unsatisfiable");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        for range in ["bytes=20-", "bytes=5-2", "bytes=-0", "bytes=-"] {
            let response = issue(&root, MEDIA_FILE, Method::GET, Some(range)).await;
            let (status, headers, body) = read(response).await;

            let mut expected = serving_headers("image/png", 0);
            expected.insert("content-range".to_owned(), "bytes */20".to_owned());

            assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "range {range:?}");
            assert_eq!(headers, expected, "range {range:?}");
            assert!(body.is_empty(), "range {range:?} must have no body");
        }
    }

    #[tokio::test]
    async fn malformed_and_multi_range_headers_fall_back_to_full_200() {
        let root = fixture("range_fallbacks");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        for range in [
            "bytes=abc",
            "bytes=0-1,3-4",
            "bytes=0 - 2",
            "BYTES=0-1",
            "bytes=1-2-3",
        ] {
            let response = issue(&root, MEDIA_FILE, Method::GET, Some(range)).await;
            let (status, headers, body) = read(response).await;

            assert_eq!(status, StatusCode::OK, "range {range:?}");
            assert_eq!(
                headers,
                serving_headers("image/png", TEST_SIZE),
                "range {range:?}"
            );
            assert_eq!(body.as_slice(), TEST_BYTES, "range {range:?}");
        }
    }

    #[tokio::test]
    async fn empty_file_serves_200_with_zero_length_and_ranges_are_416() {
        let root = fixture("empty_file");
        write_media_file(&root, "media/0.mp4", b"");

        let response = issue(&root, "media/0.mp4", Method::GET, None).await;
        let (status, headers, body) = read(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers, serving_headers("video/mp4", 0));
        assert!(body.is_empty());

        // HEAD still stats, advertises 0 bytes, ignores the range and sends no body.
        let response = issue(&root, "media/0.mp4", Method::HEAD, Some("bytes=0-")).await;
        let (status, headers, body) = read(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers, serving_headers("video/mp4", 0));
        assert!(body.is_empty());

        for range in ["bytes=0-", "bytes=-1", "bytes=0-0"] {
            let response = issue(&root, "media/0.mp4", Method::GET, Some(range)).await;
            let (status, headers, body) = read(response).await;

            let mut expected = serving_headers("video/mp4", 0);
            expected.insert("content-range".to_owned(), "bytes */0".to_owned());

            assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "range {range:?}");
            assert_eq!(headers, expected, "range {range:?}");
            assert!(body.is_empty(), "range {range:?} must have no body");
        }
    }

    #[test]
    fn range_parser_matches_reference_semantics() {
        let partial = |start, end| RangeResolution::Partial(ByteRange { start, end });

        // Missing / malformed / multi-range → full 200.
        assert_eq!(resolve_range(None, 20), RangeResolution::Full);
        assert_eq!(resolve_range(Some(""), 20), RangeResolution::Full);
        for malformed in [
            "bytes=abc",
            "bytes=0-1,3-4",
            "bytes=0 - 2",
            "BYTES=0-1",
            "bytes=1-2-3",
            "bytes=+1-2",
            "bytes=1.0-2",
            "bytes=1-2x",
            "bytes=0–1",
        ] {
            assert_eq!(
                resolve_range(Some(malformed), 20),
                RangeResolution::Full,
                "value {malformed:?}"
            );
        }

        // Bounded, open-ended, suffix, and clamping.
        assert_eq!(resolve_range(Some("bytes=0-0"), 20), partial(0, 0));
        assert_eq!(resolve_range(Some("bytes=19-19"), 20), partial(19, 19));
        assert_eq!(resolve_range(Some("bytes=0-"), 20), partial(0, 19));
        assert_eq!(resolve_range(Some("bytes=19-"), 20), partial(19, 19));
        assert_eq!(resolve_range(Some("bytes=0-99"), 20), partial(0, 19));
        assert_eq!(resolve_range(Some("bytes=18-99"), 20), partial(18, 19));
        assert_eq!(resolve_range(Some("bytes=-1"), 20), partial(19, 19));
        assert_eq!(resolve_range(Some("bytes=-20"), 20), partial(0, 19));
        assert_eq!(resolve_range(Some("bytes=-999"), 20), partial(0, 19));
        assert_eq!(resolve_range(Some("  bytes=2-5\t"), 20), partial(2, 5));

        // Unsatisfiable shapes.
        assert_eq!(
            resolve_range(Some("bytes=20-"), 20),
            RangeResolution::Unsatisfiable
        );
        assert_eq!(
            resolve_range(Some("bytes=5-2"), 20),
            RangeResolution::Unsatisfiable
        );
        assert_eq!(
            resolve_range(Some("bytes=-0"), 20),
            RangeResolution::Unsatisfiable
        );
        assert_eq!(
            resolve_range(Some("bytes=-"), 20),
            RangeResolution::Unsatisfiable
        );

        // JS-number overflow parity: finite huge values clamp/refuse, a suffix
        // that overflows f64 to Infinity is refused.
        let huge = "9".repeat(100);
        assert_eq!(
            resolve_range(Some(&format!("bytes={huge}-")), 20),
            RangeResolution::Unsatisfiable
        );
        assert_eq!(
            resolve_range(Some(&format!("bytes=0-{huge}")), 20),
            partial(0, 19)
        );
        assert_eq!(
            resolve_range(Some(&format!("bytes=-{huge}")), 20),
            partial(0, 19)
        );
        let infinite_suffix = format!("bytes=-{}", "9".repeat(400));
        assert_eq!(
            resolve_range(Some(&infinite_suffix), 20),
            RangeResolution::Unsatisfiable
        );

        // Zero-length files refuse every *syntactically valid* range; a
        // malformed header still falls back to a (zero-byte) full 200.
        assert_eq!(resolve_range(None, 0), RangeResolution::Full);
        assert_eq!(resolve_range(Some("bytes=abc"), 0), RangeResolution::Full);
        for range in ["bytes=0-", "bytes=-1", "bytes=0-0"] {
            assert_eq!(
                resolve_range(Some(range), 0),
                RangeResolution::Unsatisfiable,
                "range {range:?}"
            );
        }

        // u64-scale sizes: clamping must not overflow.
        assert_eq!(
            resolve_range(Some("bytes=0-"), u64::MAX),
            partial(0, u64::MAX - 1)
        );
        assert_eq!(
            resolve_range(Some("bytes=-1"), u64::MAX),
            partial(u64::MAX - 1, u64::MAX - 1)
        );
        assert_eq!(
            resolve_range(Some("bytes=18446744073709551615-"), u64::MAX),
            RangeResolution::Unsatisfiable
        );
        assert_eq!(
            resolve_range(Some("bytes=18446744073709551616-"), u64::MAX),
            RangeResolution::Unsatisfiable
        );
    }

    #[test]
    fn mime_allow_list_is_exact() {
        let cases = [
            ("0.png", "image/png"),
            ("0.jpg", "image/jpeg"),
            ("0.jpeg", "image/jpeg"),
            ("0.webp", "image/webp"),
            ("0.gif", "image/gif"),
            ("0.mp4", "video/mp4"),
            ("0.webm", "video/webm"),
            ("0.mov", "video/quicktime"),
            ("0.mp3", "audio/mpeg"),
            ("0.wav", "audio/wav"),
        ];
        for (name, mime) in cases {
            assert_eq!(media_content_type(name), Some(mime), "name {name:?}");
        }

        // Case normalisation matches the reference's `ext.toLowerCase()`.
        assert_eq!(media_content_type("0.PNG"), Some("image/png"));
        assert_eq!(media_content_type("a.b.JpEg"), Some("image/jpeg"));
        assert_eq!(media_content_type("0.MOV"), Some("video/quicktime"));

        // Non-media siblings and non-extensions are refused.
        for name in [
            "0.json",
            "0.log",
            "0.txt",
            "0",
            ".png",
            "0.",
            "0.png ",
            "0.PNGX",
            "0.jpegx",
            "0.webm2",
            "0.mp4.bak",
        ] {
            assert_eq!(media_content_type(name), None, "name {name:?}");
        }
    }

    #[tokio::test]
    async fn serves_every_allow_listed_extension_with_its_mime() {
        let root = fixture("mime_serving");
        let cases = [
            ("png", "image/png"),
            ("jpg", "image/jpeg"),
            ("jpeg", "image/jpeg"),
            ("webp", "image/webp"),
            ("gif", "image/gif"),
            ("mp4", "video/mp4"),
            ("webm", "video/webm"),
            ("mov", "video/quicktime"),
            ("mp3", "audio/mpeg"),
            ("wav", "audio/wav"),
        ];
        for (extension, mime) in cases {
            let relative = format!("media/000.{extension}");
            let contents = format!("payload-{extension}");
            write_media_file(&root, &relative, contents.as_bytes());

            let response = issue(&root, &relative, Method::GET, None).await;
            let (status, headers, body) = read(response).await;

            assert_eq!(status, StatusCode::OK, "extension {extension:?}");
            assert_eq!(
                headers,
                serving_headers(mime, contents.len() as u64),
                "extension {extension:?}"
            );
            assert_eq!(
                body.as_slice(),
                contents.as_bytes(),
                "extension {extension:?}"
            );
        }
    }

    #[tokio::test]
    async fn uppercase_extensions_are_served() {
        let root = fixture("mime_uppercase");
        let cases = [
            ("media/A.PNG", "image/png", b"png".as_slice()),
            ("media/B.JpEg", "image/jpeg", b"jpeg".as_slice()),
            ("media/C.MOV", "video/quicktime", b"mov".as_slice()),
        ];
        for (relative, mime, contents) in cases {
            write_media_file(&root, relative, contents);
            let response = issue(&root, relative, Method::GET, None).await;
            let (status, headers, body) = read(response).await;

            assert_eq!(status, StatusCode::OK, "{relative}");
            assert_eq!(
                headers,
                serving_headers(mime, contents.len() as u64),
                "{relative}"
            );
            assert_eq!(body.as_slice(), contents, "{relative}");
        }
    }

    #[tokio::test]
    async fn disallowed_extensions_and_dotfiles_are_404() {
        let root = fixture("mime_reject");
        let relative_files = [
            "gen/secret.json",
            "gen/run.log",
            "gen/note.txt",
            "gen/.png",
            "gen/0.png.json",
        ];
        for relative in relative_files {
            // The file exists on disk with non-media content; only the
            // allow-list stands between it and the wire.
            write_media_file(&root, relative, b"must-not-leak");
        }
        for relative in relative_files {
            let response = issue(&root, relative, Method::GET, None).await;
            let (status, headers, body) = read(response).await;

            assert_eq!(status, StatusCode::NOT_FOUND, "{relative}");
            assert_eq!(headers, not_found_headers(), "{relative}");
            assert_eq!(body.as_slice(), b"Not found", "{relative}");
        }
    }

    #[tokio::test]
    async fn traversal_backslash_controls_and_malformed_encoding_are_refused() {
        let fixture_directory = fixture("traversal");
        let root = fixture_directory.join("root");
        fs::create_dir_all(&root).expect("mount root must be creatable");
        // The secret sits OUTSIDE the mount root on purpose: if any refused
        // shape resolves it, the exact-404 assertions below catch the leak.
        write_media_file(&fixture_directory, "secret.png", b"secret");
        write_media_file(&root, "comfy-workflows/wf-1/0.png", b"legit");

        // The fixture itself is servable, so the refusals below are meaningful.
        let response = issue(&root, "comfy-workflows/wf-1/0.png", Method::GET, None).await;
        let (status, headers, body) = read(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers, serving_headers("image/png", 5));
        assert_eq!(body.as_slice(), b"legit");

        let refused = [
            "/../secret.png",
            "/a/../../secret.png",
            "/comfy-workflows/../../../secret.png",
            "/%2e%2e/secret.png",
            "/%2E%2E/secret.png",
            "/comfy-workflows/%2e%2e/%2e%2e/secret.png",
            "/comfy-workflows/./0.png",
            "/comfy-workflows/../0.png",
            "/comfy-workflows/..",
            "/comfy-workflows/.",
            "/a//secret.png",
            "//comfy-workflows/wf-1/0.png",
            "/comfy-workflows/wf-1/0.png/",
            "/a\\secret.png",
            "/a%5Csecret.png",
            "/a%5csecret.png",
            "/comfy-workflows%5Cwf-1%5C0.png",
            "/%00.png",
            "/%0a.png",
            "/%0D.png",
            "/%1f.png",
            "/%7f%00.png",
            "/%25",
            "/%zz.png",
            "/%C0%AF.png",
            "/%ED%A0%80.png",
            "/",
            "",
        ];
        for raw_remainder in refused {
            assert_not_found(&root, raw_remainder).await;
        }
    }

    #[test]
    fn safe_segments_match_decode_uri_semantics() {
        assert_eq!(
            safe_media_segments("/a/b/0.png"),
            Some(vec!["a".to_owned(), "b".to_owned(), "0.png".to_owned()])
        );
        assert_eq!(
            safe_media_segments("a/b/0.png"),
            Some(vec!["a".to_owned(), "b".to_owned(), "0.png".to_owned()])
        );

        // decodeURI keeps reserved escapes literal: `%2F` is NOT a separator.
        assert_eq!(
            safe_media_segments("/a%2Fb/0.png"),
            Some(vec!["a%2Fb".to_owned(), "0.png".to_owned()])
        );
        assert_eq!(
            safe_media_segments("/a%2fb.png"),
            Some(vec!["a%2fb.png".to_owned()])
        );
        assert_eq!(
            safe_media_segments("/a%3Fb.png"),
            Some(vec!["a%3Fb.png".to_owned()])
        );

        // Non-reserved escapes decode normally, including UTF-8.
        assert_eq!(
            safe_media_segments("/0%2Epng"),
            Some(vec!["0.png".to_owned()])
        );
        assert_eq!(
            safe_media_segments("/a%20b.png"),
            Some(vec!["a b.png".to_owned()])
        );
        assert_eq!(
            safe_media_segments("/%E4%B8%AD.png"),
            Some(vec!["中.png".to_owned()])
        );
        assert_eq!(
            safe_media_segments("/%25.png"),
            Some(vec!["%.png".to_owned()])
        );

        // Query/fragment are cut before decoding; encoded `?`/`#` stay literal.
        assert_eq!(
            safe_media_segments("/0.png?x=/../etc#frag"),
            Some(vec!["0.png".to_owned()])
        );
        assert_eq!(
            safe_media_segments("/0.png#frag"),
            Some(vec!["0.png".to_owned()])
        );

        // Malformed escapes, invalid UTF-8, controls, backslashes, traversal.
        for refused in [
            "/%",
            "/%z",
            "/%zz",
            "/%FF.png",
            "/%C0%AF",
            "/%ED%A0%80",
            "/%00",
            "/a%0Ab",
            "/a%5Cb",
            "/..",
            "/a/../b",
            "/a/./b",
            "/a//b",
            "//",
            "/",
            "",
        ] {
            assert_eq!(safe_media_segments(refused), None, "remainder {refused:?}");
        }
    }

    #[tokio::test]
    async fn query_strings_are_ignored_when_serving() {
        let root = fixture("query_strings");
        write_media_file(&root, "media/0.png", b"media");

        for raw_remainder in [
            "/media/0.png?token=abc",
            "/media/0.png?../../secret.png",
            "/media/0.png#frag",
        ] {
            let response = serve_media(&root, raw_remainder, &Method::GET, None)
                .await
                .expect("GET must be handled");
            let (status, headers, body) = read(response).await;

            assert_eq!(status, StatusCode::OK, "{raw_remainder:?}");
            assert_eq!(
                headers,
                serving_headers("image/png", 5),
                "{raw_remainder:?}"
            );
            assert_eq!(body.as_slice(), b"media", "{raw_remainder:?}");
        }
    }

    #[tokio::test]
    async fn directories_and_missing_files_are_404_for_get_and_head() {
        let root = fixture("filesystem_errors");
        fs::create_dir_all(root.join("media/dir.png"))
            .expect("fixture directory must be creatable");
        write_media_file(&root, "media/blocker.png", b"blocker");

        for method in [Method::GET, Method::HEAD] {
            for raw_remainder in [
                "/media/dir.png",
                "/media/missing.png",
                // ENOTDIR: a media-named regular file used as a parent path.
                "/media/blocker.png/child.png",
            ] {
                let response = serve_media(&root, raw_remainder, &method, None)
                    .await
                    .expect("GET/HEAD must be handled");
                let (status, headers, body) = read(response).await;

                assert_eq!(
                    status,
                    StatusCode::NOT_FOUND,
                    "{method:?} {raw_remainder:?}"
                );
                assert_eq!(headers, not_found_headers(), "{method:?} {raw_remainder:?}");
                assert_eq!(
                    body.as_slice(),
                    b"Not found",
                    "{method:?} {raw_remainder:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn legitimate_spaces_and_unicode_in_file_names_are_served() {
        let root = fixture("legitimate_names");
        write_media_file(&root, "folder with space/中.png", b"unicode");

        for raw_remainder in [
            "/folder with space/中.png",
            "/folder%20with%20space/%E4%B8%AD.png",
        ] {
            let response = serve_media(&root, raw_remainder, &Method::GET, None)
                .await
                .expect("GET must be handled");
            let (status, headers, body) = read(response).await;

            assert_eq!(status, StatusCode::OK, "{raw_remainder:?}");
            assert_eq!(
                headers,
                serving_headers("image/png", 7),
                "{raw_remainder:?}"
            );
            assert_eq!(body.as_slice(), b"unicode", "{raw_remainder:?}");
        }
    }

    #[tokio::test]
    async fn non_get_or_head_methods_are_not_handled() {
        let root = fixture("methods");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        for method in [
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ] {
            assert!(
                serve_media(&root, &remainder(MEDIA_FILE), &method, None)
                    .await
                    .is_none(),
                "{method:?} must fall through, not be answered by the media mount"
            );
        }
    }

    #[tokio::test]
    async fn request_wrapper_reads_method_and_range_header() {
        let root = fixture("request_wrapper");
        write_media_file(&root, MEDIA_FILE, TEST_BYTES);

        let request = Request::builder()
            .method(Method::GET)
            .uri("/comfy-workflows/wf-1/generation/gen-1/0.png")
            .header("range", "bytes=2-5")
            .body(Body::empty())
            .expect("test request must build");
        let response = serve_media_request(&root, &remainder(MEDIA_FILE), &request)
            .await
            .expect("GET must be handled");
        let (status, headers, body) = read(response).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers, partial_headers("image/png", 4, "bytes 2-5/20"));
        assert_eq!(body.as_slice(), b"2345");

        // HEAD with the same Range ignores it and sends metadata only.
        let request = Request::builder()
            .method(Method::HEAD)
            .uri("/ignored")
            .header("range", "bytes=2-5")
            .body(Body::empty())
            .expect("test request must build");
        let response = serve_media_request(&root, &remainder(MEDIA_FILE), &request)
            .await
            .expect("HEAD must be handled");
        let (status, headers, body) = read(response).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(headers, serving_headers("image/png", TEST_SIZE));
        assert!(body.is_empty());

        // POST falls through.
        let request = Request::builder()
            .method(Method::POST)
            .uri("/ignored")
            .body(Body::empty())
            .expect("test request must build");
        assert!(
            serve_media_request(&root, &remainder(MEDIA_FILE), &request)
                .await
                .is_none()
        );
    }

    #[test]
    fn http_date_matches_imf_fixdate_exactly() {
        assert_eq!(
            format_http_date(UNIX_EPOCH),
            "Thu, 01 Jan 1970 00:00:00 GMT"
        );
        assert_eq!(
            format_http_date(UNIX_EPOCH + Duration::from_secs(MTIME_SECONDS)),
            MTIME_HTTP
        );
        assert_eq!(
            format_http_date(UNIX_EPOCH + Duration::from_secs(951_782_400)),
            "Tue, 29 Feb 2000 00:00:00 GMT"
        );
        assert_eq!(
            format_http_date(UNIX_EPOCH + Duration::from_secs(1_709_210_096)),
            "Thu, 29 Feb 2024 12:34:56 GMT"
        );
        assert_eq!(
            format_http_date(UNIX_EPOCH - Duration::from_secs(1)),
            "Wed, 31 Dec 1969 23:59:59 GMT"
        );
        // Sub-second values floor, matching Date#toUTCString (whole seconds).
        assert_eq!(
            format_http_date(UNIX_EPOCH + Duration::from_millis(1_999)),
            "Thu, 01 Jan 1970 00:00:01 GMT"
        );
    }
}
