//! Per-result tags: normalization, validation and the search-query parser.
//!
//! Rust-only extension: the TypeScript origin (`packages/underload/comfy/src/
//! server`) has no tagging system. Tags are stored INSIDE each
//! [`crate::model::GenerationResultItem`] (`result[i].tags`), so they travel
//! with the generation record on the same atomic writes, survive restarts, and
//! need no sidecar file or migration (a legacy record without `tags` reads as
//! an untagged item).
//!
//! ONE PLACE OWNS THE RULES, used by both the mutation route
//! (`PUT .../result/{index}/tags`) and the global search route
//! (`GET /v1/comfy/results/search`):
//!   * trim every tag with the JS whitespace set (`crate::model::js_trim`, the
//!     same trimming every other input in this server uses);
//!   * drop empty-after-trim entries (so `["", "  "]` clears instead of
//!     failing; an empty whole-set is the documented "clear" request);
//!   * reject control characters (NUL included), COMMAS and tags longer than
//!     [`TAG_MAX_CHARS`] Unicode scalar values. Commas are reserved by the
//!     search grammar (`GET /v1/comfy/results/search?tags=a,b`) and the
//!     dashboard's comma-separated UI input, so a stored tag containing one
//!     could never be found; the write path refuses it instead of silently
//!     creating an unsearchable tag;
//!   * dedupe case-insensitively, keeping the FIRST spelling and position, so
//!     `["Portrait", "portrait"]` stores exactly `["Portrait"]`;
//!   * cap the stored set at [`TAGS_MAX_COUNT`] unique tags.
//!
//! Casing contract: storage and display keep the caller's spelling; every
//! COMPARISON (dedupe here, AND-matching in the store's search) lowercases both
//! sides. That is why tags survive a round trip unchanged yet `portrait`
//! matches `Portrait`.

use std::collections::HashSet;

use serde_json::Value;

use crate::model::js_trim;

/// Longest accepted tag, in Unicode scalar values (not bytes, not UTF-16 code
/// units - matching the crate's other character caps).
pub const TAG_MAX_CHARS: usize = 64;

/// Most tags one result item may carry (after trimming/dedupe).
pub const TAGS_MAX_COUNT: usize = 16;

/// Why a tag payload or query was refused. Every variant maps to a 400; the
/// copy is the product string both routes answer with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TagError {
    /// The PUT body is not an object with a `tags` array (missing, null or a
    /// non-array value all land here, exactly like `!Array.isArray(body.tags)`).
    BodyShape,
    /// A member of the `tags` array is not a JSON string.
    NotAString,
    /// The search query carried no tag at all (missing, blank, or only
    /// separators/whitespace).
    MissingQuery,
    /// More than [`TAGS_MAX_COUNT`] unique tags were requested.
    TooMany,
    /// One tag exceeds [`TAG_MAX_CHARS`].
    TooLong,
    /// One tag contains a control character (NUL, tab, newline, DEL, C1, ...).
    ControlCharacter,
    /// One tag contains a comma. The search query and the dashboard's tag
    /// input are comma-separated, so such a tag could never be searched.
    Comma,
}

impl TagError {
    /// The exact `{"error": ...}` message for this refusal.
    pub fn message(self) -> &'static str {
        match self {
            Self::BodyShape => "Request body must be a JSON object with a tags array",
            Self::NotAString => "Each tag must be a string",
            Self::MissingQuery => "Query parameter \"tags\" is required",
            Self::TooMany => "At most 16 tags are allowed per result",
            Self::TooLong => "Each tag must be at most 64 characters",
            Self::ControlCharacter => "Tags must not contain control characters",
            Self::Comma => {
                "Tags must not contain commas (tags are comma-separated in the search query)"
            }
        }
    }
}

/// Parse a tags PUT body (`{"tags": ["...", ...]}`) into the normalized set.
///
/// Unknown top-level members are ignored, the same forward-compatible rule the
/// workflow/generation PATCH handlers follow (no `deny_unknown_fields`). The
/// body must otherwise be an object whose `tags` member is a string array;
/// `{"tags": []}` is valid and means "clear".
pub fn parse_tags_body(body: &Value) -> Result<Vec<String>, TagError> {
    let tags = body
        .as_object()
        .and_then(|body| body.get("tags"))
        .and_then(Value::as_array)
        .ok_or(TagError::BodyShape)?;
    let mut values = Vec::with_capacity(tags.len());
    for tag in tags {
        let Some(tag) = tag.as_str() else {
            return Err(TagError::NotAString);
        };
        values.push(tag.to_string());
    }
    normalize_tags(&values)
}

/// Parse the search query value (`tags=portrait,night`) into the normalized
/// AND-set.
///
/// Comma-separated, each element trimmed and empties dropped (so
/// `portrait,,night,` is the same query as `portrait,night`). A query that
/// contributes no tag at all is refused: this endpoint is explicitly a tag
/// search, never an unbounded result dump. The HTTP layer applies the
/// first-occurrence rule to repeated `tags` parameters before calling this.
pub fn parse_tags_query(raw: &str) -> Result<Vec<String>, TagError> {
    let values: Vec<String> = raw
        .split(',')
        .map(|value| js_trim(value).to_string())
        .filter(|value| !value.is_empty())
        .collect();
    if values.is_empty() {
        return Err(TagError::MissingQuery);
    }
    normalize_tags(&values)
}

/// Parse the OPTIONAL `tags` query of the global result list
/// (`GET /v1/comfy/results`) into the normalized AND-set.
///
/// Missing/blank/separator-only input (`""`, `"  "`, `", ,"`) means "no tag
/// filtering" and yields an empty vector; non-blank input goes through
/// [`parse_tags_query`], so the same trim/dedupe/bounds/control-character rules
/// apply as on the required tag-search route (which keeps its own parser and
/// refuses blank queries unchanged). The HTTP layer applies first-occurrence
/// semantics to repeated `tags` parameters before calling this.
pub fn parse_optional_tags_query(raw: &str) -> Result<Vec<String>, TagError> {
    if raw.split(',').all(|value| js_trim(value).is_empty()) {
        return Ok(Vec::new());
    }
    parse_tags_query(raw)
}

/// Validate + normalize one tag list (the shared core of both parsers).
///
/// Order is deliberate and deterministic for a payload with several defects:
/// per-entry rules first (string-ness is enforced by the parser, then
/// control characters, then commas, then the length cap), dedupe next (so a
/// duplicate set never consumes the count budget twice), and the count cap
/// last.
pub fn normalize_tags(values: &[String]) -> Result<Vec<String>, TagError> {
    let mut normalized: Vec<String> = Vec::with_capacity(values.len());
    let mut seen: HashSet<String> = HashSet::with_capacity(values.len());
    for value in values {
        let tag = js_trim(value);
        // Empty members are DROPPED, not rejected: the contract's preferred
        // behavior, and what makes `""`/whitespace a clear request rather than
        // a validation error.
        if tag.is_empty() {
            continue;
        }
        if tag.chars().any(char::is_control) {
            return Err(TagError::ControlCharacter);
        }
        // Commas are the search/UI separator; storing one would create a tag
        // the agreed query grammar can never address.
        if tag.contains(',') {
            return Err(TagError::Comma);
        }
        if tag.chars().count() > TAG_MAX_CHARS {
            return Err(TagError::TooLong);
        }
        // Case-insensitive dedupe; the first spelling wins.
        if !seen.insert(tag.to_lowercase()) {
            continue;
        }
        normalized.push(tag.to_string());
    }
    if normalized.len() > TAGS_MAX_COUNT {
        return Err(TagError::TooMany);
    }
    Ok(normalized)
}

/// Whether one stored tag equals one already-normalized (lowercase) search
/// tag, comparing case-insensitively.
///
/// `folded` is the lowercase form the caller wants; the stored tag is folded
/// here. Unicode `to_lowercase` is used, matching the dedupe rule.
pub fn tag_matches(stored: &str, folded: &str) -> bool {
    stored.to_lowercase() == folded
}

#[cfg(test)]
mod tests {
    use super::{TagError, normalize_tags, parse_tags_body, parse_tags_query, tag_matches};
    use serde_json::json;

    /// `["  Portrait ", "night", "portrait", "", "  "]` -> `["Portrait",
    /// "night"]`: trimming, first-spelling dedupe and empty-dropping in one
    /// exact assertion.
    #[test]
    fn normalize_trims_dedupes_case_insensitively_and_drops_empties() {
        let values = vec![
            "  Portrait ".to_string(),
            "night".to_string(),
            "portrait".to_string(),
            String::new(),
            "   ".to_string(),
        ];
        assert_eq!(
            normalize_tags(&values).unwrap(),
            vec!["Portrait".to_string(), "night".to_string()]
        );
        // Case-insensitive comparison helper agrees with the dedupe rule.
        assert!(tag_matches("Portrait", "portrait"));
        assert!(!tag_matches("Portraits", "portrait"));
    }

    /// Bounds are exact: 16 tags accepted, 17 refused; 64 chars accepted, 65
    /// refused; a control character (including NUL) refused.
    #[test]
    fn normalize_enforces_the_documented_bounds() {
        let sixteen = (0..16)
            .map(|index| format!("tag{index}"))
            .collect::<Vec<_>>();
        assert_eq!(normalize_tags(&sixteen).unwrap().len(), 16);
        let seventeen = (0..17)
            .map(|index| format!("tag{index}"))
            .collect::<Vec<_>>();
        assert_eq!(normalize_tags(&seventeen), Err(TagError::TooMany));

        let sixty_four = vec!["a".repeat(64)];
        assert_eq!(normalize_tags(&sixty_four).unwrap(), vec!["a".repeat(64)]);
        let sixty_five = vec!["a".repeat(65)];
        assert_eq!(normalize_tags(&sixty_five), Err(TagError::TooLong));

        // 64 Unicode scalars that are multi-byte in UTF-8 still pass: the cap
        // counts characters, not bytes.
        let multibyte = vec!["é".repeat(64)];
        assert_eq!(normalize_tags(&multibyte).unwrap(), vec!["é".repeat(64)]);

        assert_eq!(
            normalize_tags(&["line\nbreak".to_string()]),
            Err(TagError::ControlCharacter)
        );
        assert_eq!(
            normalize_tags(&["nul\0byte".to_string()]),
            Err(TagError::ControlCharacter)
        );
        // A comma can never be addressed by the comma-separated search/UI
        // grammar, so it is refused instead of stored unsearchably.
        assert_eq!(
            normalize_tags(&["night,sky".to_string()]),
            Err(TagError::Comma)
        );
        assert_eq!(
            normalize_tags(&["ok".to_string(), "a,b".to_string()]),
            Err(TagError::Comma)
        );
        // Duplicate spellings collapse to the first one after validation.
        assert_eq!(
            normalize_tags(&["ok".to_string(), "OK".to_string()]),
            Ok(vec!["ok".to_string()])
        );
    }

    /// Body parsing: unknown members ignored, empty array = clear, every shape
    /// defect is `BodyShape`, non-string members are `NotAString`.
    #[test]
    fn body_parsing_distinguishes_shape_from_member_errors() {
        assert_eq!(
            parse_tags_body(&json!({"tags": ["portrait"], "ignored": true})).unwrap(),
            vec!["portrait".to_string()]
        );
        assert_eq!(parse_tags_body(&json!({"tags": []})), Ok(Vec::new()));
        assert_eq!(parse_tags_body(&json!({})), Err(TagError::BodyShape));
        assert_eq!(
            parse_tags_body(&json!({"tags": null})),
            Err(TagError::BodyShape)
        );
        assert_eq!(parse_tags_body(&json!(["tags"])), Err(TagError::BodyShape));
        assert_eq!(
            parse_tags_body(&json!({"tags": ["ok", 5]})),
            Err(TagError::NotAString)
        );
        // Comma-containing tags are refused at the body boundary too.
        assert_eq!(
            parse_tags_body(&json!({"tags": ["night,sky"]})),
            Err(TagError::Comma)
        );
    }

    /// Query parsing: comma-separated, trimmed, empties dropped; a query that
    /// contributes no tag is `MissingQuery` instead of an unbounded dump.
    #[test]
    fn query_parsing_is_comma_separated_and_never_unbounded() {
        assert_eq!(
            parse_tags_query(" portrait , night ,, ").unwrap(),
            vec!["portrait".to_string(), "night".to_string()]
        );
        assert_eq!(parse_tags_query(""), Err(TagError::MissingQuery));
        assert_eq!(parse_tags_query(" , , "), Err(TagError::MissingQuery));
        assert_eq!(
            parse_tags_query("portrait\nnight"),
            Err(TagError::ControlCharacter)
        );
    }
}
