//! Server-side preference-variable reader/resolver.
//!
//! TypeScript origins:
//!   * `packages/underload/comfy/src/server/jobs/preferences.ts` - this
//!     module's filesystem/profile boundary.
//!   * `packages/presource/comfy/src/node/preference-variables.ts` - the
//!     resolver semantics, reproduced here exactly (the new server may not
//!     import TypeScript). Their contract tests are the specification this file
//!     follows token for token.
//!
//! The preference endpoint writes version maps to
//! `<root>/preferences/variables/<profile>.json`; a run resolves `{{tokens}}`
//! server-side so the whole run needs no frontend orchestration.
//!
//! TOKEN SEMANTICS (must stay byte-identical to the browser resolver):
//!   * Only balanced `{{name}}` tokens are variables; unmatched braces are
//!     ordinary user text.
//!   * A COMPLETE token (`^\\{\\{([^{}]+)\\}\\}$`) keeps the preference value's
//!     JSON type (number/boolean/object/array); an embedded token inserts its
//!     text form (objects/arrays compact-JSON-encoded, never `[object
//!     Object]`).
//!   * A preference is a version map (`{ current: value }`): `current` is
//!     canonical; without it the FIRST persisted version wins. A missing,
//!     null, or empty version map resolves to `''`.
//!   * Resolution is recursive; a cycle edge is cut to `''` so the resolved
//!     prompt never contains a token introduced by another preference.
//!   * Keys are resolved too (and stringified with the same embedded-text
//!     rule).
//!   * The result is a fresh structure; neither the document nor the
//!     preferences are mutated.
//!
//! FILE FAILURES FAIL OPEN: missing, unreadable, corrupt or non-object profile
//! files all degrade to an empty preference map, because a run must never be
//! blocked because preferences were never saved. An invalid profile selector
//! (separator, `.`/`..`, NUL, non-string) reads NOTHING (`{}`) and callers
//! validate synchronously to answer 400 first.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};
use tokio::fs;

use crate::model::js_trim;
use crate::store::ComfyStore;

/// Omitted/empty profiles select the endpoint's historical default document
/// (`preferences.ts:28`).
pub const DEFAULT_PREFERENCE_PROFILE: &str = "default";
/// Preferences live under `<root>/preferences/variables/` (the runtime
/// preference endpoint's layout).
pub const PREFERENCES_DIRECTORY: &str = "preferences";
/// The profiles directory under [`PREFERENCES_DIRECTORY`].
pub const PREFERENCE_VARIABLES_DIRECTORY: &str = "variables";

/// A profile's preference map: variable name -> version map / scalar value.
/// `serde_json::Map` preserves the on-disk key order, which decides the
/// "first persisted version" fallback.
pub type PreferenceMap = Map<String, Value>;

/// Whether a profile selector is safe to become a FILE NAME.
///
/// Accepts `None` (omitted) and any non-empty-after-trim string except `.`,
/// `..`, and strings containing `/`, `\\` or NUL. Empty/whitespace-only is
/// valid and means "default". Rust's type system already excludes the
/// non-string case the origin returns false for; the transport can use
/// [`is_preference_profile_value`] when validating an untyped JSON body.
pub fn is_preference_profile(profile: Option<&str>) -> bool {
    let Some(profile) = profile else {
        return true;
    };
    let normalized = js_trim(profile);
    normalized.is_empty()
        || (normalized != "."
            && normalized != ".."
            && !normalized.contains('/')
            && !normalized.contains('\\')
            && !normalized.contains('\0'))
}

/// Untyped profile validation for a JSON request body: `undefined`/`null` are
/// valid (the default), a string is validated by [`is_preference_profile`], and
/// every other JSON type is invalid - exactly `isPreferenceProfile(unknown)` in
/// `preferences.ts`.
pub fn is_preference_profile_value(value: &Value) -> bool {
    match value {
        Value::Null => true,
        Value::String(profile) => is_preference_profile(Some(profile)),
        _ => false,
    }
}

/// The trimmed, non-empty profile selector, or `None` for "default".
pub fn selected_preference_profile(profile: Option<&str>) -> Option<&str> {
    profile.map(js_trim).filter(|profile| !profile.is_empty())
}

/// Absolute path of one profile's preference-variables json.
///
/// `preferences/variables/<profile>.json` with `default` for an omitted/blank
/// selector. The caller is responsible for validating the selector first
/// ([`is_preference_profile`]); read paths never reach this function with an
/// invalid one.
pub fn preference_variables_file_path(root: &Path, profile: Option<&str>) -> PathBuf {
    let profile = selected_preference_profile(profile).unwrap_or(DEFAULT_PREFERENCE_PROFILE);
    root.join(PREFERENCES_DIRECTORY)
        .join(PREFERENCE_VARIABLES_DIRECTORY)
        .join(format!("{profile}.json"))
}

/// Read one profile's persisted preference map.
///
/// Missing, unreadable, corrupt or non-object files all degrade to `{}` - the
/// preference endpoint itself uses the same fail-open contract, and a run must
/// never be blocked because preferences were never saved. An invalid profile
/// also returns `{}` instead of throwing.
pub async fn read_preference_variables(root: &Path, profile: Option<&str>) -> PreferenceMap {
    if !is_preference_profile(profile) {
        return PreferenceMap::new();
    }
    let path = preference_variables_file_path(root, profile);
    let Ok(bytes) = fs::read(path).await else {
        return PreferenceMap::new();
    };
    match serde_json::from_slice::<Value>(&bytes) {
        // `isObject(parsed) ? parsed : {}` - arrays/scalars/null are not maps.
        Ok(Value::Object(map)) => map,
        _ => PreferenceMap::new(),
    }
}

/// Read the profile and apply its preferences to a workflow document.
///
/// A fresh structure is returned (the resolver never mutates the stored
/// document), with complete tokens preserving their JSON type and
/// embedded/missing tokens rendered as text exactly as the browser resolver
/// did.
pub async fn resolve_preference_variables(
    document: &Value,
    root: &Path,
    profile: Option<&str>,
) -> Value {
    let preferences = read_preference_variables(root, profile).await;
    replace_preference_variables(document, &preferences)
}

/// Replace every `{{preference}}` token in a JSON-compatible value.
///
/// Pure and synchronous: the recursive result is a fresh structure, so
/// compiling a prompt never mutates the saved workflow snapshot.
pub fn replace_preference_variables(document: &Value, preferences: &PreferenceMap) -> Value {
    resolve_value(document, preferences, &HashSet::new())
}

impl ComfyStore {
    /// `<root>/preferences/variables/<profile>.json`.
    pub fn preference_variables_path(&self, profile: Option<&str>) -> PathBuf {
        preference_variables_file_path(self.data_root(), profile)
    }

    /// Read one profile's preference map (fail-open).
    pub async fn read_preferences(&self, profile: Option<&str>) -> PreferenceMap {
        read_preference_variables(self.data_root(), profile).await
    }

    /// Read the profile and resolve it into a document.
    pub async fn resolve_preferences(&self, document: &Value, profile: Option<&str>) -> Value {
        resolve_preference_variables(document, self.data_root(), profile).await
    }
}

// ---------------------------------------------------------------------------
// Resolver internals (mirror of `preference-variables.ts`).
// ---------------------------------------------------------------------------

/// Resolve one JSON value recursively with the set of preference names already
/// being resolved on this path (cycle cut).
fn resolve_value(value: &Value, preferences: &PreferenceMap, resolving: &HashSet<String>) -> Value {
    match value {
        Value::String(text) => resolve_string(text, preferences, resolving),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .map(|item| resolve_value(item, preferences, resolving))
                .collect(),
        ),
        Value::Object(map) => {
            let mut resolved = Map::new();
            for (key, nested) in map {
                // JSON object keys are always strings, so an object-valued key
                // replacement is encoded with the same embedded-text rule.
                let resolved_key = resolve_string(key, preferences, resolving);
                resolved.insert(
                    preference_replacement_text(&resolved_key),
                    resolve_value(nested, preferences, resolving),
                );
            }
            Value::Object(resolved)
        }
        // Numbers/booleans/null are already valid JSON values and must retain
        // their type.
        other => other.clone(),
    }
}

/// Resolve a string: a COMPLETE token returns the preference value with its
/// type, otherwise every embedded token is replaced in scanning order.
fn resolve_string(text: &str, preferences: &PreferenceMap, resolving: &HashSet<String>) -> Value {
    if let Some(name) = complete_token_name(text) {
        return resolve_token(name, preferences, resolving);
    }
    if !text.contains("{{") {
        return Value::String(text.to_string());
    }
    Value::String(replace_embedded_tokens(text, preferences, resolving))
}

/// `^\\{\\{([^{}]+)\\}\\}$`: the whole string is exactly one balanced token.
fn complete_token_name(text: &str) -> Option<&str> {
    let inner = text.strip_prefix("{{")?.strip_suffix("}}")?;
    if inner.is_empty() || inner.contains('{') || inner.contains('}') {
        return None;
    }
    Some(inner)
}

/// Resolve one token name (lookup + cycle cut), returning the value with its
/// JSON type.
fn resolve_token(
    raw_name: &str,
    preferences: &PreferenceMap,
    resolving: &HashSet<String>,
) -> Value {
    let name = js_trim(raw_name);
    let Some(configured) = read_prompt_preference(preferences, name) else {
        // Missing/null/empty version map -> the required empty text.
        return Value::String(String::new());
    };
    if resolving.contains(name) {
        // Cycle edge: cut to '' so no introduced token can escape.
        return Value::String(String::new());
    }
    let mut next = resolving.clone();
    next.insert(name.to_string());
    resolve_value(configured, preferences, &next)
}

/// Read the value selected for one preference variable.
///
/// `None` models "does not exist" (key absent, value null, a version map whose
/// `current` is null, or an empty version map). Otherwise the selected value is
/// returned by reference:
///   * a version map (`isObject`) -> `current` when present, else the FIRST
///     persisted version (`None` if that is invalid too);
///   * any other JSON value (string/number/bool/array) is used directly.
fn read_prompt_preference<'a>(preferences: &'a PreferenceMap, name: &str) -> Option<&'a Value> {
    let configured = preferences.get(name)?;
    if configured.is_null() {
        return None;
    }
    match configured {
        Value::Object(versions) => {
            if let Some(current) = versions.get("current") {
                return (!current.is_null()).then_some(current);
            }
            let first = versions.values().next()?;
            (!first.is_null()).then_some(first)
        }
        other => Some(other),
    }
}

/// The text form of a resolved value when embedded inside a larger string
/// (`promptReplacementText`): strings as-is, primitives via their text
/// conversion, objects/arrays compact JSON, invalid/cyclic to `''`.
fn preference_replacement_text(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => text.clone(),
        Value::Bool(flag) => flag.to_string(),
        Value::Number(number) => number.to_string(),
        Value::Array(_) | Value::Object(_) => {
            // `jsonStringify(value) ?? ''`; serde_json cannot fail on a Value,
            // and the origin's cycle-safe stringifier is unnecessary because
            // `Value` is already acyclic. The empty fallback is kept for
            // structural parity.
            serde_json::to_string(value).unwrap_or_default()
        }
    }
}

/// Replace every embedded `{{name}}` token, reproducing JS `String.replace`
/// with `/\{\{([^{}]+)\}\}/g`:
///   * the scan is left to right and non-overlapping;
///   * `[^{}]` means a candidate whose "name" contains a brace fails at that
///     start position and the scan resumes one character later;
///   * a failed candidate leaves its braces in the output untouched.
///
/// Braces are ASCII, so byte scanning is safe; the output copies whole UTF-8
/// characters (never arbitrary bytes).
fn replace_embedded_tokens(
    text: &str,
    preferences: &PreferenceMap,
    resolving: &HashSet<String>,
) -> String {
    let bytes = text.as_bytes();
    let mut output = String::with_capacity(text.len());
    let mut index = 0usize;
    while index < bytes.len() {
        if index + 1 < bytes.len() && bytes[index] == b'{' && bytes[index + 1] == b'{' {
            let mut end = index + 2;
            while end < bytes.len() && bytes[end] != b'{' && bytes[end] != b'}' {
                end += 1;
            }
            if end > index + 2
                && end + 1 < bytes.len()
                && bytes[end] == b'}'
                && bytes[end + 1] == b'}'
            {
                let name = &text[index + 2..end];
                let resolved = resolve_token(name, preferences, resolving);
                output.push_str(&preference_replacement_text(&resolved));
                index = end + 2;
                continue;
            }
        }
        // Copy one whole character and advance.
        let character = text[index..]
            .chars()
            .next()
            .expect("index is always on a character boundary");
        output.push(character);
        index += character.len_utf8();
    }
    output
}
