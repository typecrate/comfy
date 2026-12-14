//! Preference-variable contract: profile file selection/validation, fail-open
//! reads and the recursive `{{token}}` resolver parity with
//! `packages/presource/comfy/src/node/preference-variables.ts`.
//!
//! Every expected document below is the expected value from those TypeScript
//! contract tests (or a direct transcription of the resolver's documented
//! rule), not this build's observed output.

mod store_support;

use serde_json::{Value, json};
use typecrate_comfy::preferences::{
    DEFAULT_PREFERENCE_PROFILE, PreferenceMap, is_preference_profile, is_preference_profile_value,
    preference_variables_file_path, read_preference_variables, replace_preference_variables,
    resolve_preference_variables, selected_preference_profile,
};

use store_support::{TempRoot, store_at, write_json};

/// Build a preference map from JSON text (arbitrary-precision literals survive).
fn preferences(text: &str) -> PreferenceMap {
    serde_json::from_str::<Value>(text)
        .expect("the preference fixture parses")
        .as_object()
        .cloned()
        .expect("the preference fixture is an object")
}

fn variables_dir(root: &std::path::Path) -> std::path::PathBuf {
    root.join("preferences").join("variables")
}

#[tokio::test]
async fn resolves_complete_embedded_versioned_nested_cyclic_and_missing_tokens_exactly() {
    let root = TempRoot::new("preferences-resolve");
    write_json(
        &variables_dir(root.path()).join("default.json"),
        &json!({
            "name": {"current": "Ada"},
            "greeting": {"current": "Hello {{name}}"},
            "versioned": {"old": "old", "current": "chosen", "later": "later"},
            "customOnly": {"release": "fallback"},
            "payload": {"current": {"enabled": true, "count": 2}},
            "cycle": {"current": "{{cycle}}"}
        }),
    );

    let document = json!({
        "complete": "{{name}}",
        "embedded": "Hi {{name}} — {{name}}",
        "versioned": "{{versioned}}",
        "firstVersion": "{{customOnly}}",
        "nested": "{{greeting}}",
        "object": "{{payload}}",
        "embeddedObject": "payload={{payload}}",
        "cycle": "{{cycle}}",
        "missing": "x{{missing}}y"
    });

    assert_eq!(
        resolve_preference_variables(&document, root.path(), None).await,
        json!({
            "complete": "Ada",
            "embedded": "Hi Ada — Ada",
            "versioned": "chosen",
            "firstVersion": "fallback",
            "nested": "Hello Ada",
            "object": {"enabled": true, "count": 2},
            "embeddedObject": "payload={\"enabled\":true,\"count\":2}",
            "cycle": "",
            "missing": "xy"
        })
    );
}

#[tokio::test]
async fn selects_the_requested_profile_file_and_trims_its_selector() {
    let root = TempRoot::new("preferences-profile-select");
    write_json(
        &variables_dir(root.path()).join("default.json"),
        &json!({"name": {"current": "Default"}}),
    );
    write_json(
        &variables_dir(root.path()).join("stylized.json"),
        &json!({"name": {"current": "Stylized"}}),
    );

    assert_eq!(
        resolve_preference_variables(
            &json!({"text": "{{name}}"}),
            root.path(),
            Some("  stylized  ")
        )
        .await,
        json!({"text": "Stylized"})
    );
    // Omitted/empty both select the default profile.
    assert_eq!(
        resolve_preference_variables(&json!({"text": "{{name}}"}), root.path(), Some("   ")).await,
        json!({"text": "Default"})
    );
    assert_eq!(
        read_preference_variables(root.path(), None).await,
        preferences(r#"{"name":{"current":"Default"}}"#)
    );
}

#[tokio::test]
async fn missing_corrupt_and_non_object_profiles_fail_open_to_an_empty_map() {
    let root = TempRoot::new("preferences-fail-open");

    // Never written.
    assert!(
        read_preference_variables(root.path(), Some("never-written"))
            .await
            .is_empty()
    );
    assert_eq!(
        resolve_preference_variables(
            &json!({"complete": "{{name}}", "embedded": "a{{name}}b"}),
            root.path(),
            Some("never-written")
        )
        .await,
        json!({"complete": "", "embedded": "ab"})
    );

    // Invalid JSON, a JSON array, and JSON null are all not-object -> {}.
    for (index, (file_name, content)) in [
        ("default.json", "not json"),
        ("array.json", "[\"not\",\"an\",\"object\"]"),
        ("null.json", "null"),
    ]
    .into_iter()
    .enumerate()
    {
        let _ = index;
        std::fs::create_dir_all(variables_dir(root.path())).unwrap();
        std::fs::write(variables_dir(root.path()).join(file_name), content).unwrap();
    }
    assert!(
        read_preference_variables(root.path(), None)
            .await
            .is_empty()
    );
    assert!(
        read_preference_variables(root.path(), Some("array"))
            .await
            .is_empty()
    );
    assert!(
        read_preference_variables(root.path(), Some("null"))
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn profile_validation_accepts_omitted_empty_and_normal_names() {
    assert!(is_preference_profile(None));
    assert!(is_preference_profile(Some("")));
    assert!(is_preference_profile(Some("default")));
    assert!(is_preference_profile(Some("  stylized  ")));
    // Untyped JSON: null/undefined valid, only strings are selectors.
    assert!(is_preference_profile_value(&Value::Null));
    assert!(is_preference_profile_value(&json!("stylized")));
    assert!(!is_preference_profile_value(&json!(42)));
    assert!(!is_preference_profile_value(&json!({"profile": "x"})));
}

#[tokio::test]
async fn profile_validation_rejects_separators_dot_directories_and_reads_nothing_outside() {
    for hostile in [".", "..", "a/b", "a\\b"] {
        assert!(!is_preference_profile(Some(hostile)), "{hostile}");
    }

    // The payload an invalid traversal would reach if it were joined:
    // `preferences/variables/../default.json` == `preferences/default.json`.
    let root = TempRoot::new("preferences-hostile");
    std::fs::create_dir_all(root.path().join("preferences")).unwrap();
    std::fs::write(
        root.path().join("preferences/default.json"),
        r#"{"name":{"current":"Outside"}}"#,
    )
    .unwrap();
    for hostile in ["../default", "a/b", ".", ".."] {
        assert!(
            read_preference_variables(root.path(), Some(hostile))
                .await
                .is_empty(),
            "{hostile} must not be read"
        );
    }
}

#[test]
fn profile_paths_match_the_preference_endpoint_layout() {
    let root = std::path::Path::new("/database");
    assert_eq!(
        preference_variables_file_path(root, Some("stylized")),
        std::path::Path::new("/database/preferences/variables/stylized.json")
    );
    assert_eq!(
        preference_variables_file_path(root, None),
        std::path::Path::new("/database/preferences/variables/default.json")
    );
    assert_eq!(
        preference_variables_file_path(root, Some("   ")),
        std::path::Path::new("/database/preferences/variables/default.json")
    );
    assert_eq!(DEFAULT_PREFERENCE_PROFILE, "default");
    assert_eq!(selected_preference_profile(Some("  x  ")), Some("x"));
    assert_eq!(selected_preference_profile(Some("   ")), None);
    assert_eq!(selected_preference_profile(None), None);
}

#[test]
fn resolver_replaces_repeated_embedded_complete_and_missing_tokens_keeping_types() {
    let raw = json!({
        "1": {
            "class_type": "TextBox",
            "inputs": {
                "embedded": "Hello {{name}} — {{name}}.",
                "completeNumber": "{{count}}",
                "completeBoolean": "{{enabled}}",
                "missing": "before{{missing}}after",
                "array": ["{{name}}", "{{unknown}}"]
            }
        }
    });
    let compiled = replace_preference_variables(
        &raw,
        &preferences(
            r#"{"name":{"current":"Ada"},"count":{"current":3},"enabled":{"current":true}}"#,
        ),
    );
    assert_eq!(
        compiled,
        json!({
            "1": {
                "class_type": "TextBox",
                "inputs": {
                    "embedded": "Hello Ada — Ada.",
                    "completeNumber": 3,
                    "completeBoolean": true,
                    "missing": "beforeafter",
                    "array": ["Ada", ""]
                }
            }
        })
    );
}

#[test]
fn resolver_handles_nested_references_object_payloads_object_keys_and_cycles() {
    let raw = json!({
        "1": {
            "inputs": {
                "nested": "{{greeting}}",
                "object": "{{payload}}",
                "{{key}}": "value",
                "cycle": "{{cycle}}",
                "mutual": "{{mutualA}}"
            }
        }
    });
    let compiled = replace_preference_variables(
        &raw,
        &preferences(
            r#"{
                "greeting": {"current": "Hello {{name}}"},
                "name": {"current": "Ada"},
                "payload": {"current": {"enabled": true, "count": 2}},
                "key": {"current": "resolved"},
                "cycle": {"current": "{{cycle}}"},
                "mutualA": {"current": "{{mutualB}}"},
                "mutualB": {"current": "{{mutualA}}"}
            }"#,
        ),
    );
    assert_eq!(
        compiled,
        json!({
            "1": {
                "inputs": {
                    "nested": "Hello Ada",
                    "object": {"enabled": true, "count": 2},
                    "resolved": "value",
                    "cycle": "",
                    "mutual": ""
                }
            }
        })
    );
    assert!(!serde_json::to_string(&compiled).unwrap().contains("{{"));
}

#[test]
fn resolver_replaces_every_token_with_empty_string_when_no_profile_is_given() {
    assert_eq!(
        replace_preference_variables(
            &json!({
                "1": {"inputs": {"value": "a{{notConfigured}}b", "complete": "{{notConfigured}}"}}
            }),
            &PreferenceMap::new()
        ),
        json!({"1": {"inputs": {"value": "ab", "complete": ""}}})
    );
}

#[test]
fn resolver_selects_current_falls_back_to_first_and_treats_invalid_values_as_missing() {
    let compiled = replace_preference_variables(
        &json!({
            "currentWins": "{{pick}}",
            "nullCurrent": "{{nullCurrent}}",
            "customOnly": "{{customOnly}}",
            "emptyVersions": "{{emptyVersions}}",
            "objectIsVersionMap": "{{objectIsVersionMap}}",
            "scalar": "{{scalar}}"
        }),
        &preferences(
            r#"{
                "pick": {"old": "old", "current": "chosen", "later": "later"},
                "nullCurrent": {"current": null, "fallback": "fallback"},
                "customOnly": {"release": "fallback"},
                "emptyVersions": {},
                "objectIsVersionMap": {"a": 1},
                "scalar": "direct"
            }"#,
        ),
    );
    assert_eq!(
        compiled,
        json!({
            "currentWins": "chosen",
            "nullCurrent": "",
            "customOnly": "fallback",
            "emptyVersions": "",
            "objectIsVersionMap": 1,
            "scalar": "direct"
        })
    );
}

#[test]
fn resolver_trims_token_names_and_leaves_unmatched_braces_as_literal_text() {
    let compiled = replace_preference_variables(
        &json!({
            "complete": "{{  name  }}",
            "embedded": "a {{ name }} b",
            "open": "{{name",
            "close": "name}}",
            "nestedBrace": "{{a{b}}",
            "singleBrace": "{name}",
            "feffPadded": "{{\u{feff}name\u{feff}}}"
        }),
        &preferences(r#"{"name":{"current":"Ada"}}"#),
    );
    assert_eq!(
        compiled,
        json!({
            "complete": "Ada",
            "embedded": "a Ada b",
            "open": "{{name",
            "close": "name}}",
            "nestedBrace": "{{a{b}}",
            "singleBrace": "{name}",
            "feffPadded": "Ada"
        })
    );
}

#[test]
fn resolver_json_encodes_object_and_array_values_embedded_inside_strings() {
    let compiled = replace_preference_variables(
        &json!({
            "embeddedObject": "payload={{payload}}",
            "embeddedArray": "list={{list}}",
            "completeObject": "{{payload}}",
            "completeArray": "{{list}}"
        }),
        &preferences(
            r#"{"payload":{"current":{"enabled":true,"count":2}},"list":{"current":[1,"two"]}}"#,
        ),
    );
    assert_eq!(
        compiled,
        json!({
            "embeddedObject": "payload={\"enabled\":true,\"count\":2}",
            "embeddedArray": "list=[1,\"two\"]",
            "completeObject": {"enabled": true, "count": 2},
            "completeArray": [1, "two"]
        })
    );
}

#[test]
fn resolver_resolves_tokens_in_object_keys_and_stringifies_key_values() {
    let compiled = replace_preference_variables(
        &json!({
            "{{key}}": "a",
            "pre-{{key}}": "b",
            "{{objectKey}}": "c"
        }),
        &preferences(r#"{"key":{"current":"resolved"},"objectKey":{"current":{"a":1}}}"#),
    );
    assert_eq!(
        compiled,
        json!({
            "resolved": "a",
            "pre-resolved": "b",
            "{\"a\":1}": "c"
        })
    );
}

#[test]
fn resolver_preserves_non_token_primitives_and_returns_a_fresh_structure() {
    let raw = json!({
        "nested": {
            "number": 1,
            "boolean": true,
            "null": null,
            "list": [2, "{{name}}", false]
        }
    });
    let prefs = preferences(r#"{"name":{"current":"Ada"}}"#);
    let compiled = replace_preference_variables(&raw, &prefs);
    assert_eq!(
        compiled,
        json!({
            "nested": {
                "number": 1,
                "boolean": true,
                "null": null,
                "list": [2, "Ada", false]
            }
        })
    );
    // Neither input nor preferences were mutated.
    assert_eq!(
        raw,
        json!({
            "nested": {
                "number": 1,
                "boolean": true,
                "null": null,
                "list": [2, "{{name}}", false]
            }
        })
    );
    assert_eq!(prefs, preferences(r#"{"name":{"current":"Ada"}}"#));
}

#[test]
fn resolver_keeps_large_number_literals_lossless_in_complete_and_embedded_tokens() {
    // A 30-digit seed (beyond u64 and beyond f64's exact integer range) must
    // come back byte-identically, not rounded.
    let prefs = preferences(r#"{"seed":{"current":123456789012345678901234567890}}"#);
    let resolved = replace_preference_variables(
        &json!({"complete": "{{seed}}", "embedded": "v={{seed}}"}),
        &prefs,
    );
    assert_eq!(
        resolved,
        json!({
            "complete": serde_json::from_str::<Value>("123456789012345678901234567890").unwrap(),
            "embedded": "v=123456789012345678901234567890"
        })
    );
}

#[tokio::test]
async fn store_preference_helpers_share_the_same_root_and_semantics() {
    let root = TempRoot::new("preferences-store");
    let (store, _) = store_at(root.path(), 2026, 8, 6, 12, 34, 56);
    write_json(
        &store.preference_variables_path(Some("stylized")),
        &json!({"name": {"current": "Stylized"}}),
    );

    assert_eq!(
        store.read_preferences(Some("stylized")).await,
        preferences(r#"{"name":{"current":"Stylized"}}"#)
    );
    assert_eq!(
        store
            .resolve_preferences(&json!({"text": "{{name}}"}), Some("stylized"))
            .await,
        json!({"text": "Stylized"})
    );
    assert_eq!(
        store.preference_variables_path(None),
        root.path()
            .join("preferences")
            .join("variables")
            .join("default.json")
    );
    // A profile name with a path separator is refused by read (empty map), not
    // joined into the filesystem.
    assert!(store.read_preferences(Some("../stylized")).await.is_empty());
}
