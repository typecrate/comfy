//! `/v1/preferences/variables` GET/PUT contract: profile defaulting, the
//! STRICT persisted-map read, four-space persistence, deep merge and null
//! deletion semantics. Expected values are transcribed from
//! `runtime/endpoint/preferences/endpoints/service.test.ts`.

mod http_support;

use serde_json::json;

use http_support::{
    TestServer, default_stamp, expect_error, expect_json, pinned_clock, read_json, write_json,
    write_text,
};

const PREFERENCES: &str = "/v1/preferences/variables";

async fn server(label: &str) -> TestServer {
    let (_, clock) = pinned_clock();
    TestServer::start(label, clock).await
}

#[tokio::test]
async fn empty_get_put_merge_and_complete_variable_deletion() {
    let server = server("preferences-crud").await;

    // First startup: a missing file is a valid empty map.
    expect_json(server.get(PREFERENCES).await, 200, json!({})).await;

    let put = server
        .put_json(
            PREFERENCES,
            &json!({
                "theme": {"current": "dark", "stable": "dark"},
                "autosave": {"current": true, "stable": true}
            }),
        )
        .await;
    expect_json(
        put,
        200,
        json!({
            "theme": {"current": "dark", "stable": "dark"},
            "autosave": {"current": true, "stable": true}
        }),
    )
    .await;
    expect_json(
        server.get(PREFERENCES).await,
        200,
        json!({
            "theme": {"current": "dark", "stable": "dark"},
            "autosave": {"current": true, "stable": true}
        }),
    )
    .await;

    // Persistence is `preferences/variables/default.json`, four-space pretty
    // JSON with no trailing newline - byte-identical to JSON.stringify(...,4).
    assert_eq!(
        std::fs::read_to_string(server.preference_file("default")).unwrap(),
        "{\n    \"theme\": {\n        \"current\": \"dark\",\n        \"stable\": \"dark\"\n    },\n    \"autosave\": {\n        \"current\": true,\n        \"stable\": true\n    }\n}"
    );

    // A later PUT merges a new version label without dropping existing ones.
    expect_json(
        server
            .put_json(
                PREFERENCES,
                &json!({"theme": {"beta": "light"}, "autosave": {"current": true, "stable": true}}),
            )
            .await,
        200,
        json!({
            "theme": {"current": "dark", "stable": "dark", "beta": "light"},
            "autosave": {"current": true, "stable": true}
        }),
    )
    .await;

    // A top-level null removes the complete variable.
    expect_json(
        server.put_json(PREFERENCES, &json!({"theme": null})).await,
        200,
        json!({"autosave": {"current": true, "stable": true}}),
    )
    .await;
    expect_json(
        server.get(PREFERENCES).await,
        200,
        json!({"autosave": {"current": true, "stable": true}}),
    )
    .await;
}

#[tokio::test]
async fn null_revisions_and_empty_variable_cleanup() {
    let server = server("preferences-deletions").await;

    server
        .put_json(
            PREFERENCES,
            &json!({"theme": {"current": "dark", "stable": "dark", "beta": "light"}}),
        )
        .await;

    // Deleting current + beta leaves stable.
    expect_json(
        server
            .put_json(
                PREFERENCES,
                &json!({"theme": {"current": null, "beta": null}}),
            )
            .await,
        200,
        json!({"theme": {"stable": "dark"}}),
    )
    .await;
    expect_json(
        server.get(PREFERENCES).await,
        200,
        json!({"theme": {"stable": "dark"}}),
    )
    .await;

    // Deleting the final revision removes the now-empty variable container.
    expect_json(
        server
            .put_json(PREFERENCES, &json!({"theme": {"stable": null}}))
            .await,
        200,
        json!({}),
    )
    .await;
    expect_json(server.get(PREFERENCES).await, 200, json!({})).await;

    // An EMPTY version object for a fresh variable is removed too (no empty
    // entries ever surface from GET).
    expect_json(
        server.put_json(PREFERENCES, &json!({"empty": {}})).await,
        200,
        json!({}),
    )
    .await;
}

#[tokio::test]
async fn deep_merge_preserves_nested_versions_and_profiles_are_isolated() {
    let server = server("preferences-merge-profiles").await;

    server
        .put_json(PREFERENCES, &json!({"theme": {"current": {"a": 1}}}))
        .await;
    expect_json(
        server
            .put_json(PREFERENCES, &json!({"theme": {"current": {"b": 2}}}))
            .await,
        200,
        json!({"theme": {"current": {"a": 1, "b": 2}}}),
    )
    .await;

    // Profiles are independent documents selected by the query parameter.
    expect_json(
        server
            .put_json(
                &format!("{PREFERENCES}?profile=alice"),
                &json!({"theme": {"current": "dark", "stable": "dark"}, "fontSize": {"current": 14}}),
            )
            .await,
        200,
        json!({"theme": {"current": "dark", "stable": "dark"}, "fontSize": {"current": 14}}),
    )
    .await;
    expect_json(
        server
            .put_json(
                &format!("{PREFERENCES}?profile=bob"),
                &json!({"theme": {"current": "light", "stable": "light"}}),
            )
            .await,
        200,
        json!({"theme": {"current": "light", "stable": "light"}}),
    )
    .await;
    expect_json(
        server.get(&format!("{PREFERENCES}?profile=alice")).await,
        200,
        json!({"theme": {"current": "dark", "stable": "dark"}, "fontSize": {"current": 14}}),
    )
    .await;
    expect_json(
        server.get(&format!("{PREFERENCES}?profile=bob")).await,
        200,
        json!({"theme": {"current": "light", "stable": "light"}}),
    )
    .await;
    // The default profile is untouched by the named ones.
    expect_json(
        server.get(PREFERENCES).await,
        200,
        json!({"theme": {"current": {"a": 1, "b": 2}}}),
    )
    .await;

    // Profile selectors are trimmed; whitespace around one selects its file.
    expect_json(
        server
            .get(&format!("{PREFERENCES}?profile=%20%20alice%20%20"))
            .await,
        200,
        json!({"theme": {"current": "dark", "stable": "dark"}, "fontSize": {"current": 14}}),
    )
    .await;
    assert_eq!(
        read_json(&server.preference_file("alice")),
        json!({"theme": {"current": "dark", "stable": "dark"}, "fontSize": {"current": 14}})
    );

    // The stored file for the default profile carries the deep merge.
    assert_eq!(
        read_json(&server.preference_file("default")),
        json!({"theme": {"current": {"a": 1, "b": 2}}})
    );
    // A generation's unrelated workflow folder was never created by preferences.
    assert!(!server.workflow_dir(&default_stamp()).exists());
}

#[tokio::test]
async fn validation_errors_leave_storage_untouched() {
    let server = server("preferences-validation").await;
    server
        .put_json(
            PREFERENCES,
            &json!({"theme": {"current": "dark", "stable": "dark"}}),
        )
        .await;

    // Non-object root -> exact body error.
    expect_error(
        server.put_json(PREFERENCES, &json!(["invalid"])).await,
        400,
        "Request body must be a JSON object",
    )
    .await;
    // Scalar / array variable values -> exact version-object error.
    expect_error(
        server
            .put_json(PREFERENCES, &json!({"theme": "dark"}))
            .await,
        400,
        "Each preference variable must be a JSON object of versioned values or null",
    )
    .await;
    expect_error(
        server.put_json(PREFERENCES, &json!({"theme": []})).await,
        400,
        "Each preference variable must be a JSON object of versioned values or null",
    )
    .await;
    // An unsafe profile selector is the query error, for both methods.
    expect_error(
        server
            .get(&format!("{PREFERENCES}?profile=%2E%2E%2Foutside"))
            .await,
        400,
        "Query parameter \"profile\" must be a safe file name",
    )
    .await;
    expect_error(
        server
            .put_json(
                &format!("{PREFERENCES}?profile=%2E%2E%2Foutside"),
                &json!({"theme": {"current": "x"}}),
            )
            .await,
        400,
        "Query parameter \"profile\" must be a safe file name",
    )
    .await;
    // The body check runs BEFORE profile validation (put-variables.ts order).
    expect_error(
        server
            .put_json(
                &format!("{PREFERENCES}?profile=.."),
                &json!(["not an object"]),
            )
            .await,
        400,
        "Request body must be a JSON object",
    )
    .await;

    // Nothing above changed the stored map.
    expect_json(
        server.get(PREFERENCES).await,
        200,
        json!({"theme": {"current": "dark", "stable": "dark"}}),
    )
    .await;

    // A malformed JSON body is `{}` (service registrar), so it is a valid
    // no-op put that returns the current complete map.
    expect_json(
        server
            .send_raw(
                reqwest::Method::PUT,
                PREFERENCES,
                "application/json",
                b"{not json".to_vec(),
            )
            .await,
        200,
        json!({"theme": {"current": "dark", "stable": "dark"}}),
    )
    .await;

    // Unknown path method -> handler-not-found 400.
    assert_eq!(server.delete(PREFERENCES).await.status().as_u16(), 400);
}

#[tokio::test]
async fn strict_read_degrades_corrupt_or_scalar_maps_to_empty() {
    let server = server("preferences-strict-read").await;

    // A non-object VARIABLE invalidates the whole document (isPreferenceVariables).
    write_json(
        &server.preference_file("default"),
        &json!({"theme": {"current": "dark"}, "bad": "scalar"}),
    );
    expect_json(server.get(PREFERENCES).await, 200, json!({})).await;

    // An array root is not a preference map.
    write_json(&server.preference_file("default"), &json!(["nope"]));
    expect_json(server.get(PREFERENCES).await, 200, json!({})).await;

    // Corrupt JSON is fail-open to `{}`.
    write_text(&server.preference_file("default"), "{corrupt");
    expect_json(server.get(PREFERENCES).await, 200, json!({})).await;

    // A valid document is returned verbatim.
    write_json(
        &server.preference_file("default"),
        &json!({"theme": {"current": "dark", "stable": "dark"}}),
    );
    expect_json(
        server.get(PREFERENCES).await,
        200,
        json!({"theme": {"current": "dark", "stable": "dark"}}),
    )
    .await;
}
