// Unit/golden tests for the Rust workflow → API-prompt port.
//
// Golden inputs/expected values were exported from the TypeScript oracle
// (`workflowToApiPrompt` in @presource/comfy) by
// Temp/typecrate-comfy-t6/generate-goldens.ts; they are language-neutral JSON
// fixtures under testdata/. Registry fixtures were exported from the live
// comfyNodeRegistry by Temp/typecrate-comfy-t6/generate-registry.ts.

use serde_json::{Value, json};

use super::js::slot_type_key;
use super::registry::{self, RegistryDefault, WidgetLabel, WidgetSerializer};
use super::types::UiWidget;
use super::workflow_to_api_prompt;

fn widget(index: usize, value: Value) -> UiWidget {
    UiWidget {
        value,
        index,
        inferred_name: None,
    }
}

// ── End-to-end golden workflows ────────────────────────────────────────────

#[test]
fn golden_prompt_cases_match_typescript_oracle() {
    let suite: Value =
        serde_json::from_str(include_str!("testdata/golden.json")).expect("golden.json parses");
    let cases = suite.as_array().expect("golden cases array");
    assert_eq!(cases.len(), 29, "golden suite must not be truncated");

    let mut failures = Vec::new();
    for case in cases {
        let name = case["name"].as_str().expect("case name");
        let input = &case["input"];
        let expected = &case["expected"];
        match workflow_to_api_prompt(input) {
            Ok(actual) if actual == *expected => {}
            Ok(actual) => failures.push(format!("{name}: expected {expected}\n  actual {actual}")),
            Err(error) => failures.push(format!("{name}: unexpected error {error}")),
        }
    }
    assert!(
        failures.is_empty(),
        "golden failures:\n{}",
        failures.join("\n")
    );
}

#[test]
fn differential_random_workflows_match_typescript_oracle() {
    // 144 seeded workflows (120 flat-ish graphs + 24 subgraphs) covering random
    // modes, links (v0.4 tuples and v1 objects), registry layouts, dynamic
    // serializers, Record widgets, unknown node types and nested boundary
    // rewrites. Expected values were produced by the TS oracle.
    let suite: Value = serde_json::from_str(include_str!("testdata/differential.json"))
        .expect("differential.json parses");
    let cases = suite.as_array().expect("differential cases");
    assert_eq!(cases.len(), 144);

    let mut failures = Vec::new();
    for case in cases {
        let seed = case["seed"].as_u64().unwrap();
        let input = &case["input"];
        let expected = &case["expected"];
        match workflow_to_api_prompt(input) {
            Ok(actual) if actual == *expected => {}
            Ok(actual) => failures.push(format!(
                "seed {seed}: expected {expected}\n  actual {actual}"
            )),
            Err(error) => failures.push(format!("seed {seed}: unexpected error {error}")),
        }
    }
    assert!(
        failures.is_empty(),
        "differential failures ({}):\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn flat_api_prompt_passes_through_unchanged() {
    let raw: Value = serde_json::from_str(
        r#"{
            "1": {
                "class_type": "KSampler",
                "inputs": {
                    "seed": 9007199254740993,
                    "model": ["4", 0],
                    "nested": {"a": [1, true, null]}
                },
                "_meta": {"title": "Sampler"}
            },
            "2": {"class_type": "PreviewImage", "inputs": {"images": ["1", 0]}},
            "extra": {"ds": {"scale": 1, "offset": [0, 0]}}
        }"#,
    )
    .unwrap();

    let result = workflow_to_api_prompt(&raw).unwrap();
    assert_eq!(result, raw, "flat prompt must be returned without mutation");
    assert_eq!(
        result["1"]["inputs"]["seed"].as_u64(),
        Some(9_007_199_254_740_993),
        "u64 integer must not be routed through f64"
    );
}

#[test]
fn arbitrary_precision_flat_numbers_round_trip_verbatim() {
    // Beyond u64: only serde_json's arbitrary_precision representation can
    // carry this. The converter must clone the Value, never parse as f64.
    let raw: Value = serde_json::from_str(
        r#"{"1":{"class_type":"KSampler","inputs":{"huge":123456789012345678901234567890,"exp":1e+21}}}"#,
    )
    .unwrap();
    let result = workflow_to_api_prompt(&raw).unwrap();
    assert_eq!(result, raw);
    assert_eq!(
        result["1"]["inputs"]["huge"].to_string(),
        "123456789012345678901234567890"
    );
    assert_eq!(result["1"]["inputs"]["exp"].to_string(), "1e+21");
}

#[test]
fn arbitrary_precision_workflow_widget_round_trips_verbatim() {
    let raw: Value = serde_json::from_str(
        r#"{
            "version": 1,
            "nodes": [
                {
                    "id": 1,
                    "type": "KSampler",
                    "mode": 0,
                    "outputs": [{"name": "LATENT", "type": "LATENT", "links": [1], "slot_index": 0}],
                    "widgets_values": [123456789012345678901234567890]
                },
                {
                    "id": 2,
                    "type": "PreviewImage",
                    "mode": 0,
                    "inputs": [{"name": "images", "type": "LATENT", "link": 1}]
                }
            ],
            "links": [
                {"id": 1, "origin_id": 1, "origin_slot": 0, "target_id": 2, "target_slot": 0, "type": "LATENT"}
            ]
        }"#,
    )
    .unwrap();
    let result = workflow_to_api_prompt(&raw).unwrap();
    assert_eq!(
        result["1"]["inputs"]["seed"].to_string(),
        "123456789012345678901234567890"
    );
}

#[test]
fn nodes_null_is_still_a_flat_prompt() {
    let raw = json!({
        "1": {"class_type": "KSampler", "inputs": {"seed": 1}},
        "nodes": null
    });
    assert_eq!(workflow_to_api_prompt(&raw).unwrap(), raw);
}

#[test]
fn workflow_widget_large_integer_is_preserved_exactly() {
    // 2^53 + 1 is where JSON.parse loses precision in JS. The Rust port must
    // preserve it (serde_json keeps u64 exactly) and must never coerce it
    // through f64 while sorting/serializing.
    let raw: Value = serde_json::from_str(
        r#"{
            "version": 1,
            "nodes": [
                {
                    "id": 1,
                    "type": "KSampler",
                    "mode": 0,
                    "outputs": [{"name": "LATENT", "type": "LATENT", "links": [1], "slot_index": 0}],
                    "widgets_values": [9007199254740993]
                },
                {
                    "id": 2,
                    "type": "PreviewImage",
                    "mode": 0,
                    "inputs": [{"name": "images", "type": "LATENT", "link": 1}]
                }
            ],
            "links": [
                {"id": 1, "origin_id": 1, "origin_slot": 0, "target_id": 2, "target_slot": 0, "type": "LATENT"}
            ]
        }"#,
    )
    .unwrap();

    let expected = json!({
        "1": {"class_type": "KSampler", "inputs": {"seed": 9_007_199_254_740_993u64}},
        "2": {"class_type": "PreviewImage", "inputs": {"images": ["1", 0]}}
    });
    assert_eq!(workflow_to_api_prompt(&raw).unwrap(), expected);
}

#[test]
fn malformed_node_object_is_reported() {
    let raw = json!({"version": 1, "nodes": [null], "links": []});
    assert!(workflow_to_api_prompt(&raw).is_err());
}

// ── Execution-order sort (workflow-sort.test.ts parity) ────────────────────

fn ui_node(id: &str, deps: &[(&str, f64)]) -> super::types::UiNode {
    super::types::UiNode {
        id: id.to_string(),
        class_type: format!("Node{id}"),
        connections: deps
            .iter()
            .enumerate()
            .map(|(index, (source, slot))| super::types::UiInputConnection {
                name: format!("input_{index}"),
                data_type: json!("MODEL"),
                source_node_id: (*source).to_string(),
                source_slot: *slot,
                link_id: Some(index as f64),
            })
            .collect(),
        outputs: Vec::new(),
        widgets: Vec::new(),
        mode: json!(0),
        declared_inputs: Vec::new(),
        raw_id: None,
        subgraph_outputs: Vec::new(),
        subgraph_nodes: None,
        subgraph_links: Vec::new(),
    }
}

#[test]
fn kahn_sort_matches_litegraph_text2img_order() {
    // Port of the canonical workflow-sort.test.ts fixture:
    //   4 loader feeds 3/8/9/7, 5 latent feeds 3, 3 -> 7 -> 6, 8/9 -> 3.
    let nodes = vec![
        ui_node("7", &[("3", 0.0), ("4", 2.0)]),
        ui_node("4", &[]),
        ui_node("3", &[("4", 0.0), ("8", 0.0), ("9", 0.0), ("5", 0.0)]),
        ui_node("5", &[]),
        ui_node("9", &[("4", 1.0)]),
        ui_node("8", &[("4", 1.0)]),
        ui_node("6", &[("7", 0.0)]),
    ];
    let sorted = super::sort::sort_nodes(nodes, None);
    assert_eq!(
        sorted
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>(),
        ["4", "5", "9", "8", "3", "7", "6"]
    );
}

#[test]
fn kahn_sort_drops_unlinked_nodes_and_appends_cycles_last() {
    let nodes = vec![
        ui_node("X", &[("Y", 0.0)]),
        ui_node("Y", &[("X", 0.0)]),
        ui_node("S", &[]),
        ui_node("T", &[("S", 0.0)]),
        ui_node("99", &[]), // completely unlinked -> discarded
    ];
    let sorted = super::sort::sort_nodes(nodes, None);
    assert_eq!(
        sorted
            .iter()
            .map(|node| node.id.as_str())
            .collect::<Vec<_>>(),
        ["S", "T", "X", "Y"]
    );
}

#[test]
fn renumbering_is_sequential_and_parent_prefixed() {
    // A wrapper (id 3) with one internal node (id 21) plus a top-level feeder.
    let mut wrapper = ui_node("3", &[]);
    wrapper.subgraph_nodes = Some(vec![ui_node("21", &[])]);
    wrapper.raw_id = Some(json!(3));
    let nodes = vec![ui_node("10", &[]), wrapper];

    let renumbered = super::sort::renumber_nodes(nodes);
    assert_eq!(renumbered[0].id, "1");
    assert_eq!(renumbered[1].id, "2");
    let children = renumbered[1].subgraph_nodes.as_ref().unwrap();
    assert_eq!(children[0].id, "2-1");
}

// ── Registry coverage ──────────────────────────────────────────────────────

#[test]
fn registry_contains_every_extracted_node_type() {
    let keys: Vec<String> =
        serde_json::from_str(include_str!("testdata/registry_keys.json")).expect("keys fixture");
    let actual: Vec<String> = registry::registered_node_types()
        .map(str::to_string)
        .collect();

    assert_eq!(actual.len(), 626, "expected the full 626-entry registry");
    assert_eq!(
        actual, keys,
        "generated Rust node types differ from TS registry"
    );
}

#[test]
fn registry_layouts_match_typescript_metadata_exactly() {
    let layouts: Value = serde_json::from_str(include_str!("testdata/registry_layouts.json"))
        .expect("layouts fixture");
    let layouts = layouts.as_array().expect("layout array");
    assert_eq!(layouts.len(), 626);

    for layout in layouts {
        let key = layout["key"].as_str().unwrap();
        let entry = registry::entry(key).unwrap_or_else(|| panic!("missing registry entry {key}"));

        let expected_widgets = layout["widgets"].as_array().unwrap();
        assert_eq!(
            entry.widgets.len(),
            expected_widgets.len(),
            "{key}: widget count"
        );
        for (widget, expected) in entry.widgets.iter().zip(expected_widgets) {
            assert_eq!(
                widget.name,
                expected["name"].as_str().unwrap(),
                "{key}: widget name"
            );
            assert_eq!(
                widget.label,
                expected["label"].as_str().unwrap(),
                "{key}: widget label"
            );
            assert_eq!(
                widget.widget_type,
                expected["widgetType"].as_str().unwrap(),
                "{key}: widget type"
            );
            let has_default = expected["hasDefault"].as_bool().unwrap();
            assert_eq!(
                widget.default.is_some(),
                has_default,
                "{key}: default presence"
            );
            if let Some(default) = widget.default {
                assert_eq!(
                    default.to_json(),
                    expected["default"],
                    "{key}: default value for {}",
                    widget.name
                );
            }
        }

        let expected_defaults = layout["promptDefaults"].as_array().unwrap();
        assert_eq!(
            entry.prompt_defaults.len(),
            expected_defaults.len(),
            "{key}: prompt default count"
        );
        for ((name, value), expected) in entry.prompt_defaults.iter().zip(expected_defaults) {
            assert_eq!(
                *name,
                expected["name"].as_str().unwrap(),
                "{key}: prompt default name"
            );
            assert_eq!(
                value.to_json(),
                expected["value"],
                "{key}: prompt default value"
            );
        }

        let expected_serializer = layout["serializer"].as_str();
        let actual_serializer = match entry.serializer {
            None => None,
            Some(WidgetSerializer::ResizeImageMask) => Some("ResizeImageMask"),
            Some(WidgetSerializer::PowerLora) => Some("PowerLora"),
            Some(WidgetSerializer::SolAttention) => Some("SolAttention"),
        };
        assert_eq!(actual_serializer, expected_serializer, "{key}: serializer");

        let expected_label = layout["widgetLabel"].as_str();
        let actual_label = match entry.widget_label {
            None => None,
            Some(WidgetLabel::ResizeImageMask) => Some("ResizeImageMask"),
            Some(WidgetLabel::PowerLora) => Some("PowerLora"),
        };
        assert_eq!(actual_label, expected_label, "{key}: widget label resolver");
    }

    let meta: Value =
        serde_json::from_str(include_str!("testdata/registry_meta.json")).expect("meta fixture");
    assert_eq!(meta["nodeTypeCount"].as_u64(), Some(626));
    assert_eq!(meta["widgetCount"].as_u64(), Some(298));
    assert_eq!(
        meta["canonicalSha256"].as_str(),
        Some("ae22af52b6bb4804257ef3696d8891df4b843628adf7c37a81eda5ec8472d4e1")
    );
}

#[test]
fn registry_representative_positional_mappings_are_exact() {
    let names = |node_type: &str| -> Vec<&'static str> {
        registry::entry(node_type)
            .unwrap()
            .widgets
            .iter()
            .map(|widget| widget.name)
            .collect()
    };
    assert_eq!(
        names("KSampler"),
        [
            "seed",
            "control_after_generate",
            "steps",
            "cfg",
            "sampler_name",
            "scheduler",
            "denoise"
        ]
    );
    assert_eq!(names("EmptyLatentImage"), ["width", "height", "batch_size"]);
    assert_eq!(
        names("TextGenerate"),
        [
            "prompt",
            "max_length",
            "sampling_mode",
            "sampling_mode.temperature",
            "sampling_mode.top_k",
            "sampling_mode.top_p",
            "sampling_mode.min_p",
            "sampling_mode.repetition_penalty",
            "sampling_mode.seed",
            "sampling_mode.presence_penalty",
            "thinking",
            "use_default_template",
        ]
    );
    assert_eq!(
        names("LTXVImgToVideoInplaceKJ")[..5],
        [
            "num_images",
            "num_images.strength_1",
            "num_images.index_1",
            "num_images.strength_2",
            "num_images.index_2",
        ]
    );
    assert_eq!(names("VAELoaderKJ"), ["vae_name", "device", "weight_dtype"]);

    assert_eq!(
        registry::entry("PathchSageAttentionKJ")
            .unwrap()
            .prompt_defaults,
        &[("sage_attention", RegistryDefault::Str("disabled"))]
    );
    assert_eq!(
        registry::entry("MiniMaxH3TurboLoRA")
            .unwrap()
            .prompt_defaults,
        &[("low_vram", RegistryDefault::Bool(false))]
    );
}

// ── Failed-generation regression: SkipLayerGuidanceDiTSimple ───────────────
//
// 2026-12-15 parity addition (see the registry_data.rs header): the core
// ComfyUI node was missing from the extracted 2026-12-06 snapshot, so the
// compiler treated it as widgetless and dropped every widget input. ComfyUI
// then rejected the prompt with `required_input_missing` (failed generations
// 1-8). The workflow below mirrors the failed generation exactly:
// `widgets_values: ["", "22", 0, 0.5]` with `model` supplied as a real link,
// never as a widget. The two-node graph keeps the node alive through the sort
// (sort.rs drops nodes that have no links at all).

#[test]
fn skip_layer_guidance_dit_simple_emits_all_widget_inputs() {
    // Static registry parity: exactly four widgets in `widgets_values` order,
    // with the labels/types/defaults transcribed from the TS registry.
    let entry = registry::entry("SkipLayerGuidanceDiTSimple").expect("registry entry");
    assert_eq!(
        entry
            .widgets
            .iter()
            .map(|widget| (
                widget.name,
                widget.label,
                widget.widget_type,
                widget.default
            ))
            .collect::<Vec<_>>(),
        [
            (
                "double_layers",
                "Double Layers",
                "STRING",
                Some(RegistryDefault::Str("7, 8, 9"))
            ),
            (
                "single_layers",
                "Single Layers",
                "STRING",
                Some(RegistryDefault::Str("7, 8, 9"))
            ),
            (
                "start_percent",
                "Start Percent",
                "FLOAT",
                Some(RegistryDefault::UInt(0))
            ),
            (
                "end_percent",
                "End Percent",
                "FLOAT",
                Some(RegistryDefault::UInt(1))
            ),
        ],
        "SkipLayerGuidanceDiTSimple widget layout must match the TS registry"
    );
    assert_eq!(entry.prompt_defaults.len(), 0);
    assert_eq!(entry.serializer, None);
    assert_eq!(entry.widget_label, None);

    let raw: Value = serde_json::from_str(
        r#"{
            "version": 1,
            "nodes": [
                {
                    "id": 1,
                    "type": "CheckpointLoaderSimple",
                    "mode": 0,
                    "outputs": [{"name": "MODEL", "type": "MODEL", "links": [1], "slot_index": 0}],
                    "widgets_values": ["model.safetensors"]
                },
                {
                    "id": 2,
                    "type": "SkipLayerGuidanceDiTSimple",
                    "mode": 0,
                    "inputs": [{"name": "model", "type": "MODEL", "link": 1}],
                    "outputs": [{"name": "MODEL", "type": "MODEL", "links": [], "slot_index": 0}],
                    "widgets_values": ["", "22", 0, 0.5]
                }
            ],
            "links": [
                {"id": 1, "origin_id": 1, "origin_slot": 0, "target_id": 2, "target_slot": 0, "type": "MODEL"}
            ]
        }"#,
    )
    .unwrap();

    let result = workflow_to_api_prompt(&raw).unwrap();

    // Full prompt equality pins every input name and value. Before the registry
    // entry existed, node "2" compiled to `{"model": ["1", 0]}` only — the four
    // required inputs below were absent.
    let expected = json!({
        "1": {
            "class_type": "CheckpointLoaderSimple",
            "inputs": {"ckpt_name": "model.safetensors"}
        },
        "2": {
            "class_type": "SkipLayerGuidanceDiTSimple",
            "inputs": {
                "double_layers": "",
                "single_layers": "22",
                "start_percent": 0,
                "end_percent": 0.5,
                "model": ["1", 0]
            }
        }
    });
    assert_eq!(result, expected);

    // Insertion order matters for parity with the TS oracle (serde_json runs
    // with `preserve_order`): widgets first in `widgets_values` order, then the
    // linked connection applied last.
    let inputs = result["2"]["inputs"].as_object().expect("inputs object");
    assert_eq!(
        inputs.keys().map(String::as_str).collect::<Vec<_>>(),
        [
            "double_layers",
            "single_layers",
            "start_percent",
            "end_percent",
            "model"
        ]
    );
}

// ── Dynamic serializers ────────────────────────────────────────────────────

#[test]
fn resize_dynamic_combo_serializes_each_active_branch() {
    // Spot-check every branch's field set and final scale_method position.
    let cases: [(&str, Vec<Value>, &[&str]); 9] = [
        (
            "scale dimensions",
            vec![
                json!("scale dimensions"),
                json!(640),
                json!(480),
                json!("center"),
                json!("area"),
            ],
            &[
                "resize_type.width",
                "resize_type.height",
                "resize_type.crop",
            ],
        ),
        (
            "scale by multiplier",
            vec![json!("scale by multiplier"), json!(2), json!("lanczos")],
            &["resize_type.multiplier"],
        ),
        (
            "scale longer dimension",
            vec![
                json!("scale longer dimension"),
                json!(1024),
                json!("bicubic"),
            ],
            &["resize_type.longer_size"],
        ),
        (
            "scale shorter dimension",
            vec![
                json!("scale shorter dimension"),
                json!(512),
                json!("bilinear"),
            ],
            &["resize_type.shorter_size"],
        ),
        (
            "scale width",
            vec![json!("scale width"), json!(320), json!("nearest-exact")],
            &["resize_type.width"],
        ),
        (
            "scale height",
            vec![json!("scale height"), json!(240), json!("area")],
            &["resize_type.height"],
        ),
        (
            "scale total pixels",
            vec![json!("scale total pixels"), json!(1.5), json!("area")],
            &["resize_type.megapixels"],
        ),
        (
            "match size",
            vec![json!("match size"), json!("disabled"), json!("area")],
            &["resize_type.crop"],
        ),
        (
            "scale to multiple",
            vec![json!("scale to multiple"), json!(64), json!("area")],
            &["resize_type.multiple"],
        ),
    ];

    for (branch, values, expected_fields) in cases {
        let widgets: Vec<UiWidget> = values
            .iter()
            .cloned()
            .enumerate()
            .map(|(index, value)| widget(index, value))
            .collect();
        let serialized = registry::serialize_widgets(WidgetSerializer::ResizeImageMask, &widgets);
        let mut keys: Vec<&str> = serialized.keys().map(String::as_str).collect();
        keys.sort_unstable();
        let mut expected_keys: Vec<&str> = expected_fields.to_vec();
        expected_keys.push("resize_type");
        expected_keys.push("scale_method");
        expected_keys.sort_unstable();
        assert_eq!(keys, expected_keys, "{branch}: field set");

        assert_eq!(serialized["resize_type"], json!(branch));
        let last = values.len() - 1;
        assert_eq!(
            serialized["scale_method"], values[last],
            "{branch}: scale_method is the final slot"
        );
    }

    // Unknown branch falls back to scale dimensions while still consuming the
    // positional values after resize_type.
    let widgets: Vec<UiWidget> = [
        json!("unknown"),
        json!(1),
        json!(2),
        json!(3),
        json!("lanczos"),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, value)| widget(index, value))
    .collect();
    let serialized = registry::serialize_widgets(WidgetSerializer::ResizeImageMask, &widgets);
    assert_eq!(serialized["resize_type"], json!("scale dimensions"));
    assert_eq!(serialized["resize_type.width"], json!(1));
    assert_eq!(serialized["resize_type.height"], json!(2));
    assert_eq!(serialized["resize_type.crop"], json!(3));
    assert_eq!(serialized["scale_method"], json!("lanczos"));
}

#[test]
fn power_lora_serializer_skips_dividers_and_drops_null_clip_strength() {
    let values = vec![
        json!({}),
        json!({"type": "PowerLoraLoaderHeaderWidget"}),
        json!({"on": false, "lora": "first.safetensors", "strength": 1, "strengthTwo": null}),
        json!({"on": true, "lora": "second.safetensors", "strength": 0.7, "strengthTwo": 0.25}),
        json!({}),
        json!(""),
    ];
    let widgets: Vec<UiWidget> = values
        .into_iter()
        .enumerate()
        .map(|(index, value)| widget(index, value))
        .collect();
    let serialized = registry::serialize_widgets(WidgetSerializer::PowerLora, &widgets);

    assert_eq!(
        serialized.get("PowerLoraLoaderHeaderWidget"),
        Some(&json!({"type": "PowerLoraLoaderHeaderWidget"}))
    );
    assert_eq!(
        serialized.get("lora_1"),
        Some(&json!({"on": false, "lora": "first.safetensors", "strength": 1}))
    );
    assert_eq!(
        serialized.get("lora_2"),
        Some(
            &json!({"on": true, "lora": "second.safetensors", "strength": 0.7, "strengthTwo": 0.25})
        )
    );
    assert_eq!(serialized.get("➕ Add Lora"), Some(&json!("")));
    assert_eq!(serialized.len(), 4, "dividers produce no inputs");
}

#[test]
fn sol_attention_legacy_and_current_detection_edges() {
    // Eleven legacy slots (no int8_pv) keep sink_conditioning at index 9.
    let legacy: Vec<UiWidget> = [
        json!(true),
        json!(2),
        json!(0.8),
        json!("linear"),
        json!(8192),
        json!(false),
        json!(0),
        json!("diag"),
        json!(false),
        json!("exact_kv"),
        json!(""),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, value)| widget(index, value))
    .collect();
    let serialized = registry::serialize_widgets(WidgetSerializer::SolAttention, &legacy);
    assert_eq!(serialized["sink_conditioning"], json!("exact_kv"));
    assert_eq!(serialized["dense_blocks"], json!(""));
    assert_eq!(
        serialized["int8_pv"],
        json!(false),
        "legacy gets explicit false"
    );
    assert_eq!(serialized.len(), 12);

    // Eleven slots that nevertheless match the inserted-boolean heuristic
    // (index 9 bool, index 10 string) use the CURRENT name order.
    let heuristic_current: Vec<UiWidget> = [
        json!(true),
        json!(2),
        json!(0.8),
        json!("linear"),
        json!(8192),
        json!(false),
        json!(0),
        json!("diag"),
        json!(false),
        json!(true),
        json!("exact_kv_and_rows"),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, value)| widget(index, value))
    .collect();
    let serialized =
        registry::serialize_widgets(WidgetSerializer::SolAttention, &heuristic_current);
    assert_eq!(serialized["int8_pv"], json!(true));
    assert_eq!(serialized["sink_conditioning"], json!("exact_kv_and_rows"));
    assert!(!serialized.contains_key("dense_blocks"));

    // Twelve slots always use current order.
    let current: Vec<UiWidget> = [
        json!(false),
        json!(1),
        json!(0.5),
        json!("step"),
        json!(256),
        json!(true),
        json!(0),
        json!("exact"),
        json!(false),
        json!(true),
        json!("off"),
        json!("0-1"),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, value)| widget(index, value))
    .collect();
    let serialized = registry::serialize_widgets(WidgetSerializer::SolAttention, &current);
    assert_eq!(serialized["int8_pv"], json!(true));
    assert_eq!(serialized["dense_blocks"], json!("0-1"));
    assert_eq!(serialized.len(), 12);
}

#[test]
fn widget_labels_cover_static_and_dynamic_hooks() {
    assert_eq!(
        registry::widget_label("KSampler", 0, &[]),
        Some("Seed".to_string())
    );
    assert_eq!(registry::widget_label("KSampler", 99, &[]), None);

    let resize: Vec<UiWidget> = [json!("scale width"), json!(320), json!("area")]
        .into_iter()
        .enumerate()
        .map(|(index, value)| widget(index, value))
        .collect();
    assert_eq!(
        registry::widget_label("ResizeImageMaskNode", 1, &resize),
        Some("Width".to_string())
    );

    let loras: Vec<UiWidget> = [
        json!({}),
        json!({"type": "PowerLoraLoaderHeaderWidget"}),
        json!({"on": true, "lora": "a", "strength": 1}),
        json!({"on": true, "lora": "b", "strength": 1}),
        json!(""),
    ]
    .into_iter()
    .enumerate()
    .map(|(index, value)| widget(index, value))
    .collect();
    assert_eq!(
        registry::widget_label("Power Lora Loader (rgthree)", 0, &loras),
        Some("—".to_string())
    );
    assert_eq!(
        registry::widget_label("Power Lora Loader (rgthree)", 1, &loras),
        Some("Toggle All".to_string())
    );
    assert_eq!(
        registry::widget_label("Power Lora Loader (rgthree)", 3, &loras),
        Some("LoRA 2".to_string())
    );
    assert_eq!(
        registry::widget_label("Power Lora Loader (rgthree)", 4, &loras),
        Some("➕ Add Lora".to_string())
    );
}

#[test]
fn slot_type_key_matches_js_join_and_wildcard_rules() {
    assert_eq!(slot_type_key(&json!(null)), "*");
    assert_eq!(slot_type_key(&json!("IMAGE")), "IMAGE");
    assert_eq!(slot_type_key(&json!(7)), "7");
    assert_eq!(slot_type_key(&json!(["A", "B"])), "A|B");
    assert_eq!(slot_type_key(&json!(["A", null])), "A|");
}

#[test]
fn widget_default_lookup_reads_generated_metadata() {
    assert_eq!(registry::widget_default("EasyCache", 0), Some(json!(0.2)));
    assert_eq!(registry::widget_default("KSampler", 0), Some(json!(0)));
    assert_eq!(registry::widget_default("KSampler", 999), None);
    assert_eq!(registry::widget_default("NotANode", 0), None);
}
