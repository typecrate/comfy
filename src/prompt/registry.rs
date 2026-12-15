// Rust port of the server-relevant part of
// `packages/presource/comfy/src/node/node-registry/`.
//
// The TypeScript registry is the authoritative positional mapping from a
// workflow node's `widgets_values` index to the ComfyUI API input name. The
// generated `registry_data.rs` beside this file is extracted mechanically from
// the live TS object (see the header there for the extraction/version hash);
// the table below only adds lookup and the three dynamic serializers the API
// prompt compiler needs.
//
// `mergeObjectInfo` (node-layout.ts) can mutate the TS registry from live
// /object_info data, but no production server path calls it (grep of
// packages/underload/comfy and distribution/comfy-dashboard). This port
// intentionally snapshots the static registry, matching the server oracle.
//
// Important parity detail: 542 of the 626 registered node types intentionally
// have an empty static widget list. The TypeScript compiler treats those as
// "registered" (so it does NOT infer names from converted inputs) and drops
// their widget values. Reproducing that — rather than falling back to heuristic
// inference — is required for byte-for-byte prompt compatibility.

use serde_json::{Map, Value};

use super::registry_data::NODE_REGISTRY;
use super::types::UiWidget;

/// A default value declared on a widget definition. Kept structured so no
/// numeric value round-trips through a string. `Null`/`Json` are retained for
/// future registry entries even when the current snapshot never uses them.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum RegistryDefault {
    Null,
    Bool(bool),
    UInt(u64),
    Int(i64),
    Float(f64),
    Str(&'static str),
    /// Escape hatch for future array/object defaults; contains exact JSON.
    Json(&'static str),
}

impl RegistryDefault {
    pub(crate) fn to_json(self) -> Value {
        match self {
            RegistryDefault::Null => Value::Null,
            RegistryDefault::Bool(flag) => Value::Bool(flag),
            RegistryDefault::UInt(number) => Value::from(number),
            RegistryDefault::Int(number) => Value::from(number),
            RegistryDefault::Float(number) => serde_json::Number::from_f64(number)
                .map(Value::Number)
                .unwrap_or(Value::Null),
            RegistryDefault::Str(text) => Value::from(text),
            RegistryDefault::Json(text) => serde_json::from_str(text).unwrap_or(Value::Null),
        }
    }
}

/// A static widget definition. Only `name` is consumed by prompt compilation;
/// `label`, `widget_type` and `default` are retained for parity with the TS
/// registry metadata (and future editor/server reuse).
#[derive(Debug)]
pub(crate) struct WidgetRegistry {
    pub name: &'static str,
    pub label: &'static str,
    /// Widget type string (`INT`, `FLOAT`, `COMBO`, ...). UI metadata only.
    #[allow(dead_code)]
    pub widget_type: &'static str,
    pub default: Option<RegistryDefault>,
}

/// Dynamic widget→API-input serializer for nodes whose widget slots shift.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WidgetSerializer {
    ResizeImageMask,
    PowerLora,
    SolAttention,
}

/// Dynamic widget-label resolver (UI metadata; not needed for prompt input
/// names but ported so the registry metadata stays complete).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WidgetLabel {
    ResizeImageMask,
    PowerLora,
}

/// One registry entry. `widgets` is ordered exactly like `widgets_values`.
#[derive(Debug)]
pub(crate) struct NodeRegistry {
    pub node_type: &'static str,
    pub widgets: &'static [WidgetRegistry],
    pub prompt_defaults: &'static [(&'static str, RegistryDefault)],
    pub serializer: Option<WidgetSerializer>,
    pub widget_label: Option<WidgetLabel>,
}

/// O(log n) registry lookup against the byte-sorted generated table.
pub(crate) fn entry(node_type: &str) -> Option<&'static NodeRegistry> {
    NODE_REGISTRY
        .binary_search_by(|candidate| candidate.node_type.cmp(node_type))
        .ok()
        .map(|index| &NODE_REGISTRY[index])
}

/// Number of registered node types — used by parity tests.
#[allow(dead_code)]
pub(crate) fn registered_node_count() -> usize {
    NODE_REGISTRY.len()
}

/// All registered type names in lookup (byte) order.
#[allow(dead_code)]
pub(crate) fn registered_node_types() -> impl Iterator<Item = &'static str> {
    NODE_REGISTRY.iter().map(|node| node.node_type)
}

/// Static default for a widget, if declared.
#[allow(dead_code)]
pub(crate) fn widget_default(node_type: &str, index: usize) -> Option<Value> {
    entry(node_type)
        .and_then(|node| node.widgets.get(index))
        .and_then(|widget| widget.default)
        .map(RegistryDefault::to_json)
}

/// Human-readable widget label for a node/index, mirroring the TS registry's
/// static labels plus its two dynamic label hooks (`ResizeImageMaskNode` and
/// rgthree's Power Lora Loader). Returns `None` for "fall back to #N".
#[allow(dead_code)]
pub(crate) fn widget_label(node_type: &str, index: usize, widgets: &[UiWidget]) -> Option<String> {
    let node = entry(node_type)?;
    match node.widget_label {
        Some(WidgetLabel::ResizeImageMask) => resize_widget_label(widgets, index),
        Some(WidgetLabel::PowerLora) => power_lora_widget_label(widgets, index),
        None => node
            .widgets
            .get(index)
            .map(|widget| widget.label.to_string()),
    }
}

// ── ResizeImageMaskNode DynamicCombo ────────────────────────────────────────
//
// Source: node-registry/ResizeImageMaskNode.ts. The selected branch decides
// both which sub-widgets exist and which labels apply. Values are flat in
// workflow JSON but dotted (`resize_type.width`) in the API prompt.

const RESIZE_TYPES: [&str; 9] = [
    "scale dimensions",
    "scale by multiplier",
    "scale longer dimension",
    "scale shorter dimension",
    "scale width",
    "scale height",
    "scale total pixels",
    "match size",
    "scale to multiple",
];

/// Branch field names serialized after `resize_type`, in workflow slot order.
fn resize_field_names(resize_type: &str) -> &'static [&'static str] {
    match resize_type {
        "scale dimensions" => &["width", "height", "crop"],
        "scale by multiplier" => &["multiplier"],
        "scale longer dimension" => &["longer_size"],
        "scale shorter dimension" => &["shorter_size"],
        "scale width" => &["width"],
        "scale height" => &["height"],
        "scale total pixels" => &["megapixels"],
        "match size" => &["crop"],
        "scale to multiple" => &["multiple"],
        _ => &["width", "height", "crop"], // caller normalises first
    }
}

/// Dynamic label list matching the active branch (source order).
fn resize_widget_labels(resize_type: &str) -> &'static [&'static str] {
    match resize_type {
        "scale dimensions" => &["Resize Type", "Width", "Height", "Crop", "Scale Method"],
        "scale by multiplier" => &["Resize Type", "Multiplier", "Scale Method"],
        "scale longer dimension" => &["Resize Type", "Longer Size", "Scale Method"],
        "scale shorter dimension" => &["Resize Type", "Shorter Size", "Scale Method"],
        "scale width" => &["Resize Type", "Width", "Scale Method"],
        "scale height" => &["Resize Type", "Height", "Scale Method"],
        "scale total pixels" => &["Resize Type", "Megapixels", "Scale Method"],
        "match size" => &["Resize Type", "Crop", "Scale Method"],
        "scale to multiple" => &["Resize Type", "Multiple", "Scale Method"],
        _ => &["Resize Type", "Width", "Height", "Crop", "Scale Method"],
    }
}

/// Resolve the active branch exactly like `resizeTypeOptions.includes(value)`
/// (strict string equality, defaulting to scale dimensions).
fn resize_type(widgets: &[UiWidget]) -> &'static str {
    match widgets.first().and_then(|widget| widget.value.as_str()) {
        Some(value) => RESIZE_TYPES
            .iter()
            .copied()
            .find(|candidate| *candidate == value)
            .unwrap_or("scale dimensions"),
        None => "scale dimensions",
    }
}

fn resize_widget_label(widgets: &[UiWidget], index: usize) -> Option<String> {
    resize_widget_labels(resize_type(widgets))
        .get(index)
        .map(|label| (*label).to_string())
}

fn serialize_resize(widgets: &[UiWidget]) -> Map<String, Value> {
    let resize_type = resize_type(widgets);
    let fields = resize_field_names(resize_type);
    let mut inputs = Map::new();
    inputs.insert("resize_type".to_string(), Value::from(resize_type));

    // `widgets[index + 1]?.value` — absent slots are omitted, which is the
    // JSON-visible behaviour of the TS serializer (undefined properties are
    // dropped when the prompt is serialized for the server).
    for (offset, field) in fields.iter().enumerate() {
        if let Some(widget) = widgets.get(offset + 1) {
            inputs.insert(format!("resize_type.{field}"), widget.value.clone());
        }
    }
    if let Some(widget) = widgets.get(fields.len() + 1) {
        inputs.insert("scale_method".to_string(), widget.value.clone());
    }
    inputs
}

// ── Power Lora Loader (rgthree) dynamic widgets ─────────────────────────────
//
// Source: node-registry/rgthree-comfy/PowerLoraLoaderrgthree.ts. Saved slots:
// divider `{}`, header object, N lora objects, divider `{}`, add-lora string.
// Dividers are skipped; lora objects become lora_1..N; a null/missing
// `strengthTwo` is removed (single-strength mode); any string slot is written
// under the "➕ Add Lora" key (matching the TS serializer's `typeof === string`).

fn is_power_lora_header(value: &Value) -> bool {
    value
        .as_object()
        .and_then(|object| object.get("type"))
        .and_then(Value::as_str)
        == Some("PowerLoraLoaderHeaderWidget")
}

fn is_power_lora_entry(value: &Value) -> bool {
    value
        .as_object()
        .map(|object| object.contains_key("lora") && object.contains_key("on"))
        .unwrap_or(false)
}

fn power_lora_widget_label(widgets: &[UiWidget], index: usize) -> Option<String> {
    let value = &widgets.get(index)?.value;
    if value.is_string() {
        return Some("➕ Add Lora".to_string());
    }
    if is_power_lora_header(value) {
        return Some("Toggle All".to_string());
    }
    if is_power_lora_entry(value) {
        // Count lora entries up to and including this widget's index, exactly
        // like the TS hook (it compares `w.index === widget.index`).
        let mut count = 0;
        for widget in widgets {
            if is_power_lora_entry(&widget.value) {
                count += 1;
            }
            if widget.index == index {
                break;
            }
        }
        return Some(format!("LoRA {count}"));
    }
    if value.is_object() {
        return Some("—".to_string());
    }
    None
}

fn serialize_power_lora(widgets: &[UiWidget]) -> Map<String, Value> {
    let mut inputs = Map::new();
    let mut lora_index = 0usize;
    for widget in widgets {
        let value = &widget.value;
        if value.is_string() {
            inputs.insert("➕ Add Lora".to_string(), value.clone());
            continue;
        }
        let Some(object) = value.as_object() else {
            continue; // null / booleans / numbers: layout machinery only
        };
        if is_power_lora_header(value) {
            inputs.insert("PowerLoraLoaderHeaderWidget".to_string(), value.clone());
            continue;
        }
        if is_power_lora_entry(value) {
            lora_index += 1;
            let mut lora = object.clone();
            if matches!(lora.get("strengthTwo"), Some(Value::Null)) {
                lora.remove("strengthTwo");
            }
            inputs.insert(format!("lora_{lora_index}"), Value::Object(lora));
        }
        // Remaining objects are divider spacers — no API input.
    }
    inputs
}

// ── MiniMax H3 Scheduled Sol Attention Patch ───────────────────────────────
//
// Source: node-registry/MiniMaxH3ScheduledSolAttentionPatch.ts. Current node
// source inserts `int8_pv` before `sink_conditioning`; older workflows store
// eleven slots where index 9 is sink_conditioning. The serializer detects the
// current order from the array length or the slot-9/10 types and emits the
// matching names; the prompt-default pass later supplies int8_pv for legacy.

const SOL_CURRENT_NAMES: [&str; 12] = [
    "enabled",
    "tau_start",
    "tau_end",
    "curve",
    "min_tokens",
    "strict",
    "dense_percent",
    "thresh_type",
    "int8_qk",
    "int8_pv",
    "sink_conditioning",
    "dense_blocks",
];

const SOL_LEGACY_NAMES: [&str; 11] = [
    "enabled",
    "tau_start",
    "tau_end",
    "curve",
    "min_tokens",
    "strict",
    "dense_percent",
    "thresh_type",
    "int8_qk",
    "sink_conditioning",
    "dense_blocks",
];

fn sol_uses_current_order(widgets: &[UiWidget]) -> bool {
    widgets.len() >= SOL_CURRENT_NAMES.len()
        || (widgets
            .get(9)
            .map(|widget| widget.value.is_boolean())
            .unwrap_or(false)
            && widgets
                .get(10)
                .map(|widget| widget.value.is_string())
                .unwrap_or(false))
}

fn serialize_sol_attention(widgets: &[UiWidget]) -> Map<String, Value> {
    let current = sol_uses_current_order(widgets);
    let names: &[&str] = if current {
        &SOL_CURRENT_NAMES
    } else {
        &SOL_LEGACY_NAMES
    };
    let mut inputs = Map::new();
    for (index, name) in names.iter().enumerate() {
        if let Some(widget) = widgets.get(index) {
            inputs.insert((*name).to_string(), widget.value.clone());
        }
    }
    // Legacy arrays have no int8_pv slot; the backend requires it explicitly.
    if !current {
        inputs.insert("int8_pv".to_string(), Value::Bool(false));
    }
    inputs
}

/// Dispatch to the dynamic serializer selected by the generated registry.
pub(crate) fn serialize_widgets(
    serializer: WidgetSerializer,
    widgets: &[UiWidget],
) -> Map<String, Value> {
    match serializer {
        WidgetSerializer::ResizeImageMask => serialize_resize(widgets),
        WidgetSerializer::PowerLora => serialize_power_lora(widgets),
        WidgetSerializer::SolAttention => serialize_sol_attention(widgets),
    }
}
