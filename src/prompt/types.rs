// Internal node representation for the workflow → API-prompt conversion.
//
// Faithful subset of `packages/presource/comfy/src/node/ui-node.ts`: only the
// fields the prompt compiler reads are materialised (`id`, `classType`,
// connections, outputs, widgets, mode and the subgraph bundle). Display-only
// metadata (title, position, size, colours, properties, flags, execution
// order) is intentionally not retained — it never affects the API prompt and
// would only add clones. `declared_inputs` replaces `_raw.inputs`, and
// `raw_id` replaces `_raw.id` for the subgraph output-remap step.
//
// Reference: packages/presource/comfy/src/node/workflow-parser.ts,
// workflow-sort.ts, workflow-prompt.ts.

use serde_json::Value;

/// A resolved input wire (`UIInputConnection`, ui-node.ts:33).
#[derive(Debug, Clone)]
pub(crate) struct UiInputConnection {
    /// Input slot name — the API prompt input key once connected.
    pub name: String,
    /// Data type carried by the *link* (producer side), used as the fallback
    /// when the raw node declaration is unavailable during bypass resolution.
    pub data_type: Value,
    /// Source node id (already stringified with JS `String()` semantics).
    pub source_node_id: String,
    /// Source output slot index, kept as an IEEE-754 number like JS `Number()`.
    pub source_slot: f64,
    /// Original workflow link id, if any. Used only as a stable tie-breaker
    /// for the execution-order sort (LiteGraph visits slot order, then link id).
    pub link_id: Option<f64>,
}

/// One output slot (`UIOutputSlot`, ui-node.ts:49). Only `slot_index` and
/// `type` participate in bypass pass-through resolution.
#[derive(Debug, Clone)]
pub(crate) struct UiOutputSlot {
    pub data_type: Value,
    pub slot_index: f64,
}

/// One widget value (`UIWidget`, ui-node.ts:67).
#[derive(Debug, Clone)]
pub(crate) struct UiWidget {
    pub value: Value,
    /// Position in `widgets_values` — the registry lookup index.
    pub index: usize,
    /// API input key inferred for unregistered nodes (or Record-style
    /// `widgets_values` keys). Registered nodes normally use the registry.
    pub inferred_name: Option<String>,
}

/// A declared input slot from the raw workflow node (`_raw.inputs[]`), needed
/// by the bypass pass-through type match. Missing/null types are `None` and
/// fall back to the connection's link type, matching `findBypassPassThroughInput`.
#[derive(Debug, Clone)]
pub(crate) struct DeclaredInput {
    /// Only string names participate in the TS strict-equality lookup.
    pub name: Option<String>,
    pub data_type: Option<Value>,
}

/// Output port of a subgraph definition — only `linkIds` is needed to map a
/// wrapper output slot to the internal node that produces it.
#[derive(Debug, Clone)]
pub(crate) struct SubgraphOutputPort {
    pub link_ids: Vec<f64>,
}

/// Normalized internal subgraph link (`ComfyLink` object shape).
#[derive(Debug, Clone)]
pub(crate) struct SubgraphLink {
    pub id: f64,
    pub origin_id: String,
    pub origin_slot: f64,
    pub target_id: String,
    pub target_slot: f64,
}

/// Parsed UINode (subset of ui-node.ts:126).
#[derive(Debug, Clone)]
pub(crate) struct UiNode {
    pub id: String,
    pub class_type: String,
    pub connections: Vec<UiInputConnection>,
    pub outputs: Vec<UiOutputSlot>,
    pub widgets: Vec<UiWidget>,
    /// Raw `mode` value (`n.mode ?? 0`). Kept as JSON so a node with a
    /// non-numeric mode is treated exactly like JS strict comparison.
    pub mode: Value,
    /// Raw declared inputs for bypass type matching (`_raw?.inputs ?? []`).
    pub declared_inputs: Vec<DeclaredInput>,
    /// Original raw node id (`_raw?.id`) for subgraph output remapping.
    pub raw_id: Option<Value>,
    /// Output ports of the subgraph definition (flatten output remap).
    pub subgraph_outputs: Vec<SubgraphOutputPort>,
    /// Parsed internal nodes. `Some` only for subgraph wrappers.
    pub subgraph_nodes: Option<Vec<UiNode>>,
    /// Internal object-format links of the subgraph definition.
    pub subgraph_links: Vec<SubgraphLink>,
}

impl UiNode {
    /// JS `node.mode === expected` for numeric modes. A non-numeric mode never
    /// equals 2/4, so such nodes stay active (same as TS strict equality).
    pub fn mode_equals(&self, expected: f64) -> bool {
        self.mode.as_f64().map(|m| m == expected).unwrap_or(false)
    }
}
