// Flat UINode list → ComfyUI API prompt dictionary.
//
// Port of `uiNodesToApiPrompt` (workflow-prompt.ts:128). For each active node:
//   1. Widget values are emitted first — positionally through the registry, via
//      a dynamic serializer for shifting widgets, or via the inferred API name
//      for unregistered nodes / Record-style values.
//   2. Registry prompt defaults backfill required inputs added after a legacy
//      workflow was saved (never replacing an explicit widget value).
//   3. Linked connections are applied last as `[sourceNodeId, sourceSlot]`, so
//      a converted-widget link overrides its stale widget value.
//
// Disabled (mode 2) and bypassed (mode 4) nodes never appear in the prompt;
// the API format has no mode concept. Bypass wires are rejoined through chains
// of mode-4 nodes when the input/output data types match, otherwise dropped.
// Disabled nodes always break a chain (plain exclusion semantics).

use std::collections::{HashMap, HashSet};

use serde_json::{Map, Value};

use super::js::{NumKey, number_value, slot_type_key};
use super::registry;
use super::registry::serialize_widgets;
use super::types::{UiInputConnection, UiNode, UiOutputSlot};

/// Find the output slot a bypassed node exposes at `slot`, mirroring
/// `outputs.find(o => o.slotIndex === slot) ?? outputs[slot]`.
fn find_output(node: &UiNode, slot: f64) -> Option<&UiOutputSlot> {
    if let Some(output) = node.outputs.iter().find(|output| output.slot_index == slot) {
        return Some(output);
    }
    // JS array indexing only accepts non-negative integer keys.
    if slot >= 0.0 && slot.fract() == 0.0 && slot < node.outputs.len() as f64 {
        return node.outputs.get(slot as usize);
    }
    None
}

/// Find the connected input of a bypassed node whose declared slot type can
/// pass through to `output_type`. Exact type match wins; `*` is a fallback so a
/// node with both an exact and a wildcard input rejoins through the exact one.
fn find_bypass_pass_through_input<'a>(
    node: &'a UiNode,
    output_type: &Value,
) -> Option<&'a UiInputConnection> {
    let output_key = slot_type_key(output_type);
    let mut wildcard: Option<&'a UiInputConnection> = None;
    for connection in &node.connections {
        // Declared slot type from the raw node; fall back to the link type.
        let declared_type = node
            .declared_inputs
            .iter()
            .find(|input| input.name.as_deref() == Some(connection.name.as_str()))
            .and_then(|input| input.data_type.as_ref());
        let input_key = slot_type_key(declared_type.unwrap_or(&connection.data_type));
        if input_key == output_key {
            return Some(connection);
        }
        if input_key == "*" && wildcard.is_none() {
            wildcard = Some(connection);
        }
    }
    wildcard
}

/// Walk a wire through consecutive bypassed nodes to the real producer.
/// Returns `None` for dangling ids, an unconnected/wrongly typed pass-through
/// input, a disabled node in the chain, or a bypass cycle.
fn resolve_through_bypassed_nodes(
    source_node_id: &str,
    source_slot: f64,
    node_by_id: &HashMap<&str, &UiNode>,
) -> Option<(String, f64)> {
    let mut node_id = source_node_id.to_string();
    let mut slot = source_slot;
    let mut visited: HashSet<(String, NumKey)> = HashSet::new();

    loop {
        let node = node_by_id.get(node_id.as_str())?;
        if !node.mode_equals(4.0) {
            // Active nodes are the producer; disabled nodes break the wire.
            return if node.mode_equals(2.0) {
                None
            } else {
                Some((node_id, slot))
            };
        }
        let key = (node_id.clone(), NumKey::from_f64(slot));
        if !visited.insert(key) {
            return None; // bypass cycle
        }
        let output = find_output(node, slot)?;
        let upstream = find_bypass_pass_through_input(node, &output.data_type)?;
        node_id = upstream.source_node_id.clone();
        slot = upstream.source_slot;
    }
}

/// `uiNodesToApiPrompt` — assemble the flat `{ "id": { class_type, inputs } }`
/// dictionary. Nodes are emitted in sorted/renumbered order (JSON object order
/// is not semantically significant, but insertion order is preserved when
/// serde_json's `preserve_order` feature is enabled).
pub(crate) fn ui_nodes_to_api_prompt(flat: &[UiNode]) -> Value {
    // Map semantics: a duplicate id resolves to the last flat node.
    let mut node_by_id: HashMap<&str, &UiNode> = HashMap::new();
    for node in flat {
        node_by_id.insert(node.id.as_str(), node);
    }

    let mut prompt = Map::new();
    for node in flat {
        if node.mode_equals(2.0) || node.mode_equals(4.0) {
            continue;
        }

        let registry_entry = registry::entry(&node.class_type);
        let mut inputs = Map::new();

        if let Some(serializer) = registry_entry.and_then(|entry| entry.serializer) {
            inputs = serialize_widgets(serializer, &node.widgets);
        } else {
            for widget in &node.widgets {
                let registry_widget =
                    registry_entry.and_then(|entry| entry.widgets.get(widget.index));
                if let Some(registry_widget) = registry_widget {
                    inputs.insert(registry_widget.name.to_string(), widget.value.clone());
                } else if let Some(inferred_name) = &widget.inferred_name {
                    // Unregistered node, Record-style value, or a registered
                    // node whose widget list is shorter than the workflow's.
                    inputs.insert(inferred_name.clone(), widget.value.clone());
                }
                // Registered nodes with an undefined registry widget at this
                // index are intentionally skipped — no API input exists.
            }
        }

        // Compatibility defaults for required inputs added after this workflow
        // was saved. Never replace an explicit widget value.
        if let Some(entry) = registry_entry {
            for (key, value) in entry.prompt_defaults {
                if !inputs.contains_key(*key) {
                    inputs.insert((*key).to_string(), value.to_json());
                }
            }
        }

        // Linked connections override widgets (converted-widget inputs).
        for connection in &node.connections {
            if let Some((resolved_node, resolved_slot)) = resolve_through_bypassed_nodes(
                &connection.source_node_id,
                connection.source_slot,
                &node_by_id,
            ) {
                inputs.insert(
                    connection.name.clone(),
                    Value::Array(vec![
                        Value::String(resolved_node),
                        number_value(resolved_slot),
                    ]),
                );
            }
        }

        let mut api_node = Map::new();
        api_node.insert(
            "class_type".to_string(),
            Value::String(node.class_type.clone()),
        );
        api_node.insert("inputs".to_string(), Value::Object(inputs));
        prompt.insert(node.id.clone(), Value::Object(api_node));
    }

    Value::Object(prompt)
}
