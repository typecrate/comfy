// ComfyUI workflow JSON → UINode tree parser.
//
// Port of packages/presource/comfy/src/node/workflow-parser.ts. Handles both
// editor link encodings:
//   - v0.4: `links: [[linkId, srcNode, srcSlot, tgtNode, tgtSlot, dataType]]`
//   - v1:   `links: [{ id, origin_id, origin_slot, target_id, target_slot, type }]`
// and recursively expands UUID-typed subgraph (group node) definitions,
// rewriting -10 (input sentinel) boundary wires to their external producers.
//
// Flat API prompts never reach this module: workflowToApiPrompt returns them
// unchanged before parsing, matching the TS entry point.

use std::collections::HashMap;

use serde_json::Value;

use super::error::{PromptError, invalid};
use super::js::{NumKey, is_truthy, js_string, number_from_json};
use super::registry;
use super::types::{
    DeclaredInput, SubgraphLink, SubgraphOutputPort, UiInputConnection, UiNode, UiOutputSlot,
    UiWidget,
};

/// Resolved link target data (`buildLinkMapFromTuples` / `...Objects`).
#[derive(Debug, Clone)]
struct LinkRef {
    source_node_id: String,
    source_slot: f64,
    data_type: Value,
}

type LinkMap = HashMap<NumKey, LinkRef>;

/// A normalized parent→subgraph boundary wire (`BoundaryLink`, parser.ts:29).
#[derive(Debug, Clone)]
struct BoundaryLink {
    target_node_id: String,
    target_slot: f64,
    source_node_id: String,
    source_slot: f64,
}

/// Stringify a possibly-missing JSON property with JS semantics
/// (`String(undefined) === 'undefined'`).
fn js_string_opt(value: Option<&Value>) -> String {
    value
        .map(js_string)
        .unwrap_or_else(|| "undefined".to_string())
}

/// JS Map key from a raw property that must already be a number (no Number()
/// coercion). Used where the TS code compares/looks up link ids directly.
fn raw_number_key(value: &Value) -> NumKey {
    match value {
        Value::Number(number) => NumKey::from_f64(number.as_f64().unwrap_or(f64::NAN)),
        _ => NumKey::from_f64(f64::NAN),
    }
}

/// JS Map key using `Number(value)` coercion (slots, ids passed through Number()).
fn coerced_number_key(value: &Value) -> NumKey {
    NumKey::from_f64(number_from_json(value))
}

/// `n.mode ?? 0` — JSON null/missing become zero.
fn mode_value(node: &Value) -> Value {
    match node.get("mode") {
        Some(value) if !value.is_null() => value.clone(),
        _ => Value::from(0),
    }
}

/// JS `String(node.id)` with missing id treated as `undefined`.
fn node_id(node: &Value) -> String {
    js_string_opt(node.get("id"))
}

// ── Subgraph type detection ────────────────────────────────────────────────
//
// UUID_PATTERN from workflow-parser.ts:46, implemented without a regex crate.

fn is_subgraph_type(node_type: &str) -> bool {
    let bytes = node_type.as_bytes();
    if bytes.len() != 36 {
        return false;
    }
    for (index, byte) in bytes.iter().enumerate() {
        match index {
            8 | 13 | 18 | 23 => {
                if *byte != b'-' {
                    return false;
                }
            }
            _ => {
                if !byte.is_ascii_hexdigit() {
                    return false;
                }
            }
        }
    }
    true
}

/// `findSubgraphDef` — only a string id matches (TS strict equality).
fn find_subgraph_def<'a>(raw_workflow: &'a Value, subgraph_id: &str) -> Option<&'a Value> {
    raw_workflow
        .get("definitions")?
        .get("subgraphs")?
        .as_array()?
        .iter()
        .find(|definition| definition.get("id").and_then(Value::as_str) == Some(subgraph_id))
}

// ── Link maps ──────────────────────────────────────────────────────────────

fn build_link_map_from_tuples(links: &[Value]) -> LinkMap {
    let mut map = LinkMap::new();
    for link in links {
        let Value::Array(tuple) = link else { continue };
        if tuple.len() < 6 {
            continue;
        }
        map.insert(
            coerced_number_key(&tuple[0]),
            LinkRef {
                source_node_id: js_string(&tuple[1]),
                source_slot: number_from_json(&tuple[2]),
                data_type: tuple[5].clone(),
            },
        );
    }
    map
}

fn build_link_map_from_objects(links: &[Value]) -> Result<LinkMap, PromptError> {
    let mut map = LinkMap::new();
    for (index, link) in links.iter().enumerate() {
        if link.is_null() {
            return Err(invalid(format!("links[{index}] is null")));
        }
        // Arrays/primitives are tolerated by JS property access but cannot
        // carry a numeric link id; they never match a numeric input link.
        let Some(object) = link.as_object() else {
            continue;
        };
        // Link ids are numeric in the v1 schema. A non-numeric id would be a
        // string/undefined Map key in JS and can never be hit by the numeric
        // `Number(inp.link)` lookup, so do not insert it under NaN.
        if let Some(Value::Number(id)) = object.get("id") {
            map.insert(
                NumKey::from_f64(id.as_f64().unwrap_or(f64::NAN)),
                LinkRef {
                    source_node_id: js_string_opt(object.get("origin_id")),
                    source_slot: object
                        .get("origin_slot")
                        .map(number_from_json)
                        .unwrap_or(f64::NAN),
                    data_type: object.get("type").cloned().unwrap_or(Value::Null),
                },
            );
        }
    }
    Ok(map)
}

fn build_boundary_links(
    links: &[Value],
    tuple_shape: bool,
) -> Result<Vec<BoundaryLink>, PromptError> {
    let mut result = Vec::new();
    if tuple_shape {
        // buildBoundaryLinks prioritises the tuple array whenever it is
        // non-empty; malformed short tuples are skipped.
        for tuple in links {
            let Value::Array(tuple) = tuple else { continue };
            if tuple.len() < 6 {
                continue;
            }
            result.push(BoundaryLink {
                target_node_id: js_string(&tuple[3]),
                target_slot: number_from_json(&tuple[4]),
                source_node_id: js_string(&tuple[1]),
                source_slot: number_from_json(&tuple[2]),
            });
        }
        return Ok(result);
    }
    for link in links {
        // TS guards with `link && typeof link === 'object'`; arrays pass that
        // guard but lack `target_id` (the `in` check fails), so all non-objects
        // are skipped rather than rejected here.
        let Some(object) = link.as_object() else {
            continue;
        };
        // TS requires the `target_id` property to exist.
        if !object.contains_key("target_id") {
            continue;
        }
        result.push(BoundaryLink {
            target_node_id: js_string_opt(object.get("target_id")),
            target_slot: object
                .get("target_slot")
                .map(number_from_json)
                .unwrap_or(f64::NAN),
            source_node_id: js_string_opt(object.get("origin_id")),
            source_slot: object
                .get("origin_slot")
                .map(number_from_json)
                .unwrap_or(f64::NAN),
        });
    }
    Ok(result)
}

/// Internal object-format links of a subgraph definition. Builds both the
/// id→link lookup (for -10 rewrites) and the typed vector used by sorting and
/// output remapping.
fn build_subgraph_links(
    links: &[Value],
    subgraph_id: &str,
) -> Result<(LinkMap, Vec<SubgraphLink>), PromptError> {
    let mut map = LinkMap::new();
    let mut typed = Vec::with_capacity(links.len());
    for (index, link) in links.iter().enumerate() {
        if link.is_null() {
            return Err(invalid(format!(
                "subgraph {subgraph_id} links[{index}] is null"
            )));
        }
        // Arrays/primitives have undefined JS properties; they cannot carry a
        // numeric id and are invisible to every numeric link lookup below.
        let Some(object) = link.as_object() else {
            continue;
        };
        let id = match object.get("id") {
            Some(Value::Number(number)) => number.as_f64().unwrap_or(f64::NAN),
            _ => f64::NAN, // raw link ids are numeric; anything else cannot match
        };
        let source_node_id = js_string_opt(object.get("origin_id"));
        let source_slot = object
            .get("origin_slot")
            .map(number_from_json)
            .unwrap_or(f64::NAN);
        let data_type = object.get("type").cloned().unwrap_or(Value::Null);
        let target_id = js_string_opt(object.get("target_id"));
        let target_slot = object
            .get("target_slot")
            .map(number_from_json)
            .unwrap_or(f64::NAN);
        if !id.is_nan() {
            map.insert(
                NumKey::from_f64(id),
                LinkRef {
                    source_node_id: source_node_id.clone(),
                    source_slot,
                    data_type,
                },
            );
        }
        typed.push(SubgraphLink {
            id,
            origin_id: source_node_id,
            origin_slot: source_slot,
            target_id,
            target_slot,
        });
    }
    Ok((map, typed))
}

// ── Node parsing ───────────────────────────────────────────────────────────

fn parse_declared_inputs(node: &Value) -> Vec<DeclaredInput> {
    let Some(inputs) = node.get("inputs").and_then(Value::as_array) else {
        return Vec::new();
    };
    inputs
        .iter()
        .filter_map(|input| {
            let object = input.as_object()?;
            // Only null/missing types fall back to the connection link type.
            let data_type = object.get("type").filter(|value| !value.is_null()).cloned();
            Some(DeclaredInput {
                name: object
                    .get("name")
                    .and_then(Value::as_str)
                    .map(str::to_string),
                data_type,
            })
        })
        .collect()
}

fn resolve_connections(node: &Value, link_map: &LinkMap) -> Vec<UiInputConnection> {
    let Some(inputs) = node.get("inputs").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut connections = Vec::new();
    for input in inputs {
        let Some(object) = input.as_object() else {
            continue;
        };
        let Some(link_value) = object.get("link") else {
            continue;
        };
        if link_value.is_null() {
            continue; // `inp.link != null`
        }
        let link_id = number_from_json(link_value);
        if let Some(reference) = link_map.get(&NumKey::from_f64(link_id)) {
            connections.push(UiInputConnection {
                name: object
                    .get("name")
                    .map(js_string)
                    .unwrap_or_else(|| "undefined".to_string()),
                data_type: reference.data_type.clone(),
                source_node_id: reference.source_node_id.clone(),
                source_slot: reference.source_slot,
                link_id: Some(link_id),
            });
        }
    }
    connections
}

fn build_output_slots(node: &Value) -> Vec<UiOutputSlot> {
    let Some(outputs) = node.get("outputs").and_then(Value::as_array) else {
        return Vec::new();
    };
    outputs
        .iter()
        .enumerate()
        .filter_map(|(index, output)| {
            let object = output.as_object()?;
            let slot_index = object
                .get("slot_index")
                .filter(|value| !value.is_null())
                .map(number_from_json)
                .unwrap_or(index as f64);
            // `out.type ?? '*'` — nullish default only.
            let data_type = object
                .get("type")
                .filter(|value| !value.is_null())
                .cloned()
                .unwrap_or_else(|| Value::from("*"));
            Some(UiOutputSlot {
                data_type,
                slot_index,
            })
        })
        .collect()
}

/// Canonical JS array-index property detection for `Object.entries` ordering.
fn array_index_key(key: &str) -> Option<u32> {
    if key.is_empty() || (key.len() > 1 && key.starts_with('0')) {
        return None;
    }
    if !key.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let index = key.parse::<u32>().ok()?;
    if index == u32::MAX {
        return None;
    }
    Some(index)
}

/// `Object.entries(widgets_values)` order: integer-like keys ascending first,
/// then the remaining keys in map iteration order.
///
/// With serde_json's default BTreeMap the remaining keys arrive sorted rather
/// than in original JSON insertion order; enabling serde_json's
/// `preserve_order` feature makes this exactly match JS. Record-form
/// `widgets_values` is the only place where this is observable.
fn ordered_object_entries(map: &serde_json::Map<String, Value>) -> Vec<(String, Value)> {
    let mut indexed: Vec<(u32, String, Value)> = Vec::new();
    let mut other: Vec<(String, Value)> = Vec::new();
    for (key, value) in map {
        match array_index_key(key) {
            Some(index) => indexed.push((index, key.clone(), value.clone())),
            None => other.push((key.clone(), value.clone())),
        }
    }
    indexed.sort_by_key(|(index, _, _)| *index);
    indexed
        .into_iter()
        .map(|(_, key, value)| (key, value))
        .chain(other)
        .collect()
}

fn parse_widgets(node: &Value) -> Vec<UiWidget> {
    match node.get("widgets_values") {
        Some(Value::Array(values)) => values
            .iter()
            .enumerate()
            .map(|(index, value)| UiWidget {
                value: value.clone(),
                index,
                inferred_name: None,
            })
            .collect(),
        Some(Value::Object(map)) => ordered_object_entries(map)
            .into_iter()
            .enumerate()
            .map(|(index, (key, value))| UiWidget {
                value,
                index,
                inferred_name: Some(key),
            })
            .collect(),
        _ => Vec::new(),
    }
}

/// `workflowNodeToUINode` (parser.ts:326).
fn workflow_node_to_ui_node(node: &Value, link_map: &LinkMap) -> Result<UiNode, PromptError> {
    let type_value = node.get("type").filter(|value| !value.is_null());
    let class_type = type_value
        .map(js_string)
        .unwrap_or_else(|| "Unknown".to_string());
    let registry_key = type_value.map(js_string).unwrap_or_default();

    let mut widgets = parse_widgets(node);

    // Unregistered nodes infer API input names from converted-to-input slots:
    // the Nth converted widget maps to the Nth `widgets_values` entry.
    if registry::entry(&registry_key).is_none() {
        let mut converted_names: Vec<String> = Vec::new();
        if let Some(inputs) = node.get("inputs").and_then(Value::as_array) {
            for input in inputs {
                let Some(object) = input.as_object() else {
                    continue;
                };
                let Some(widget_field) = object.get("widget") else {
                    continue;
                };
                if !is_truthy(widget_field) {
                    continue;
                }
                // widget.name ?? input.name
                let name = widget_field
                    .get("name")
                    .filter(|value| !value.is_null())
                    .or_else(|| object.get("name"));
                if let Some(name) = name.and_then(Value::as_str) {
                    converted_names.push(name.to_string());
                }
            }
        }
        for (index, name) in converted_names.into_iter().enumerate() {
            if let Some(widget) = widgets.get_mut(index) {
                widget.inferred_name = Some(name);
            } else {
                break;
            }
        }
    }

    Ok(UiNode {
        id: node_id(node),
        class_type,
        connections: resolve_connections(node, link_map),
        outputs: build_output_slots(node),
        widgets,
        mode: mode_value(node),
        declared_inputs: parse_declared_inputs(node),
        raw_id: node.get("id").filter(|value| !value.is_null()).cloned(),
        subgraph_outputs: Vec::new(),
        subgraph_nodes: None,
        subgraph_links: Vec::new(),
    })
}

fn parse_nodes_recursive(
    raw_workflow: &Value,
    nodes: &[Value],
    parent_link_map: &LinkMap,
    parent_boundary_links: &[BoundaryLink],
) -> Result<Vec<UiNode>, PromptError> {
    let mut result = Vec::with_capacity(nodes.len());

    for (node_position, node) in nodes.iter().enumerate() {
        if !node.is_object() {
            return Err(invalid(format!("nodes[{node_position}] is not an object")));
        }
        let node_type = node.get("type").and_then(Value::as_str).unwrap_or("");

        if is_subgraph_type(node_type)
            && let Some(definition) = find_subgraph_def(raw_workflow, node_type)
        {
            let subgraph_node_id = node_id(node);
            let internal_links = definition
                .get("links")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let (mut internal_link_map, internal_typed_links) =
                build_subgraph_links(internal_links, node_type)?;

            // External producer wired into each wrapper input port.
            let mut external_input_by_port: HashMap<NumKey, (String, f64)> = HashMap::new();
            for boundary in parent_boundary_links {
                if boundary.target_node_id == subgraph_node_id {
                    external_input_by_port.insert(
                        NumKey::from_f64(boundary.target_slot),
                        (boundary.source_node_id.clone(), boundary.source_slot),
                    );
                }
            }

            let inputs = definition
                .get("inputs")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);

            // Rewrite internal -10 links to the real parent source so the
            // sentinel never leaks into the flattened prompt.
            for (port_index, input) in inputs.iter().enumerate() {
                let Some(port) = input.as_object() else {
                    continue;
                };
                let Some((external_source, external_slot)) =
                    external_input_by_port.get(&NumKey::from_f64(port_index as f64))
                else {
                    continue;
                };
                let Some(link_ids) = port.get("linkIds").and_then(Value::as_array) else {
                    continue;
                };
                for link_id in link_ids {
                    let key = raw_number_key(link_id);
                    if let Some(existing) = internal_link_map.get_mut(&key)
                        && existing.source_node_id == "-10"
                    {
                        existing.source_node_id = external_source.clone();
                        existing.source_slot = *external_slot;
                    }
                }
            }

            // Boundary links for nested subgraphs use the rewritten map so
            // nested -10 rewrites see the true external source.
            let mut nested_boundary_links = Vec::with_capacity(internal_typed_links.len());
            for link in &internal_typed_links {
                let rewritten = internal_link_map.get(&NumKey::from_f64(link.id));
                nested_boundary_links.push(BoundaryLink {
                    target_node_id: link.target_id.clone(),
                    target_slot: link.target_slot,
                    source_node_id: rewritten
                        .map(|reference| reference.source_node_id.clone())
                        .unwrap_or_else(|| link.origin_id.clone()),
                    source_slot: rewritten
                        .map(|reference| reference.source_slot)
                        .unwrap_or(link.origin_slot),
                });
            }

            let internal_nodes = definition
                .get("nodes")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let subgraph_nodes = parse_nodes_recursive(
                raw_workflow,
                internal_nodes,
                &internal_link_map,
                &nested_boundary_links,
            )?;

            // Wrapper connections carry the real external source (only for
            // ports actually wired in the parent).
            let mut connections = Vec::new();
            for (port_index, input) in inputs.iter().enumerate() {
                let Some(port) = input.as_object() else {
                    continue;
                };
                let Some((source_node_id, source_slot)) =
                    external_input_by_port.get(&NumKey::from_f64(port_index as f64))
                else {
                    continue;
                };
                connections.push(UiInputConnection {
                    name: port
                        .get("name")
                        .map(js_string)
                        .unwrap_or_else(|| "undefined".to_string()),
                    data_type: port
                        .get("type")
                        .filter(|value| !value.is_null())
                        .cloned()
                        .unwrap_or(Value::Null),
                    source_node_id: source_node_id.clone(),
                    source_slot: *source_slot,
                    link_id: None,
                });
            }

            // Wrapper output slots mirror the definition ports.
            let outputs_definition = definition
                .get("outputs")
                .and_then(Value::as_array)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let output_slots: Vec<UiOutputSlot> = outputs_definition
                .iter()
                .enumerate()
                .map(|(index, output)| UiOutputSlot {
                    data_type: output
                        .get("type")
                        .filter(|value| !value.is_null())
                        .cloned()
                        .unwrap_or(Value::Null),
                    slot_index: index as f64,
                })
                .collect();
            let subgraph_outputs: Vec<SubgraphOutputPort> = outputs_definition
                .iter()
                .map(|output| SubgraphOutputPort {
                    link_ids: output
                        .get("linkIds")
                        .and_then(Value::as_array)
                        .map(|ids| {
                            // Strict number-only match, like `l.id === linkId`.
                            ids.iter().filter_map(Value::as_f64).collect::<Vec<_>>()
                        })
                        .unwrap_or_default(),
                })
                .collect();

            // classType: sgDef.name ?? nodeType (nullish coalescing).
            let class_type = match definition.get("name") {
                Some(value) if !value.is_null() => js_string(value),
                _ => node_type.to_string(),
            };

            result.push(UiNode {
                id: subgraph_node_id,
                class_type,
                connections,
                outputs: output_slots,
                widgets: Vec::new(),
                mode: mode_value(node),
                declared_inputs: parse_declared_inputs(node),
                raw_id: node.get("id").filter(|value| !value.is_null()).cloned(),
                subgraph_outputs,
                subgraph_nodes: Some(subgraph_nodes),
                subgraph_links: internal_typed_links,
            });
            continue;
        }

        result.push(workflow_node_to_ui_node(node, parent_link_map)?);
    }

    Ok(result)
}

/// Entry point used by `workflow_to_api_prompt` after the flat-prompt check.
pub(crate) fn parse_workflow(raw: &Value) -> Result<Vec<UiNode>, PromptError> {
    let nodes = raw
        .get("nodes")
        .and_then(Value::as_array)
        .ok_or_else(|| invalid("`nodes` is not an array"))?;

    let links = raw.get("links").and_then(Value::as_array);
    let (link_map, boundary_links) = match links {
        Some(links) if !links.is_empty() => {
            let tuple_shape = links.first().map(Value::is_array).unwrap_or(false);
            let link_map = if tuple_shape {
                build_link_map_from_tuples(links)
            } else {
                build_link_map_from_objects(links)?
            };
            let boundary = build_boundary_links(links, tuple_shape)?;
            (link_map, boundary)
        }
        _ => (LinkMap::new(), Vec::new()),
    };

    parse_nodes_recursive(raw, nodes, &link_map, &boundary_links)
}
