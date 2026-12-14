// Subgraph flattening and boundary rewiring.
//
// Port of `flattenSubgraphNodes` (workflow-prompt.ts:241). UUID subgraph
// wrappers have no ComfyUI class_type, so they are dissolved into their
// internal nodes. Two rewrites keep the flattened graph valid:
//   1. Connections sourcing a dissolved wrapper are remapped to the internal
//      node that actually feeds the corresponding output port. The mapping is
//      discovered from links into the -20 output sentinel whose ids are listed
//      by the definition's output ports' `linkIds`.
//   2. Connections sourcing either sentinel (-10 input, -20 output) are
//      dropped — neither exists in the flat API prompt.
//
// Recursion handles arbitrary nesting; remap tables for every dissolved
// wrapper are applied to the whole flattened result in a second pass, which is
// what lets a nested wrapper's sibling connections resolve.

use std::collections::HashMap;

use super::js::{NumKey, js_string};
use super::types::UiNode;

/// `flattenSubgraphNodes`.
pub(crate) fn flatten_subgraph_nodes(nodes: Vec<UiNode>) -> Vec<UiNode> {
    // wrapper id -> (output slot -> (renumbered internal node id, slot))
    let mut output_remaps: HashMap<String, HashMap<NumKey, (String, f64)>> = HashMap::new();
    let mut result: Vec<UiNode> = Vec::new();

    for mut node in nodes {
        let children = node.subgraph_nodes.take();
        let is_wrapper = children
            .as_ref()
            .map(|children| !children.is_empty())
            .unwrap_or(false);

        if is_wrapper {
            let children = children.unwrap_or_default();

            // Original internal id -> renumbered id (e.g. 201 -> "2-1").
            let mut original_to_renumbered: HashMap<String, String> = HashMap::new();
            for internal in &children {
                if let Some(raw_id) = &internal.raw_id {
                    original_to_renumbered.insert(js_string(raw_id), internal.id.clone());
                }
            }

            // First -20 link per id (TS `Array.find` semantics), built once
            // so output-port mapping stays linear in links + ports.
            let mut link_by_id: HashMap<NumKey, &super::types::SubgraphLink> = HashMap::new();
            for link in &node.subgraph_links {
                if link.target_id == "-20" {
                    link_by_id.entry(NumKey::from_f64(link.id)).or_insert(link);
                }
            }

            let mut output_map: HashMap<NumKey, (String, f64)> = HashMap::new();
            for port in &node.subgraph_outputs {
                for link_id in &port.link_ids {
                    let link = link_by_id.get(&NumKey::from_f64(*link_id)).copied();
                    if let Some(link) = link
                        && let Some(renumbered) = original_to_renumbered.get(&link.origin_id)
                    {
                        output_map.insert(
                            NumKey::from_f64(link.target_slot),
                            (renumbered.clone(), link.origin_slot),
                        );
                    }
                }
            }
            if !output_map.is_empty() {
                output_remaps.insert(node.id.clone(), output_map);
            }

            // Recursively dissolve nested wrappers as well.
            result.extend(flatten_subgraph_nodes(children));
        } else {
            // Keep an empty wrapper's `subgraphNodes` field intact (it cannot
            // be flattened, exactly like the length check in TS).
            node.subgraph_nodes = children;
            result.push(node);
        }
    }

    // Rewire sources that referenced a removed wrapper; drop sentinel wires.
    for node in &mut result {
        node.connections.retain(|connection| {
            connection.source_node_id != "-10" && connection.source_node_id != "-20"
        });
        for connection in &mut node.connections {
            let Some(remap) = output_remaps.get(&connection.source_node_id) else {
                continue;
            };
            if let Some((node_id, slot)) = remap.get(&NumKey::from_f64(connection.source_slot)) {
                connection.source_node_id = node_id.clone();
                connection.source_slot = *slot;
            }
        }
    }

    result
}
