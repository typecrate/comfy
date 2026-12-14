// Execution-order sorting and ID renumbering.
//
// Port of packages/presource/comfy/src/node/workflow-sort.ts.
//
// LuaGraph/ComfyUI execute nodes in dependency order: LiteGraph's
// `computeExecutionOrder()` uses Kahn's algorithm, seeding a FIFO queue with
// every node that has no incoming links (in workflow-array order), then
// emitting and dissolving outgoing edges. The backend's ExecutionList applies
// the same dependency dissolve at runtime. This module mirrors that order,
// including its edge cases:
//   - nodes with no links at all are discarded (never ancestors of an output);
//   - protected subgraph output feeders survive (their only link leaves the
//     internal node set toward the -20 sentinel);
//   - dependency cycles are appended last in original array order.
//
// Renumbering is then deterministic: top-level nodes become "1".."N"; internal
// subgraph nodes become "<parentId>-<index>"; all wires are rewritten.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use super::types::UiNode;

/// JS comparator order for numbers: NaN comparisons behave as equal.
fn compare_f64(left: f64, right: f64) -> Ordering {
    left.partial_cmp(&right).unwrap_or(Ordering::Equal)
}

#[derive(Debug, Clone)]
struct OutLink {
    target_id: String,
    source_slot: f64,
    link_id: f64,
}

/// `sortNodes` (workflow-sort.ts:42). `protected_ids` are subgraph internals
/// that feed -20 and must not be discarded as "unlinked".
pub(crate) fn sort_nodes(
    nodes: Vec<UiNode>,
    protected_ids: Option<&HashSet<String>>,
) -> Vec<UiNode> {
    let ids: HashSet<&str> = nodes.iter().map(|node| node.id.as_str()).collect();
    let mut last_index_by_id: HashMap<&str, usize> = HashMap::new();
    for (index, node) in nodes.iter().enumerate() {
        last_index_by_id.insert(node.id.as_str(), index);
    }

    // Per-link counts: two wires from the same producer to the same consumer
    // block the consumer twice, exactly like LiteGraph.
    let mut remaining_links: HashMap<&str, usize> = HashMap::new();
    let mut outlinks: HashMap<&str, Vec<OutLink>> = HashMap::new();
    for node in &nodes {
        remaining_links.insert(node.id.as_str(), 0);
        outlinks.insert(node.id.as_str(), Vec::new());
    }
    for node in &nodes {
        for connection in &node.connections {
            if !ids.contains(connection.source_node_id.as_str()) {
                continue; // source outside this node set (e.g. subgraph boundary)
            }
            *remaining_links.entry(node.id.as_str()).or_insert(0) += 1;
            outlinks
                .entry(connection.source_node_id.as_str())
                .or_default()
                .push(OutLink {
                    target_id: node.id.clone(),
                    source_slot: connection.source_slot,
                    link_id: connection.link_id.unwrap_or(0.0),
                });
        }
    }
    for links in outlinks.values_mut() {
        // LiteGraph visits output slots in order, then link ids within a slot.
        links.sort_by(|left, right| {
            compare_f64(left.source_slot, right.source_slot)
                .then_with(|| compare_f64(left.link_id, right.link_id))
        });
    }

    // Seed FIFO queue with zero-input nodes in workflow-array order.
    let mut queue: Vec<String> = Vec::new();
    for node in &nodes {
        let incoming = *remaining_links.get(node.id.as_str()).unwrap_or(&0);
        let outgoing = outlinks.get(node.id.as_str()).map(Vec::len).unwrap_or(0);
        let protected = protected_ids
            .map(|protected| protected.contains(&node.id))
            .unwrap_or(false);
        if incoming == 0 && outgoing == 0 && !protected {
            continue;
        }
        if incoming == 0 {
            queue.push(node.id.clone());
        }
    }

    let mut result: Vec<UiNode> = Vec::with_capacity(nodes.len());
    let mut emitted: HashSet<String> = HashSet::new();
    let mut head = 0usize;
    while head < queue.len() {
        let id = queue[head].clone();
        head += 1;
        if emitted.contains(&id) {
            continue;
        }
        emitted.insert(id.clone());
        // Map lookup resolves duplicate ids to the last node, like `new Map`.
        if let Some(index) = last_index_by_id.get(id.as_str()) {
            result.push(nodes[*index].clone());
        }
        if let Some(links) = outlinks.get(id.as_str()) {
            for link in links {
                if emitted.contains(&link.target_id) {
                    continue;
                }
                if let Some(remaining) = remaining_links.get_mut(link.target_id.as_str()) {
                    *remaining = remaining.saturating_sub(1);
                    if *remaining == 0 {
                        queue.push(link.target_id.clone());
                    }
                }
            }
        }
    }

    // Leftovers are dependency cycles; append in original array order. The
    // TS loop does not mark them emitted, so duplicate ids repeat here too.
    for node in &nodes {
        let remaining = remaining_links.get(node.id.as_str()).copied().unwrap_or(0);
        if !emitted.contains(&node.id) && remaining > 0 {
            result.push(node.clone());
        }
    }

    result
}

/// Ids of internal nodes feeding a subgraph's -20 output sentinel.
fn subgraph_output_root_ids(wrapper: &UiNode) -> HashSet<String> {
    wrapper
        .subgraph_links
        .iter()
        .filter(|link| link.target_id == "-20")
        .map(|link| link.origin_id.clone())
        .collect()
}

/// `sortNodesDeep` — sort each subgraph's internal graph with its own
/// protected -20 feeders.
pub(crate) fn sort_nodes_deep(nodes: Vec<UiNode>) -> Vec<UiNode> {
    sort_nodes_deep_inner(nodes, None)
}

fn sort_nodes_deep_inner(
    nodes: Vec<UiNode>,
    protected_ids: Option<&HashSet<String>>,
) -> Vec<UiNode> {
    sort_nodes(nodes, protected_ids)
        .into_iter()
        .map(|mut node| {
            if let Some(children) = node.subgraph_nodes.take() {
                if children.is_empty() {
                    node.subgraph_nodes = Some(children);
                } else {
                    let protected = subgraph_output_root_ids(&node);
                    node.subgraph_nodes = Some(sort_nodes_deep_inner(children, Some(&protected)));
                }
            }
            node
        })
        .collect()
}

/// `renumberNodes` — sequential 1-based ids plus link/child rewrites.
pub(crate) fn renumber_nodes(nodes: Vec<UiNode>) -> Vec<UiNode> {
    let mut id_map: HashMap<String, String> = HashMap::new();
    for (index, node) in nodes.iter().enumerate() {
        id_map.insert(node.id.clone(), (index + 1).to_string());
    }

    nodes
        .into_iter()
        .map(|mut node| {
            let new_id = id_map
                .get(&node.id)
                .cloned()
                .unwrap_or_else(|| node.id.clone());
            for connection in &mut node.connections {
                if let Some(mapped) = id_map.get(&connection.source_node_id) {
                    connection.source_node_id = mapped.clone();
                }
            }
            if let Some(children) = node.subgraph_nodes.take() {
                node.subgraph_nodes = Some(renumber_subgraph_nodes(children, &new_id, &id_map));
            }
            node.id = new_id;
            node
        })
        .collect()
}

/// `renumberSubgraphNodes` — parent-prefixed ids and merged external map so
/// boundary links rewritten from -10 to a top-level id resolve at any depth.
pub(crate) fn renumber_subgraph_nodes(
    internal_nodes: Vec<UiNode>,
    parent_prefix: &str,
    external_id_map: &HashMap<String, String>,
) -> Vec<UiNode> {
    let mut internal_id_map: HashMap<String, String> = HashMap::new();
    for (index, node) in internal_nodes.iter().enumerate() {
        internal_id_map.insert(node.id.clone(), format!("{parent_prefix}-{}", index + 1));
    }

    internal_nodes
        .into_iter()
        .map(|mut node| {
            for connection in &mut node.connections {
                if let Some(mapped) = internal_id_map.get(&connection.source_node_id) {
                    connection.source_node_id = mapped.clone();
                } else if let Some(mapped) = external_id_map.get(&connection.source_node_id) {
                    connection.source_node_id = mapped.clone();
                }
                // Unknown sources keep their original id.
            }
            let new_id = internal_id_map
                .get(&node.id)
                .cloned()
                .unwrap_or_else(|| node.id.clone());

            if let Some(children) = node.subgraph_nodes.take() {
                if children.is_empty() {
                    // Nested levels use `n.subgraphNodes && length > 0`, so an
                    // empty array becomes undefined here (unlike the root).
                    node.subgraph_nodes = None;
                } else {
                    let mut combined = external_id_map.clone();
                    combined.extend(internal_id_map.clone());
                    node.subgraph_nodes =
                        Some(renumber_subgraph_nodes(children, &new_id, &combined));
                }
            }
            node.id = new_id;
            node
        })
        .collect()
}
