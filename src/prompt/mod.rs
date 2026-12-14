// ComfyUI editor workflow → API prompt conversion (pure Rust).
//
// Rust port of the server-side pipeline in `@presource/comfy`:
//
//   workflowToApiPrompt(raw)
//     raw has no `nodes` array  -> flat API prompt, returned unchanged
//     otherwise                 -> workflow-parser.ts  (UINode tree, subgraphs)
//                                  workflow-sort.ts    (Kahn order + renumber)
//                                  workflow-prompt.ts  (flatten + serialize)
//
// The node registry (`registry_data.rs`) is generated from the TypeScript
// registry, not hand-maintained. No Node/TS runtime is involved.
//
// Public surface:
//   workflow_to_api_prompt(&Value) -> Result<Value, PromptError>
//
// serde_json feature requirements (pinned in the crate Cargo.toml):
//   - `preserve_order`: Record-form `widgets_values` positional mapping uses
//     JS Object.entries insertion order for non-integer keys.
//   - `arbitrary_precision`: numbers beyond u64 (and the original exponent
//     spelling) survive flat-prompt/editor-widget passthrough verbatim.
//
// Flat prompts cannot fail. Workflow documents only fail on structural JSON
// shapes that would also throw in the TypeScript oracle (e.g. a null node).

mod error;
mod flatten;
mod js;
mod parser;
mod registry;
mod registry_data;
mod serialize;
mod sort;
mod types;

#[cfg(test)]
mod tests;

pub use error::PromptError;

use serde_json::Value;

/// Convert a ComfyUI workflow JSON (editor v0.4/v1 format, including nested
/// subgraphs) into the flat API prompt accepted by `POST /prompt`.
///
/// If the input is already a flat API prompt (no `nodes` array), it is
/// returned unchanged — no mutation, no widget remapping. This mirrors
/// `workflowToApiPrompt` in packages/presource/comfy/src/node/workflow-prompt.ts:210.
///
/// All JSON numbers are carried as `serde_json::Value` clones; no numeric value
/// is ever coerced through `f64` except slot indexes and ids that JavaScript
/// itself passes through `Number()`.
pub fn workflow_to_api_prompt(raw: &Value) -> Result<Value, PromptError> {
    // Flat API prompt passthrough (also covers `nodes: null` or non-array,
    // exactly like `!Array.isArray(raw.nodes)`).
    let has_workflow_nodes = raw.get("nodes").map(Value::is_array).unwrap_or(false);
    if !has_workflow_nodes {
        return Ok(raw.clone());
    }

    let parsed = parser::parse_workflow(raw)?;
    let sorted = sort::sort_nodes_deep(parsed);
    let renumbered = sort::renumber_nodes(sorted);
    let flattened = flatten::flatten_subgraph_nodes(renumbered);
    Ok(serialize::ui_nodes_to_api_prompt(&flattened))
}
