// Error type for workflow → API-prompt conversion.
//
// The TypeScript oracle is intentionally permissive: normal ComfyUI workflow
// JSON never throws. A Result is still exposed because malformed structures
// (a `null` entry in `nodes`, a non-array subgraph `nodes` list) would throw in
// TS. Flat API prompts are returned unchanged and can never fail.

use std::fmt;

/// Failure while parsing an editor workflow document. Flat API prompts never
/// produce an error (they pass through untouched).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PromptError {
    /// The raw document looked like a workflow (`nodes` is an array) but a
    /// required structure had the wrong JSON type.
    InvalidWorkflow(String),
}

impl fmt::Display for PromptError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PromptError::InvalidWorkflow(message) => {
                write!(formatter, "invalid ComfyUI workflow: {message}")
            }
        }
    }
}

impl std::error::Error for PromptError {}

/// Shorthand used by the parser.
pub(crate) fn invalid(message: impl Into<String>) -> PromptError {
    PromptError::InvalidWorkflow(message.into())
}
