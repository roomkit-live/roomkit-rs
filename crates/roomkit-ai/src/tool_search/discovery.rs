//! Tool Search's definitions and catalogue queries shared with realtime sessions.
use super::catalogue;
use crate::AiTool;
use serde_json::Value;
use std::collections::HashSet;

/// Instructions used when discovery can reveal schemas directly to the model.
pub const PREAMBLE: &str = super::TOOL_SEARCH_PREAMBLE;

/// The two tools that search and list the catalogue.
pub fn definitions() -> Vec<AiTool> {
    super::search_tool_defs()
}

/// Search the reachable tools using the same ranking, related families and reply
/// format as a text turn. A fixed-declaration model reads schemas via `list_tools`.
pub fn find(
    tools: &[AiTool],
    query: &str,
    limit: Option<&Value>,
    threshold: usize,
    excluded: impl IntoIterator<Item = String>,
    fixed: bool,
) -> (String, Vec<String>) {
    if query.trim().is_empty() {
        return (r#"{"error": "query is required", "hint": "Pass a short natural-language description."}"#.into(), Vec::new());
    }
    let limit = catalogue::normalize_max_results(limit, threshold);
    let excluded: HashSet<_> = excluded.into_iter().collect();
    let matches = catalogue::search_catalogue(tools, query, limit, &excluded);
    let related = catalogue::related_family_tools(tools, &matches, &excluded);
    let text = catalogue::render_matches(&matches, None, &related, fixed);
    (text, matches.iter().map(|tool| tool.name.clone()).collect())
}
/// Compact inventory of the reachable tools selected by category.
pub fn list(
    tools: &[AiTool],
    category: &str,
    excluded: impl IntoIterator<Item = String>,
) -> String {
    catalogue::render_list_payload(tools, category, &excluded.into_iter().collect())
}
