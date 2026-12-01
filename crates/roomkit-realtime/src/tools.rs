//! Validation shared by constructor, per-session and replacement declarations.
use roomkit::ChannelError;
use roomkit::model::ChannelId;
use serde_json::Value;
use std::collections::HashSet;

fn names(tools: Option<&[Value]>) -> impl Iterator<Item = &str> {
    tools
        .into_iter()
        .flatten()
        .filter_map(|tool| tool.get("name")?.as_str())
}

pub(crate) fn validate(channel: &ChannelId, tools: Option<&[Value]>) -> Result<(), ChannelError> {
    for name in names(tools) {
        if !roomkit_ai::some_vendor_accepts_tool_name(name) {
            return Err(format!(
                "Tool {name:?} given to channel {channel} is accepted by no provider (RFC §6.7)"
            )
            .into());
        }
    }
    Ok(())
}

pub(crate) fn validate_defaults(
    channel: &ChannelId,
    tools: Option<&[Value]>,
) -> Result<(), ChannelError> {
    validate(channel, tools)?;
    let mut seen = HashSet::new();
    for name in names(tools) {
        if !seen.insert(name) {
            return Err(
                format!("Tool {name:?} is given twice to channel {channel} (RFC §21.1)").into(),
            );
        }
    }
    Ok(())
}
