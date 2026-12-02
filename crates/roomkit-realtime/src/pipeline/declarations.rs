//! The declarations that may represent a tool served by the pipeline.
use super::HANDOFF;
use roomkit::model::ChannelId;
use roomkit_ai::AiToolHandle;
use serde_json::Value;
use std::collections::HashMap;

pub(super) struct Declarations {
    handoffs: Vec<Value>,
    agents: HashMap<String, Vec<AiToolHandle>>,
}

impl Default for Declarations {
    fn default() -> Self {
        Self {
            handoffs: vec![roomkit::orchestration::handoff_tool_definition(&[])],
            agents: HashMap::new(),
        }
    }
}

impl Declarations {
    pub(super) fn handoff(&mut self, definition: Value) {
        self.handoffs.push(definition);
    }
    pub(super) fn agent_tool(&mut self, name: String, tool: AiToolHandle) {
        self.agents.entry(name).or_default().push(tool);
    }
    pub(super) fn names(&self) -> impl Iterator<Item = &str> {
        std::iter::once(HANDOFF).chain(self.agents.keys().map(String::as_str))
    }
    pub(super) fn serves(&self, name: &str) -> bool {
        name == HANDOFF || self.agents.contains_key(name)
    }
    pub(super) fn parameters(&self, name: &str) -> Option<Value> {
        if name == HANDOFF {
            return self.handoffs.first()?.get("parameters").cloned();
        }
        Some(self.agents.get(name)?.first()?.get().parameters)
    }
    pub(super) fn admits(&self, tool: &Value) -> bool {
        let Some(name) = crate::search::name(tool) else {
            return true;
        };
        let description = tool
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let empty = Value::Object(serde_json::Map::new());
        let parameters = tool
            .get("parameters")
            .filter(|v| !v.is_null())
            .unwrap_or(&empty);
        if name == HANDOFF {
            return self.handoffs.iter().any(|d| {
                d.get("description").and_then(Value::as_str) == Some(description)
                    && d.get("parameters") == Some(parameters)
            });
        }
        self.agents.get(name).is_none_or(|tools| {
            tools.iter().any(|handle| {
                let definition = handle.get();
                definition.name == name
                    && definition.description == description
                    && &definition.parameters == parameters
            })
        })
    }
}

pub(super) fn unserved_cause(id: &ChannelId, feature: &str, channel: &ChannelId) -> String {
    let (what, short, option) = match feature {
        "skills" => (feature, "skills", Some("skills")),
        "a human-input handler" => (feature, "human-input tools", Some("human_input_handler")),
        "MCP server instructions" => (feature, feature, Some("server_instructions")),
        "a sandbox" => (feature, "sandbox commands", None),
        "an external tool handler" => (feature, "external tools", None),
        "tool sources" => ("a tool source", feature, None),
        _ => (feature, feature, None),
    };
    let advice = option.map_or_else(
        || format!("a realtime session never serves an agent's {short}"),
        |key| {
            format!("RealtimeVoiceChannel('{channel}', {key}=...) serves {short} in its sessions")
        },
    );
    format!(
        "Agent '{id}' carries {what}, which a realtime pipeline on channel '{channel}' does not serve for it (RFC §19.5): {advice}."
    )
}
