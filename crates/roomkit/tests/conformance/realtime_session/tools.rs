//! Declarations and application handlers in scripted realtime scenarios.
use super::{Run, Unreadable, lock, optional};
use roomkit_ai::{ToolError, ToolHandler, ToolResult};
use serde_json::{Map, Value, json};
use std::sync::{Arc, Mutex, Weak};

pub(super) fn validate(config: &Value, path: &str, found: &mut Vec<String>) {
    if let Some(tools) = config.get("tools") {
        if let Some(tools) = tools.as_object() {
            for (name, script) in tools {
                crate::shape::members(
                    script,
                    &[
                        "gate",
                        "result",
                        "returns_context",
                        "parameters",
                        "declared",
                    ],
                    &format!("{path}.realtime.tools.{name}"),
                    found,
                );
            }
        } else {
            found.push(format!("{path}.realtime.tools: expected an object"));
        }
    }
}

pub(super) fn names(tools: Option<&[Value]>) -> Value {
    Value::Object(
        tools
            .into_iter()
            .flatten()
            .filter_map(|tool| tool["name"].as_str())
            .enumerate()
            .map(|(i, n)| (n.to_owned(), json!(i)))
            .collect(),
    )
}

pub(super) struct Scripts {
    definitions: Arc<Map<String, Value>>,
    pub(super) log: Arc<Mutex<Vec<Value>>>,
    run: Weak<Run>,
}

impl Scripts {
    pub(super) fn new(config: &Value, run: &Arc<Run>) -> Result<Self, Unreadable> {
        Ok(Self {
            definitions: Arc::new(optional(config, "tools")?.unwrap_or_default()),
            log: Arc::default(),
            run: Arc::downgrade(run),
        })
    }

    fn declaration(&self, name: &str) -> Value {
        let schema = self
            .definitions
            .get(name)
            .and_then(|tool| tool.get("parameters"))
            .cloned()
            .unwrap_or_else(|| json!({"type":"object","properties":{}}));
        json!({"name":name,"description":name,"parameters":schema})
    }

    pub(super) fn defaults(&self) -> Option<Vec<Value>> {
        Some(
            self.definitions
                .iter()
                .filter(|(_, s)| s["declared"] != false)
                .map(|(n, _)| self.declaration(n))
                .collect(),
        )
    }

    pub(super) fn selected(&self, spec: &Value) -> Result<Option<Vec<Value>>, Unreadable> {
        Ok(optional::<Vec<String>>(spec, "tools")?
            .map(|names| names.iter().map(|name| self.declaration(name)).collect()))
    }

    pub(super) fn handler(&self, config: &Value) -> Option<ToolHandler> {
        if config["tool_handler"] == false {
            return None;
        }
        let (defs, log, run) = (
            Arc::clone(&self.definitions),
            Arc::clone(&self.log),
            self.run.clone(),
        );
        Some(ToolHandler::new(move |name, _| {
            let (script, log, run) = (defs.get(&name).cloned(), Arc::clone(&log), run.upgrade());
            async move {
                let script = script.ok_or_else(|| ToolError::Raised {
                    kind: "KeyError".into(),
                    message: name.clone(),
                })?;
                if let (Some(gate), Some(run)) = (script["gate"].as_str(), run) {
                    run.gates.hold(gate).await;
                }
                let mut record = json!({"name":name,"outcome":"returned"});
                let result = if script["returns_context"] == true {
                    let mut ctx = crate::tool_context::read();
                    ctx["room_metadata"] =
                        json!(roomkit_ai::current_tool_room().map(|room| room.metadata.clone()));
                    record["context"] = ctx.clone();
                    ctx.to_string()
                } else {
                    script["result"].as_str().unwrap_or_default().to_owned()
                };
                lock(&log).push(record);
                Ok(ToolResult::Text(result))
            }
        }))
    }
}
