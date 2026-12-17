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
                        "after_gate",
                        "delay_ms",
                        "action",
                        "in_task",
                        "reconnect",
                        "result",
                        "returns_parts",
                        "delegate",
                        "declines",
                        "fails",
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

/// Preserve the channel default when absent and allow a scenario to explicitly remove a bound.
pub(super) fn execution_options(
    config: &Value,
) -> Result<super::RealtimeVoiceChannelOptions, Unreadable> {
    let mut options = super::RealtimeVoiceChannelOptions {
        tool_concurrency: config
            .get("tool_concurrency")
            .map(crate::agents::tool_concurrency)
            .transpose()?
            .unwrap_or_default(),
        tool_invalidation: optional(config, "tool_invalidation")?.unwrap_or_default(),
        ..Default::default()
    };
    if let Some(bound) = config.get("tool_timeout_ms") {
        options.tool_timeout_seconds = crate::agents::milliseconds(bound, "tool_timeout_ms")?;
    }
    if let Some(bounds) = config.get("tool_timeouts_ms").filter(|v| !v.is_null()) {
        let bounds = bounds
            .as_object()
            .ok_or("tool_timeouts_ms must be an object")?;
        options.tool_timeouts = Some(
            bounds
                .iter()
                .map(|(name, bound)| {
                    Ok((
                        name.clone(),
                        crate::agents::milliseconds(bound, "tool_timeouts_ms")?,
                    ))
                })
                .collect::<Result<_, String>>()?,
        );
    }
    Ok(options)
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

    pub(super) fn defaults(&self) -> Vec<Value> {
        self.definitions
            .iter()
            .filter(|(_, script)| script["declared"] != false)
            .map(|(name, _)| self.declaration(name))
            .collect()
    }

    pub(super) fn selected(&self, spec: &Value) -> Result<Option<Vec<Value>>, Unreadable> {
        Ok(optional::<Vec<String>>(spec, "tools")?
            .map(|names| names.iter().map(|name| self.declaration(name)).collect()))
    }

    pub(super) fn with_servers(
        &self,
        config: &Value,
        process: Option<&str>,
        servers: &[Arc<crate::mcp_servers::Server>],
    ) -> Result<(Vec<Value>, Option<ToolHandler>), String> {
        let entries = crate::mcp_servers::declared(servers)?;
        let (listed, source_handler) =
            roomkit_ai::extract_tools(entries).map_err(|e| e.to_string())?;
        let mut definitions = self.defaults();
        definitions.extend(listed.into_iter().map(|t| {
            json!({
                "name":t.name, "description":t.description, "parameters":t.parameters
            })
        }));
        if let Some(native) = optional::<Vec<Value>>(config, "native_tools")? {
            definitions.extend(native);
        }
        let mut handlers = crate::mcp_servers::handlers(servers)?;
        handlers.extend(source_handler);
        handlers.extend(self.handler(config, process));
        let handler = if handlers.len() > 1 {
            Some(roomkit_ai::compose_tool_handlers(handlers).map_err(|e| e.to_string())?)
        } else {
            handlers.pop()
        };
        Ok((definitions, handler))
    }

    pub(super) fn handler(&self, config: &Value, process: Option<&str>) -> Option<ToolHandler> {
        if config["tool_handler"] == false {
            return None;
        }
        let (defs, log, run) = (
            Arc::clone(&self.definitions),
            Arc::clone(&self.log),
            Weak::clone(&self.run),
        );
        let process = process.map(Arc::<str>::from);
        Some(ToolHandler::new(move |name, _| {
            let process = process.clone();
            let (script, log, run) = (defs.get(&name).cloned(), Arc::clone(&log), run.upgrade());
            async move {
                let script = script.ok_or_else(|| ToolError::Raised {
                    kind: "KeyError".into(),
                    message: name.clone(),
                })?;
                let mut completion = HandlerRun {
                    name: name.clone(),
                    log: Arc::clone(&log),
                    returned: false,
                };
                if let Some(run) = run {
                    if let Some(gate) = script["gate"].as_str() {
                        run.gates.hold(gate).await;
                    }
                    actions(&run, &script, process.as_deref()).await?;
                    if let Some(gate) = script["after_gate"].as_str() {
                        run.gates.hold(gate).await;
                    }
                    if let Some(ms) = script["delay_ms"].as_u64() {
                        tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                    }
                }
                if script["declines"] == true {
                    completion.returned = true;
                    lock(&log).push(json!({"name":name,"outcome":"declined"}));
                    return Err(ToolError::UnservedToolCall(name));
                }
                if let Some(error) = script["fails"].as_str() {
                    completion.returned = true;
                    lock(&log).push(json!({"name":name,"outcome":"failed"}));
                    return Err(ToolError::Raised {
                        kind: "RuntimeError".into(),
                        message: error.into(),
                    });
                }
                let mut record = json!({"name":name,"outcome":"returned"});
                if let Some(parts) = script.get("returns_parts").and_then(Value::as_array) {
                    // A text and its images (README, a tool's `returns_parts`).
                    completion.returned = true;
                    lock(&log).push(record);
                    return Ok(ToolResult::Parts(
                        parts.iter().map(crate::agents::returned_part).collect(),
                    ));
                }
                let result = if script["returns_context"] == true {
                    let mut ctx = crate::tool_context::read();
                    ctx["room_metadata"] =
                        json!(roomkit_ai::current_tool_room().map(|room| room.metadata.clone()));
                    record["context"] = ctx.clone();
                    ctx.to_string()
                } else {
                    script
                        .as_str()
                        .or_else(|| script["result"].as_str())
                        .unwrap_or_default()
                        .to_owned()
                };
                completion.returned = true;
                lock(&log).push(record);
                Ok(ToolResult::Text(result))
            }
        }))
    }
}

struct HandlerRun {
    name: String,
    log: Arc<Mutex<Vec<Value>>>,
    returned: bool,
}

impl Drop for HandlerRun {
    fn drop(&mut self) {
        if !self.returned {
            lock(&self.log).push(json!({"name":self.name,"outcome":"interrupted"}));
        }
    }
}

async fn actions(run: &Arc<Run>, script: &Value, process: Option<&str>) -> Result<(), ToolError> {
    if let Some(delegate) = script.get("delegate") {
        let room = roomkit_ai::current_tool_room_id()
            .ok_or_else(|| ToolError::Failed("missing room".into()))?;
        let agent = super::field(delegate, "agent_id").map_err(ToolError::Failed)?;
        let task = super::field::<String>(delegate, "task").map_err(ToolError::Failed)?;
        let notify = optional(delegate, "notify").map_err(ToolError::Failed)?;
        run.kit()
            .delegate(
                &room,
                &agent,
                task,
                roomkit::DelegateOptions {
                    notify,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| ToolError::Failed(e.to_string()))?;
        return Ok(());
    }
    let action = match (script["reconnect"].as_str(), script["action"].as_str()) {
        (None, None) => return Ok(()),
        (Some(_), _) => "reconnect",
        (_, Some(action)) => action,
    };
    let id = roomkit_ai::current_tool_call()
        .and_then(|call| call.channel_id)
        .ok_or_else(|| ToolError::Failed("tool has no channel".into()))?;
    let fixture = lock(&run.voice_channels)
        .get(&(process.map(str::to_owned), id.to_string()))
        .cloned()
        .ok_or_else(|| ToolError::Failed(format!("no fixture for {id}")))?;
    let session = fixture
        .session()
        .ok_or_else(|| ToolError::Failed("tool has no session".into()))?;
    let kit = run.process_kit(process).map_err(ToolError::Failed)?;
    let in_task = script["in_task"] == "awaited" || script["reconnect"] == "child";
    let action = action.to_owned();
    let work = async move {
        match action.as_str() {
            "end_session" => fixture.channel.end_session(&session).await,
            "close" => fixture.channel.close().await,
            "close_kit" => kit
                .close()
                .await
                .map_err(|e| ToolError::Failed(e.to_string()))?,
            "reconnect" => fixture
                .channel
                .reconfigure_session(
                    &session,
                    &roomkit_realtime::ReconfigureSessionOptions {
                        system_prompt: Some("Reconfigured".into()),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|e| ToolError::Failed(e.to_string()))?,
            _ => return Err(ToolError::Failed(format!("unknown action {action}"))),
        }
        Ok(())
    };
    if in_task {
        tokio::spawn(roomkit::keep_context(work))
            .await
            .map_err(|e| ToolError::Failed(e.to_string()))?
    } else {
        work.await
    }
}
