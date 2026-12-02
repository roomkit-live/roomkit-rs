//! A scripted application backend. Its observations come from the public request and tool API.
use super::{Run, Unreadable, lock};
use roomkit::{
    ChannelError,
    model::{ChannelId, Metadata},
};
use roomkit_realtime::{ReasoningBackend, ReasoningOutput, ReasoningRequest, ReasoningStream};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex, Weak},
};
use tokio::task::JoinHandle;

pub(super) struct Script {
    run: Weak<Run>,
    runs: Option<Vec<Vec<Value>>>,
    error: Option<String>,
    calls: Arc<Mutex<Vec<Value>>>,
    requests: Mutex<Vec<Value>>,
}

impl Script {
    pub(super) fn new(config: &Value, run: &Arc<Run>) -> Result<Self, Unreadable> {
        let runs = config
            .get("reasoning")
            .and_then(|reasoning| reasoning.get("runs"))
            .map(|runs| serde_json::from_value(runs.clone()).map_err(|e| e.to_string()))
            .transpose()?;
        Ok(Self {
            run: Arc::downgrade(run),
            runs,
            error: super::optional(config, "reasoning_error")?,
            calls: Arc::default(),
            requests: Mutex::default(),
        })
    }
    pub(super) fn configured(&self) -> bool {
        self.runs.is_some() || self.error.is_some()
    }
    pub(super) fn calls(&self) -> Vec<Value> {
        lock(&self.calls).clone()
    }
    pub(super) fn requests(&self) -> Vec<Value> {
        lock(&self.requests).clone()
    }
}

impl ReasoningBackend for Script {
    fn run(&self, request: ReasoningRequest) -> ReasoningStream<'_> {
        let mut requests = lock(&self.requests);
        let tools: serde_json::Map<_, _> = request
            .tools
            .iter()
            .enumerate()
            .filter_map(|(i, t)| Some((t["name"].as_str()?.to_owned(), json!(i))))
            .collect();
        let script = self
            .runs
            .as_ref()
            .and_then(|r| r.get(requests.len()).or(r.last()))
            .cloned()
            .unwrap_or_default();
        requests.push(json!({"delegation_id":request.delegation_id, "first":request.first,
            "session":{"room_id":request.session.room_id,"participant_id":request.session.participant_id},
            "tools":tools,"unavailable":request.unavailable,"participant_role":request.participant_role,"transcript":request.transcript}));
        let state = Steps {
            script: script.into(),
            request,
            calls: Arc::clone(&self.calls),
            run: Weak::clone(&self.run),
            tasks: HashMap::new(),
            error: self.error.clone(),
        };
        Box::pin(futures_util::stream::try_unfold(
            state,
            |mut state| async move {
                if let Some(error) = state.error.take() {
                    return Err(ChannelError::from(error));
                }
                while let Some(step) = state.script.pop_front() {
                    if let Some(output) = state.apply(step).await? {
                        return Ok(Some((output, state)));
                    }
                }
                Ok(None)
            },
        ))
    }
}

struct Steps {
    script: VecDeque<Value>,
    request: ReasoningRequest,
    calls: Arc<Mutex<Vec<Value>>>,
    run: Weak<Run>,
    tasks: HashMap<String, JoinHandle<Result<(), ChannelError>>>,
    error: Option<String>,
}

impl Steps {
    async fn apply(&mut self, step: Value) -> Result<Option<ReasoningOutput>, ChannelError> {
        if let Some(text) = step["say"].as_str() {
            return Ok(Some(ReasoningOutput {
                text: text.to_owned(),
                spoken: step["spoken"].as_bool().unwrap_or(true),
                is_final: step["final"].as_bool().unwrap_or(false),
            }));
        }
        let run = self.run.upgrade().ok_or("scenario ended")?;
        if let Some(name) = step["call"].as_str() {
            let call = record_call(
                self.request.clone(),
                Arc::clone(&self.calls),
                name.to_owned(),
                step.clone(),
            );
            if let Some(task) = step["task"].as_str() {
                self.tasks.insert(task.to_owned(), tokio::spawn(call));
            } else {
                call.await?;
            }
        } else if let Some(task) = step["join"].as_str() {
            self.tasks
                .remove(task)
                .ok_or("unknown backend task")?
                .await??;
        } else if let Some(gate) = step["wait_for"].as_str() {
            if !run.gates.wait_for(gate).await {
                return Err(format!("backend did not reach {gate}").into());
            }
        } else if let Some(gate) = step["gate"].as_str() {
            run.gates.hold(gate).await;
        } else if let Some(name) = step["report_refusal"].as_str() {
            let report = self
                .request
                .report_refusal
                .as_ref()
                .ok_or("missing refusal reporter")?;
            let call = roomkit_ai::ToolCallContext {
                tool_call_id: super::optional(&step, "model_id")?.unwrap_or_default(),
                ..roomkit_ai::ToolCallContext::default()
            };
            let options = roomkit_ai::ToolTurnContextOptions {
                call: Some(call),
                ..roomkit_ai::ToolTurnContextOptions::default()
            };
            roomkit_ai::tool_turn_context(
                options,
                report(
                    name.into(),
                    Metadata::new(),
                    "unavailable".into(),
                    roomkit_realtime::ReportRefusalOptions::default(),
                ),
            )
            .await??;
        } else if let Some(name) = step["report_call"].as_str() {
            let report = self
                .request
                .report_call
                .as_ref()
                .ok_or("missing provider reporter")?;
            let options = roomkit_realtime::ReportCallOptions {
                tool_call_id: super::optional(&step, "model_id")?,
                ..roomkit_realtime::ReportCallOptions::default()
            };
            report(name.into(), Metadata::new(), "found".into(), options).await?;
        } else if let Some(delegate) = step.get("delegate") {
            let agent = ChannelId::new(
                delegate["agent_id"]
                    .as_str()
                    .ok_or("missing delegate agent")?,
            )?;
            let task = delegate["task"]
                .as_str()
                .ok_or("missing delegated task")?
                .to_owned();
            run.kit()
                .delegate(
                    &self.request.session.room_id,
                    &agent,
                    task,
                    roomkit::DelegateOptions::default(),
                )
                .await?;
        } else {
            return Err(format!("unknown backend action {step}").into());
        }
        Ok(None)
    }
}

impl Drop for Steps {
    fn drop(&mut self) {
        for task in self.tasks.values() {
            task.abort();
        }
    }
}

async fn record_call(
    request: ReasoningRequest,
    calls: Arc<Mutex<Vec<Value>>>,
    name: String,
    step: Value,
) -> Result<(), ChannelError> {
    // A dropped tool future is observable as a cut, including a delegation's deadline.
    let index = {
        let mut calls = lock(&calls);
        let i = calls.len();
        calls.push(json!({"name":name,"cut":true}));
        i
    };
    let args: Metadata = super::optional(&step, "arguments")?.unwrap_or_default();
    let outcome = if step["via"] == "execute_tool" {
        json!({"name":name,"text":request.execute_tool.as_ref().ok_or("missing text executor")?(name.clone(),args).await?})
    } else {
        let result = request
            .execute_tool_call
            .as_ref()
            .ok_or("missing tool executor")?(name.clone(), args)
        .await?;
        json!({"name":name,"text":result.text,"is_error":result.is_error,"refused":result.refused})
    };
    lock(&calls)[index] = outcome;
    Ok(())
}
