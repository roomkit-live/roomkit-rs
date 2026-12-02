//! Use the same scripted AI model and channel as the rest of the runner.
use super::{Run, lock};
use crate::agents::{self, Scripted, Unbuilt};
use roomkit_ai::{AiChannel, AiProvider};
use roomkit_realtime::{AgentReasoningBackend, AgentReasoningBackendOptions, ReasoningBackend};
use serde_json::Value;
use std::sync::Arc;

pub(super) fn backend(
    spec: &Value,
    run: &Arc<Run>,
    process: bool,
) -> Result<Arc<dyn ReasoningBackend>, Unbuilt> {
    let (agent, models) = agents::scripted_agent_with_skills(spec, run, process, None)?;
    let result = match agent {
        Scripted::Channel(a) => wrap(*a),
        Scripted::Agent(a) => wrap(a.channel().clone()),
        Scripted::RoutedChannel(a) => wrap(*a),
        Scripted::RoutedAgent(a) => wrap(a.channel().clone()),
    }?;
    lock(&run.models).extend(models);
    Ok(result)
}
fn wrap<P: AiProvider>(agent: AiChannel<P>) -> Result<Arc<dyn ReasoningBackend>, Unbuilt> {
    AgentReasoningBackend::new(agent, AgentReasoningBackendOptions::default())
        .map(|backend| -> Arc<dyn ReasoningBackend> { Arc::new(backend) })
        .map_err(|err| Unbuilt::Refused(err.to_string()))
}
