//! The delegate tool belongs to its channel. A strategy's tools belong to one room.
use crate::{RealtimeVoiceChannel, channel::Inner, lifecycle::Entry, mock::lock, search};
use roomkit::{
    ConversationStore, RoomKitError, model::RoomId, tasks::DelegateHandler, turns::wire::OwnerTool,
};
pub use roomkit_ai::tasks::SetupDelegationOptions as SetupRealtimeDelegationOptions;
use roomkit_ai::{ToolHandler, owner_tool_result};
use serde_json::{Value, json};
use std::collections::HashSet;

const DELEGATE: &str = "delegate_task";

/// Declare and serve `delegate_task` in each of this channel's sessions (RFC §23.4).
///
/// # Errors
/// Refuses a repeated setup, a colliding tool name or an invalid target list.
pub fn setup_realtime_delegation<S: ConversationStore>(
    channel: &RealtimeVoiceChannel,
    handler: &DelegateHandler<S>,
    options: SetupRealtimeDelegationOptions,
) -> Result<(), RoomKitError> {
    let inner = &channel.0;
    // Pipeline installation and configure hold this same guard until they publish their names.
    let pipeline = lock(&inner.pipeline);
    let mut delegates = lock(&inner.delegates);
    if delegates
        .iter()
        .any(|d| search::name(&d.definition) == Some(DELEGATE))
        || pipeline.as_ref().is_some_and(|p| p.serves(DELEGATE))
    {
        return Err(RoomKitError::Runtime(format!(
            "setup_realtime_delegation() already called for channel '{}'",
            inner.id
        )));
    }
    let tool = options
        .tool
        .map(|t| json!({"name":t.name,"description":t.description,"parameters":t.parameters}));
    let prepared = handler.voice_delegate(inner.id.clone(), tool)?;
    let name = search::name(&prepared.definition).unwrap_or(DELEGATE);
    inner.check_voice_name(name, pipeline.as_deref())?;
    if let Some(clash) = inner.room_clash(name) {
        return Err(inner.collision(name, &clash));
    }
    if let Some(slot) = delegates
        .iter_mut()
        .find(|d| search::name(&d.definition) == Some(name))
    {
        if slot.owner != prepared.owner {
            return Err(inner.collision(name, "served by the channel"));
        }
        *slot = prepared;
    } else {
        delegates.push(prepared);
    }
    Ok(())
}

impl Inner {
    pub(crate) fn collision(&self, name: &str, cause: &str) -> RoomKitError {
        RoomKitError::ToolNameCollision(format!(
            "Tool '{name}' is already {cause} on channel '{}': rename one of them (RFC §21.1)",
            self.id
        ))
    }

    pub(crate) fn check_voice_name(
        &self,
        name: &str,
        pipeline: Option<&crate::pipeline::Pipeline>,
    ) -> Result<(), RoomKitError> {
        let options = lock(&self.options);
        let local = options
            .tools
            .iter()
            .flatten()
            .any(|t| search::name(t) == Some(name))
            || search::reserved(
                name,
                options.tool_search != Some(false),
                !self.provider.supports_mid_session_reconfigure(),
                self.skills.is_some(),
            )
            || self.human.as_ref().is_some_and(|h| h.serves(name))
            || self
                .backend
                .as_ref()
                .is_some_and(|b| b.served_names().contains(name));
        if local {
            return Err(self.collision(name, "one of the channel's own tools"));
        }
        if pipeline.is_some_and(|p| p.serves(name)) {
            return Err(self.collision(name, "served by the channel"));
        }
        Ok(())
    }

    fn room_clash(&self, name: &str) -> Option<String> {
        lock(&self.wiring)
            .as_ref()?
            .voice_tool_clash(&self.id, name)
    }
    pub(crate) fn strategy_clash(&self, name: &str) -> Option<String> {
        if lock(&self.delegates)
            .iter()
            .any(|d| search::name(&d.definition) == Some(name))
        {
            return Some("served by the channel".to_owned());
        }
        self.room_clash(name)
    }
    fn room_tools(&self, room: &RoomId) -> Vec<OwnerTool> {
        lock(&self.wiring)
            .as_ref()
            .map(|w| w.voice_owner_tools(&self.id, room))
            .unwrap_or_default()
    }

    pub(crate) fn add_strategy_tools(
        &self,
        entry: &Entry,
        tools: &mut Vec<Value>,
        always: &mut HashSet<String>,
    ) {
        let global: Vec<_> = lock(&self.delegates)
            .iter()
            .map(|d| d.definition.clone())
            .collect();
        let room = self.room_tools(&entry.session.room_id);
        for declaration in global.into_iter().chain(room.into_iter().map(|r| r.tool)) {
            let Some(name) = search::name(&declaration) else {
                continue;
            };
            always.insert(name.to_owned());
            tools.retain(|tool| search::name(tool) != Some(name));
            tools.push(declaration);
        }
    }

    pub(crate) fn strategy_tool(&self, room: &RoomId, name: &str) -> Option<(ToolHandler, bool)> {
        if let Some(delegate) = lock(&self.delegates)
            .iter()
            .find(|d| search::name(&d.definition) == Some(name))
            .cloned()
        {
            let handler = ToolHandler::new(move |_, args| {
                let answer = (delegate.serve)(args);
                async move { owner_tool_result(answer.await) }
            });
            return Some((handler, true));
        }
        let wiring = lock(&self.wiring).clone()?;
        let entry = wiring
            .voice_owner_tools(&self.id, room)
            .into_iter()
            .find(|e| search::name(&e.tool) == Some(name))?;
        Some((
            ToolHandler::new(move |name, args| {
                let wiring = wiring.clone();
                async move { owner_tool_result(wiring.serve_voice_tool(name, args).await) }
            }),
            entry.waits_by_design,
        ))
    }
}
