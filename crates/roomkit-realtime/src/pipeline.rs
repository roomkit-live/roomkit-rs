//! Per-room stages and per-session tool ownership of a conversation pipeline.
use crate::{
    RealtimeVoiceChannel, ReconfigureOptions, channel::Inner, lifecycle::Entry, mock::lock, search,
};
use roomkit::{
    ChannelError,
    model::{ChannelId, RoomId},
    voice::orchestration::{
        ActiveVoiceAgent, ReadVoiceAgent, SessionAgent, VoiceHandoff, VoicePipeline,
    },
};
use roomkit_ai::{ToolError, ToolHandler, ToolResult, VoiceAgent};
use std::{
    any::Any,
    collections::{HashMap, HashSet},
    sync::Arc,
};

pub(crate) const HANDOFF: &str = "handoff_conversation";

pub(crate) struct Pipeline {
    active: ReadVoiceAgent,
    handoff: VoiceHandoff,
    stages: HashMap<ChannelId, Stage>,
    served: HashSet<String>,
}

struct Stage {
    agent: Arc<VoiceAgent>,
    handoff: serde_json::Value,
}

struct StageSettings {
    config: ReconfigureOptions,
    agent: Arc<VoiceAgent>,
    greeting: Option<String>,
}
impl Pipeline {
    pub(crate) fn new(inner: &Inner, wiring: VoicePipeline) -> Result<Self, ChannelError> {
        let defaults = lock(&inner.options);
        let carried: HashSet<_> = defaults
            .tools
            .iter()
            .flatten()
            .filter_map(search::name)
            .collect();
        let backend = inner
            .backend
            .as_ref()
            .map(|b| b.served_names())
            .unwrap_or_default();
        let channel_serves = |name: &str| {
            carried.contains(name)
                || backend.contains(name)
                || inner.human.as_ref().is_some_and(|h| h.serves(name))
                || search::reserved(
                    name,
                    defaults.tool_search != Some(false),
                    !inner.provider.supports_mid_session_reconfigure(),
                    inner.skills.is_some(),
                )
        };
        if channel_serves(HANDOFF) {
            return Err(format!(
                "Tool '{HANDOFF}' is already served on channel '{}'",
                inner.id
            )
            .into());
        }
        let mut stages = HashMap::new();
        let mut served = HashSet::new();
        for (id, stage) in wiring.stages {
            let profile: Arc<dyn Any + Send + Sync> = stage.agent;
            let agent = profile
                .downcast::<VoiceAgent>()
                .map_err(|_| "Unsupported agent tool interface")?;
            if !agent.unserved.is_empty() {
                return Err(format!("Agent '{id}' carries {} that a realtime pipeline on channel '{}' cannot serve for it", agent.unserved.join(", "), inner.id).into());
            }
            served.extend(
                agent
                    .tools
                    .iter()
                    .map(|tool| tool.get().name)
                    .filter(|name| name != HANDOFF && !channel_serves(name)),
            );
            stages.insert(
                id,
                Stage {
                    agent,
                    handoff: stage.handoff,
                },
            );
        }
        Ok(Self {
            active: wiring.active,
            handoff: wiring.handoff,
            stages,
            served,
        })
    }

    async fn current_stage(
        &self,
        room: &RoomId,
    ) -> Result<Option<(&Stage, ActiveVoiceAgent)>, ChannelError> {
        let Some(active) = (self.active)(room.clone()).await? else {
            return Ok(None);
        };
        Ok(self.stages.get(&active.id).map(|stage| (stage, active)))
    }

    async fn configuration(
        &self,
        inner: &Inner,
        room: &RoomId,
    ) -> Result<Option<StageSettings>, ChannelError> {
        let Some((stage, active)) = self.current_stage(room).await? else {
            return Ok(None);
        };
        let agent = Arc::clone(&stage.agent);
        let settings = lock(&inner.options);
        let mut tools = settings.tools.clone().unwrap_or_default();
        for tool in agent.tools.iter().map(roomkit_ai::AiToolHandle::get) {
            if self.served.contains(&tool.name)
                && !tools.iter().any(|t| search::name(t) == Some(&tool.name))
            {
                tools.push(serde_json::to_value(tool)?);
            }
        }
        tools.push(stage.handoff.clone());
        let system_prompt = agent
            .prompt(active.language.as_deref())
            .or_else(|| settings.system_prompt.clone());
        Ok(Some(StageSettings {
            config: ReconfigureOptions {
                system_prompt,
                voice: agent.voice(),
                tools: Some(tools),
                ..Default::default()
            },
            agent,
            greeting: active.greeting,
        }))
    }

    pub(crate) fn serves(&self, name: &str) -> bool {
        name == HANDOFF || self.served.contains(name)
    }

    fn handler(
        &self,
        room: &RoomId,
        agent: Option<&VoiceAgent>,
        name: &str,
    ) -> Option<ToolHandler> {
        if name == HANDOFF {
            let handoff = Arc::clone(&self.handoff);
            let room = room.clone();
            return Some(ToolHandler::new(move |_, args| {
                let result = handoff(room.clone(), args);
                async move {
                    result
                        .await
                        .map(ToolResult::Text)
                        .map_err(|e| ToolError::Failed(e.to_string()))
                }
            }));
        }
        let agent = agent?;
        if self.served.contains(name) && agent.tools.iter().any(|t| t.get().name == name) {
            agent.handler()
        } else {
            None
        }
    }
}

impl Inner {
    pub(crate) async fn pipeline_settings(
        &self,
        entry: &Entry,
    ) -> Result<Option<ReconfigureOptions>, ChannelError> {
        let pipeline = lock(&self.pipeline).clone();
        let Some(pipeline) = pipeline else {
            return Ok(None);
        };
        let Some(stage) = pipeline.configuration(self, &entry.session.room_id).await? else {
            return Ok(None);
        };
        *lock(&entry.agent) = Some(stage.agent);
        Ok(Some(stage.config))
    }

    pub(crate) async fn call_agent(
        &self,
        entry: &Entry,
        name: &str,
    ) -> Result<(Option<Arc<VoiceAgent>>, Option<ToolHandler>), ChannelError> {
        let pipeline = lock(&self.pipeline).clone();
        let Some(pipeline) = pipeline else {
            return Ok((None, None));
        };
        let room = &entry.session.room_id;
        let agent = pipeline
            .current_stage(room)
            .await?
            .map(|(stage, _)| Arc::clone(&stage.agent));
        let handler = pipeline.handler(room, agent.as_deref(), name);
        lock(&entry.agent).clone_from(&agent);
        Ok((agent, handler))
    }
}

impl RealtimeVoiceChannel {
    pub(crate) async fn refresh_stage(&self, room: &RoomId) -> Result<(), ChannelError> {
        let pipeline = lock(&self.0.pipeline).clone();
        let Some(pipeline) = pipeline else {
            return Ok(());
        };
        let Some(stage) = pipeline.configuration(&self.0, room).await? else {
            return Ok(());
        };
        let sessions = self.get_room_sessions(room);
        for session in &sessions {
            if let Some(entry) = self.0.entry(session) {
                *lock(&entry.agent) = Some(Arc::clone(&stage.agent));
            }
        }
        for session in sessions {
            self.reconfigure_session(&session, &stage.config).await?;
            if let Some(cue) = &stage.greeting {
                let options = crate::SessionInjectTextOptions {
                    role: "system".into(),
                    chain_depth: roomkit_ai::current_tool_chain_depth(),
                    ..Default::default()
                };
                self.inject_text(&session, cue, &options).await?;
            }
        }
        Ok(())
    }
}
