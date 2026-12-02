//! Per-room stages and per-session tool ownership of a conversation pipeline.
use crate::{
    RealtimeVoiceChannel, ReconfigureOptions, channel::Inner, lifecycle::Entry, mock::lock, search,
};
use roomkit::{
    ChannelError,
    model::{ChannelId, RoomId},
    voice::orchestration::{
        ActiveVoiceAgent, ReadVoiceAgent, SessionAgent, VoiceHandoff, VoicePipeline, VoiceStage,
    },
};
use roomkit_ai::{ToolError, ToolHandler, ToolResult, VoiceAgent};
use std::{
    any::Any,
    collections::{HashMap, HashSet},
    sync::Arc,
};

mod declarations;
use declarations::{Declarations, unserved_cause};

pub(crate) const HANDOFF: &str = "handoff_conversation";

pub(crate) struct Pipeline {
    active: ReadVoiceAgent,
    handoff: VoiceHandoff,
    stages: HashMap<ChannelId, Stage>,
    declarations: Declarations,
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
        let (stages, declarations) = Self::stage_tools(wiring.stages, &inner.id, channel_serves)?;
        drop(defaults);
        for name in declarations.names() {
            if let Some(clash) = inner.strategy_clash(name) {
                return Err(inner.collision(name, &clash).into());
            }
        }
        Ok(Self {
            active: wiring.active,
            handoff: wiring.handoff,
            stages,
            declarations,
        })
    }

    fn stage_tools(
        given: Vec<(ChannelId, VoiceStage)>,
        channel: &ChannelId,
        channel_serves: impl Fn(&str) -> bool,
    ) -> Result<(HashMap<ChannelId, Stage>, Declarations), ChannelError> {
        let mut stages = HashMap::new();
        let mut declarations = Declarations::default();
        let mut causes = Vec::new();
        for (id, stage) in given {
            let profile: Arc<dyn Any + Send + Sync> = stage.agent;
            let agent = profile
                .downcast::<VoiceAgent>()
                .map_err(|_| "Unsupported agent tool interface")?;
            causes.extend(
                agent
                    .unserved
                    .iter()
                    .map(|feature| unserved_cause(&id, feature, channel)),
            );
            for tool in &agent.tools {
                let name = tool.get().name;
                if channel_serves(&name) {
                    tracing::warn!(agent = %id, channel = %channel, tool = %name, "the channel already carries this agent tool");
                } else if name != HANDOFF {
                    declarations.agent_tool(name, tool.clone());
                }
            }
            declarations.handoff(stage.handoff.clone());
            stages.insert(
                id,
                Stage {
                    agent,
                    handoff: stage.handoff,
                },
            );
        }
        if !causes.is_empty() {
            return Err(causes.join(" ").into());
        }
        Ok((stages, declarations))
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
            if self.declarations.serves(&tool.name)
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
        self.declarations.serves(name)
    }

    pub(crate) fn admits_declaration(&self, tool: &serde_json::Value) -> bool {
        self.declarations.admits(tool)
    }

    pub(crate) fn parameters(&self, name: &str) -> Option<serde_json::Value> {
        self.declarations.parameters(name)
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
        if self.declarations.serves(name) && agent.tools.iter().any(|t| t.get().name == name) {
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
