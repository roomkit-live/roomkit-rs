//! Connect the pipeline's existing routing and handoff logic to live model sessions.
use super::{
    ConversationPipeline, ConversationRouter, HandoffHandler, HandoffHandlerOptions, StrategyAgent,
    get_conversation_state,
};
use super::{agents::HeldAgent, conversation_pipeline::InstallOptions};
use crate::kit::GetRoomOptions;
use crate::model::{ChannelId, RoomId};
use crate::voice::orchestration::{ActiveVoiceAgent, SessionAgent, VoicePipeline, VoiceStage};
use crate::{ConversationStore, RealtimeModelHost, RoomKit, RoomKitError};
use std::{collections::HashMap, sync::Arc};

pub(super) fn session_agent<S: ConversationStore>(
    kit: &RoomKit<S>,
    agent: &StrategyAgent,
) -> Result<Arc<dyn SessionAgent>, RoomKitError> {
    let channel = agent
        .live()
        .map(|live| Arc::clone(&live.channel))
        .or_else(|| kit.inner.channel(agent.channel_id()));
    channel.and_then(|ch| ch.session_agent()).ok_or_else(|| RoomKitError::Value(format!(
        "A realtime voice session runs each agent's own prompt: give the pipeline or the handoff handler the agents themselves, not ids the kit holds by declaration nor other intelligence channels ({})", agent.channel_id())))
}

impl ConversationPipeline {
    fn voice_stages<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        agents: &[StrategyAgent],
        held: &[HeldAgent],
    ) -> Result<Vec<(ChannelId, VoiceStage)>, RoomKitError> {
        let mut stages = Vec::with_capacity(agents.len());
        for agent in agents {
            let profile = session_agent(kit, agent)?;
            let id = agent.channel_id();
            stages.push((
                id.clone(),
                VoiceStage {
                    agent: profile,
                    handoff: self.voice_handoff_definition(id, held),
                },
            ));
        }
        Ok(stages)
    }

    pub(super) fn install_realtime<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        agents: &[StrategyAgent],
        held: &[HeldAgent],
        options: InstallOptions,
        host: &dyn RealtimeModelHost,
        channel: std::sync::Weak<dyn crate::channel::DynChannel>,
    ) -> Result<(ConversationRouter, HandoffHandler<S>), RoomKitError> {
        let stages = self.voice_stages(kit, agents, held)?;
        let default = self
            .default_agent_id()
            .or_else(|| agents.first().map(|a| a.channel_id().clone()));
        let router = self.to_router();
        let handler = HandoffHandler::new(
            kit,
            router.clone(),
            HandoffHandlerOptions {
                event_channel_id: options.voice_channel_id.clone(),
                known_agents: Some(stages.iter().map(|(id, _)| id.to_string()).collect()),
                agent_aliases: options.agent_aliases,
                phase_map: Some(self.get_phase_map()),
                allowed_transitions: Some(self.get_allowed_transitions()),
                ..Default::default()
            },
        );
        handler.keep_agents(agents, held)?;
        let introductions = options
            .greet_on_handoff
            .then(|| Introductions {
                prompt: options.greeting_prompt.filter(|s| !s.is_empty()),
                roles: held
                    .iter()
                    .filter_map(|a| Some((a.channel_id.clone(), a.role.clone()?)))
                    .collect(),
            })
            .map(Arc::new);
        let publish = host
            .prepare_pipeline(handler.voice_pipeline(stages, default, introductions))
            .map_err(|err| RoomKitError::Value(err.to_string()))?;
        kit.register_strategy_agents(agents)?;
        kit.install_router_hook(&router, options.hook_priority)?;
        handler.use_session_handoff(channel);
        publish();
        Ok((router, handler))
    }
}

struct Introductions {
    prompt: Option<String>,
    roles: HashMap<ChannelId, String>,
}
impl Introductions {
    fn cue(&self, id: &ChannelId, language: Option<&str>) -> String {
        let text = self.prompt.clone().unwrap_or_else(|| match self.roles.get(id).filter(|role| !role.is_empty()) {
            Some(role) => format!("Handoff complete. You are now the {role}. Your previous identity in this conversation no longer applies — introduce yourself in your new role."),
            None => "Handoff complete. You are now the active agent. Please introduce yourself briefly to the caller.".into(),
        });
        language.filter(|lang| !lang.is_empty()).map_or_else(
            || text.clone(),
            |lang| format!("[Respond in {lang}] {text}"),
        )
    }
}

impl<S: ConversationStore> HandoffHandler<S> {
    async fn active_voice_agent(
        &self,
        room_id: &RoomId,
        default: Option<ChannelId>,
        introductions: Option<&Introductions>,
    ) -> Result<Option<ActiveVoiceAgent>, RoomKitError> {
        let room = self
            .kit()?
            .get_room(room_id, GetRoomOptions::default())
            .await?;
        let Some(id) = get_conversation_state(&room)?.active_agent_id.or(default) else {
            return Ok(None);
        };
        let language = self.get_room_language(&room, Some(&id))?;
        let greeting = introductions.map(|cues| cues.cue(&id, language.as_deref()));
        Ok(Some(ActiveVoiceAgent {
            id,
            language,
            greeting,
        }))
    }
    fn voice_pipeline(
        &self,
        stages: Vec<(ChannelId, VoiceStage)>,
        default: Option<ChannelId>,
        introductions: Option<Arc<Introductions>>,
    ) -> VoicePipeline {
        let (reader, server) = (self.clone(), self.clone());
        let fallback = default.clone();
        let cues = introductions.clone();
        VoicePipeline {
            stages,
            active: Arc::new(move |room| {
                let (reader, default, cues) = (reader.clone(), default.clone(), cues.clone());
                Box::pin(async move {
                    Ok(reader
                        .active_voice_agent(&room, default, cues.as_deref())
                        .await?)
                })
            }),
            handoff: Arc::new(move |room, args| {
                let (server, default, introductions) =
                    (server.clone(), fallback.clone(), introductions.clone());
                Box::pin(async move {
                    let agent = server
                        .active_voice_agent(&room, default, None)
                        .await?
                        .ok_or("No active agent for this session")?;
                    let mut result = server.handle(&room, &agent.id, args).await?;
                    if result.accepted
                        && let Some(cues) = introductions
                        && let Some(target) = result.new_agent_id.as_deref()
                    {
                        let target = ChannelId::new(target)?;
                        let room = server
                            .kit()?
                            .get_room(&room, GetRoomOptions::default())
                            .await?;
                        let language = server.get_room_language(&room, Some(&target))?;
                        result.message = cues.cue(&target, language.as_deref());
                    }
                    Ok(serde_json::to_string(&result)?)
                })
            }),
        }
    }
}
