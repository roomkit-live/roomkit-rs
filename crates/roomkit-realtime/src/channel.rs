use roomkit::model::{
    ChannelCapabilities, ChannelCategory, ChannelId, ChannelMediaType, ChannelType, InboundMessage,
    Metadata, ParticipantId, RoomContext, RoomEvent, RoomId,
};
use roomkit::turns::TurnWiring;
use roomkit::voice::{VoiceBackend, VoiceSession};
use roomkit::{Channel, ChannelError, RoomKitError};
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

use crate::RealtimeVoiceProvider;
use crate::lifecycle::Entry;
use crate::mock::lock;

/// Settings shared by this channel's sessions (RFC §12.4).
#[derive(Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent flags match the realtime channel's public configuration"
)]
pub struct RealtimeVoiceChannelOptions {
    /// Opt in to recording the two audio directions in the room (RFC §12.11).
    pub recording: Option<roomkit::recorder::ChannelRecordingConfig>,
    /// Whether closing the channel also closes the transport; true by default.
    pub owns_transport: bool,
    /// Application backend owned by the channel for integrator-side delegations.
    pub reasoning_backend: Option<Arc<dyn crate::ReasoningBackend>>,
    /// Bound on one integrator delegation, including role lookup and tool execution.
    pub reasoning_timeout_s: std::time::Duration,
    /// Default system instructions.
    pub system_prompt: Option<String>,
    /// MCP server instructions, keyed by their host-assigned labels in display order.
    pub server_instructions: Vec<(String, Option<String>)>,
    /// The handler for this channel's tools that require a person's answer.
    pub human_input_handler: Option<roomkit_ai::HumanInputToolHandler>,
    /// Default voice identifier.
    pub voice: Option<String>,
    /// Default tool declarations.
    pub tools: Option<Vec<serde_json::Value>>,
    /// Policy controlling the tools available to the session participant.
    pub tool_policy: Option<roomkit_ai::ToolPolicy>,
    /// Skills whose instructions and tools can be activated in a session.
    pub skills: Option<Arc<roomkit_ai::SkillRegistry>>,
    /// Host executor for scripts bundled with local skills.
    pub script_executor: Option<Arc<dyn roomkit_ai::ScriptExecutor>>,
    /// How to deliver skill instructions. Defaults to the provider's reconfiguration capability.
    pub skill_delivery_mode: Option<crate::SkillDeliveryMode>,
    /// Force Tool Search on or off. None activates it for a large catalogue.
    pub tool_search: Option<bool>,
    /// Number of deferrable tools above which automatic search activates.
    pub tool_search_threshold: usize,
    /// Tool names that stay visible when the rest of the catalogue is hidden.
    pub tool_search_pinned: Vec<String>,
    /// Application handler for the tools declared by this channel.
    pub tool_handler: Option<roomkit_ai::ToolHandler>,
    /// Mute the transport's microphone while at least one provider tool call runs.
    pub mute_on_tool_call: bool,
    /// Maximum length of model-facing tool results, in Unicode characters.
    pub tool_result_max_length: usize,
    /// Recognize tool calls spoken in a final assistant transcript.
    pub tool_recovery: bool,
    /// Time allowed for an application handler. None leaves it unbounded.
    pub tool_timeout_seconds: Option<std::time::Duration>,
    /// Per-tool overrides. An explicit None removes the default time limit.
    pub tool_timeouts: Option<BTreeMap<String, Option<std::time::Duration>>>,
    /// Admission of local calls within each session (RFC §12.4).
    pub tool_concurrency: BTreeMap<String, roomkit_ai::ToolConcurrency>,
    /// Served writers and the outstanding reads they invalidate (RFC §12.4).
    pub tool_invalidation: BTreeMap<String, HashSet<String>>,
    /// Default temperature.
    pub temperature: Option<f64>,
    /// Optional shared audio stages for capture and playback (RFC §12.4).
    /// A local VAD controls half-duplex turns. In full duplex it only observes speech.
    pub pipeline: Option<roomkit::voice::pipeline::AudioPipelineConfig>,
    /// Default client PCM rate when the transport supplies no negotiated rate.
    pub transport_sample_rate: Option<u32>,
    /// Store final transcripts in the room history.
    pub emit_transcription_events: bool,
    /// When the channel ends a session by itself: after a silence, or a longest
    /// duration (RFC §12.2). By default, never.
    pub session_ending: Option<roomkit::voice::SessionEnding>,
    /// Input PCM sample rate in Hz.
    pub input_sample_rate: u32,
    /// Output PCM sample rate in Hz.
    pub output_sample_rate: u32,
}

impl std::fmt::Debug for RealtimeVoiceChannelOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RealtimeVoiceChannelOptions")
            .field("reasoning_timeout_s", &self.reasoning_timeout_s)
            .field("has_reasoning_backend", &self.reasoning_backend.is_some())
            .field("owns_transport", &self.owns_transport)
            .field("system_prompt", &self.system_prompt)
            .field("voice", &self.voice)
            .field("tools", &self.tools)
            .field("tool_policy", &self.tool_policy)
            .field("skills", &self.skills)
            .field("skill_delivery_mode", &self.skill_delivery_mode)
            .field("tool_search", &self.tool_search)
            .field("tool_search_threshold", &self.tool_search_threshold)
            .field("tool_search_pinned", &self.tool_search_pinned)
            .field("tool_handler", &self.tool_handler)
            .field("mute_on_tool_call", &self.mute_on_tool_call)
            .field("tool_recovery", &self.tool_recovery)
            .field("tool_result_max_length", &self.tool_result_max_length)
            .field("tool_timeout_seconds", &self.tool_timeout_seconds)
            .field("tool_timeouts", &self.tool_timeouts)
            .field("tool_concurrency", &self.tool_concurrency)
            .field("tool_invalidation", &self.tool_invalidation)
            .field("temperature", &self.temperature)
            .field("pipeline", &self.pipeline)
            .field("transport_sample_rate", &self.transport_sample_rate)
            .field("emit_transcription_events", &self.emit_transcription_events)
            .field("input_sample_rate", &self.input_sample_rate)
            .field("output_sample_rate", &self.output_sample_rate)
            .field("has_script_executor", &self.script_executor.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for RealtimeVoiceChannelOptions {
    fn default() -> Self {
        Self {
            owns_transport: true,
            recording: None,
            reasoning_backend: None,
            reasoning_timeout_s: std::time::Duration::from_secs(120),
            system_prompt: None,
            server_instructions: Vec::new(),
            human_input_handler: None,
            voice: None,
            tools: None,
            tool_handler: None,
            tool_policy: None,
            skills: None,
            script_executor: None,
            skill_delivery_mode: None,
            tool_search: None,
            tool_search_threshold: 20,
            tool_search_pinned: Vec::new(),
            mute_on_tool_call: false,
            tool_result_max_length: 16384,
            tool_recovery: true,
            tool_timeout_seconds: Some(std::time::Duration::from_secs(10)),
            tool_timeouts: None,
            tool_concurrency: BTreeMap::new(),
            tool_invalidation: BTreeMap::new(),
            temperature: None,
            pipeline: None,
            transport_sample_rate: None,
            emit_transcription_events: true,
            session_ending: None,
            input_sample_rate: 16_000,
            output_sample_rate: 24_000,
        }
    }
}

/// Optional arguments to a session start (RFC §12.4).
#[derive(Clone, Debug, Default)]
pub struct StartSessionOptions {
    /// Session-specific settings.
    pub metadata: Metadata,
    /// The organization the caller represents.
    pub organization_id: Option<String>,
}

#[derive(Default)]
pub(crate) struct Sessions {
    pub(crate) closing: bool,
    pub(crate) entries: Vec<Arc<Entry>>,
    pub(crate) late_calls: std::collections::HashMap<String, std::sync::Weak<Entry>>,
}

pub(crate) struct Inner {
    traces: roomkit::ChannelTraces,
    pub(crate) video: Option<crate::av::Video>,
    pub(crate) conference: Option<crate::conference::Settings>,
    pub(crate) server_instructions: roomkit_ai::ServerInstructions,
    pub(crate) human: Option<crate::human::HumanTools>,
    pub(crate) delegates: Mutex<Vec<roomkit::voice::tools::VoiceDelegate>>,
    pub(crate) audio: Option<crate::flows::Processing>,
    pub(crate) pipeline: Mutex<Option<Arc<crate::pipeline::Pipeline>>>,
    pub(crate) id: ChannelId,
    pub(crate) provider: Arc<dyn RealtimeVoiceProvider>,
    pub(crate) backend: Option<Arc<dyn crate::ReasoningBackend>>,
    pub(crate) skills: Option<crate::skills::Support>,
    pub(crate) transport: Arc<dyn VoiceBackend>,
    pub(crate) options: Mutex<RealtimeVoiceChannelOptions>,
    pub(crate) schedule: roomkit_ai::execution::ToolSchedule,
    pub(crate) spared: Mutex<Vec<std::sync::Weak<crate::calls::Execution>>>,
    pub(crate) sessions: Mutex<Sessions>,
    pub(crate) wiring: Mutex<Option<TurnWiring>>,
    pub(crate) unsubscribe: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    pub(crate) closed: tokio::sync::watch::Sender<bool>,
}

/// A room channel hosting independent realtime voice sessions (RFC §12.4).
#[derive(Clone)]
pub struct RealtimeVoiceChannel(pub(crate) Arc<Inner>);

impl std::fmt::Debug for RealtimeVoiceChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RealtimeVoiceChannel")
            .field("channel_id", &self.0.id)
            .finish_non_exhaustive()
    }
}

impl RealtimeVoiceChannel {
    /// Construct a channel with its provider and transport.
    ///
    /// # Errors
    /// Returns an error for unsupported or duplicate host tool names or invalid audio stages.
    pub fn new(
        channel_id: ChannelId,
        provider: Arc<dyn RealtimeVoiceProvider>,
        transport: Arc<dyn VoiceBackend>,
        options: RealtimeVoiceChannelOptions,
    ) -> Result<Self, ChannelError> {
        Self::build(channel_id, provider, transport, options, None, None)
    }
    pub(crate) fn build(
        channel_id: ChannelId,
        provider: Arc<dyn RealtimeVoiceProvider>,
        transport: Arc<dyn VoiceBackend>,
        options: RealtimeVoiceChannelOptions,
        conference: Option<crate::conference::Settings>,
        video: Option<crate::av::Video>,
    ) -> Result<Self, ChannelError> {
        crate::tools::validate_defaults(&channel_id, options.tools.as_deref())?;
        crate::tools::validate_bounds(&options)?;
        let backend = options
            .reasoning_backend
            .clone()
            .filter(|_| provider.supports_integrator_delegation());
        crate::tools::validate_backend_names(
            &channel_id,
            options.tools.as_deref(),
            backend.as_deref(),
        )?;
        let skills = crate::skills::Support::new(&options, provider.as_ref())?;
        let human = crate::human::HumanTools::new(
            &options,
            &channel_id,
            provider.as_ref(),
            backend.as_deref(),
            skills.is_some(),
        )?;
        if conference.is_some()
            && options.tool_handler.is_none()
            && crate::tools::names(options.tools.as_deref())
                .any(|n| !human.as_ref().is_some_and(|h| h.serves(n)))
        {
            return Err("conference tools require a tool handler".into());
        }
        crate::tools::validate_host_names(
            &channel_id,
            options.tools.as_deref(),
            options.tool_search,
            !provider.supports_mid_session_reconfigure(),
            skills.is_some(),
            human.as_ref(),
        )?;
        let mut instructions = roomkit_ai::ServerInstructions::default();
        for (label, text) in &options.server_instructions {
            instructions.add(label, text.as_deref())?;
        }
        let inner = Arc::new(Inner {
            traces: roomkit::ChannelTraces::default(),
            conference,
            video,
            server_instructions: instructions,
            human,
            audio: crate::flows::Processing::configured(&options, transport.as_ref())?,
            pipeline: Mutex::default(),
            delegates: Mutex::default(),
            backend,
            skills,
            id: channel_id,
            provider,
            transport,
            schedule: roomkit_ai::execution::ToolSchedule {
                concurrency: options.tool_concurrency.clone(),
                invalidation: options.tool_invalidation.clone(),
                ..Default::default()
            },
            options: Mutex::new(options),
            spared: Mutex::default(),
            sessions: Mutex::default(),
            wiring: Mutex::default(),
            unsubscribe: Mutex::default(),
            closed: tokio::sync::watch::Sender::new(false),
        });
        inner.warn_unavailable_tools();
        inner.subscribe_calls();
        let weak = Arc::downgrade(&inner);
        inner
            .provider
            .on_error(Arc::new(move |session, code, message| {
                if let Some(inner) = weak.upgrade() {
                    inner.provider_error(&session, code, message);
                }
            }));
        let weak = Arc::downgrade(&inner);
        *lock(&inner.unsubscribe) =
            inner
                .transport
                .on_client_disconnected(Arc::new(move |session| {
                    if let Some(inner) = weak.upgrade() {
                        inner.client_disconnected(&session);
                    }
                }));
        inner.subscribe_flows();
        Ok(Self(inner))
    }

    /// Connect a participant (RFC §12.4). Organization scope is enforced before either connection opens.
    ///
    /// # Errors
    /// A closed channel, an unreadable room or a failed handshake refuses the start.
    pub async fn start_session(
        &self,
        room_id: RoomId,
        participant_id: ParticipantId,
        connection: impl Into<crate::SessionConnection> + Send,
        options: StartSessionOptions,
    ) -> Result<Arc<VoiceSession>, ChannelError> {
        if lock(&self.0.sessions).closing {
            return Err(RoomKitError::KitClosed.into());
        }
        let wiring = lock(&self.0.wiring).clone();
        let mut admitted = None;
        if let Some(wiring) = wiring {
            let record = lock(&self.0.options)
                .recording
                .as_ref()
                .is_some_and(|c| c.audio);
            if record || self.0.audio.as_ref().is_some_and(|a| a.records) {
                admitted = wiring
                    .recording_identity(&room_id, options.organization_id.as_deref())
                    .await?;
            }
            wiring
                .admit_voice_session(
                    &room_id,
                    &participant_id,
                    &self.0.id,
                    options.organization_id.clone(),
                )
                .await?;
        } else if options.organization_id.is_some() {
            return Err(RoomKitError::RoomNotFound(room_id).into());
        }
        self.0
            .start(
                room_id,
                participant_id,
                connection.into(),
                options.metadata,
                admitted.as_ref(),
            )
            .await
    }

    /// Accept a connection handed to the channel by its host.
    ///
    /// # Errors
    /// Returns any error opening the provider or transport.
    pub async fn connect_session(
        &self,
        session: Arc<VoiceSession>,
        room_id: RoomId,
        _binding: &roomkit::model::ChannelBinding,
    ) -> Result<(), ChannelError> {
        let options = StartSessionOptions {
            metadata: lock(&session.metadata).clone(),
            ..Default::default()
        };
        let participant = session.participant_id.clone();
        self.start_session(room_id, participant, session, options)
            .await?;
        Ok(())
    }

    /// Bind the channel to the host kit. Registration does this automatically.
    pub fn set_framework<S: roomkit::ConversationStore>(&self, framework: &roomkit::RoomKit<S>) {
        self.set_turn_wiring(framework.turn_executor().wiring());
    }

    /// Provider used by this channel.
    pub fn provider(&self) -> Arc<dyn RealtimeVoiceProvider> {
        Arc::clone(&self.0.provider)
    }
    /// Transport used by this channel.
    pub fn transport(&self) -> Arc<dyn VoiceBackend> {
        Arc::clone(&self.0.transport)
    }
    /// The room of every published session.
    pub fn session_rooms(&self) -> BTreeMap<String, RoomId> {
        lock(&self.0.sessions)
            .entries
            .iter()
            .filter(|e| e.live())
            .map(|e| (e.session.id.clone(), e.session.room_id.clone()))
            .collect()
    }

    /// End a session, joining any disconnection already under way (RFC §12.4).
    pub async fn end_session(&self, session: &VoiceSession) {
        if let Some(entry) = self.0.entry(session) {
            self.0.end(&entry).await;
        }
    }

    /// Update the upstream configuration of an active session.
    ///
    /// # Errors
    /// The provider's reconfiguration failure is returned to the caller.
    pub async fn reconfigure_session(
        &self,
        session: &VoiceSession,
        options: &crate::ReconfigureSessionOptions,
    ) -> Result<(), ChannelError> {
        crate::tools::validate(&self.0.id, options.tools.as_deref())?;
        if let Some(entry) = self.0.entry(session) {
            self.0.reconfigure(&entry, options).await?;
        }
        Ok(())
    }

    /// A voice channel hosts its provider's model directly.
    pub fn realtime_model_plugged(&self) -> bool {
        true
    }

    /// Live sessions of this channel in a room, in their publication order.
    pub fn get_room_sessions(&self, room_id: &RoomId) -> Vec<Arc<VoiceSession>> {
        lock(&self.0.sessions)
            .entries
            .iter()
            .filter(|entry| entry.live() && entry.session.room_id == *room_id)
            .map(|entry| Arc::clone(&entry.session))
            .collect()
    }

    /// Release the sessions in a room after its host reports a disconnect.
    pub async fn disconnect_session(&self, _session: &VoiceSession, room_id: &RoomId) {
        for session in self.get_room_sessions(room_id) {
            self.end_session(&session).await;
        }
    }

    /// Close every session, the provider, and the transport owned by this channel.
    pub async fn close(&self) {
        self.0.shutdown().await;
    }
}

impl Channel for RealtimeVoiceChannel {
    async fn connect_session(
        &self,
        session: roomkit::model::InboundSession,
        room_id: RoomId,
        binding: roomkit::model::ChannelBinding,
    ) -> Result<(), ChannelError> {
        let call = session
            .downcast::<VoiceSession>()
            .ok_or("expected a realtime voice session")?;
        self.connect_session(call, room_id, &binding).await
    }

    async fn disconnect_session(
        &self,
        session: roomkit::model::InboundSession,
        room_id: RoomId,
    ) -> Result<(), ChannelError> {
        let call = session
            .downcast::<VoiceSession>()
            .ok_or("expected a realtime voice session")?;
        self.disconnect_session(&call, &room_id).await;
        Ok(())
    }
    fn human_input_handler(&self) -> Option<roomkit::human_input::HumanInputHandler> {
        Some(self.0.human.as_ref()?.handler.handler().clone())
    }
    fn human_input_registered(&self, registration: u64) {
        if let Some(human) = &self.0.human {
            human.registered(registration);
        }
    }

    fn realtime_model_host(&self) -> Option<&dyn roomkit::RealtimeModelHost> {
        Some(self)
    }
    fn channel_traces(&self) -> Option<&roomkit::ChannelTraces> {
        Some(&self.0.traces)
    }
    fn sync_trace_emitter(&self) {
        self.0
            .transport
            .set_trace_emitter(self.0.traces.emitter(self.channel_id()));
    }
    fn resolve_trace_room(&self, session_id: Option<&str>) -> Option<RoomId> {
        self.session_rooms().remove(session_id?)
    }
    fn channel_id(&self) -> ChannelId {
        self.0.id.clone()
    }
    fn channel_type(&self) -> ChannelType {
        self.0.channel_type()
    }
    fn category(&self) -> ChannelCategory {
        ChannelCategory::Transport
    }
    fn capabilities(&self) -> ChannelCapabilities {
        let mut media_types = BTreeSet::from([ChannelMediaType::Audio, ChannelMediaType::Text]);
        if self.0.video.is_some() {
            media_types.insert(ChannelMediaType::Video);
        }
        ChannelCapabilities {
            media_types,
            supports_video: self.0.video.is_some(),
            supports_audio: true,
            custom: Metadata::from_iter([
                ("realtime".into(), json!(true)),
                ("server_vad".into(), json!(true)),
            ]),
            ..Default::default()
        }
    }
    fn info(&self) -> Metadata {
        let mut info = Metadata::new();
        if let Some(video) = &self.0.video {
            info = video.channel.info();
            info.shift_remove("backend");
        }
        info.insert("provider".into(), json!(self.0.provider.name()));
        info.insert("transport".into(), json!(self.0.transport.name()));
        let options = lock(&self.0.options);
        info.insert(
            "system_prompt".into(),
            json!(options.system_prompt.is_some()),
        );
        info.insert("voice".into(), json!(options.voice));
        info
    }
    fn update_binding(
        &self,
        room_id: &RoomId,
        binding: &roomkit::model::ChannelBinding,
    ) -> Result<(), ChannelError> {
        for entry in &lock(&self.0.sessions).entries {
            if &entry.session.room_id == room_id {
                entry.flows.update_binding(binding);
            }
        }
        if let Some(video) = &self.0.video {
            video.channel.update_binding(room_id, binding)?;
        }
        Ok(())
    }
    fn provider_name(&self) -> Option<String> {
        Some(self.0.transport.name().to_owned())
    }
    fn set_turn_wiring(&self, wiring: TurnWiring) {
        if let Some(video) = &self.0.video {
            video.channel.set_turn_wiring(wiring.clone());
        }
        *lock(&self.0.wiring) = Some(wiring);
    }
    fn turn_wiring(&self) -> Option<TurnWiring> {
        lock(&self.0.wiring).clone()
    }
    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        let mut source = roomkit::model::EventSource::new(self.channel_id(), self.channel_type());
        source.participant_id = ParticipantId::new(message.sender_id).ok();
        source.provider = self.provider_name();
        std::future::ready(Ok(RoomEvent::new(context.room.id, source, message.content)))
    }
    async fn on_event(
        &self,
        event: RoomEvent,
        binding: roomkit::model::ChannelBinding,
        context: RoomContext,
    ) -> Result<roomkit::model::ChannelOutput, ChannelError> {
        self.inject_broadcast(&event, &binding, &context).await;
        Ok(roomkit::model::ChannelOutput::empty())
    }

    fn deliver(
        &self,
        _event: RoomEvent,
        _binding: roomkit::model::ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<roomkit::model::ChannelOutput, ChannelError>> + Send {
        std::future::ready(Ok(roomkit::model::ChannelOutput::empty()))
    }
    async fn close(&self) {
        Self::close(self).await;
    }
}
