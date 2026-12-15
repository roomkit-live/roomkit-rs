//! Shared speech-to-speech sessions for conference bots (RFC §12.10.12).
use crate::{RealtimeVoiceChannel, RealtimeVoiceChannelOptions, RealtimeVoiceProvider};
use bytes::Bytes;
use roomkit::{
    ChannelError,
    conference::{BotSession, ConferenceHost, ConferenceModel},
    model::{ChannelBinding, ChannelId, Metadata, ParticipantId, RoomContext, RoomEvent},
    turns::TurnWiring,
    voice::{VoiceBackend, VoiceFuture, VoiceSession},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};

/// How a conference tool waits for its result.
#[derive(Clone, Copy, Debug, Default)]
pub struct ConferenceToolBoundOptions {
    /// The tool owns its waiting period, for example when asking a human.
    pub waits: bool,
}

/// Configuration for one model session per conference.
/// Attach with `ConferenceChannelOptions::realtime` or `ConferenceChannel::plug_realtime`.
#[derive(Clone)]
pub struct ConferenceRealtimeConfig {
    /// Model that receives a mono mix of all subscribed input tracks.
    pub provider: Arc<dyn RealtimeVoiceProvider>,
    /// Instructions for the shared model.
    pub system_prompt: Option<String>,
    /// Voice identifier.
    pub voice: Option<String>,
    /// Tool declarations passed to the provider.
    pub tools: Option<Vec<serde_json::Value>>,
    /// Handler for tools other than the human input handler's own.
    pub tool_handler: Option<roomkit_ai::ToolHandler>,
    /// Sampling temperature.
    pub temperature: Option<f64>,
    /// Provider input rate in Hz.
    pub input_sample_rate: u32,
    /// Bot output rate in Hz.
    pub output_sample_rate: u32,
    /// Enable provider turn detection. Only participant lanes can interrupt playback.
    pub server_vad: bool,
    /// Model-specific settings.
    pub provider_config: Option<Metadata>,
    /// Base tool policy. No participant role can be inferred from the mix.
    pub tool_policy: Option<roomkit_ai::ToolPolicy>,
    /// Default call deadline, or no deadline.
    pub tool_timeout_seconds: Option<Duration>,
    /// Per-tool overrides, including explicit unbounded calls.
    pub tool_timeouts: BTreeMap<String, Option<Duration>>,
    /// Resolve calls that wait for human input.
    pub human_input_handler: Option<roomkit_ai::HumanInputToolHandler>,
}
impl std::fmt::Debug for ConferenceRealtimeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConferenceRealtimeConfig")
            .field("provider", &self.provider.name())
            .finish_non_exhaustive()
    }
}
impl ConferenceRealtimeConfig {
    /// Use 24 kHz PCM in both directions and a ten-second tool deadline.
    pub fn new(provider: Arc<dyn RealtimeVoiceProvider>) -> Self {
        Self {
            provider,
            system_prompt: None,
            voice: None,
            tools: None,
            tool_handler: None,
            temperature: None,
            input_sample_rate: 24_000,
            output_sample_rate: 24_000,
            server_vad: true,
            provider_config: None,
            tool_policy: None,
            tool_timeout_seconds: Some(Duration::from_secs(10)),
            tool_timeouts: BTreeMap::new(),
            human_input_handler: None,
        }
    }
    /// Waiting tools use their own deadline unless named explicitly.
    pub fn tool_bound(&self, name: &str, options: ConferenceToolBoundOptions) -> Option<Duration> {
        self.tool_timeouts
            .get(name)
            .copied()
            .unwrap_or(if options.waits {
                None
            } else {
                self.tool_timeout_seconds
            })
    }
}

pub(crate) struct Settings {
    pub(crate) close_provider: bool,
    pub(crate) close_failed: std::sync::atomic::AtomicBool,
    pub(crate) server_vad: bool,
    pub(crate) provider_config: Option<Metadata>,
}
impl ConferenceModel for ConferenceRealtimeConfig {
    fn attach(
        &self,
        id: ChannelId,
        transport: Arc<dyn VoiceBackend>,
        close_providers: bool,
    ) -> Result<Arc<dyn ConferenceHost>, ChannelError> {
        if self.input_sample_rate == 0 || self.output_sample_rate == 0 {
            return Err("conference sample rates must be positive".into());
        }
        let options = RealtimeVoiceChannelOptions {
            system_prompt: self.system_prompt.clone(),
            voice: self.voice.clone(),
            tools: self.tools.clone(),
            human_input_handler: self.human_input_handler.clone(),
            tool_policy: self.tool_policy.clone(),
            tool_handler: self.tool_handler.clone(),
            tool_timeout_seconds: self.tool_timeout_seconds,
            tool_timeouts: Some(self.tool_timeouts.clone()),
            temperature: self.temperature,
            input_sample_rate: self.input_sample_rate,
            output_sample_rate: self.output_sample_rate,
            owns_transport: false,
            tool_search: Some(false),
            tool_recovery: false,
            ..Default::default()
        };
        let settings = Settings {
            close_provider: close_providers,
            close_failed: std::sync::atomic::AtomicBool::new(false),
            server_vad: self.server_vad,
            provider_config: self.provider_config.clone(),
        };
        let channel = RealtimeVoiceChannel::build(
            id,
            Arc::clone(&self.provider),
            transport,
            options,
            Some(settings),
            None,
        )?;
        Ok(Arc::new(channel))
    }
}
impl ConferenceHost for RealtimeVoiceChannel {
    fn wire(&self, wiring: TurnWiring) -> Result<(), roomkit::RoomKitError> {
        wiring.wire(self)
    }
    fn name(&self) -> &str {
        self.0.provider.name()
    }
    fn input_rate(&self) -> u32 {
        crate::mock::lock(&self.0.options).input_sample_rate
    }
    fn output_rate(&self) -> u32 {
        crate::mock::lock(&self.0.options).output_sample_rate
    }
    fn connect<'a>(&'a self, bot: &'a BotSession) -> VoiceFuture<'a, Arc<VoiceSession>> {
        Box::pin(async move {
            let metadata =
                Metadata::from_iter([("bot_session_id".into(), serde_json::json!(bot.id))]);
            self.0
                .start(
                    bot.room_id.clone(),
                    ParticipantId::new(&bot.identity)?,
                    Arc::new(()).into(),
                    metadata,
                    None,
                )
                .await
        })
    }
    fn send_audio<'a>(&'a self, session: &'a VoiceSession, data: Bytes) -> VoiceFuture<'a> {
        self.0.provider.send_audio(session, data)
    }
    fn interrupt<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let Some(entry) = self.0.entry(session) {
                let mut ending = entry.ending.subscribe();
                if *ending.borrow() {
                    return Ok(());
                }
                self.0.interrupt_conference(&entry);
                // A slow provider cut can outlive the local stop. Cancel it
                // before disconnect releases this connection.
                tokio::select! {
                    biased;
                    _ = ending.changed() => {},
                    result = async {
                        let _connection = entry.connection.lock().await;
                        self.0.provider.interrupt(session).await
                    } => result?,
                }
            }
            Ok(())
        })
    }
    fn broadcast(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> VoiceFuture<'_> {
        Box::pin(async move {
            self.inject_broadcast(&event, &binding, &context).await;
            Ok(())
        })
    }
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            if let Some(entry) = self.0.entry(session) {
                self.0.end(&entry).await;
                if entry
                    .disconnect_failed
                    .load(std::sync::atomic::Ordering::Acquire)
                {
                    return Err("conference model disconnect failed".into());
                }
            }
            Ok(())
        })
    }
    fn drain<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.drain_media(session).await;
            Ok(())
        })
    }
    fn shutdown(&self) -> VoiceFuture<'_> {
        Box::pin(async move {
            self.0.shutdown().await;
            if self
                .0
                .conference
                .as_ref()
                .is_some_and(|c| c.close_failed.load(std::sync::atomic::Ordering::Acquire))
            {
                return Err("conference model close failed".into());
            }
            Ok(())
        })
    }
}
