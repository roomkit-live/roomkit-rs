//! Conference admission, presence and media (RFC §12.10).
//!
//! Register the channel with [`crate::framework_aware`] so that it uses the
//! room's own roster and lock. The service carries media between the clients.
mod access;
mod backend;
mod binding;
mod detach;
pub(crate) use detach::{Teardowns, reservation_error, reservation_refusal};
mod bridge;
mod identity;
mod info;
mod lane;
mod media;
mod mixer;
mod model;
pub use model::{ConferenceHost, ConferenceModel};
mod metadata;
mod mock;
mod models;
pub use mock::*;
mod playback;
mod plug;
pub use playback::{ConferenceBargeIn, ConferenceInterruptionConfig, ConferenceInterruptionScope};
pub use plug::{PlugRealtimeOptions, PlugSttOptions};
mod presence;
mod recording;
pub use recording::{
    ConferenceRecordingConfig, ConferenceRecordingStarted, ConferenceRecordingStopped,
};
mod observations;
mod session;
mod shutdown;
mod signals;
mod tracks;
mod vision;
use crate::voice::{SttProvider, TtsProvider, pipeline::AudioPipelineConfig};
pub use lane::{ConferenceLane, ConferenceTranscription, UtteranceTiming};
use media::Media;

pub use access::MintAccessOptions;
pub use backend::{
    ActiveSpeakerCallback, BackendMintAccessOptions, BotSessionEndedCallback, ConferenceBackend,
    ConnectionQualityCallback, EnsureRoomOptions, ParticipantCallback, TrackAudioCallback,
    TrackCallback, TrackVideoCallback,
};
pub use models::{
    BotSession, ConferenceAccess, ConferenceCapability, ConferenceGrants, ConferenceParticipant,
    ConferenceTrack, ForBotOptions, TrackKind,
};

use crate::{
    Channel, ChannelError, ConversationStore, FrameworkAwareChannel, InMemoryStore, RoomKit,
    RoomKitError, WeakRoomKit, default_inbound_event,
    model::{
        ChannelBinding, ChannelCapabilities, ChannelId, ChannelMediaType, ChannelOutput,
        ChannelType, InboundMessage, Metadata, RoomContext, RoomEvent, RoomId,
    },
};
use std::{
    collections::BTreeMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
};
use tokio::sync::{RwLock, watch};

/// Conference settings (RFC §12.10.4).
#[derive(Clone)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "Independent admission, disclosure and ownership settings"
)]
pub struct ConferenceChannelOptions {
    /// Analyze inbound video on selected tracks.
    pub vision: Option<Arc<dyn crate::video::VisionProvider>>,
    /// Decode, resize, transform and filter before sampling.
    pub video_pipeline: Option<crate::video::VideoPipelineConfig>,
    /// Minimum sampling interval per publication, in milliseconds (default 2000).
    pub vision_interval_ms: f64,
    /// Camera and screen share by default.
    pub vision_kinds: Option<Vec<TrackKind>>,
    /// Concurrent vision requests per room (default 2).
    pub max_concurrent_analyses: usize,
    /// Permissions and timing for stopping bot speech.
    pub interruption: Option<ConferenceInterruptionConfig>,
    /// Share a realtime speech model across the room's input tracks.
    pub realtime: Option<Arc<dyn ConferenceModel>>,
    /// Transcribe each audio track independently.
    pub stt: Option<Arc<dyn SttProvider>>,
    /// Synthesize replies on the bot track.
    pub tts: Option<Arc<dyn TtsProvider>>,
    /// Processing stages for each subscribed audio track.
    pub pipeline: Option<AudioPipelineConfig>,
    /// Recording settings for all audio publications.
    pub recording: Option<ConferenceRecordingConfig>,
    /// One shared provider, with a separate handle per track.
    pub recorder: Option<Arc<dyn crate::recorder::MediaRecorder>>,
    /// Maximum queue length per input track and per recording writer.
    /// On overflow each queue drops its own oldest frame.
    pub max_queued_frames: usize,
    /// Also speak plain text events.
    pub speak_text_events: bool,
    /// Reserved ID, excluded from admission and participant notifications.
    pub bot_identity: String,
    /// Explicit rights alone do not cause a bot to join.
    pub bot_grants: Option<ConferenceGrants>,
    /// Rights for human participants unless a mint overrides them.
    pub default_grants: Option<ConferenceGrants>,
    /// Require backend support for client-to-client encryption.
    pub e2ee: bool,
    /// Ask the backend to shut down the room on detach.
    pub close_room_on_detach: bool,
    /// Whether the channel owns optional media providers. The backend always closes.
    pub close_providers: bool,
    /// Replace both backend and standard caller number keys. By default backend
    /// keys precede `phone_number`, `phoneNumber`, `caller_id`, `callerId`, `from_number`.
    pub identity_address_keys: Option<Vec<String>>,
    /// Opt into resolving client-supplied attributes when no assertion matches.
    pub identity_trusts_unasserted_metadata: bool,
}

impl Default for ConferenceChannelOptions {
    fn default() -> Self {
        Self {
            realtime: None,
            interruption: None,
            vision: None,
            video_pipeline: None,
            vision_interval_ms: 2_000.,
            vision_kinds: None,
            max_concurrent_analyses: 2,
            stt: None,
            tts: None,
            recording: None,
            recorder: None,
            pipeline: None,
            max_queued_frames: 100,
            speak_text_events: false,
            bot_identity: "roomkit".into(),
            bot_grants: None,
            default_grants: None,
            e2ee: false,
            close_room_on_detach: false,
            close_providers: true,
            identity_address_keys: None,
            identity_trusts_unasserted_metadata: false,
        }
    }
}

impl fmt::Debug for ConferenceChannelOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConferenceChannelOptions")
            .field("bot_identity", &self.bot_identity)
            .field("e2ee", &self.e2ee)
            .field("max_queued_frames", &self.max_queued_frames)
            .finish_non_exhaustive()
    }
}

struct Attachment {
    meeting: session::Meeting,
    // Dropping the last sender invalidates every outstanding authorization
    // for this binding, even if the room was reattached under the same ID.
    lifetime: watch::Sender<()>,
    work: watch::Sender<()>,
    unit: crate::tasks::Unit,
    attached_at: crate::model::Timestamp,
    collecting: bool,
    output_muted: bool,
}

struct State {
    leaving: BTreeMap<RoomId, BTreeMap<String, Option<&'static str>>>,
    media: Media,
    retiring_model: Option<tokio::sync::oneshot::Receiver<bool>>,
    rooms: BTreeMap<RoomId, Attachment>,
    closed: bool,
}

struct Inner<S> {
    traces: crate::ChannelTraces,
    id: ChannelId,
    backend: Arc<dyn ConferenceBackend>,
    options: ConferenceChannelOptions,
    kit: OnceLock<WeakRoomKit<S>>,
    state: Mutex<State>,
    changes: tokio::sync::Mutex<()>,
    shutdown: shutdown::Shutdown,
    roster: watch::Sender<()>,
    // A close cannot release the backend while a room operation is using it.
    operations: Arc<RwLock<()>>,
}

/// A bidirectional audio transport with external media routing (RFC §12.10.4).
pub struct ConferenceChannel<S = InMemoryStore>(Arc<Inner<S>>);

impl<S> Clone for ConferenceChannel<S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}
impl<S> fmt::Debug for ConferenceChannel<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConferenceChannel")
            .field("id", &self.0.id)
            .finish_non_exhaustive()
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    /// Build the admission and presence channel without starting a media session.
    ///
    /// # Errors
    /// An encrypted conference needs an encryption-capable service.
    pub fn new(
        channel_id: ChannelId,
        backend: Arc<dyn ConferenceBackend>,
        mut options: ConferenceChannelOptions,
    ) -> Result<Self, RoomKitError> {
        if options
            .interruption
            .as_ref()
            .is_some_and(|p| p.strategy == crate::voice::InterruptionStrategy::Semantic)
        {
            return Err(RoomKitError::Value(
                "semantic interruption requires a transcript before speech ends".into(),
            ));
        }
        let media = Media::new(&mut options)?;
        let realtime = options.realtime.take();
        if options.e2ee
            && backend.capabilities() & ConferenceCapability::E2EE == ConferenceCapability::NONE
        {
            return Err(RoomKitError::ConferenceCapability(
                "conference backend does not support E2EE".into(),
            ));
        }
        let channel = Self(Arc::new(Inner {
            traces: crate::ChannelTraces::default(),
            id: channel_id,
            backend,
            options,
            kit: OnceLock::new(),
            state: Mutex::new(State {
                leaving: BTreeMap::new(),
                media,
                retiring_model: None,
                rooms: BTreeMap::new(),
                closed: false,
            }),
            changes: tokio::sync::Mutex::new(()),
            shutdown: OnceLock::new(),
            roster: watch::Sender::new(()),
            operations: Arc::default(),
        }));
        if let Some(config) = realtime {
            let host = channel.build_model(config.as_ref())?;
            channel.state().media.model = Some(host);
        }
        channel
            .0
            .backend
            .on_participant_joined(channel.callback(true));
        channel
            .0
            .backend
            .on_participant_left(channel.callback(false));
        channel.listen();
        Ok(channel)
    }

    fn background(&self, work: impl Future<Output = ()> + Send + 'static) {
        let held = self.kit().ok().map(|kit| {
            kit.inner
                .tasks
                .track_unabortable(crate::tasks::Kind::Observer)
        });
        tokio::spawn(async move {
            let _held = held;
            work.await;
        });
    }
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn kit(&self) -> Result<RoomKit<S>, RoomKitError> {
        let kit = self
            .0
            .kit
            .get()
            .ok_or_else(|| {
                RoomKitError::Value("register the conference with framework_aware".into())
            })?
            .upgrade()
            .ok_or(RoomKitError::KitClosed)?;
        kit.inner.open()?;
        Ok(kit)
    }

    fn attachment(&self, room: &RoomId) -> Result<watch::Receiver<()>, RoomKitError> {
        self.state()
            .rooms
            .get(room)
            .map(|a| a.lifetime.subscribe())
            .ok_or_else(|| RoomKitError::RoomNotAttached(room.clone()))
    }
}

impl<S: ConversationStore> FrameworkAwareChannel<S> for ConferenceChannel<S> {
    fn set_framework(&self, framework: WeakRoomKit<S>) -> Result<(), RoomKitError> {
        self.0
            .kit
            .set(framework)
            .map_err(|_| RoomKitError::Value("conference already registered".into()))?;
        if let Some(host) = self.model() {
            host.wire(self.kit()?.inner.wiring())?;
        }
        Ok(())
    }
}

impl<S: ConversationStore> Channel for ConferenceChannel<S> {
    fn realtime_model_host(&self) -> Option<&dyn crate::RealtimeModelHost> {
        Some(self)
    }
    fn channel_traces(&self) -> Option<&crate::ChannelTraces> {
        Some(&self.0.traces)
    }
    fn channel_id(&self) -> ChannelId {
        self.0.id.clone()
    }
    fn channel_type(&self) -> ChannelType {
        ChannelType::CONFERENCE
    }
    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            media_types: [ChannelMediaType::Audio].into(),
            ..Default::default()
        }
    }
    fn sender_is_participant(&self) -> bool {
        true
    }
    fn provider_name(&self) -> Option<String> {
        Some(self.0.backend.name().to_owned())
    }
    fn info(&self) -> Metadata {
        self.disclosure()
    }

    fn update_binding(&self, room: &RoomId, binding: &ChannelBinding) -> Result<(), ChannelError> {
        if let Some(a) = self.state().rooms.get_mut(room) {
            let collect = !binding.muted && binding.access.writes();
            a.output_muted = binding.output_muted;
            if a.collecting == collect {
                return Ok(());
            }
            a.collecting = collect;
            // Before the first join there are no subscribed images to
            // discard. The pending publication rechecks access at admission.
            if !collect && a.meeting.bot.is_some() {
                a.meeting.video.clear();
            }
            let lifetime = a.lifetime.subscribe();
            let room = room.clone();
            let channel = self.clone();
            let work = a.work.subscribe();
            self.background(async move {
                let _work = work;
                if channel.reconcile(&room, &lifetime).await.is_err() {
                    tracing::warn!("conference subscriptions could not be refreshed");
                }
            });
        }
        Ok(())
    }

    async fn on_room_attached(
        &self,
        room: RoomId,
        binding: ChannelBinding,
    ) -> Result<(), ChannelError> {
        let lease = self.0.operations.read().await;
        let kit = self.kit()?;
        let previous = kit
            .inner
            .conference_teardowns
            .before_attach(&room, &self.0.id)
            .await?;
        if self.state().closed {
            return Err(RoomKitError::KitClosed.into());
        }
        self.0
            .backend
            .ensure_room(
                &room,
                EnsureRoomOptions {
                    e2ee: self.0.options.e2ee,
                    ..Default::default()
                },
            )
            .await?;
        if let Some(mut superseded) = previous {
            *superseded = true;
        }
        let mut state = self.state();
        if state.closed {
            return Err(RoomKitError::KitClosed.into());
        }
        state.rooms.insert(
            room.clone(),
            Attachment {
                meeting: session::Meeting::default(),
                lifetime: watch::Sender::new(()),
                work: watch::Sender::new(()),
                unit: crate::tasks::Unit::new(),
                attached_at: binding.attached_at,
                output_muted: binding.output_muted,
                collecting: !binding.muted && binding.access.writes(),
            },
        );
        drop(state);
        drop(lease);
        self.probe(&room);
        Ok(())
    }

    async fn on_room_detached(&self, room: RoomId) -> Result<(), ChannelError> {
        self.detach(room).await
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        std::future::ready(Ok(default_inbound_event(self, &message, &context)))
    }

    async fn deliver(
        &self,
        event: RoomEvent,
        binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        if self.realtime_model_plugged() {
            self.model_event(event, binding, context).await;
        } else {
            self.say_event(event).await?;
        }
        Ok(ChannelOutput::empty())
    }

    async fn close(&self) {
        if let Err(error) = Self::close(self).await {
            tracing::warn!(%error, "conference shutdown failed");
        }
    }

    async fn close_for_kit(&self) -> Result<(), ChannelError> {
        Self::close(self).await.map_err(Into::into)
    }
}
