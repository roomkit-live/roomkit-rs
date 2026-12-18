//! An in-memory conference service. No external media server is involved.
mod backend;
mod events;
mod faults;
mod media;
pub use events::{
    SimulateBotDisconnectedOptions, SimulateParticipantJoinedOptions, SimulateTrackPublishedOptions,
};
pub use faults::{ClearOptions, FailOptions, MockFaults};
pub use media::{FrameForOptions, MockDelivery, MockTrackFormat, MockUtterance};

use super::{
    BotSession, ConferenceCapability, ConferenceGrants, ConferenceParticipant, ConferenceTrack,
    backend::{
        ActiveSpeakerCallback, BackendMintAccessOptions, BotSessionEndedCallback,
        ConferenceBackend, ConnectionQualityCallback, EnsureRoomOptions, ParticipantCallback,
        TrackAudioCallback, TrackCallback, TrackVideoCallback,
    },
};
use crate::{
    ChannelError, RoomKitError,
    model::{Metadata, ParticipantId, RoomId},
    video::VideoFrame,
    voice::{AudioChunk, AudioFrame},
};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard},
};

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// One attempted operation. Failed attempts are included.
#[derive(Debug, Clone, Default)]
pub struct MockConferenceCall {
    /// Operation name.
    pub method: String,
    /// Arguments excluding media payloads.
    pub args: Metadata,
}
impl MockConferenceCall {
    /// An operation with no arguments.
    pub fn new(method: String) -> Self {
        Self {
            method,
            ..Default::default()
        }
    }
}
/// Optional features advertised by the mock service.
#[derive(Debug, Default, Clone, Copy)]
pub struct MockConferenceBackendOptions {
    /// Capabilities a caller can require.
    pub capabilities: ConferenceCapability,
}
type Attributes = HashMap<RoomId, HashMap<ParticipantId, BTreeMap<String, String>>>;
#[derive(Default)]
struct State {
    calls: Vec<MockConferenceCall>,
    rooms: HashMap<RoomId, EnsureRoomOptions>,
    participants: HashMap<RoomId, Vec<ConferenceParticipant>>,
    minted_attributes: Attributes,
    tracks: HashMap<String, ConferenceTrack>,
    track_formats: HashMap<String, MockTrackFormat>,
    subscriptions: HashSet<String>,
    published_audio: Vec<AudioChunk>,
    published_video: Vec<VideoFrame>,
    utterances: Vec<MockUtterance>,
    open: HashMap<String, usize>,
    bots: Vec<BotSession>,
    bot_grants: HashMap<String, ConferenceGrants>,
    playback_stops: Vec<String>,
    dropped_frames: Vec<String>,
    deliveries: Vec<MockDelivery>,
}
impl State {
    fn held(&self, bot: &BotSession) -> Result<(), ChannelError> {
        if self.bots.contains(bot) {
            Ok(())
        } else {
            Err(format!("bot session {} is not connected", bot.id).into())
        }
    }
    fn remove_bot(&mut self, bot: &BotSession) {
        self.bots.retain(|b| b != bot);
        self.open.remove(&bot.id);
    }
}
/// Test backend with selective delivery and controllable failures.
pub struct MockConferenceBackend {
    capabilities: ConferenceCapability,
    state: Mutex<State>,
    callbacks: events::Callbacks,
    /// Script failures and timing for calls and emissions.
    faults: MockFaults,
}
impl Default for MockConferenceBackend {
    fn default() -> Self {
        Self::new(MockConferenceBackendOptions::default())
    }
}
impl std::fmt::Debug for MockConferenceBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MockConferenceBackend")
            .field("capabilities", &self.capabilities)
            .finish_non_exhaustive()
    }
}
macro_rules! snapshots{
 ($($name:ident:$t:ty),* $(,)?)=>{$(
 #[doc=concat!("A snapshot of `",stringify!($name),"`.")]
 pub fn $name(&self)->$t{lock(&self.state).$name.clone()}
 )*};
}
impl MockConferenceBackend {
    /// Start with an empty roster and no active fault injections.
    pub fn new(options: MockConferenceBackendOptions) -> Self {
        Self {
            capabilities: options.capabilities,
            state: Mutex::default(),
            callbacks: events::Callbacks::default(),
            faults: MockFaults::conference(),
        }
    }
    /// Script failures and delays.
    pub fn faults(&self) -> &MockFaults {
        &self.faults
    }
    snapshots! {
    calls:Vec<MockConferenceCall>, rooms:HashMap<RoomId,EnsureRoomOptions>,
    participants:HashMap<RoomId,Vec<ConferenceParticipant>>,minted_attributes:Attributes,
    tracks:HashMap<String,ConferenceTrack>,track_formats:HashMap<String,MockTrackFormat>,
    subscriptions:HashSet<String>,published_audio:Vec<AudioChunk>,published_video:Vec<VideoFrame>,
    utterances:Vec<MockUtterance>,bots:Vec<BotSession>,bot_grants:HashMap<String,ConferenceGrants>,
    playback_stops:Vec<String>,dropped_frames:Vec<String>,deliveries:Vec<MockDelivery>,
    }
    /// Return the utterances published on one bot's track.
    pub fn utterances_for(&self, bot: &BotSession) -> Vec<MockUtterance> {
        lock(&self.state)
            .utterances
            .iter()
            .filter(|u| u.bot_id == bot.id)
            .cloned()
            .collect()
    }
    fn require(&self, cap: ConferenceCapability, operation: &str) -> Result<(), ChannelError> {
        if (self.capabilities & cap) == cap {
            Ok(())
        } else {
            Err(
                RoomKitError::ConferenceCapability(format!("mock does not support {operation}"))
                    .into(),
            )
        }
    }
    async fn enter(&self, method: &str, args: serde_json::Value) -> Result<(), ChannelError> {
        lock(&self.state).calls.push(MockConferenceCall {
            method: method.into(),
            args: args.as_object().cloned().unwrap_or_default(),
        });
        self.faults.apply(method).await
    }
}
