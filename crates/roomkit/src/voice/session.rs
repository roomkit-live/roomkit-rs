use super::SessionEndReason;
use super::channel::{SessionPlayback, output::OutputStream};
use crate::model::{ChannelId, Metadata, ParticipantId, RoomId, Timestamp};
use roomkit_core::ops::{Environment, SystemEnvironment};
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex, PoisonError};
use thiserror::Error;

/// The state of a participant's voice connection (RFC §12.2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VoiceSessionState {
    /// The provider or transport is connecting.
    #[default]
    Connecting,
    /// Both ends are ready.
    Active,
    /// The participant's session is paused.
    Paused,
    /// The connection has ended.
    Ended,
}

/// A participant cannot reopen an ended session (RFC §12.1).
#[derive(Debug, Error)]
#[error("Voice session {0} has ended")]
pub struct VoiceSessionEndedError(pub String);

/// Optional initial state of a voice session (RFC §12.2).
#[derive(Clone, Debug, Default)]
pub struct VoiceSessionOptions {
    /// Initial connection state.
    pub state: VoiceSessionState,
    /// Upstream session identifier, if known.
    pub provider_session_id: Option<String>,
    /// Creation time. An omitted value reads the system clock.
    pub created_at: Option<Timestamp>,
    /// Application and transport metadata.
    pub metadata: Metadata,
}
/// Settings fixed at admission and shared with the realtime crate. Neither
/// transport metadata nor a change of tools can override them.
#[derive(Debug)]
#[doc(hidden)]
pub struct RealtimeBinding {
    pub channel_type: crate::model::ChannelType,
    pub room: Option<crate::recorder::RoomKey>,
    pub server_vad: bool,
    pub input_sample_rate: u32,
    pub output_sample_rate: u32,
}

/// The session shared by a realtime channel, its transport and its provider (RFC §12.2).
#[derive(Debug)]
pub struct VoiceSession {
    /// Session identifier.
    pub id: String,
    /// Room at connection time. An incoming call may be admitted elsewhere.
    pub room_id: RoomId,
    admitted_room: Mutex<Option<RoomId>>,
    /// The participant on the connection.
    pub participant_id: ParticipantId,
    /// Transport channel at connection time. An incoming call may be
    /// admitted on the channel that owns its verified video track.
    pub channel_id: ChannelId,
    admitted_channel: std::sync::OnceLock<ChannelId>,
    /// The upstream service's identifier, once known.
    pub provider_session_id: Mutex<Option<String>>,
    /// The instant the session was created.
    pub created_at: Timestamp,
    /// Application and transport metadata of this session.
    pub metadata: Mutex<Metadata>,
    #[doc(hidden)]
    pub realtime: std::sync::OnceLock<RealtimeBinding>,
    pub(super) playback: SessionPlayback,
    pub(super) output: Mutex<Option<Arc<OutputStream>>>,
    state: Mutex<VoiceSessionState>,
    pub(super) readiness: tokio::sync::watch::Sender<VoiceSessionState>,
    pub(super) ready_transport: Mutex<Option<std::sync::Weak<dyn super::VoiceBackend>>>,
    last_usage: Mutex<Metadata>,
    end_reason: Mutex<Option<SessionEndReason>>,
    pub(super) span: Mutex<Option<crate::telemetry::OpenSpan>>,
}

fn snapshot<T: Clone>(value: &Mutex<T>) -> T {
    value.lock().unwrap_or_else(PoisonError::into_inner).clone()
}

impl Eq for VoiceSession {}

impl PartialEq for VoiceSession {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
            || (self.id == other.id
                && self.channel_id == other.channel_id
                && self.room_id == other.room_id
                && self.participant_id == other.participant_id
                && self.created_at == other.created_at
                && self.state() == other.state()
                && snapshot(&self.provider_session_id) == snapshot(&other.provider_session_id)
                && snapshot(&self.metadata) == snapshot(&other.metadata)
                && self.last_usage() == other.last_usage())
    }
}

impl VoiceSession {
    // The transport keeps its original handle. Room-scoped work uses its
    // binding snapshot so a late completion cannot target a later admission.
    pub(crate) fn routing_channel(&self) -> &ChannelId {
        self.admitted_channel.get().unwrap_or(&self.channel_id)
    }

    pub(super) fn admit_channel(&self, id: &ChannelId) -> Result<(), crate::ChannelError> {
        if self.admitted_channel.get_or_init(|| id.clone()) != id {
            return Err("voice session already admitted on another channel".into());
        }
        Ok(())
    }

    pub(crate) fn routing_room(&self) -> RoomId {
        snapshot(&self.admitted_room).unwrap_or_else(|| self.room_id.clone())
    }

    pub(super) fn accepts_room(&self, room: &RoomId) -> bool {
        snapshot(&self.admitted_room)
            .as_ref()
            .is_none_or(|id| id == room)
    }

    pub(super) fn admit_room(&self, room: &RoomId) -> Result<(), crate::ChannelError> {
        let mut admitted = self
            .admitted_room
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if admitted.get_or_insert_with(|| room.clone()) != room {
            return Err("voice session already admitted in another room".into());
        }
        Ok(())
    }

    pub(super) fn move_to(&self, room: &RoomId) {
        *self
            .admitted_room
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(room.clone());
    }

    pub(crate) fn realtime_channel_type(&self) -> crate::model::ChannelType {
        self.realtime
            .get()
            .map_or(crate::model::ChannelType::REALTIME_VOICE, |b| {
                b.channel_type.clone()
            })
    }

    /// Create a connecting session (RFC §12.2).
    pub fn new(
        id: String,
        room_id: RoomId,
        participant_id: ParticipantId,
        channel_id: ChannelId,
        options: VoiceSessionOptions,
    ) -> Self {
        Self {
            id,
            room_id,
            admitted_room: Mutex::default(),
            admitted_channel: std::sync::OnceLock::new(),
            participant_id,
            channel_id,
            created_at: options
                .created_at
                .unwrap_or_else(|| SystemEnvironment.now()),
            provider_session_id: Mutex::new(options.provider_session_id),
            metadata: Mutex::new(options.metadata),
            playback: SessionPlayback::default(),
            output: Mutex::default(),
            state: Mutex::new(options.state),
            readiness: tokio::sync::watch::channel(options.state).0,
            realtime: std::sync::OnceLock::new(),
            ready_transport: Mutex::default(),
            last_usage: Mutex::default(),
            end_reason: Mutex::default(),
            span: Mutex::default(),
        }
    }

    /// Snapshot of the last upstream usage record.
    pub fn last_usage(&self) -> Metadata {
        self.last_usage
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Replace this session's last provider report. An empty map ends the turn (§12.4.2).
    pub fn set_last_usage(&self, usage: Metadata) {
        *self
            .last_usage
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = usage;
    }

    /// Why the framework ended this session by itself. `None` while it is open, and
    /// when the participant, the transport or the application ended it (RFC §12.2).
    pub fn end_reason(&self) -> Option<SessionEndReason> {
        snapshot(&self.end_reason)
    }

    /// Record why the channel ends this session.
    #[doc(hidden)]
    pub fn set_end_reason(&self, reason: SessionEndReason) {
        *self
            .end_reason
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(reason);
    }

    /// The provider and channel observe the same connection state.
    pub fn state(&self) -> VoiceSessionState {
        *self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Change the connection state (RFC §12.2). Unusual live transitions are logged.
    ///
    /// # Errors
    /// An ended participant session can only be replaced by a new session.
    pub fn set_state(&self, next: VoiceSessionState) -> Result<(), VoiceSessionEndedError> {
        use VoiceSessionState::{Active, Connecting, Ended, Paused};
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if *state == next {
            return Ok(());
        }
        if *state == Ended {
            return Err(VoiceSessionEndedError(self.id.clone()));
        }
        if !matches!(
            (*state, next),
            (Connecting | Paused, Active | Ended) | (Active, Paused | Connecting | Ended)
        ) {
            tracing::warn!(session = %self.id, from = ?*state, to = ?next, "undocumented voice session transition");
        }
        *state = next;
        self.readiness.send_replace(next);
        drop(state);
        if next == Ended
            && let Some(output) = self
                .output
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take()
        {
            output.finish();
        }
        Ok(())
    }

    /// Mark an upstream connection that the framework is rebuilding (RFC §12.2).
    pub fn renegotiate(&self) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        *state = VoiceSessionState::Connecting;
        self.readiness.send_replace(*state);
    }
}

/// Normalize a voice connection into a system message (§5.12). The caller
/// is transport provenance. Extra metadata only overrides envelope fields.
pub fn parse_voice_session(
    session: Arc<VoiceSession>,
    channel_id: ChannelId,
    options: ParseVoiceSessionOptions,
) -> crate::model::InboundMessage {
    use crate::model::{EventContent, EventType, InboundMessage, InboundSession, SystemContent};
    let mut metadata = snapshot(&session.metadata);
    let mut content = SystemContent::new("Voice session started");
    content.code = Some("session_started".into());
    content
        .data
        .insert("session_id".into(), session.id.clone().into());
    content
        .data
        .insert("channel_id".into(), channel_id.as_str().into());
    content.data.insert(
        "caller".into(),
        metadata.get("caller").cloned().unwrap_or_default(),
    );
    metadata.extend(options.metadata.unwrap_or_default());
    let mut message = InboundMessage::new(
        channel_id,
        session.participant_id.as_str(),
        EventContent::System(content),
    );
    message.metadata = metadata;
    message.event_type = EventType::System;
    message.session = Some(InboundSession::new(session));
    message
}

/// Caller-supplied metadata for an incoming voice connection.
#[derive(Clone, Debug, Default)]
pub struct ParseVoiceSessionOptions {
    /// Values overriding the session's metadata in the envelope.
    pub metadata: Option<Metadata>,
}
