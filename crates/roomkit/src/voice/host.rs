//! Hosts that accept proactive messages through their live model sessions (RFC §22).
use super::{VoiceFuture, VoiceSession};
use crate::{Channel, model::RoomId};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, time::Duration};

/// Provider-reported outcome of text submission (RFC §12.4).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VoiceInjectionResult {
    /// Submission status: `sent`, `not_sent` or `unknown`.
    pub status: InjectionStatus,
    /// Provider-reported explanation.
    pub reason: Option<String>,
    /// Whether the application can retry.
    #[serde(default)]
    pub retryable: bool,
}
impl VoiceInjectionResult {
    /// A submission result with no reason or retry hint.
    pub fn new(status: InjectionStatus) -> Self {
        Self {
            status,
            reason: None,
            retryable: false,
        }
    }
}
/// The three wire values of a realtime submission result.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InjectionStatus {
    /// The provider completed the send.
    Sent,
    /// The provider guarantees it submitted nothing.
    NotSent,
    /// Submission could not be established.
    Unknown,
}

/// The intent of an event the application reports (RFC §12.4, A reported
/// event): information the model judges, which each provider places where
/// its wire takes information rather than an instruction. Python's
/// `EVENT_INTENT`, which its package does not export: read by the realtime
/// crate and its providers.
#[doc(hidden)]
pub const EVENT_INTENT: &str = "event";

/// Keyword arguments of a channel's direct text injection (RFC §12.4).
/// Providers receive the resulting role and silence flag in their provider options.
#[derive(Clone, Debug)]
pub struct SessionInjectTextOptions {
    /// Content is a user message by default. Instructions use the system role.
    pub role: String,
    /// Add context without asking the model to answer.
    pub silent: bool,
    /// Prime providers that need the audio path opened before an outbound greeting.
    pub start_audio_stream: bool,
    /// Depth of the work represented by the text.
    pub chain_depth: u32,
}

impl Default for SessionInjectTextOptions {
    fn default() -> Self {
        Self {
            role: "user".into(),
            silent: false,
            start_audio_stream: false,
            chain_depth: 0,
        }
    }
}

/// Options for a room's realtime idle wait.
#[derive(Clone, Debug)]
pub struct WaitIdleOptions {
    /// Maximum wait per selected session.
    pub timeout: Duration,
    /// Select sessions by id, or wait on every session in the room.
    pub session_ids: Option<Vec<String>>,
}
impl Default for WaitIdleOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(15),
            session_ids: None,
        }
    }
}

/// A channel whose live model accepts text in its sessions.
pub trait RealtimeModelHost: Send + Sync {
    /// The channel publishing the camera view for turns in the same room.
    #[doc(hidden)]
    fn video_channel(&self) -> Option<&crate::VideoChannel> {
        None
    }
    /// Open a participant session on a realtime voice channel after kit admission.
    #[doc(hidden)]
    fn join_voice<'a>(
        &'a self,
        _room_id: &'a RoomId,
        _options: super::JoinOptions,
    ) -> VoiceFuture<'a, Arc<VoiceSession>> {
        Box::pin(async { Err("This model host does not support voice sessions".into()) })
    }
    /// End only the session owned by this channel.
    #[doc(hidden)]
    fn leave_voice<'a>(&'a self, _session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Reserve a name while its owner installs a room-scoped strategy on all voice channels.
    #[doc(hidden)]
    fn reserve_voice_tool(
        &self,
        _name: &str,
    ) -> Result<Box<dyn FnOnce() + '_>, crate::RoomKitError> {
        Err(crate::RoomKitError::Value(
            "This model host does not support room tools".to_owned(),
        ))
    }
    /// Install per-room session configuration and tool routing.
    #[doc(hidden)]
    fn prepare_pipeline(
        &self,
        _pipeline: super::orchestration::VoicePipeline,
    ) -> Result<Box<dyn FnOnce() + '_>, crate::ChannelError> {
        Err("This model host does not support conversation pipelines".into())
    }
    /// Apply the current stage to this room's live sessions after a handoff.
    #[doc(hidden)]
    fn refresh_room<'a>(&'a self, _room: &'a RoomId) -> VoiceFuture<'a> {
        Box::pin(async { Err("This model host does not support conversation pipelines".into()) })
    }
    /// Set only the prompt on each live session of the named room.
    #[doc(hidden)]
    fn update_prompt<'a>(&'a self, _room: &'a RoomId, _prompt: &'a str) -> VoiceFuture<'a> {
        Box::pin(async { Err("This model host does not support session prompts".into()) })
    }
    /// Whether a model is attached now.
    fn realtime_model_plugged(&self) -> bool {
        true
    }
    /// Sessions currently registered in this room.
    fn get_room_sessions(&self, room_id: &RoomId) -> Vec<Arc<VoiceSession>>;
    /// Submit text to one session with its role and response preferences.
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a SessionInjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>>;
    /// Wait for the selected sessions to become idle.
    fn wait_idle<'a>(
        &'a self,
        room_id: &'a RoomId,
        options: &'a WaitIdleOptions,
    ) -> VoiceFuture<'a>;
}

/// The realtime capability of a concrete channel or the framework's registered view.
#[doc(hidden)]
pub trait HostLookup {
    fn host(&self) -> Option<&dyn RealtimeModelHost>;
}

impl<T: Channel> HostLookup for T {
    fn host(&self) -> Option<&dyn RealtimeModelHost> {
        self.realtime_model_host()
    }
}

impl HostLookup for dyn crate::RegisteredChannel + '_ {
    fn host(&self) -> Option<&dyn RealtimeModelHost> {
        self.realtime_model_host()
    }
}

/// Whether a channel currently has a realtime model that can receive text.
pub fn hosts_realtime_model<C: HostLookup + ?Sized>(channel: &C) -> bool {
    channel
        .host()
        .is_some_and(RealtimeModelHost::realtime_model_plugged)
}
