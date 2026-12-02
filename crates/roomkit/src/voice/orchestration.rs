//! The boundary between a room's conversation pipeline and its live model host.
use super::VoiceFuture;
use crate::model::{ChannelId, Metadata, RoomId};
use std::{any::Any, sync::Arc};

/// A live agent's prompt. The host also retains its native tool definitions,
/// policy and handler, including provider-specific result types.
#[doc(hidden)]
pub trait SessionAgent: Any + Send + Sync + std::fmt::Debug {
    /// Voice selected by the agent.
    fn voice(&self) -> Option<String>;
    /// Instructions for this room, including the agent's identity.
    fn prompt(&self, language: Option<&str>) -> Option<String>;
}

/// What one stage can declare on the model's connection.
#[doc(hidden)]
#[derive(Debug)]
pub struct VoiceStage {
    /// Live agent configuration shared with the realtime adapter.
    pub agent: Arc<dyn SessionAgent>,
    /// Handoff tool with the destinations this stage can reach.
    pub handoff: serde_json::Value,
}

/// The agent speaking in a room, and the language it uses there.
#[doc(hidden)]
#[derive(Debug)]
pub struct ActiveVoiceAgent {
    /// The agent in the current conversation state or the pipeline default.
    pub id: ChannelId,
    /// Effective language for its prompt.
    pub language: Option<String>,
    /// Introduction cue for an accepted handoff.
    pub greeting: Option<String>,
}

/// Resolve the stage for a room at connection or handoff time.
#[doc(hidden)]
pub type ReadVoiceAgent =
    Arc<dyn Fn(RoomId) -> VoiceFuture<'static, Option<ActiveVoiceAgent>> + Send + Sync>;
/// Serve a handoff requested by a live model in its room.
#[doc(hidden)]
pub type VoiceHandoff = Arc<dyn Fn(RoomId, Metadata) -> VoiceFuture<'static, String> + Send + Sync>;

/// Operations installed once on a realtime channel. Room state is read for
/// each connection and handoff. The callbacks keep only a weak kit reference.
#[doc(hidden)]
pub struct VoicePipeline {
    /// The agents named by the install.
    pub stages: Vec<(ChannelId, VoiceStage)>,
    /// Read the agent for the named room.
    pub active: ReadVoiceAgent,
    /// Hand the room off through its real orchestration handler.
    pub handoff: VoiceHandoff,
}

impl std::fmt::Debug for VoicePipeline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VoicePipeline")
            .field(
                "agents",
                &self.stages.iter().map(|(id, _)| id).collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}
