//! Protocol observations (§5.14, §15.6). Raw traffic never enters the room history.
use crate::{
    HookTrigger, TurnPayload,
    model::{ChannelId, EventDirection, Metadata, RoomId, Timestamp},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use serde::{Deserialize, Serialize};

/// The exact text or bytes captured on a connection.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TraceData {
    /// Textual protocol message.
    Text(String),
    /// Binary protocol message.
    Bytes(Vec<u8>),
}

impl std::fmt::Debug for TraceData {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TraceData(..)")
    }
}

fn now() -> Timestamp {
    SystemEnvironment.now()
}

/// One observation of protocol traffic. Consumers see independent snapshots.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct ProtocolTrace {
    /// Channel that emitted the trace.
    pub channel_id: ChannelId,
    /// Direction at the transport boundary.
    pub direction: EventDirection,
    /// Protocol identifier, such as sip or ws.
    pub protocol: String,
    /// Short description.
    pub summary: String,
    /// Original payload, when captured.
    pub raw: Option<TraceData>,
    /// Protocol-specific fields.
    #[serde(default)]
    pub metadata: Metadata,
    /// Connection identifier for room resolution.
    pub session_id: Option<String>,
    /// Room known at capture time, if any.
    pub room_id: Option<RoomId>,
    /// Capture time in UTC.
    #[serde(default = "now")]
    pub timestamp: Timestamp,
}

impl std::fmt::Debug for ProtocolTrace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProtocolTrace")
            .field("channel_id", &self.channel_id)
            .field("protocol", &self.protocol)
            .field("direction", &self.direction)
            .field("timestamp", &self.timestamp)
            .finish_non_exhaustive()
    }
}

impl ProtocolTrace {
    /// A summary captured now without connection details.
    pub fn new(
        channel_id: ChannelId,
        direction: EventDirection,
        protocol: impl Into<String>,
        summary: impl Into<String>,
    ) -> Self {
        Self {
            channel_id,
            direction,
            protocol: protocol.into(),
            summary: summary.into(),
            raw: None,
            metadata: Metadata::new(),
            session_id: None,
            room_id: None,
            timestamp: now(),
        }
    }
}

impl TurnPayload for ProtocolTrace {
    const TRIGGER: HookTrigger = HookTrigger::OnProtocolTrace;
}
