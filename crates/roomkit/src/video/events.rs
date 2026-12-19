use super::{FaceDetection, VideoFrame, VideoSession};
use crate::{
    HookTrigger, TurnPayload,
    model::{ChannelId, ChannelType, Metadata, ParticipantId, RoomId, Timestamp},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::sync::Arc;

/// Session lifecycle notification. START selects the start or end trigger.
#[derive(Clone, Debug)]
pub struct VideoSessionEvent<const START: bool> {
    /// Bound room.
    pub room_id: RoomId,
    /// Registered channel.
    pub channel_id: ChannelId,
    /// Transport type.
    pub channel_type: ChannelType,
    /// Source participant.
    pub participant_id: ParticipantId,
    /// Original session.
    pub session: Arc<VideoSession>,
}
impl<const START: bool> TurnPayload for VideoSessionEvent<START> {
    const TRIGGER: HookTrigger = if START {
        HookTrigger::OnVideoSessionStarted
    } else {
        HookTrigger::OnVideoSessionEnded
    };
}
/// A relay hook may block or replace the frame.
#[derive(Clone, Debug)]
pub struct BridgeVideoEvent {
    /// Source session.
    pub session: Arc<VideoSession>,
    /// Frame after processing.
    pub frame: VideoFrame,
    /// Bound room.
    pub room_id: String,
    /// Admission time.
    pub timestamp: Timestamp,
}
impl BridgeVideoEvent {
    /// Wrap one processed frame with arrival time.
    pub fn new(session: Arc<VideoSession>, frame: VideoFrame) -> Self {
        Self {
            session,
            frame,
            room_id: String::new(),
            timestamp: SystemEnvironment.now(),
        }
    }
}
impl TurnPayload for BridgeVideoEvent {
    const TRIGGER: HookTrigger = HookTrigger::BeforeBridgeVideo;
}
/// One filter detection, annotated with the session at dispatch.
#[derive(Clone, Debug)]
pub struct VideoDetectionEvent {
    /// Detection type.
    pub kind: String,
    /// Source session.
    pub session: Option<Arc<VideoSession>>,
    /// Detected categories.
    pub labels: Vec<String>,
    /// Detection confidence.
    pub confidence: f64,
    /// Detector attributes.
    pub metadata: Metadata,
    /// Observation time.
    pub timestamp: Timestamp,
    /// Source frame sequence.
    pub frame_sequence: u64,
}
impl VideoDetectionEvent {
    /// A detection without an assigned session.
    pub fn new(kind: String) -> Self {
        Self {
            kind,
            session: None,
            labels: vec![],
            confidence: 0.,
            metadata: Metadata::new(),
            timestamp: SystemEnvironment.now(),
            frame_sequence: 0,
        }
    }
}
impl TurnPayload for VideoDetectionEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnVideoDetection;
}
/// Published analysis after a vision decision.
#[derive(Clone, Debug)]
pub struct VisionEvent {
    /// Publishing participant for a conference view.
    pub participant_id: Option<ParticipantId>,
    /// Service track for a conference view.
    pub track_id: Option<String>,
    /// Source session.
    pub session: Arc<VideoSession>,
    /// Description for the room.
    pub description: String,
    /// Detected categories.
    pub labels: Vec<String>,
    /// Model score.
    pub confidence: f64,
    /// Recognized text.
    pub text: Option<String>,
    /// Detected faces.
    pub faces: Vec<FaceDetection>,
    /// Time spent in the vision provider.
    pub elapsed_ms: u64,
}
impl TurnPayload for VisionEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnVisionResult;
}
