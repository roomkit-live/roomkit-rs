//! The speech hook payload shared by the realtime channel and the session auditor.
use super::VoiceSession;
use crate::{HookTrigger, TurnPayload, model::Timestamp};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::sync::Arc;

/// A transcribed utterance.
#[derive(Clone, Debug)]
pub struct RealtimeTranscriptionEvent {
    /// Session that produced this event.
    pub session: Arc<VoiceSession>,
    /// Transcribed words.
    pub text: String,
    /// Speaker, user or assistant.
    pub role: TranscriptionRole,
    /// Whether the transcription is final.
    pub is_final: bool,
    /// Whether the utterance interrupted the model.
    pub was_barge_in: bool,
    /// Provider correlation identifier.
    pub item_id: Option<String>,
    /// Time the event was received.
    pub timestamp: Timestamp,
}

impl RealtimeTranscriptionEvent {
    /// Create an event at the time of receipt.
    pub fn new(
        session: Arc<VoiceSession>,
        text: String,
        role: TranscriptionRole,
        is_final: bool,
    ) -> Self {
        Self {
            session,
            text,
            role,
            is_final,
            was_barge_in: false,
            item_id: None,
            timestamp: SystemEnvironment.now(),
        }
    }
}

/// Allowed values of the realtime event’s `role` field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TranscriptionRole {
    /// The provider reported `user`.
    User,
    /// The provider reported `assistant`.
    Assistant,
}

impl TurnPayload for RealtimeTranscriptionEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnTranscription;
}
