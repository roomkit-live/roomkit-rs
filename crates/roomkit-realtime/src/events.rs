//! Typed events delivered by realtime voice providers (RFC §12.4).
use roomkit::model::{Metadata, Timestamp};
use roomkit::voice::VoiceSession;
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

/// A provider tool request. New handlers use the unified tool call event.
#[derive(Clone, Debug)]
pub struct RealtimeToolCallEvent {
    /// Session that produced this event.
    pub session: Arc<VoiceSession>,
    /// Provider call identifier.
    pub tool_call_id: String,
    /// Requested tool.
    pub name: String,
    /// Parsed tool arguments.
    pub arguments: Metadata,
    /// Time the event was received.
    pub timestamp: Timestamp,
}

/// A change in server-detected voice activity.
#[derive(Clone, Debug)]
pub struct RealtimeSpeechEvent {
    /// Session that produced this event.
    pub session: Arc<VoiceSession>,
    /// Activity change, start or end.
    pub r#type: SpeechEventType,
    /// Time the event was received.
    pub timestamp: Timestamp,
}

/// A delegation announced by the model (§12.4.1).
#[derive(Clone, Debug)]
pub struct RealtimeDelegationEvent {
    /// Session that produced this event.
    pub session: Arc<VoiceSession>,
    /// Provider correlation identifier.
    pub delegation_id: String,
    /// Backend target, hosted or integrator.
    pub target: DelegationTarget,
    /// Time the event was received.
    pub timestamp: Timestamp,
}

/// An error reported by the upstream provider.
#[derive(Clone, Debug)]
pub struct RealtimeErrorEvent {
    /// Session that produced this event.
    pub session: Arc<VoiceSession>,
    /// Provider error code.
    pub code: String,
    /// Human-readable description.
    pub message: String,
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

impl RealtimeToolCallEvent {
    /// Create an event at the time of receipt.
    pub fn new(
        session: Arc<VoiceSession>,
        tool_call_id: String,
        name: String,
        arguments: Metadata,
    ) -> Self {
        Self {
            session,
            tool_call_id,
            name,
            arguments,
            timestamp: SystemEnvironment.now(),
        }
    }
}

impl RealtimeSpeechEvent {
    /// Create an event at the time of receipt.
    pub fn new(session: Arc<VoiceSession>, r#type: SpeechEventType) -> Self {
        Self {
            session,
            r#type,
            timestamp: SystemEnvironment.now(),
        }
    }
}

impl RealtimeDelegationEvent {
    /// Create an event at the time of receipt.
    pub fn new(
        session: Arc<VoiceSession>,
        delegation_id: String,
        target: DelegationTarget,
    ) -> Self {
        Self {
            session,
            delegation_id,
            target,
            timestamp: SystemEnvironment.now(),
        }
    }
}

impl RealtimeErrorEvent {
    /// Create an event at the time of receipt.
    pub fn new(session: Arc<VoiceSession>, code: String, message: String) -> Self {
        Self {
            session,
            code,
            message,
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

/// Allowed values of the realtime event’s `type` field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpeechEventType {
    /// The provider reported `start`.
    Start,
    /// The provider reported `end`.
    End,
}

/// Allowed values of the realtime event’s `target` field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DelegationTarget {
    /// The provider reported `hosted`.
    Hosted,
    /// The provider reported `integrator`.
    Integrator,
}
