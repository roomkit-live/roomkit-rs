//! One durable attempt to inject a keyed message into a model session (RFC §22.1).
use crate::model::{ChannelId, DeliveryOutcome, DeliveryOutcomeStatus, RoomId, Timestamp};
use roomkit_core::ops::{Environment, SystemEnvironment};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// The retained identity, owner and result of a proactive session injection.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VoiceDeliveryRecord {
    /// The room that owns the record.
    pub room_id: RoomId,
    /// The channel carrying the model.
    pub channel_id: ChannelId,
    /// The selected model session.
    pub session_id: String,
    /// The application's delivery key.
    pub idempotency_key: String,
    /// SHA-256 of the UTF-8 content.
    pub content_hash: String,
    /// Unique owner of the attempt.
    #[serde(default = "attempt_id")]
    pub attempt_id: String,
    /// When the reservation was created.
    #[serde(default = "created_at")]
    pub created_at: Timestamp,
    /// The persisted result, absent while submission remains unresolved.
    pub outcome: Option<DeliveryOutcome>,
}

impl VoiceDeliveryRecord {
    /// Create a fresh attempt for this room, channel, session, key and content hash.
    pub fn new(
        room_id: RoomId,
        channel_id: ChannelId,
        session_id: impl Into<String>,
        idempotency_key: impl Into<String>,
        content_hash: impl Into<String>,
    ) -> Self {
        Self {
            room_id,
            channel_id,
            session_id: session_id.into(),
            idempotency_key: idempotency_key.into(),
            content_hash: content_hash.into(),
            attempt_id: attempt_id(),
            created_at: created_at(),
            outcome: None,
        }
    }

    /// Python hashes the ASCII JSON array with its default separators.
    pub fn key_hash(&self) -> String {
        let parts = serde_json::json!([self.channel_id, self.session_id, self.idempotency_key]);
        let mut text = String::new();
        crate::tasks::json::json(&mut text, &parts, true);
        hash(&text)
    }

    /// Only a completed, explicitly retryable pre-submission failure can be reclaimed.
    pub fn retryable(&self) -> bool {
        self.outcome.as_ref().is_some_and(|out| {
            matches!(
                out.status,
                DeliveryOutcomeStatus::Failed | DeliveryOutcomeStatus::Unavailable
            ) && out.session_ids.is_empty()
                && out.error.as_ref().is_some_and(|error| error.retryable)
        })
    }
}

fn attempt_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

fn created_at() -> Timestamp {
    SystemEnvironment.now()
}

pub(super) fn hash(text: &str) -> String {
    use std::fmt::Write as _;
    let mut hex = String::with_capacity(64);
    for byte in Sha256::digest(text.as_bytes()) {
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}
