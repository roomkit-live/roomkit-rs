//! A conference reports the configured rights separately from live sessions.
use super::{Attachment, ConferenceCapability, ConferenceChannel};
use crate::{ConversationStore, model::Metadata};
use serde_json::{Value, json};

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) fn disclosure(&self) -> Metadata {
        let backend = &self.0.backend;
        let options = &self.0.options;
        let rooms: Metadata = self
            .state()
            .rooms
            .iter()
            .map(|(id, attachment)| (id.to_string(), room_info(attachment)))
            .collect();
        Metadata::from_iter([
            ("backend".into(), json!(backend.name())),
            ("bot_identity".into(), json!(options.bot_identity)),
            (
                "bot_hidden".into(),
                json!(options.bot_grants.is_some_and(|grants| grants.hidden)),
            ),
            (
                "bot_grant_update_in_place".into(),
                json!(
                    backend.capabilities() & ConferenceCapability::BOT_GRANT_UPDATE
                        != ConferenceCapability::NONE
                ),
            ),
            ("stt_configured".into(), json!(false)),
            ("stt_provider".into(), json!(null)),
            ("realtime_configured".into(), json!(false)),
            ("realtime_provider".into(), json!(null)),
            ("vision_configured".into(), json!(false)),
            ("recording_configured".into(), json!(false)),
            ("e2ee".into(), json!(options.e2ee)),
            ("rooms".into(), rooms.into()),
        ])
    }
}

fn room_info(attachment: &Attachment) -> Value {
    json!({
        "bot_present": false, "bot_session_id": null, "bot_hidden": null,
        "detaching": false, "leaving_session_ids": [], "leave_failed": {},
        "collecting": attachment.collecting,
        "active_lanes": 0, "stt_active": false,
        "realtime_active": false, "realtime_dropped_windows": 0,
        "vision_active": false, "recording_active": false,
        "recording_dropped_frames": 0, "bot_track_unterminated": false
    })
}
