//! A conference reports the configured rights separately from live sessions.
use super::{Attachment, ConferenceCapability, ConferenceChannel};
use crate::{ConversationStore, model::Metadata};
use serde_json::{Value, json};

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) fn disclosure(&self) -> Metadata {
        let backend = &self.0.backend;
        let options = &self.0.options;
        let state = self.state();
        let mut rooms: Metadata = state
            .rooms
            .iter()
            .map(|(id, attachment)| {
                (
                    id.to_string(),
                    room_info(
                        attachment,
                        state.media.recording.is_some(),
                        state.media.stt.is_some(),
                    ),
                )
            })
            .collect();
        for (id, sessions) in &state.leaving {
            let room=rooms.entry(id.to_string()).or_insert_with(||json!({"detaching":true,"collecting":false,"active_lanes":0,"vision_active":false,"stt_active":false,"recording_active":false,"realtime_active":false}));
            room["bot_present"] = json!(true);
            room["leaving_session_ids"] = json!(sessions.keys().collect::<Vec<_>>());
            room["leave_failed"] = json!(
                sessions
                    .iter()
                    .filter(|(_, v)| v.is_some())
                    .collect::<std::collections::BTreeMap<_, _>>()
            );
        }
        Metadata::from_iter([
            ("backend".into(), json!(backend.name())),
            ("bot_identity".into(), json!(options.bot_identity)),
            ("bot_hidden".into(), json!(state.media.grants().hidden)),
            (
                "bot_grant_update_in_place".into(),
                json!(
                    backend.capabilities() & ConferenceCapability::BOT_GRANT_UPDATE
                        != ConferenceCapability::NONE
                ),
            ),
            ("stt_configured".into(), json!(state.media.stt.is_some())),
            (
                "stt_provider".into(),
                json!(state.media.stt.as_ref().map(|p| p.name())),
            ),
            (
                "realtime_configured".into(),
                json!(state.media.model.is_some()),
            ),
            (
                "realtime_provider".into(),
                json!(state.media.model.as_ref().map(|h| h.name())),
            ),
            (
                "vision_configured".into(),
                json!(state.media.video.provider.is_some()),
            ),
            (
                "recording_configured".into(),
                json!(state.media.recording.is_some()),
            ),
            ("e2ee".into(), json!(options.e2ee)),
            ("rooms".into(), rooms.into()),
        ])
    }
}

fn room_info(attachment: &Attachment, recording: bool, stt: bool) -> Value {
    json!({
        "bot_present": attachment.meeting.bot.is_some(), "bot_session_id": attachment.meeting.bot.as_ref().map(|b|&b.id), "bot_hidden": attachment.meeting.grants.filter(|_|attachment.meeting.bot.is_some()).map(|g|g.hidden),
        "detaching": false, "leaving_session_ids": [], "leave_failed": {},
        "collecting": attachment.collecting,
        "active_lanes": attachment.meeting.lanes.len(), "stt_active": stt && attachment.collecting && !attachment.meeting.lanes.is_empty(),
        "realtime_active": attachment.meeting.model.current().is_some(), "realtime_dropped_windows": attachment.meeting.model.mixer.dropped(),
        "vision_active": attachment.collecting && attachment.meeting.bot.is_some() && attachment.meeting.video.active(), "recording_active": recording && attachment.collecting && attachment.meeting.bot.is_some() && (attachment.meeting.tracks.values().any(|t| t.kind == super::TrackKind::Audio) || !attachment.meeting.captures.writers.is_empty()),
        "recording_dropped_frames":attachment.meeting.captures.dropped.load(std::sync::atomic::Ordering::Relaxed), "bot_track_unterminated": attachment.meeting.voice.unterminated.load(std::sync::atomic::Ordering::Acquire)
    })
}
