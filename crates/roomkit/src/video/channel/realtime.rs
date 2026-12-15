//! Feed the room's published vision into active speech-to-speech sessions.
use super::{ChannelId, ConversationStore, RoomId, RoomKitError, lock, view::vision_note};
use crate::{FrameworkEvent, RoomKit, voice::SessionInjectTextOptions};
use serde_json::Value;
use std::sync::Mutex;

/// Text introducing the delimited camera data (RFC §12.8.7).
#[derive(Clone, Debug)]
pub struct SetupRealtimeVisionOptions {
    /// Lead placed before the vision block.
    pub context_prefix: String,
}

impl Default for SetupRealtimeVisionOptions {
    fn default() -> Self {
        Self {
            context_prefix: "You can see the screen. Current view:".into(),
        }
    }
}

/// Inject each changed description into the active sessions of this room silently.
///
/// # Errors
/// Returns an error if the kit is closing.
pub fn setup_realtime_vision<S: ConversationStore>(
    kit: &RoomKit<S>,
    room_id: RoomId,
    voice_channel_id: ChannelId,
    options: SetupRealtimeVisionOptions,
) -> Result<(), RoomKitError> {
    let weak = kit.downgrade();
    let last = Mutex::new(String::new());
    kit.on("video_vision_result", move |event| {
        let update = (event.room_id.as_ref() == Some(&room_id))
            .then(|| changed(&event, &last, &options.context_prefix))
            .flatten();
        let channel = weak
            .upgrade()
            .and_then(|kit| kit.get_channel(&voice_channel_id));
        async move {
            let (Some(text), Some(room), Some(channel)) = (update, event.room_id, channel) else {
                return;
            };
            let kind = channel.channel_type();
            if !crate::voice::is_realtime_voice(kind) {
                return;
            }
            let Some(host) = channel.realtime_model_host() else {
                return;
            };
            let inject = SessionInjectTextOptions {
                silent: true,
                ..Default::default()
            };
            for session in host.get_room_sessions(&room) {
                if let Err(error) = host.inject_text(&session, &text, &inject).await {
                    tracing::warn!(%error,"realtime vision injection failed");
                }
            }
        }
    })
}

fn changed(event: &FrameworkEvent, last: &Mutex<String>, prefix: &str) -> Option<String> {
    let description = event.data.get("description")?.as_str()?;
    {
        let mut previous = lock(last);
        if description.is_empty() || *previous == description {
            return None;
        }
        description.clone_into(&mut previous);
    }
    let labels = event
        .data
        .get("labels")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let text = event.data.get("text").and_then(Value::as_str);
    Some(vision_note(prefix, description, &labels, text))
}
