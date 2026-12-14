//! Conference presence belongs to observers and does not enter conversation history.
use crate::{ConversationStore, RoomKit, events::FrameworkEvent};
use roomkit_core::{
    model::{
        ChannelId, ChannelType, EventContent, EventSource, EventStatus, EventType, Metadata,
        ParticipantId, RoomEvent, RoomId, SystemContent, Visibility,
    },
    rules::hook_registry::HookTrigger,
};
use serde_json::json;

impl<S: ConversationStore> RoomKit<S> {
    pub(crate) async fn announce_conference_presence(
        &self,
        room: &RoomId,
        channel: &ChannelId,
        id: &ParticipantId,
        joined: bool,
    ) {
        let (trigger, action) = if joined {
            (HookTrigger::OnConferenceParticipantJoined, "joined")
        } else {
            (HookTrigger::OnConferenceParticipantLeft, "left")
        };
        let code = format!("conference_participant_{action}");
        let data = Metadata::from_iter([("participant_id".into(), json!(id))]);
        let mut hook_data = data.clone();
        hook_data.insert("channel_id".into(), json!(channel));
        let content = SystemContent {
            body: format!("Participant {id} {action} the conference"),
            code: Some(code.clone()),
            data: hook_data,
        };
        let environment = self.inner.environment();
        let mut event = RoomEvent::at(
            environment.new_event_id(),
            room.clone(),
            EventType::System,
            EventSource::new(ChannelId::system(), ChannelType::SYSTEM),
            EventContent::System(content),
            environment.now(),
        );
        event.status = EventStatus::Delivered;
        event.visibility = Visibility::Internal;
        self.inner.observe_event(trigger, event).await;
        let event = FrameworkEvent {
            r#type: code,
            room_id: Some(room.clone()),
            channel_id: Some(channel.clone()),
            event_id: None,
            timestamp: environment.now(),
            data,
        };
        if let Some(handled) = self.inner.events.emit(&self.inner.tasks, event) {
            handled.wait().await;
        }
    }
}
