//! Session admission and notifications through a registered channel's kit.
use super::VoiceSession;
use crate::model::{ChannelType, EventSource, Metadata, RoomEvent, RoomId, TextContent};
use crate::store::ConversationStore;
use crate::turns::{EmitOptions, TurnWiring};
use crate::{HookTrigger, RoomKitError};
use roomkit_core::ops::Notice;
use serde_json::json;
use std::sync::Arc;

impl TurnWiring {
    /// Check kit shutdown and the caller's room scope before opening audio (RFC §12.4, §17.2).
    #[doc(hidden)]
    pub async fn admit_voice_session(
        &self,
        room: &RoomId,
        organization: Option<String>,
    ) -> Result<(), RoomKitError> {
        self.kit
            .admit_voice_session(room.clone(), organization)
            .await
    }

    /// Publish the opening of a realtime voice session and its room hooks (RFC §12.4).
    #[doc(hidden)]
    pub async fn voice_session_started(&self, session: &Arc<VoiceSession>, provider: &str) {
        let mut data = session_data(session);
        data.insert("provider".into(), json!(provider));
        self.voice_event("voice_session_started", session, data)
            .await;
        self.kit.voice_started(Arc::clone(session)).await;
        self.voice_event(
            "session_started",
            session,
            Metadata::from_iter([
                ("session_id".into(), json!(session.id)),
                ("channel_id".into(), json!(session.channel_id)),
            ]),
        )
        .await;
    }

    /// Publish the teardown of a realtime voice session (RFC §12.4).
    #[doc(hidden)]
    pub async fn voice_session_ended(&self, session: &VoiceSession) {
        self.voice_event("voice_session_ended", session, session_data(session))
            .await;
    }

    async fn voice_event(&self, kind: &str, session: &VoiceSession, data: Metadata) {
        let options = EmitOptions {
            room_id: Some(session.room_id.clone()),
            channel_id: (kind != "session_started").then(|| session.channel_id.clone()),
            data: Some(data),
            ..Default::default()
        };
        if let Err(error) = self.emit(kind, options).await {
            tracing::warn!(%error, kind, "voice session notification failed");
        }
    }

    /// Deliver a provider error to the room's observers, outside the receive loop (RFC §12.5).
    #[doc(hidden)]
    pub fn voice_provider_error(
        &self,
        session: &VoiceSession,
        provider: &str,
        code: String,
        message: String,
    ) {
        let mut event = RoomEvent::new(
            session.room_id.clone(),
            source(session, provider),
            TextContent::new(&message),
        );
        event
            .metadata
            .insert("error".into(), serde_json::Value::String(message));
        event
            .metadata
            .insert("error_type".into(), serde_json::Value::String(code));
        event
            .metadata
            .insert("error_category".into(), json!("realtime_provider"));
        self.kit
            .spawn_observer(self.kit.voice_observers(HookTrigger::OnError, event));
    }
}

fn source(session: &VoiceSession, provider: &str) -> EventSource {
    let mut source = EventSource::new(session.channel_id.clone(), ChannelType::REALTIME_VOICE);
    source.participant_id = Some(session.participant_id.clone());
    source.provider = Some(provider.to_owned());
    source
}

fn session_data(session: &VoiceSession) -> Metadata {
    Metadata::from_iter([
        ("session_id".into(), json!(session.id)),
        ("participant_id".into(), json!(session.participant_id)),
        ("channel_id".into(), json!(session.channel_id)),
    ])
}

pub(crate) async fn observe<S: ConversationStore>(
    kit: &Arc<crate::kit::Inner<S>>,
    trigger: HookTrigger,
    event: RoomEvent,
) {
    let config = kit.config();
    let hooks = config.hooks.observers(
        trigger,
        roomkit_core::rules::hook_registry::HookSubject::from(&event).in_room(&event.room_id),
    );
    if hooks.is_empty() {
        return;
    }
    let Ok(Some(context)) =
        crate::driver::load_context(&*kit.store, &event.room_id, config.recent_events()).await
    else {
        return;
    };
    drop(crate::driver::perform(
        kit,
        Notice::AsyncHooks {
            trigger,
            hooks,
            event: Box::new(event),
            context: Box::new(context),
            after_delivery: None,
            then: None,
        },
    ));
}
