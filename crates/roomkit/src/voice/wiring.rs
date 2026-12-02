//! Session admission and notifications through a registered channel's kit.
use super::VoiceSession;
use crate::model::{ChannelId, ParticipantId};

use crate::model::{ChannelType, EventSource, Metadata, RoomEvent, RoomId, TextContent};
use crate::store::ConversationStore;
use crate::turns::{EmitOptions, TurnWiring};
use crate::{HookTrigger, RoomKitError};
use roomkit_core::ops::Notice;
use serde_json::json;
use std::sync::Arc;

tokio::task_local! {
    static END_HANDLER: Option<(ChannelId, String)>;
}

impl VoiceSession {
    /// Whether the current framework handler is observing this session's teardown.
    #[doc(hidden)]
    pub fn in_end_handler(&self) -> bool {
        END_HANDLER
            .try_with(|current| {
                current
                    .as_ref()
                    .is_some_and(|(channel, id)| *channel == self.channel_id && *id == self.id)
            })
            .unwrap_or(false)
    }
}

/// Handlers run on a kit-owned task and must retain their caller's teardown context.
pub(crate) fn within_event<F: Future>(future: F) -> impl Future<Output = F::Output> {
    END_HANDLER.scope(
        END_HANDLER.try_with(Clone::clone).unwrap_or_default(),
        future,
    )
}

impl TurnWiring {
    /// The monotonic clock used to throttle voice levels on this kit.
    #[doc(hidden)]
    pub fn voice_instant(&self) -> tokio::time::Instant {
        self.kit.voice_instant()
    }

    /// Send a final transcript through the room's regular event pipeline.
    ///
    /// # Errors
    /// Returns the same error as injecting a text event from the source channel.
    #[doc(hidden)]
    pub async fn voice_transcript(
        &self,
        session: &VoiceSession,
        provider: &str,
        text: String,
        assistant: bool,
    ) -> Result<(), RoomKitError> {
        let mut event = roomkit_core::model::DirectEvent::new(
            session.channel_id.clone(),
            TextContent::new(text),
        );
        event.provider = Some(provider.to_owned());
        event.chain_depth = u32::from(assistant);
        if !assistant {
            event.participant_id = Some(session.participant_id.clone());
            event.created_at = crate::model::Timestamp::from_unix_millis(
                self.kit.now().as_unix_millis().saturating_sub(2000),
            )
            .ok();
        }
        event.metadata = Metadata::from_iter([
            ("voice_session_id".into(), json!(session.id)),
            ("source".into(), json!("realtime_voice")),
            (
                "role".into(),
                json!(if assistant { "assistant" } else { "user" }),
            ),
        ]);
        self.kit
            .send_event(session.room_id.clone(), event)
            .await
            .map(|_| ())
    }

    /// Check kit shutdown and the caller's room scope before opening audio (RFC §12.4, §17.2).
    #[doc(hidden)]
    pub async fn admit_voice_session(
        &self,
        room: &RoomId,
        participant: &ParticipantId,
        channel: &ChannelId,
        organization: Option<String>,
    ) -> Result<(), RoomKitError> {
        self.kit
            .admit_voice_session(
                room.clone(),
                participant.clone(),
                channel.clone(),
                organization,
            )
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
        let ending = Some((session.channel_id.clone(), session.id.clone()));
        END_HANDLER
            .scope(
                ending,
                self.voice_event("voice_session_ended", session, session_data(session)),
            )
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

pub(crate) async fn admit<S: ConversationStore>(
    inner: Arc<crate::kit::Inner<S>>,
    room: &RoomId,
    participant: &ParticipantId,
    channel: &ChannelId,
    organization: Option<String>,
) -> Result<(), RoomKitError> {
    inner.open()?;
    if organization.is_some() {
        crate::RoomKit {
            inner: Arc::clone(&inner),
        }
        .get_room(
            room,
            crate::GetRoomOptions {
                organization_id: organization,
            },
        )
        .await?;
    }
    let held = inner.locks.lock(room).await?;
    let recorded = async {
        if let Some(mut existing) = inner.store.get_participant(room, participant).await?
            && let Some(reached) = roomkit_core::ops::channels_reached(&existing, channel)
        {
            existing.connected_via = reached;
            inner.store.update_participant(existing).await?;
        }
        Ok(())
    }
    .await;
    if let Err(error) = held.release().await {
        tracing::warn!(target: "roomkit::locks", %error, %room, "releasing a room lock failed");
    }
    recorded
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
