//! Session admission and notifications through a registered channel's kit.
use super::VoiceSession;
use crate::model::{ChannelId, ParticipantId};

use crate::model::{ChannelType, EventSource, Metadata, RoomEvent, RoomId, TextContent};
use crate::store::ConversationStore;
use crate::turns::{EmitOptions, TurnWiring};
use crate::{HookTrigger, RoomKitError};
use serde_json::json;
use std::sync::Arc;

tokio::task_local! {
    // A single injection consumes the delivery's captured depth and text provenance.
    static DELIVERY: std::cell::Cell<Option<bool>>;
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

pub(crate) fn within_delivery<F: Future>(
    runtime: bool,
    work: F,
) -> impl Future<Output = F::Output> {
    DELIVERY.scope(std::cell::Cell::new(Some(runtime)), work)
}

impl TurnWiring {
    /// A transport hosting a model takes hook-injected delivery silently (§9.4).
    #[doc(hidden)]
    pub fn voice_delivery_is_hook_injected() -> bool {
        crate::context::ExecutionContext::current().hook_injected_delivery()
    }

    /// Take the proactive delivery's captured depth and whether the runtime wrote its text.
    #[doc(hidden)]
    pub fn take_voice_delivery() -> Option<bool> {
        DELIVERY.try_with(std::cell::Cell::take).ok().flatten()
    }

    /// Apply the current hook or turn floor to a text entering a voice session.
    #[doc(hidden)]
    pub fn voice_injection_depth(depth: u32) -> u32 {
        depth.max(
            crate::context::ExecutionContext::current()
                .turn_depth()
                .unwrap_or(0),
        )
    }

    /// Whether an answer at the next depth would reach the kit's chain limit.
    #[doc(hidden)]
    pub fn voice_answer_at_limit(&self, depth: u32) -> bool {
        self.kit
            .max_voice_chain_depth()
            .is_some_and(|limit| depth.saturating_add(1) >= limit)
    }

    /// Run a transcript's hooks at the depth captured when its words arrived.
    #[doc(hidden)]
    pub fn within_voice_transcript<F: Future>(
        depth: u32,
        work: F,
    ) -> impl Future<Output = F::Output> {
        crate::context::ExecutionContext::current()
            .at_least(depth)
            .scope(work)
    }

    /// Report a successful text injection to the hosting room's observers.
    #[doc(hidden)]
    pub async fn voice_text_injected(
        &self,
        session: &VoiceSession,
        provider: &str,
        text: &str,
        role: &str,
        from: Option<&RoomEvent>,
    ) {
        let mut event = RoomEvent::new(
            session.room_id.clone(),
            source(session, provider),
            TextContent::new(text),
        );
        event
            .metadata
            .insert("session_id".into(), json!(session.id));
        event.metadata.insert("injected_role".into(), json!(role));
        if let Some(from) = from {
            event.metadata.insert(
                "injected_from".into(),
                json!({"event_id": from.id, "channel_id": from.source.channel_id}),
            );
        }
        self.kit
            .voice_observers(HookTrigger::OnRealtimeTextInjected, event)
            .await;
    }

    /// The monotonic clock of this kit's voice levels and session endings.
    #[doc(hidden)]
    pub fn voice_instant(&self) -> tokio::time::Instant {
        self.kit.voice_instant()
    }

    /// A wait on the same clock.
    #[doc(hidden)]
    pub async fn voice_sleep(&self, duration: std::time::Duration) {
        self.kit.voice_sleep(duration).await;
    }

    /// Whether a task delegated from the room runs (RFC §23).
    #[doc(hidden)]
    pub fn voice_room_works(&self, room: &RoomId) -> bool {
        self.kit.voice_room_works(room)
    }

    /// Only the bot can be attributed from a conference mix.
    #[doc(hidden)]
    pub async fn conference_transcript(
        &self,
        session: &VoiceSession,
        provider: &str,
        text: &str,
        depth: u32,
    ) -> Result<(), RoomKitError> {
        let mut event = roomkit_core::model::DirectEvent::new(
            session.channel_id.clone(),
            TextContent::new(text.to_owned()),
        );
        event.provider = Some(provider.to_owned());
        event.chain_depth = depth;
        event.metadata = Metadata::from_iter([
            ("source".into(), json!("conference_realtime")),
            ("role".into(), json!("assistant")),
        ]);
        self.kit
            .send_event(session.room_id.clone(), event)
            .await
            .map(|_| ())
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
        depth: u32,
    ) -> Result<(), RoomKitError> {
        let mut event = roomkit_core::model::DirectEvent::new(
            session.channel_id.clone(),
            TextContent::new(text),
        );
        event.provider = Some(provider.to_owned());
        event.chain_depth = depth;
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

    /// Look up the current room participant when a voice tool policy has role overrides.
    #[doc(hidden)]
    pub async fn voice_participant_role(
        &self,
        session: &VoiceSession,
    ) -> Result<Option<&'static str>, RoomKitError> {
        self.kit
            .voice_participant_role(session.room_id.clone(), session.participant_id.clone())
            .await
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
        let mut data = session_data(session);
        if let Some(reason) = session.end_reason() {
            data.insert("reason".into(), json!(reason));
        }
        END_HANDLER
            .scope(
                ending,
                self.voice_event("voice_session_ended", session, data),
            )
            .await;
    }

    pub(super) async fn voice_event(&self, kind: &str, session: &VoiceSession, data: Metadata) {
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
        self.voice_session_error(session, provider, "realtime_provider", code, message);
    }

    /// Deliver an error from the voice provider or the integrator backend to the room.
    #[doc(hidden)]
    pub fn voice_session_error(
        &self,
        session: &VoiceSession,
        provider: &str,
        category: &str,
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
            .insert("error_category".into(), json!(category));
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
    let channel_type = if session.realtime.get().is_some_and(|b| b.conference) {
        ChannelType::CONFERENCE
    } else {
        ChannelType::REALTIME_VOICE
    };
    let mut source = EventSource::new(session.channel_id.clone(), channel_type);
    source.participant_id = Some(session.participant_id.clone());
    source.provider = Some(provider.to_owned());
    source
}

pub(super) fn session_data(session: &VoiceSession) -> Metadata {
    Metadata::from_iter([
        ("session_id".into(), json!(session.id)),
        ("participant_id".into(), json!(session.participant_id)),
        ("channel_id".into(), json!(session.channel_id)),
    ])
}

/// Python's `RoomHooks.fire` selects the room's observers when the notification
/// fires. Each body borrows the caller's depth until it returns.
pub(crate) async fn observe<S: ConversationStore>(
    kit: &Arc<crate::kit::Inner<S>>,
    trigger: HookTrigger,
    event: RoomEvent,
) {
    use crate::context::ExecutionContext;
    use roomkit_core::rules::hook_registry::HookSubject;

    if !kit.config().hooks.has_hooks(Some(trigger)) {
        return;
    }
    let Some(context) = kit.observed_context(&event.room_id).await else {
        return;
    };
    let subject = HookSubject::from(&event).in_room(&event.room_id);
    let floor = ExecutionContext::current().turn_depth().unwrap_or(0);
    let bodies: Vec<_> = kit
        .config()
        .hooks
        .observers(trigger, subject)
        .into_iter()
        .filter_map(|hook| crate::driver::room_event_observer(kit, trigger, hook, &event, &context))
        .collect();
    for body in bodies {
        let observing = ExecutionContext::default().observing(floor, body);
        kit.tasks.spawn_observer(observing);
    }
}
