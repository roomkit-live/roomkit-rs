//! Session recorder notifications are distinct from room recording tracks.
use super::{Inner, lock};
use roomkit::{
    TurnPayload,
    model::ChannelType,
    voice::{RecordingStartedEvent, RecordingStoppedEvent, VoiceFuture, VoiceSession},
};
use std::sync::Arc;

impl Inner {
    pub(super) fn wire_audio(self: &Arc<Self>) {
        let Some(processing) = &self.audio else {
            return;
        };
        let engine = &processing.engine;
        let weak = Arc::downgrade(self);
        engine.on_recording_started(move |session, handle| {
            weak.upgrade()?.recording_hook(
                &session,
                RecordingStartedEvent {
                    id: handle.id,
                    room_id: session.room_id.to_string(),
                    session: Some(Arc::clone(&session)),
                    ..Default::default()
                },
            )
        });
        let weak = Arc::downgrade(self);
        engine.on_recording_stopped(move |session, result| {
            weak.upgrade()?.recording_hook(
                &session,
                RecordingStoppedEvent {
                    id: result.id,
                    room_id: session.room_id.to_string(),
                    session: Some(Arc::clone(&session)),
                    duration_seconds: result.duration_seconds,
                    urls: result.urls,
                    ..Default::default()
                },
            )
        });
        self.observe_playback(engine);
    }

    fn recording_hook<T: TurnPayload>(
        &self,
        session: &VoiceSession,
        event: T,
    ) -> Option<VoiceFuture<'static>> {
        let wiring = lock(&self.wiring).clone()?;
        let hooks = wiring.channel_hooks(&session.room_id, &self.id, &ChannelType::REALTIME_VOICE);
        if !hooks.has_turn_hooks::<T>() {
            return None;
        }
        Some(Box::pin(async move {
            hooks.observe_after_context(&event).await;
            Ok(())
        }))
    }
}
