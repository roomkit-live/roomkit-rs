//! Session recorder notifications are distinct from room recording tracks.
use super::{Inner, lock};
use roomkit::{
    TurnPayload,
    model::{ChannelType, Metadata},
    voice::{RecordingStartedEvent, RecordingStoppedEvent, VoiceFuture, VoiceSession},
};
use std::sync::Arc;

impl Inner {
    pub(super) fn wire_audio(self: &Arc<Self>) {
        self.observe_playback();
        let Some(processing) = &self.audio else {
            return;
        };
        let engine = &processing.engine;
        let weak = Arc::downgrade(self);
        engine.on_recording_started(move |session, handle| {
            weak.upgrade()?.recording_hook(
                &session,
                &handle.id,
                None,
                RecordingStartedEvent {
                    id: handle.id.clone(),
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
                &result.id,
                Some(result.duration_seconds),
                RecordingStoppedEvent {
                    id: result.id.clone(),
                    room_id: session.room_id.to_string(),
                    session: Some(Arc::clone(&session)),
                    duration_seconds: result.duration_seconds,
                    urls: result.urls,
                    ..Default::default()
                },
            )
        });
    }

    fn recording_hook<T: TurnPayload>(
        &self,
        session: &VoiceSession,
        id: &str,
        duration: Option<f64>,
        event: T,
    ) -> Option<VoiceFuture<'static>> {
        let wiring = lock(&self.wiring).clone()?;
        let hooks = wiring.channel_hooks(&session.room_id, &self.id, &ChannelType::REALTIME_VOICE);
        let room = session.realtime.get().and_then(|b| b.room.clone());
        let mut data = Metadata::from_iter([
            ("id".into(), id.into()),
            ("session_id".into(), session.id.clone().into()),
        ]);
        let kind = if let Some(duration) = duration {
            data.insert("duration_seconds".into(), duration.into());
            "recording_stopped"
        } else {
            "recording_started"
        };
        let entry = self.entry(session);
        let immediate = duration.is_none() && room.is_some() && !hooks.has_turn_hooks::<T>();
        let started = entry
            .as_ref()
            .and_then(|e| lock(&e.flows.start_report).take());
        let report: VoiceFuture<'static> = Box::pin(async move {
            if let Some(started) = started {
                let _ = started.await;
            }
            let room = room.ok_or("recording has no admitted room")?;
            if !hooks.observe_in_room(&event, Some(&room)).await {
                return Err("recording room is unavailable or has been replaced".into());
            }
            hooks.emit(kind, data).await;
            Ok(())
        });
        if immediate && let Some(entry) = entry {
            // Without a start hook, admit even a synchronous replay. Only
            // the stop notification must wait for the framework event.
            let (sent, received) = tokio::sync::oneshot::channel();
            *lock(&entry.flows.start_report) = Some(received);
            entry.runtime.spawn(async move {
                let _sent = sent;
                if let Err(error) = report.await {
                    tracing::warn!(%error, "could not announce recording start");
                }
            });
            return None;
        }
        Some(report)
    }
}
