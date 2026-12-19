//! Translate service reports to room-scoped observers. The service never owns the channel.
use super::{BotSession, ConferenceChannel, ConferenceTrack, TrackCallback, TrackKind};
use crate::{
    ChannelError, ConversationStore, HookTrigger, SessionStartedEvent,
    model::{ChannelType, RoomId, SystemContent},
    tasks::Marks,
};
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Clone, Copy)]
enum Signal {
    Published,
    Unpublished,
    Muted,
    Unmuted,
}

impl Signal {
    fn hook(self) -> (HookTrigger, &'static str) {
        match self {
            Self::Published => (HookTrigger::OnConferenceTrackPublished, "published"),
            Self::Unpublished => (HookTrigger::OnConferenceTrackUnpublished, "unpublished"),
            Self::Muted => (HookTrigger::OnConferenceTrackMuted, "muted"),
            Self::Unmuted => (HookTrigger::OnConferenceTrackUnmuted, "unmuted"),
        }
    }
}

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) fn listen(&self) {
        let service = &self.0.backend;
        service.on_track_published(self.track_callback(Signal::Published));
        service.on_track_unpublished(self.track_callback(Signal::Unpublished));
        service.on_track_muted(self.track_callback(Signal::Muted));
        service.on_track_unmuted(self.track_callback(Signal::Unmuted));
        let weak = Arc::downgrade(&self.0);
        service.on_active_speaker_changed(Arc::new(move |room, id| {
            let channel = weak.upgrade().map(Self);
            Box::pin(async move {
                if let Some(ch) = channel {
                    ch.signal(
                        &room,
                        HookTrigger::OnActiveSpeakerChanged,
                        "conference_active_speaker",
                        format!("Active speaker is {id}"),
                        json!({"participant_id":id}),
                    )
                    .await?;
                }
                Ok(())
            })
        }));
        let weak = Arc::downgrade(&self.0);
        service.on_connection_quality(Arc::new(move |room, id, quality| {
            let channel = weak.upgrade().map(Self);
            Box::pin(async move {
                if let Some(ch) = channel {
                    ch.signal(
                        &room,
                        HookTrigger::OnConnectionQualityChanged,
                        "conference_connection_quality",
                        format!("Connection quality of {id} is {quality}"),
                        json!({"participant_id":id,"quality":quality}),
                    )
                    .await?;
                }
                Ok(())
            })
        }));
        let weak = Arc::downgrade(&self.0);
        service.on_bot_session_ended(Arc::new(move |bot, _| {
            let channel = weak.upgrade().map(Self);
            Box::pin(async move {
                if let Some(ch) = channel {
                    ch.lost(bot).await;
                }
                Ok(())
            })
        }));
        let weak = Arc::downgrade(&self.0);
        service.on_track_video(Arc::new(move |track, frame| {
            if let Some(ch) = weak.upgrade().map(Self)
                && let Ok(kit) = ch.kit()
                && ch.registered(&kit)
            {
                ch.video(&track, frame);
            }
            Box::pin(async { Ok(()) })
        }));
        let weak = Arc::downgrade(&self.0);
        service.on_track_audio(Arc::new(move |track, frame| {
            if let Some(ch) = weak.upgrade().map(Self)
                && let Ok(kit) = ch.kit()
                && ch.registered(&kit)
            {
                ch.audio(&track, frame);
            }
            Box::pin(async { Ok(()) })
        }));
    }

    pub(super) async fn started(&self, bot: &Arc<BotSession>) {
        if let Ok(kit) = self.kit() {
            let mut event = SessionStartedEvent::new(
                bot.room_id.clone(),
                self.0.id.clone(),
                ChannelType::CONFERENCE,
                bot.identity.clone(),
            );
            event.bot_session = Some(Arc::clone(bot));
            kit.inner.observe_session_start(event).await;
        }
    }

    pub(super) async fn signal(
        &self,
        room: &RoomId,
        trigger: HookTrigger,
        code: &str,
        body: String,
        mut data: Value,
    ) -> Result<(), ChannelError> {
        let Ok(lifetime) = self.attachment(room) else {
            return Ok(());
        };
        if !self.bound(&self.kit()?, room, &lifetime).await? {
            return Ok(());
        }
        let (unit, _work) = self.activity(room, &lifetime)?;
        if let Some(bag) = data.as_object_mut() {
            bag.insert("channel_id".to_owned(), json!(self.0.id));
        }
        let content = SystemContent {
            body,
            code: Some(code.to_owned()),
            data: serde_json::from_value(data)?,
        };
        Marks::current()
            .with(unit)
            .scoped(self.kit()?.conference_hook(room, trigger, content))
            .await?;
        Ok(())
    }

    fn track_callback(&self, signal: Signal) -> TrackCallback {
        let weak = Arc::downgrade(&self.0);
        Arc::new(move |room, track| {
            let channel = weak.upgrade().map(Self);
            Box::pin(async move {
                if let Some(ch) = channel
                    && room == track.room_id
                    && track.participant_id.as_str() != ch.0.options.bot_identity
                {
                    ch.report_track(signal, track).await?;
                }
                Ok(())
            })
        })
    }

    async fn report_track(
        &self,
        signal: Signal,
        track: ConferenceTrack,
    ) -> Result<(), ChannelError> {
        let room = &track.room_id;
        let snapshot = self.observe(room);
        let Ok(lifetime) = self.attachment(room) else {
            return Ok(());
        };
        if !self.bound(&self.kit()?, room, &lifetime).await? {
            return Ok(());
        }
        let id = &track.id;
        let publisher = &track.participant_id;
        if matches!(signal, Signal::Unpublished) {
            self.release(room, id).await;
        }
        if track.kind != TrackKind::Audio && matches!(signal, Signal::Muted | Signal::Unmuted) {
            self.mute_video(&track, matches!(signal, Signal::Muted));
        }
        let token = if matches!(signal, Signal::Published) {
            self.reserve(&track, &snapshot)
        } else {
            None
        };
        let (hook, verb) = signal.hook();
        let message = match signal {
            Signal::Muted | Signal::Unmuted => format!("Track {id} of {publisher} is {verb}"),
            Signal::Published | Signal::Unpublished => format!("Track {id} {verb}"),
        };
        self.signal(
            room,
            hook,
            &format!("conference_track_{verb}"),
            message,
            json!({"participant_id":publisher,"track_id":id,"kind":track.kind}),
        )
        .await?;
        if self.activity(room, &lifetime).is_err() {
            return Ok(());
        }
        if track.kind == TrackKind::ScreenShare {
            let (event, action) = match signal {
                Signal::Published => (HookTrigger::OnScreenShareStarted, "started"),
                Signal::Unpublished => (HookTrigger::OnScreenShareStopped, "stopped"),
                Signal::Muted | Signal::Unmuted => return Ok(()),
            };
            self.signal(
                room,
                event,
                &format!("screen_share_{action}"),
                format!("Screen share {action} by {publisher}"),
                json!({"participant_id":publisher,"track_id":id}),
            )
            .await?;
        }
        if let Some(token) = token {
            if self.joining(room) {
                // The initial publication can be part of the join handshake.
                let channel = self.clone();
                self.background(async move {
                    if channel.subscribe(token, &lifetime).await.is_err() {
                        tracing::warn!("conference catch-up subscription failed");
                    }
                });
            } else {
                self.subscribe(token, &lifetime).await?;
            }
        }
        Ok(())
    }
}
