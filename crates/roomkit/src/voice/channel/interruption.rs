//! Keep the next model turn consistent with what its listener heard.
use super::Bound;
use crate::{
    ChannelError, CommitEventOptions, ConversationStore, DeliveryHandle, InboundResult, RoomKit,
    UpdateEventOptions,
    model::{
        ChannelId, ChannelType, EventContent, EventId, EventSource, EventStatus, RoomEvent,
        TextContent, Visibility,
    },
    voice::{BargeInEvent, VoiceSession},
};
use std::{sync::Arc, time::Duration};

/// Drop queued audio only on transports that advertise cancellation.
/// Synchronous transports still receive their local stop signal.
pub(super) async fn cancel(backend: &dyn crate::voice::VoiceBackend, session: &VoiceSession) {
    use crate::voice::VoiceCapability;
    if backend.capabilities() & VoiceCapability::INTERRUPTION == VoiceCapability::NONE {
        backend.interrupt(session);
    } else if let Err(error) = backend.cancel_audio(session).await {
        tracing::warn!(%error, "could not cancel queued voice audio");
    }
}

pub(super) struct SpeakerCut {
    pub(super) playback: Playback,
    pub(super) position: Option<Duration>,
}

/// Only cut the reply that owns the speaker. Other diarized turns may still be thinking.
pub(super) fn cut_speaker_reply(bound: &Bound, backend: Option<&dyn crate::voice::VoiceBackend>) {
    let position = backend.and_then(|b| b.rendered_audio(&bound.session));
    let mut playback = super::lock(&bound.playing);
    let Some((_, Some(id), _)) = &playback.answer else {
        return;
    };
    let Some(sender) = super::lock(&bound.speaker_replies).remove(id) else {
        return;
    };
    if sender
        .send(SpeakerCut {
            playback: playback.clone(),
            position,
        })
        .is_err()
    {
        return;
    }
    playback.freeze(position);
    drop(playback);
    bound.cut.send_modify(|n| *n = n.wrapping_add(1));
}

/// A snapshot starts when this session takes the speaker. Text advances only
/// as the synthesizer consumes it. A direct greeting has no response identity.
#[derive(Clone, Default)]
pub(super) struct Playback {
    pub(super) start: Option<Duration>,
    pub(super) duration: Option<Duration>,
    pub(super) words: String,
    utterance_id: Option<u64>,
    first_audio: Option<tokio::time::Instant>,
    produced: Option<Duration>,
    stopped_at: Option<Duration>,
    answer: Option<(ChannelId, Option<EventId>, Option<String>)>,
}

impl Playback {
    pub(super) fn new(
        id: u64,
        event: Option<&RoomEvent>,
        words: &str,
        start: Option<Duration>,
    ) -> Self {
        Self {
            utterance_id: Some(id),
            start,
            words: words.to_owned(),
            answer: event.map(|e| {
                (
                    e.source.channel_id.clone(),
                    e.responds_to.clone(),
                    e.correlation_id.clone(),
                )
            }),
            ..Default::default()
        }
    }

    pub(super) fn waiting_for_audio(&self, id: u64, turns: &super::unheard::Unheard) -> bool {
        self.utterance_id == Some(id)
            && self.first_audio.is_none()
            && self
                .answer
                .as_ref()
                .is_some_and(|(_, input, _)| turns.first_audio(input.as_ref()).is_some())
    }

    pub(super) fn audible(&self, id: u64) -> bool {
        self.utterance_id == Some(id) && self.first_audio.is_some()
    }

    pub(super) fn note_chunk(&mut self, duration: Option<Duration>) {
        self.first_audio
            .get_or_insert_with(tokio::time::Instant::now);
        self.produced = duration;
    }

    pub(super) fn timing(
        &self,
        id: u64,
        position: Option<Duration>,
    ) -> Option<(Duration, Option<Duration>)> {
        (self.utterance_id == Some(id)).then(|| (self.played(position), self.duration))
    }

    // Some transports clear their position as soon as they receive interrupt().
    pub(super) fn freeze(&mut self, position: Option<Duration>) -> Duration {
        let heard = self.played(position);
        self.stopped_at = Some(heard);
        heard
    }

    pub(super) fn played(&self, position: Option<Duration>) -> Duration {
        if let Some(heard) = self.stopped_at {
            return heard;
        }
        if let Some((start, end)) = self.start.zip(position) {
            return end.saturating_sub(start);
        }
        let elapsed = self
            .first_audio
            .map_or(Duration::ZERO, |start| start.elapsed());
        self.produced
            .map_or(elapsed, |produced| elapsed.min(produced))
    }

    fn matches(&self, event: &RoomEvent) -> bool {
        self.answer
            .as_ref()
            .is_some_and(|(source, responds_to, correlation)| {
                source == &event.source.channel_id
                    && responds_to == &event.responds_to
                    && correlation == &event.correlation_id
            })
    }
}

pub(super) struct Active(pub(super) DeliveryHandle);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.cancel_unwaited("voice_session_stopped");
    }
}

pub(super) async fn record<S: ConversationStore>(
    kit: &RoomKit<S>,
    bound: &Bound,
    result: InboundResult,
    playback: Playback,
    position: Option<Duration>,
    turn_start: Option<Duration>,
) -> Result<(), ChannelError> {
    let session = &bound.session;
    let answer = result.response_events.iter().find(|e| {
        playback.matches(e)
            && matches!(&e.content, EventContent::Text(t) if !t.body.trim().is_empty())
    });
    let heard = position.and_then(|position| {
        if answer.is_some() {
            playback.start.map(|s| position.saturating_sub(s))
        } else {
            Some(Duration::ZERO)
        }
    });
    let ms = heard.map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let hooks = kit.inner.wiring().channel_hooks(
        &bound.room_id,
        session.routing_channel(),
        &bound.channel_type,
    );
    let words = answer.map_or_else(String::new, |_| playback.words.clone());
    hooks
        .observe_after_context(&BargeInEvent::new(Arc::clone(session), words, ms))
        .await;
    let Some(heard) = heard else {
        return Ok(());
    };
    if heard.is_zero() {
        let mut answers = result.response_events;
        // Other answers to this input may already have played before this one took the speaker.
        if turn_start
            .zip(position)
            .is_none_or(|(start, end)| end != start)
        {
            answers.retain(|row| playback.matches(row));
        }
        return mark_unheard(kit, &bound.room_id, answers).await;
    }
    if bound.playback_history.keep_partial
        && answer.is_some()
        && let Some(mut note) = playback.cut_note(session, &bound.channel_type, heard)
    {
        note.room_id.clone_from(&bound.room_id);
        kit.commit_event(&bound.room_id, note, CommitEventOptions::default())
            .await?;
    }
    Ok(())
}

pub(super) async fn supersede<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: &crate::model::RoomId,
    handle: &DeliveryHandle,
) -> Result<(), ChannelError> {
    let result = handle
        .cancel(crate::CancelOptions {
            reason: crate::SUPERSEDED.into(),
            ..Default::default()
        })
        .await?;
    mark_unheard(kit, room, result.response_events).await
}

async fn mark_unheard<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: &crate::model::RoomId,
    answers: Vec<RoomEvent>,
) -> Result<(), ChannelError> {
    for answer in answers {
        if answer.r#type != crate::model::EventType::Message {
            continue;
        }
        let mut metadata = answer.metadata;
        metadata.insert("cancelled".into(), true.into());
        metadata.insert("cancellation_reason".into(), crate::SUPERSEDED.into());
        kit.update_event(
            room,
            &answer.id,
            UpdateEventOptions {
                metadata: Some(metadata),
                ..Default::default()
            },
        )
        .await?;
    }
    Ok(())
}

impl Playback {
    fn cut_note(
        &self,
        session: &VoiceSession,
        kind: &ChannelType,
        heard: Duration,
    ) -> Option<RoomEvent> {
        if self.duration.is_some_and(|d| !d.is_zero() && heard >= d) {
            return None;
        }
        self.interruption_note(session, kind, heard)
    }

    pub(super) fn interruption_note(
        &self,
        session: &VoiceSession,
        kind: &ChannelType,
        heard: Duration,
    ) -> Option<RoomEvent> {
        if self.words.trim().is_empty() {
            return None;
        }
        let mut record = interruption_note(session, kind, &self.words, heard, self.duration);
        if let Some((channel, responds_to, _)) = &self.answer {
            record
                .metadata
                .insert("answer_channel_id".into(), channel.as_str().into());
            record
                .metadata
                .insert("answer_responds_to".into(), serde_json::json!(responds_to));
        }
        Some(record)
    }
}

fn interruption_note(
    session: &VoiceSession,
    kind: &ChannelType,
    words: &str,
    played: Duration,
    total: Option<Duration>,
) -> RoomEvent {
    let mut event = RoomEvent::new(
        session.routing_room(),
        EventSource::new(session.routing_channel().clone(), kind.clone()),
        TextContent::new(words),
    );
    event.visibility = Visibility::Internal;
    event.status = EventStatus::Delivered;
    event.metadata.insert("interrupted".into(), true.into());
    event
        .metadata
        .insert("voice_session_id".into(), session.id.clone().into());
    event.metadata.insert(
        "played_ms".into(),
        u64::try_from(played.as_millis()).unwrap_or(u64::MAX).into(),
    );
    if let Some(total) = total.filter(|d| !d.is_zero()) {
        let fraction = played.min(total).as_secs_f64() / total.as_secs_f64();
        event.metadata.insert(
            "played_percentage".into(),
            ((fraction * 1000.0).round() / 10.0).into(),
        );
    }
    event
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ParticipantId, RoomId};

    // Python: tests/test_voice_played_position.py::test_barge_in_threshold_ignores_synthesis_latency
    #[tokio::test(start_paused = true)]
    async fn played_position_excludes_synthesis_and_a_stalled_output() {
        let mut playback = Playback::default();
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(playback.played(None), Duration::ZERO);
        playback.note_chunk(Some(Duration::from_millis(100)));
        tokio::time::advance(Duration::from_millis(30)).await;
        assert_eq!(playback.played(None), Duration::from_millis(30));
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(playback.played(None), Duration::from_millis(100));
        playback.start = Some(Duration::from_millis(500));
        assert_eq!(
            playback.played(Some(Duration::from_millis(520))),
            Duration::from_millis(20)
        );
        playback.freeze(Some(Duration::from_millis(520)));
        assert_eq!(
            playback.played(Some(Duration::ZERO)),
            Duration::from_millis(20)
        );
    }

    #[test]
    fn a_cut_uses_the_spoken_copy_and_only_the_playing_response() -> Result<(), ChannelError> {
        let room = RoomId::new("room")?;
        let session = VoiceSession::new(
            "headset".into(),
            room.clone(),
            ParticipantId::new("user")?,
            ChannelId::new("voice")?,
            crate::voice::VoiceSessionOptions::default(),
        );
        let mut row = RoomEvent::new(
            room,
            EventSource::new(ChannelId::new("assistant")?, ChannelType::AI),
            TextContent::new("visible [private]"),
        );
        row.correlation_id = Some("first".into());
        let playback = Playback::new(3, Some(&row), "visible", Some(Duration::from_millis(7)));
        assert!(playback.matches(&row));
        let mut other = row.clone();
        other.correlation_id = Some("second".into());
        assert!(!playback.matches(&other));
        let note = playback
            .cut_note(&session, &ChannelType::VOICE, Duration::from_millis(25))
            .unwrap();
        assert_eq!(note.content, TextContent::new("visible").into());
        assert_eq!(note.metadata["played_ms"], 25);
        assert_eq!(row.content, TextContent::new("visible [private]").into());
        Ok(())
    }
}
