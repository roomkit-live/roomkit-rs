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

pub(super) struct SpeakerCut {
    pub(super) playback: Playback,
    pub(super) position: Option<Duration>,
}

/// Only cut the reply that owns the speaker. Other diarized turns may still be thinking.
pub(super) fn cut_speaker_reply(bound: &Bound, backend: Option<&dyn crate::voice::VoiceBackend>) {
    let playback = super::lock(&bound.playing).clone();
    let Some((_, Some(id), _)) = &playback.answer else {
        return;
    };
    let Some(sender) = super::lock(&bound.speaker_replies).remove(id) else {
        return;
    };
    let position = backend.and_then(|b| b.rendered_audio(&bound.session));
    if sender.send(SpeakerCut { playback, position }).is_err() {
        return;
    }
    bound.cut.send_modify(|n| *n = n.wrapping_add(1));
    if let Some(backend) = backend {
        backend.interrupt(&bound.session);
    }
}

/// A snapshot starts when this session takes the speaker. Text advances only
/// as the synthesizer consumes it. A direct greeting has no response identity.
#[derive(Clone, Default)]
pub(super) struct Playback {
    pub(super) start: Option<Duration>,
    pub(super) duration: Option<Duration>,
    pub(super) words: String,
    answer: Option<(ChannelId, Option<EventId>, Option<String>)>,
}

impl Playback {
    pub(super) fn new(event: Option<&RoomEvent>, words: &str, start: Option<Duration>) -> Self {
        Self {
            start,
            words: words.to_owned(),
            answer: event.map(|e| {
                (
                    e.source.channel_id.clone(),
                    e.responds_to.clone(),
                    e.correlation_id.clone(),
                )
            }),
            duration: None,
        }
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
        &session.room_id,
        &session.channel_id,
        &ChannelType::VOICE,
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
        return mark_unheard(kit, session, answers).await;
    }
    if let Some(answer) = answer
        && let Some(note) = playback.cut_note(session, answer, heard)
    {
        kit.commit_event(&session.room_id, note, CommitEventOptions::default())
            .await?;
    }
    Ok(())
}

async fn mark_unheard<S: ConversationStore>(
    kit: &RoomKit<S>,
    session: &VoiceSession,
    answers: Vec<RoomEvent>,
) -> Result<(), ChannelError> {
    for answer in answers {
        if !matches!(&answer.content, EventContent::Text(t) if !t.body.trim().is_empty()) {
            continue;
        }
        let mut metadata = answer.metadata;
        metadata.insert("cancellation_reason".into(), crate::SUPERSEDED.into());
        kit.update_event(
            &session.room_id,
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
        self,
        session: &VoiceSession,
        answer: &RoomEvent,
        heard: Duration,
    ) -> Option<RoomEvent> {
        let expected = self.duration.filter(|d| !d.is_zero());
        if self.words.trim().is_empty() || expected.is_some_and(|d| heard >= d) {
            return None;
        }
        let mut record = RoomEvent::new(
            session.room_id.clone(),
            EventSource::new(session.channel_id.clone(), ChannelType::VOICE),
            TextContent::new(self.words),
        );
        record.visibility = Visibility::Internal;
        record.status = EventStatus::Delivered;
        record.metadata = [
            ("interrupted".into(), true.into()),
            (
                "played_ms".into(),
                u64::try_from(heard.as_millis()).unwrap_or(u64::MAX).into(),
            ),
            ("voice_session_id".into(), session.id.clone().into()),
            (
                "answer_channel_id".into(),
                answer.source.channel_id.as_str().into(),
            ),
            (
                "answer_responds_to".into(),
                serde_json::json!(answer.responds_to),
            ),
        ]
        .into_iter()
        .collect();
        if let Some(total) = expected {
            record.metadata.insert(
                "played_percentage".into(),
                ((heard.as_secs_f64() / total.as_secs_f64() * 1000.0).round() / 10.0).into(),
            );
        }
        Some(record)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{ParticipantId, RoomId};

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
        let playback = Playback::new(Some(&row), "visible", Some(Duration::from_millis(7)));
        assert!(playback.matches(&row));
        let mut other = row.clone();
        other.correlation_id = Some("second".into());
        assert!(!playback.matches(&other));
        let note = playback
            .cut_note(&session, &row, Duration::from_millis(25))
            .unwrap();
        assert_eq!(note.content, TextContent::new("visible").into());
        assert_eq!(note.metadata["played_ms"], 25);
        assert_eq!(row.content, TextContent::new("visible [private]").into());
        Ok(())
    }
}
