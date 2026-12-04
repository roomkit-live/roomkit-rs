//! Keep the next model turn consistent with what its listener heard.
use super::Bound;
use crate::{
    ChannelError, CommitEventOptions, ConversationStore, DeliveryHandle, InboundResult, RoomKit,
    UpdateEventOptions,
    model::{ChannelType, EventContent, EventSource, EventStatus, RoomEvent, Visibility},
    voice::BargeInEvent,
};
use std::{sync::Arc, time::Duration};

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
    heard: Option<Duration>,
) -> Result<(), ChannelError> {
    let session = &bound.session;
    let ms = heard.map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    let hooks = kit.inner.wiring().channel_hooks(
        &session.room_id,
        &session.channel_id,
        &ChannelType::VOICE,
    );
    let words = super::lock(&bound.words).clone();
    hooks
        .observe_after_context(&BargeInEvent::new(Arc::clone(session), words, ms))
        .await;
    let Some(heard) = heard else {
        return Ok(());
    };
    let expected = *super::lock(&bound.duration);
    if expected.is_some_and(|d| heard >= d && !d.is_zero()) {
        return Ok(());
    }
    for answer in result.response_events {
        if !matches!(&answer.content, EventContent::Text(t) if !t.body.trim().is_empty()) {
            continue;
        }
        if heard.is_zero() {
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
        } else {
            let mut record = RoomEvent::new(
                session.room_id.clone(),
                EventSource::new(session.channel_id.clone(), ChannelType::VOICE),
                answer.content,
            );
            record.visibility = Visibility::Internal;
            record.status = EventStatus::Delivered;
            record.metadata = serde_json::from_value(serde_json::json!({
                "interrupted": true, "played_ms": ms, "voice_session_id": session.id,
                "answer_channel_id": answer.source.channel_id, "answer_responds_to": answer.responds_to
            }))?;
            if let Some(total) = expected.filter(|d| !d.is_zero()) {
                record.metadata.insert(
                    "played_percentage".into(),
                    ((heard.as_secs_f64() / total.as_secs_f64() * 1000.0).round() / 10.0).into(),
                );
            }
            kit.commit_event(&session.room_id, record, CommitEventOptions::default())
                .await?;
        }
    }
    Ok(())
}
