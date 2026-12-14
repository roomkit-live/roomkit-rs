//! Provider signal handling and the typed hooks exposed by the channel.
use super::{Entry, Inner, Signal, lock};
use crate::{RealtimeTranscriptionEvent, TranscriptionRole};
use bytes::Bytes;
use roomkit::{
    ChannelError,
    model::{ChannelType, Metadata},
    voice::{AudioLevelEvent, BargeInEvent, PartialTranscriptionEvent, SpeechBoundary},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use serde_json::json;
use std::{sync::Arc, time::Duration};

impl Inner {
    pub(super) async fn handle_signal(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        signal: Signal,
    ) -> Result<(), ChannelError> {
        // A ready transport can issue calls while its provider is connecting.
        // Deferred transports reach this point only when their journal drains.
        if !entry.live() && !matches!(signal, Signal::ToolCall(_) | Signal::CancelCalls(_)) {
            return Ok(());
        }
        if self.provider.full_duplex() && starts_answer(&signal) {
            entry.flows.note_model_output(entry);
        }
        match signal {
            Signal::ToolCall(call) => self.start_call(entry, call),
            Signal::CancelCalls(ids) => {
                if !*entry.ending.borrow() {
                    lock(&entry.calls).abandon(&ids);
                }
            }
            Signal::Audio(data, epoch) => self.output(entry, data, epoch),
            Signal::Response(start) => {
                self.response(entry, start);
                if start && let Some(audio) = &self.audio {
                    audio.engine.set_aec_active(&entry.session.id, true, None);
                }
                self.message(
                    entry,
                    json!({"type":"speaking","speaking":start,"who":"assistant"}),
                )
                .await?;
            }
            Signal::Speech(start) => {
                if self.conference.is_some() {
                    lock(&entry.flows.playback).model_speech(entry, start);
                } else if !self.local_vad() {
                    self.speech(entry, start).await?;
                }
            }
            Signal::Delegation { id, target, depth } => {
                entry.usage.answered();
                self.observe_delegation(entry, id, target, depth).await;
            }
            Signal::Transcription(words) => {
                if !words.text.is_empty() {
                    match words.role {
                        TranscriptionRole::User => entry.usage.heard(),
                        TranscriptionRole::Assistant => entry.usage.answered(),
                    }
                }
                self.retain_words(entry, words);
            }
        }
        Ok(())
    }
    async fn message(&self, entry: &Entry, value: serde_json::Value) -> Result<(), ChannelError> {
        let map: Metadata = serde_json::from_value(value)?;
        if let Err(error) = self.transport.send_message(&entry.session, map).await {
            tracing::debug!(%error, "voice client notification was not delivered");
        }
        Ok(())
    }

    pub(super) async fn speech(&self, entry: &Entry, start: bool) -> Result<(), ChannelError> {
        let s = &entry.session;
        let mut interrupted = None;
        let mut cut = None;
        entry.usage.heard();
        if !self.provider.full_duplex() {
            let playing = self.transport.is_playing(s);
            {
                let mut p = lock(&entry.flows.playback);
                if p.speech(start, playing) {
                    interrupted = Some(p.last_text.clone());
                    cut = Some(p.cut_position());
                }
                if start {
                    entry.usage.cut();
                    lock(&entry.flows.rates).interrupt()?;
                }
                p.publish_idle(entry);
            }
            if start {
                self.transport.interrupt(s);
                if let Some(audio) = &self.audio {
                    audio.engine.set_aec_active(&s.id, false, None);
                }
                self.message(entry, json!({"type":"clear_audio"})).await?;
            }
            if self.local_vad() {
                self.signal_activity(entry, start, cut).await?;
            } else if let Some((ms, _)) = cut {
                self.provider.truncate_audio(s, ms).await?;
            }
        }
        self.speech_hooks(entry, start, interrupted, cut.map_or(0, |(ms, _)| ms))
            .await
    }

    async fn signal_activity(
        &self,
        entry: &Entry,
        start: bool,
        cut: Option<(u64, bool)>,
    ) -> Result<(), ChannelError> {
        let s = &entry.session;
        if let Some((ms, responding)) = cut {
            if responding || self.provider.is_responding(&s.id) {
                self.provider.interrupt(s).await?;
            }
            self.provider.truncate_audio(s, ms).await?;
        }
        if start {
            self.provider.send_activity_start(s).await
        } else {
            self.provider.send_activity_end(s).await
        }
    }

    async fn speech_hooks(
        &self,
        entry: &Entry,
        start: bool,
        interrupted: Option<String>,
        position: u64,
    ) -> Result<(), ChannelError> {
        let s = &entry.session;
        let wiring = lock(&self.wiring).clone();
        if let Some(wiring) = wiring {
            let hooks = wiring.channel_hooks(&s.room_id, &self.id, &ChannelType::REALTIME_VOICE);
            if let Some(interrupted_text) = interrupted {
                hooks
                    .observe_and_wait(&BargeInEvent {
                        session: Arc::clone(s),
                        interrupted_text,
                        audio_position_ms: position,
                        timestamp: SystemEnvironment.now(),
                    })
                    .await;
            }
            if start {
                hooks
                    .observe_and_wait(&SpeechBoundary::<true>(Arc::clone(s)))
                    .await;
            } else {
                hooks
                    .observe_and_wait(&SpeechBoundary::<false>(Arc::clone(s)))
                    .await;
            }
            self.message(
                entry,
                json!({"type":"speaking","speaking":start,"who":"user"}),
            )
            .await?;
        }
        Ok(())
    }
    pub(super) async fn transcribe(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        words: super::Words,
    ) -> Result<(), ChannelError> {
        let Some(wiring) = lock(&self.wiring).clone() else {
            return Ok(());
        };
        if self.conference.is_some() {
            if words.role == TranscriptionRole::Assistant && !words.text.is_empty() {
                let s = &entry.session;
                self.transport
                    .send_transcription(
                        s,
                        &words.text,
                        Some(if words.done { "assistant" } else { "partial" }),
                    )
                    .await?;
                if words.done && !words.text.trim().is_empty() {
                    wiring
                        .conference_transcript(
                            s,
                            self.provider.name(),
                            words.text.trim(),
                            words.depth,
                        )
                        .await?;
                }
            }
            return Ok(());
        }
        if !words.done {
            return self.partial_transcript(entry, &wiring, words).await;
        }
        let super::Words {
            text, role, depth, ..
        } = words;
        let Some(text) = self.remaining_speech(entry, text, role, depth) else {
            return Ok(());
        };
        let s = &entry.session;
        let hooks = wiring.channel_hooks(&s.room_id, &self.id, &ChannelType::REALTIME_VOICE);
        let mut event = RealtimeTranscriptionEvent::new(Arc::clone(s), text, role, true);
        event.was_barge_in =
            role == TranscriptionRole::User && lock(&entry.flows.playback).take_barge_in();
        let decision = hooks.run(event).await;
        if decision.blocked.is_some() {
            return Ok(());
        }
        let text = decision.payload.text;
        self.message(
            entry,
            json!({"type":"transcription","text":text,"role":role,"is_final":true}),
        )
        .await?;
        if role == TranscriptionRole::Assistant {
            lock(&entry.flows.playback).last_text.clone_from(&text);
        }
        let emit = lock(&self.options).emit_transcription_events;
        if emit && !roomkit_core::rules::transcript::is_blank(&text) {
            wiring
                .voice_transcript(
                    s,
                    self.provider.name(),
                    text,
                    role == TranscriptionRole::Assistant,
                    depth,
                )
                .await?;
        }
        Ok(())
    }
    async fn partial_transcript(
        &self,
        entry: &Entry,
        wiring: &roomkit::turns::TurnWiring,
        words: super::Words,
    ) -> Result<(), ChannelError> {
        let super::Words { text, role, .. } = words;
        let s = &entry.session;
        let hooks = wiring.channel_hooks(&s.room_id, &self.id, &ChannelType::REALTIME_VOICE);
        self.message(
            entry,
            json!({"type":"transcription","text":text,"role":role,"is_final":false}),
        )
        .await?;
        if hooks.has_turn_hooks::<PartialTranscriptionEvent>() {
            hooks
                .observe_after_context(&PartialTranscriptionEvent {
                    session: Arc::clone(s),
                    text,
                    role: match role {
                        TranscriptionRole::Assistant => "assistant",
                        TranscriptionRole::User => "user",
                    }
                    .into(),
                    confidence: 0.0,
                    is_stable: false,
                    language: None,
                    timestamp: SystemEnvironment.now(),
                })
                .await;
        }
        Ok(())
    }
    pub(super) async fn audio_level(&self, entry: &Entry, data: &Bytes, output: bool) {
        let Some(wiring) = lock(&self.wiring).clone() else {
            return;
        };
        let s = &entry.session;
        let hooks = wiring.channel_hooks(&s.room_id, &self.id, &ChannelType::REALTIME_VOICE);
        let listen = if output {
            hooks.has_turn_hooks::<AudioLevelEvent<false>>()
        } else {
            hooks.has_turn_hooks::<AudioLevelEvent<true>>()
        };
        if !listen {
            return;
        }
        let now = wiring.voice_instant();
        {
            let mut levels = lock(&entry.flows.levels);
            let prev = if output { &mut levels.1 } else { &mut levels.0 };
            if prev.is_some_and(|then| {
                now.saturating_duration_since(then) < Duration::from_millis(100)
            }) {
                return;
            }
            *prev = Some(now);
        }
        let level_db = rms_db(data);
        let timestamp = SystemEnvironment.now();
        if output {
            hooks
                .observe_after_context(&AudioLevelEvent::<false> {
                    session: Arc::clone(s),
                    level_db,
                    timestamp,
                })
                .await;
        } else {
            hooks
                .observe_after_context(&AudioLevelEvent::<true> {
                    session: Arc::clone(s),
                    level_db,
                    timestamp,
                })
                .await;
        }
    }
}

/// The first audible PCM block or nonempty partial assistant transcript can
/// start the answer to a tool result inside an already-open response.
fn starts_answer(signal: &Signal) -> bool {
    match signal {
        Signal::Audio(data, _) => audible(data),
        Signal::Transcription(words) => {
            !words.done && words.role == TranscriptionRole::Assistant && !words.text.is_empty()
        }
        Signal::ToolCall(_)
        | Signal::CancelCalls(_)
        | Signal::Speech(_)
        | Signal::Response(_)
        | Signal::Delegation { .. } => false,
    }
}

/// Whether a block of PCM holds more than silence.
pub(super) fn audible(data: &[u8]) -> bool {
    mean_square(data) > (32768.0_f64 * 0.001).powi(2)
}

fn rms_db(data: &[u8]) -> f64 {
    (20.0 * (mean_square(data).sqrt() / 32768.0).log10()).max(-60.0)
}

fn mean_square(data: &[u8]) -> f64 {
    let (samples, _) = data.as_chunks::<2>();
    let count = samples.len();
    if count == 0 {
        return 0.0;
    }
    let energy: f64 = samples
        .iter()
        .map(|pair| f64::from(i16::from_le_bytes(*pair)).powi(2))
        .sum();
    #[expect(
        clippy::cast_precision_loss,
        reason = "an allocated audio frame length is exact within the precision needed for a decibel reading"
    )]
    {
        energy / count as f64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pcm16_activity_uses_the_full_frame_energy_and_ignores_a_trailing_byte() {
        let audible =
            |bytes: &'static [u8]| starts_answer(&Signal::Audio(Bytes::from_static(bytes), 0));
        assert!(!audible(&[]));
        assert!(!audible(&[255]));
        assert!(!audible(&[8, 0, 248, 255]));
        assert!(!audible(&[32, 0]));
        assert!(audible(&[33, 0, 0]));
        assert!(!audible(&[33, 0, 0, 0]));
    }
}
