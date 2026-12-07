//! Run the pipeline stage before the STT consumes the frame. Each bound session
//! owns its tally, including when a recognizer finishes an older utterance late.
use super::{Bound, SpeakerChangeEvent, lock};
use crate::{
    ChannelError, ConversationStore, WeakRoomKit,
    model::ChannelType,
    voice::{
        AudioFrame,
        pipeline::{DiarizationProvider, PipelineSpeaker as Speaker, VadEventType},
    },
};
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Tally {
    pending_seconds: f64,
    // Insertion order breaks ties in favor of the first voice heard.
    heard: Vec<(Option<String>, f64)>,
}

impl Tally {
    fn add(
        &mut self,
        frame: &AudioFrame,
        verdict: Option<&Option<String>>,
    ) -> Result<(), ChannelError> {
        self.pending_seconds += f64::from(u32::try_from(frame.data.len())?)
            / (f64::from(frame.sample_rate)
                * f64::from(frame.channels)
                * f64::from(frame.sample_width));
        if let Some(label) = verdict {
            let seconds = std::mem::take(&mut self.pending_seconds);
            if let Some((_, elapsed)) = self.heard.iter_mut().find(|(id, _)| id == label) {
                *elapsed += seconds;
            } else {
                self.heard.push((label.clone(), seconds));
            }
        }
        Ok(())
    }

    fn take(&mut self) -> Option<Speaker> {
        std::mem::take(self)
            .heard
            .into_iter()
            .rev()
            .max_by(|a, b| a.1.total_cmp(&b.1))
            .map(|(label, _)| Speaker(label))
    }
}

pub(super) struct Stage {
    state: Mutex<State>,
    naming: bool,
    tally: Mutex<Tally>,
}

struct State {
    provider: Option<Arc<dyn DiarizationProvider>>,
    last: Option<String>,
    speaking: bool,
}

impl Stage {
    pub(super) fn new(provider: Arc<dyn DiarizationProvider>, stream: &str, naming: bool) -> Self {
        provider.reset(stream);
        Self {
            naming,
            tally: Mutex::default(),
            state: Mutex::new(State {
                provider: Some(provider),
                last: None,
                speaking: false,
            }),
        }
    }

    pub(super) fn release(&self, stream: &str) {
        if let Some(stage) = lock(&self.state).provider.take() {
            stage.reset(stream);
        }
    }

    pub(super) fn take(&self) -> Option<Speaker> {
        lock(&self.tally).take()
    }

    // A duplex recognizer can yield a network result while its next PCM frame
    // is still in inference. Only delivered frames belong to the current turn.
    pub(super) fn delivered(&self, frame: &AudioFrame, onset: bool) -> Result<(), ChannelError> {
        if !self.naming {
            return Ok(());
        }
        let verdict = frame
            .metadata
            .get("diarization")
            .map(|r| normalized(r.get("speaker_id").and_then(serde_json::Value::as_str)));
        let mut tally = lock(&self.tally);
        if onset {
            *tally = Tally::default();
        }
        tally.add(frame, verdict.as_ref())
    }

    fn process(
        &self,
        bound: &Bound,
        frame: &mut AudioFrame,
        boundary: Option<VadEventType>,
    ) -> Result<Option<SpeakerChangeEvent>, ChannelError> {
        let mut s = lock(&self.state);
        let Some(provider) = s.provider.clone() else {
            return Ok(None);
        };
        match boundary {
            Some(VadEventType::SpeechStart) => {
                s.speaking = true;
            }
            Some(VadEventType::SpeechEnd) => {
                s.speaking = false;
                frame.metadata.insert("vad_speech_end".into(), true.into());
            }
            _ => {}
        }
        if s.speaking {
            frame.metadata.insert("vad_is_speech".into(), true.into());
        }
        let result = provider.process(frame, &bound.session.id)?;
        frame.metadata.shift_remove("diarization");
        let Some(result) = result else {
            return Ok(None);
        };
        if !(0.0..=1.0).contains(&result.confidence) {
            return Err("invalid diarization confidence".into());
        }
        frame.metadata.insert(
            "diarization".into(),
            serde_json::json!({
                "speaker_id": result.speaker_id, "confidence": result.confidence
            }),
        );
        let Some(label) = result.speaker_id.filter(|s| !s.trim().is_empty()) else {
            return Ok(None);
        };
        if s.last.as_ref() == Some(&label) {
            return Ok(None);
        }
        s.last = Some(label.clone());
        Ok(Some(SpeakerChangeEvent::new(
            Arc::clone(&bound.session),
            label,
            Some(result.confidence),
            result.is_new_speaker,
        )))
    }
}

fn normalized(label: Option<&str>) -> Option<String> {
    let label = label?.trim();
    if label.is_empty() {
        return None;
    }
    let suffix = label
        .get(..7)
        .filter(|s| s.eq_ignore_ascii_case("speaker"))
        .and_then(|_| label.get(7..))
        .unwrap_or_default();
    let stripped = suffix.trim_start_matches(|c: char| c.is_whitespace() || "_:#-".contains(c));
    let prefixed = stripped.len() < suffix.len()
        || suffix.starts_with(|c| {
            unicode_general_category::get_general_category(c)
                == unicode_general_category::GeneralCategory::DecimalNumber
        });
    Some(
        if prefixed && !stripped.is_empty() {
            stripped
        } else {
            label
        }
        .to_owned(),
    )
}

pub(super) async fn analyze<S: ConversationStore>(
    kit: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    mut frame: AudioFrame,
    boundary: Option<VadEventType>,
) -> Result<AudioFrame, ChannelError> {
    let Some(stage) = bound.diarization.clone() else {
        return Ok(frame);
    };
    let worker = Arc::clone(bound);
    let (frame, changed) = tokio::task::spawn_blocking(move || {
        let changed = stage.process(&worker, &mut frame, boundary)?;
        Ok::<_, ChannelError>((frame, changed))
    })
    .await??;
    if let Some(event) = changed
        && let Some(kit) = kit.upgrade()
    {
        let hooks = kit.inner.wiring().channel_hooks(
            &bound.session.room_id,
            &bound.session.channel_id,
            &ChannelType::VOICE,
        );
        hooks.observe_after_context(&event).await;
    }
    Ok(frame)
}

#[cfg(test)]
mod tests {
    use super::normalized;
    #[test]
    fn speaker_prefix_accepts_unicode_decimal_digits() {
        assert_eq!(normalized(Some(" Speaker١ ")).as_deref(), Some("١"));
        assert_eq!(
            normalized(Some("Speakerphone")).as_deref(),
            Some("Speakerphone")
        );
        assert!(normalized(Some("   ")).is_none());
    }
}
