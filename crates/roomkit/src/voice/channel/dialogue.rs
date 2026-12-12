//! A provider's optional synthesis history is private to the bound session.
use super::{VoiceChannelOptions, lock};
use crate::{
    ChannelError,
    voice::{
        AudioChunk, AudioFrame, AudioFrameOptions, ConversationTurn, TtsContext, TtsContextLevel,
        transcription::TranscriptionRole,
    },
};
use std::{sync::Mutex, time::Duration};

/// History limits for synthesis providers (RFC §12.2.2).
#[derive(Clone, Debug, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TtsContextConfig {
    /// Retain turns when the provider requests them.
    pub enabled: bool,
    /// Include audio for audio-aware providers. Off by default.
    pub include_audio: bool,
    /// Number of recent turns to retain.
    pub max_turns: usize,
    /// Audio budget per session. Older turns retain their text.
    pub max_audio_seconds: f64,
}
impl Default for TtsContextConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            include_audio: false,
            max_turns: 20,
            max_audio_seconds: 120.0,
        }
    }
}
impl TtsContextConfig {
    pub(super) fn validate(&self) -> Result<(), ChannelError> {
        if self.max_turns == 0 {
            return Err("max_turns must be at least one".into());
        }
        if !self.max_audio_seconds.is_finite() || self.max_audio_seconds < 0.0 {
            return Err("max_audio_seconds must be finite and non-negative".into());
        }
        Ok(())
    }
}

pub(super) struct Dialogue {
    config: TtsContextConfig,
    level: TtsContextLevel,
    state: Mutex<State>,
    user_audio: bool,
}

#[derive(Default)]
struct State {
    closed: bool,
    turns: std::collections::VecDeque<ConversationTurn>,
    pending: Option<Pending>,
}

struct Pending {
    turn: ConversationTurn,
    pcm: Option<Vec<u8>>,
    rate: Option<u32>,
}
fn next_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

impl Dialogue {
    pub(super) fn new(options: &VoiceChannelOptions) -> Self {
        let config = options.tts_context.clone();
        let level = options
            .tts
            .as_ref()
            .filter(|_| config.enabled)
            .map(|t| t.context_level())
            .unwrap_or_default();
        let user_audio = config.include_audio && level == TtsContextLevel::Audio;
        Self {
            config,
            level,
            state: Mutex::default(),
            user_audio,
        }
    }

    pub(super) fn begin(&self, session: &str, speaker: &str) -> Option<TtsContext> {
        if self.level == TtsContextLevel::None {
            return None;
        }
        let mut state = lock(&self.state);
        if state.closed {
            return None;
        }
        let id = next_id();
        state.pending = Some(Pending {
            turn: ConversationTurn::new(&id, TranscriptionRole::Assistant, speaker, ""),
            pcm: (self.config.include_audio && self.level == TtsContextLevel::Audio).then(Vec::new),
            rate: None,
        });
        let turns = state
            .turns
            .iter()
            .filter(|turn| {
                self.level != TtsContextLevel::SelfOnly || turn.role == TranscriptionRole::Assistant
            })
            .cloned()
            .collect();
        Some(TtsContext {
            context_id: session.to_owned(),
            turns,
            next_turn_id: id,
        })
    }

    pub(super) fn user(&self, speaker: &str, text: &str, audio: Option<AudioFrame>) {
        if self.level == TtsContextLevel::None {
            return;
        }
        let mut turn = ConversationTurn::new(next_id(), TranscriptionRole::User, speaker, text);
        turn.audio = audio.filter(|f| {
            self.user_audio
                && f.channels == 1
                && f.sample_width == 2
                && !f.metadata.contains_key("dtmf")
        });
        self.append(&mut lock(&self.state), turn);
    }

    pub(super) fn capture(&self, chunk: &AudioChunk) {
        if !self.config.include_audio || self.level != TtsContextLevel::Audio {
            return;
        }
        let mut state = lock(&self.state);
        let Some(pending) = state.pending.as_mut() else {
            return;
        };
        let Some(pcm) = pending.pcm.as_mut() else {
            return;
        };
        if chunk.channels != 1
            || chunk.sample_rate == 0
            || chunk.format != "pcm_s16le"
            || *pending.rate.get_or_insert(chunk.sample_rate) != chunk.sample_rate
        {
            pending.pcm = None;
            return;
        }
        // Keep the start even when more audio was queued than the listener heard.
        let samples = Duration::try_from_secs_f64(self.config.max_audio_seconds)
            .unwrap_or(Duration::MAX)
            .as_nanos()
            .saturating_mul(u128::from(chunk.sample_rate))
            / 1_000_000_000;
        let budget = usize::try_from(samples.saturating_mul(2)).unwrap_or(usize::MAX);
        let keep = budget.saturating_sub(pcm.len()).min(chunk.data.len());
        if let Some(bytes) = chunk.data.get(..keep) {
            pcm.extend_from_slice(bytes);
        }
    }

    pub(super) fn finish(&self, text: &str, played: Duration, interrupted: bool) {
        if self.level == TtsContextLevel::None {
            return;
        }
        let mut state = lock(&self.state);
        let Some(mut pending) = state.pending.take() else {
            return;
        };
        let ms = u64::try_from(played.as_millis()).unwrap_or(u64::MAX);
        if ms == 0 || text.is_empty() {
            return;
        }
        text.clone_into(&mut pending.turn.text);
        pending.turn.played_ms = Some(ms);
        pending.turn.interrupted = interrupted;
        if let (Some(mut pcm), Some(rate)) = (pending.pcm, pending.rate) {
            let samples = ms.saturating_mul(u64::from(rate)) / 1000;
            pcm.truncate(usize::try_from(samples.saturating_mul(2)).unwrap_or(usize::MAX));
            if !pcm.is_empty() {
                pending.turn.audio = AudioFrame::new(
                    pcm.into(),
                    AudioFrameOptions {
                        sample_rate: rate,
                        ..Default::default()
                    },
                )
                .ok();
            }
        }
        self.append(&mut state, pending.turn);
    }

    fn append(&self, state: &mut State, turn: ConversationTurn) {
        if state.closed {
            return;
        }
        state.turns.push_back(turn);
        while state.turns.len() > self.config.max_turns {
            state.turns.pop_front();
        }
        let mut left = self.config.max_audio_seconds;
        for turn in state.turns.iter_mut().rev() {
            if let Some(frame) = &turn.audio {
                left -= seconds(frame.data.len(), frame.sample_rate);
                if left < 0.0 {
                    turn.audio = None;
                }
            }
        }
    }

    pub(super) fn release(&self) {
        *lock(&self.state) = State {
            closed: true,
            ..Default::default()
        };
    }
}

fn seconds(len: usize, rate: u32) -> f64 {
    f64::from(u32::try_from(len).unwrap_or(u32::MAX)) / (2.0 * f64::from(rate))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn conversation() -> Dialogue {
        Dialogue {
            config: TtsContextConfig {
                include_audio: true,
                max_turns: 2,
                max_audio_seconds: 0.1,
                ..Default::default()
            },
            level: TtsContextLevel::Audio,
            state: Mutex::default(),
            user_audio: true,
        }
    }

    // Python: tests/test_voice_tts_context.py::test_the_assistant_turn_holds_only_what_was_heard
    #[test]
    fn the_next_synthesis_only_receives_pcm_that_played() {
        let dialogue = conversation();
        let first = dialogue.begin("call", "agent").unwrap();
        dialogue.capture(&AudioChunk::new(vec![1; 6400].into()));
        dialogue.finish("One two", Duration::from_millis(40), true);
        let next = dialogue.begin("call", "agent").unwrap();
        assert_eq!(next.turns.len(), 1);
        let turn = next.turns.first().unwrap();
        assert_eq!(turn.turn_id, first.next_turn_id);
        assert!(turn.interrupted);
        assert_eq!(turn.played_ms, Some(40));
        assert_eq!(turn.audio.as_ref().unwrap().data.len(), 1280);
        dialogue.capture(&AudioChunk::new(vec![2; 3200].into()));
        dialogue.finish("Next", Duration::from_millis(100), false);
        let last = dialogue.begin("call", "agent").unwrap();
        assert_eq!(last.turns.len(), 2);
        assert!(last.turns.first().unwrap().audio.is_none());
        assert_eq!(
            last.turns
                .last()
                .unwrap()
                .audio
                .as_ref()
                .unwrap()
                .data
                .len(),
            3200
        );
    }

    // Python: tests/test_voice_tts_context.py::test_a_call_cut_before_any_audio_leaves_no_turn
    #[test]
    fn unheard_speech_is_omitted_and_closed_sessions_cannot_be_reopened() {
        let dialogue = conversation();
        dialogue.begin("call", "agent").unwrap();
        dialogue.capture(&AudioChunk::new(vec![1; 3200].into()));
        dialogue.finish("Queued", Duration::ZERO, true);
        assert_eq!(dialogue.begin("call", "agent").unwrap().turns.len(), 0);
        dialogue.release();
        dialogue.finish("Late", Duration::from_millis(5), false);
        assert!(dialogue.begin("call", "agent").is_none());
    }
}
