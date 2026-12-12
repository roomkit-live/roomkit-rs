//! Preserve the routed speaker while a semantic detector joins consecutive utterances.
use super::{DuplexTurns, complete};
use crate::{
    ChannelError,
    voice::{
        AudioFrame, TranscriptionEvent, TranscriptionResult, VoiceFuture, pipeline::PipelineSpeaker,
    },
};

pub(super) type AttributionFuture = VoiceFuture<'static, Option<TranscriptionEvent>>;

pub(super) struct Utterance {
    words: TranscriptionResult,
    frame: Option<AudioFrame>,
    hook: Option<AttributionFuture>,
}

pub(crate) struct CompletedTurn {
    pub(crate) audio: Option<AudioFrame>,
    pub(crate) epoch: Option<u64>,
    pub(crate) words: TranscriptionResult,
    pub(crate) attribution: Option<TranscriptionEvent>,
}

impl DuplexTurns<'_> {
    pub(super) fn finish_utterance(
        &mut self,
        frame: Option<AudioFrame>,
    ) -> Result<(), ChannelError> {
        if self.speaker_epoch.is_none() && self.ready.len() >= 16 {
            return Err("voice agent could not keep up with incoming turns".into());
        }
        let mut words = complete(std::mem::take(&mut self.segments));
        if let Some(speaker) = self.boundary_speaker.take() {
            PipelineSpeaker::mark(Some(speaker), &mut words);
        }
        if self.semantic.is_none() {
            self.ready.push_back(CompletedTurn {
                epoch: self.speaker_epoch,
                words,
                attribution: None,
                audio: frame,
            });
            return Ok(());
        }
        let hook = self
            .observer
            .as_ref()
            .and_then(|o| o.attribute(&words, self.speaker_epoch));
        self.awaiting_hooks
            .push_back(Utterance { words, frame, hook });
        Ok(())
    }

    // A reply may finish while a hook awaits a participant lookup. Keep its
    // future in the session so the next poll resumes the same utterance.
    pub(super) async fn route_utterance(&mut self) -> Result<(), ChannelError> {
        let attribution = if let Some(hook) = self
            .awaiting_hooks
            .front_mut()
            .and_then(|p| p.hook.as_mut())
        {
            let Some(event) = hook.await? else {
                self.awaiting_hooks.pop_front();
                return Ok(());
            };
            Some(event)
        } else {
            None
        };
        let Some(Utterance {
            mut words, frame, ..
        }) = self.awaiting_hooks.pop_front()
        else {
            return Ok(());
        };
        if let Some(e) = &attribution {
            words.text.clone_from(&e.text);
        }
        self.admit(
            CompletedTurn {
                epoch: self.speaker_epoch,
                words,
                attribution,
                audio: None,
            },
            frame,
        )
    }

    pub(super) fn resume_turn(
        &mut self,
        turns: Vec<CompletedTurn>,
        mut frame: Option<AudioFrame>,
    ) -> Result<(), ChannelError> {
        self.speech_window = None;
        if let Some(gate) = self.semantic.as_mut() {
            gate.recognized();
        }
        for turn in turns {
            self.admit(turn, frame.take())?;
        }
        Ok(())
    }

    fn admit(
        &mut self,
        turn: CompletedTurn,
        frame: Option<AudioFrame>,
    ) -> Result<(), ChannelError> {
        let Some(gate) = self.semantic.as_mut() else {
            if self.ready.len() >= 16 {
                return Err("voice agent could not keep up with incoming turns".into());
            }
            self.ready.push_back(turn);
            return Ok(());
        };
        let CompletedTurn {
            words, attribution, ..
        } = turn;
        if (gate.speaker_changed(&words)
            || !same_sender(self.pending_attribution.as_ref(), attribution.as_ref()))
            && let Some(previous) = gate.take()
        {
            self.ready.push_back(CompletedTurn {
                epoch: self.speaker_epoch,
                words: previous,
                attribution: self.pending_attribution.take(),
                audio: None,
            });
        }
        self.pending_attribution = attribution;
        gate.append(words, frame)
    }
}
fn same_sender(previous: Option<&TranscriptionEvent>, next: Option<&TranscriptionEvent>) -> bool {
    fn identity(event: &TranscriptionEvent) -> (Option<&str>, Option<u64>) {
        (event.participant_id.as_deref(), event.speaker_epoch)
    }
    previous.map(identity) == next.map(identity)
}
