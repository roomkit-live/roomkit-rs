//! STT labels are scoped to one recognizer stream within a bound voice session.
use super::{Bound, lock};
use crate::{
    HookTrigger, TurnPayload,
    model::{Metadata, Timestamp},
    voice::{TranscriptionEvent, TranscriptionEventOptions, TranscriptionResult, VoiceSession},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::{collections::HashSet, sync::Arc};

/// A different speaker was heard (RFC §12.2.3).
#[derive(Clone, Debug)]
pub struct SpeakerChangeEvent {
    /// Audio session that heard the speaker.
    pub session: Arc<VoiceSession>,
    /// Stream-local label.
    pub speaker_id: String,
    /// Confidence when supplied by the identifying stage.
    pub confidence: Option<f64>,
    /// Whether the label is new within this epoch.
    pub is_new_speaker: bool,
    /// Time the change was observed.
    pub timestamp: Timestamp,
    /// Source of attribution, such as `stt`.
    pub source: String,
    /// Index of the continuous STT stream.
    pub speaker_epoch: Option<u64>,
}
impl TurnPayload for SpeakerChangeEvent {
    const TRIGGER: HookTrigger = HookTrigger::OnSpeakerChange;
}
#[derive(Default)]
pub(super) struct SpeakerTracker {
    epoch: Option<u64>,
    last: String,
    seen: HashSet<String>,
}
impl SpeakerTracker {
    fn change(&mut self, label: &str, epoch: u64) -> Option<bool> {
        if self.epoch != Some(epoch) {
            self.last.clear();
            self.seen.clear();
            self.epoch = Some(epoch);
        }
        if self.last == label {
            return None;
        }
        label.clone_into(&mut self.last);
        Some(self.seen.insert(label.into()))
    }
}
pub(super) struct Attribution {
    label: Option<String>,
    epoch: Option<u64>,
    name: Option<String>,
}
impl Attribution {
    pub(super) fn new(words: &TranscriptionResult, epoch: Option<u64>) -> Self {
        let label = epoch
            .and(words.speaker())
            .filter(|l| !l.is_empty())
            .map(str::to_owned);
        let name = epoch.map(|i| match &label {
            None => "Unknown speaker".into(),
            Some(l) if i == 0 => format!("Speaker {l}"),
            Some(l) => format!("Speaker {l}#{i}"),
        });
        Self { label, epoch, name }
    }
    pub(super) fn options(&self, language: Option<String>) -> TranscriptionEventOptions {
        TranscriptionEventOptions {
            language,
            speaker: self.label.clone(),
            sender_name: self.name.clone(),
            speaker_epoch: self.epoch,
            ..Default::default()
        }
    }
    pub(super) fn sender<'a>(
        &self,
        event: &'a TranscriptionEvent,
        owner: &'a crate::model::ParticipantId,
    ) -> &'a str {
        self.epoch
            .and(event.participant_id.as_deref())
            .filter(|id| !id.is_empty())
            .unwrap_or_else(|| owner.as_str())
    }
    pub(super) fn apply(
        &self,
        bound: &Bound,
        event: &TranscriptionEvent,
        meta: &mut Metadata,
    ) -> Option<SpeakerChangeEvent> {
        let epoch = self.epoch?;
        meta.insert("speaker_epoch".into(), epoch.into());
        let name = event
            .sender_name
            .as_ref()
            .filter(|n| !n.is_empty())
            .or(self.name.as_ref());
        if let Some(name) = name
            && (event
                .participant_id
                .as_deref()
                .unwrap_or_default()
                .is_empty()
                || Some(name) != self.name.as_ref())
        {
            meta.insert("sender_name".into(), name.clone().into());
        }
        let label = self.label.as_ref()?;
        meta.insert("speaker_label".into(), label.clone().into());
        let is_new_speaker = lock(&bound.speakers).change(label, epoch)?;
        Some(SpeakerChangeEvent {
            session: Arc::clone(&bound.session),
            speaker_id: label.clone(),
            confidence: None,
            is_new_speaker,
            timestamp: SystemEnvironment.now(),
            source: "stt".into(),
            speaker_epoch: Some(epoch),
        })
    }
}
