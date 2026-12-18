//! A separate recording and bounded writer per publication (RFC §12.10).
mod writer;
use self::writer::Writer;
use super::{BotSession, ConferenceChannel, ConferenceTrack, TrackKind, binding::DRAIN};
use crate::{
    ConversationStore, HookTrigger, RoomKitError, TurnPayload,
    model::{ChannelType, Metadata, ParticipantId, RoomId},
    recorder::{MediaRecorder, MediaRecordingConfig, MediaRecordingResult, RecordingTrack},
    tasks::Unit,
    voice::{AudioChunk, AudioFrame, pipeline::RecordingEncryption},
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{Arc, atomic::AtomicU64},
};
use tokio::sync::watch;

/// Storage and protection for each conference recording.
#[derive(Debug, Clone)]
pub struct ConferenceRecordingConfig {
    /// Storage destination.
    pub storage: String,
    /// Recording container.
    pub format: String,
    /// Additional metadata supplied to the recorder.
    pub metadata: Metadata,
    /// File encryption implementation.
    pub encryption: Option<Arc<dyn RecordingEncryption>>,
    /// Whether storage already guarantees encryption at rest.
    pub storage_encrypted_at_rest: bool,
}
impl Default for ConferenceRecordingConfig {
    fn default() -> Self {
        Self {
            storage: "local".into(),
            format: "wav".into(),
            metadata: Metadata::new(),
            encryption: None,
            storage_encrypted_at_rest: false,
        }
    }
}

/// One recording opened for an individual track.
#[derive(Clone, Debug, PartialEq)]
pub struct ConferenceRecordingStarted {
    /// Room being recorded.
    pub room_id: RoomId,
    /// Service track.
    pub track_id: String,
    /// Publisher of the track.
    pub participant_id: ParticipantId,
    /// Recorder's identifier.
    pub id: String,
    /// Track kind.
    pub kind: String,
    /// Audio rate in Hz.
    pub sample_rate: Option<u32>,
    /// Channel count when known.
    pub channels: Option<u16>,
    /// Audio encoding.
    pub codec: String,
}
impl ConferenceRecordingStarted {
    /// Describe a new recording before optional channel and codec information is available.
    pub fn new(
        room_id: RoomId,
        track_id: String,
        participant_id: ParticipantId,
        id: String,
        kind: String,
        sample_rate: Option<u32>,
    ) -> Self {
        Self {
            room_id,
            track_id,
            participant_id,
            id,
            kind,
            sample_rate,
            channels: None,
            codec: String::new(),
        }
    }
}
impl TurnPayload for ConferenceRecordingStarted {
    const TRIGGER: HookTrigger = HookTrigger::OnRecordingStarted;
}
/// The result returned by the recorder for an individual track.
#[derive(Clone, Debug, PartialEq)]
pub struct ConferenceRecordingStopped {
    /// Room recorded.
    pub room_id: RoomId,
    /// Service track.
    pub track_id: String,
    /// Publisher of the track.
    pub participant_id: ParticipantId,
    /// Recorder's identifier.
    pub id: String,
    /// Storage location.
    pub url: String,
    /// Duration in seconds.
    pub duration_seconds: f64,
    /// Size of the recording.
    pub size_bytes: u64,
    /// Recording container.
    pub format: String,
}
impl TurnPayload for ConferenceRecordingStopped {
    const TRIGGER: HookTrigger = HookTrigger::OnRecordingStopped;
}

pub(super) struct Recordings {
    config: ConferenceRecordingConfig,
    provider: Arc<dyn MediaRecorder>,
    running: watch::Sender<()>,
}
impl Recordings {
    pub(super) fn new(
        config: Option<ConferenceRecordingConfig>,
        provider: Option<Arc<dyn MediaRecorder>>,
        encrypted: bool,
    ) -> Result<Option<Arc<Self>>, RoomKitError> {
        match (config, provider) {
            (None, None) => Ok(None),
            (Some(config), Some(provider)) if !encrypted => Ok(Some(Arc::new(Self {
                config,
                provider,
                running: watch::Sender::new(()),
            }))),
            (Some(_), Some(_)) => Err(RoomKitError::Value(
                "conference recording requires unencrypted audio".into(),
            )),
            _ => Err(RoomKitError::Value(
                "supply both recording and recorder".into(),
            )),
        }
    }
    fn settings(&self, rate: u32) -> MediaRecordingConfig {
        let mut config = MediaRecordingConfig {
            audio_sample_rate: rate,
            format: self.config.format.clone(),
            storage: self.config.storage.clone(),
            metadata: self.config.metadata.clone(),
            encryption: self.config.encryption.clone(),
            storage_encrypted_at_rest: self.config.storage_encrypted_at_rest,
            ..Default::default()
        };
        if config.format.eq_ignore_ascii_case("wav") {
            config.audio_codec = "pcm_s16le".into();
        }
        config
    }
    pub(super) async fn release<S: ConversationStore>(&self, ch: &ConferenceChannel<S>) -> bool {
        if !ch.0.options.close_providers {
            return true;
        }
        if self.running.receiver_count() > 0 && !ch.within_budget(self.running.closed()).await {
            tracing::warn!("conference recorder still in use at shutdown");
            return false;
        }
        let provider = Arc::clone(&self.provider);
        matches!(
            tokio::time::timeout(DRAIN, tokio::task::spawn_blocking(move || provider.close()))
                .await,
            Ok(Ok(()))
        )
    }
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Source {
    Remote,
    Bot,
}

#[derive(Default)]
pub(super) struct Captures {
    pub writers: BTreeMap<(Source, String), Writer>,
    pub dropped: Arc<AtomicU64>,
}
impl Captures {
    pub(super) fn take(&mut self) -> Self {
        Self {
            writers: std::mem::take(&mut self.writers),
            dropped: Arc::clone(&self.dropped),
        }
    }
    pub(super) async fn finish<S: ConversationStore>(self, channel: &ConferenceChannel<S>) -> bool {
        futures_util::future::join_all(self.writers.into_values().map(|w| w.finish(channel)))
            .await
            .into_iter()
            .all(std::convert::identity)
    }
    pub(super) fn feed<S: ConversationStore>(
        &mut self,
        ch: &ConferenceChannel<S>,
        recordings: &Arc<Recordings>,
        unit: Unit,
        track: &ConferenceTrack,
        frame: AudioChunk,
        source: Source,
    ) {
        if frame.data.is_empty() {
            return;
        }
        let writer = self
            .writers
            .entry((source, track.id.clone()))
            .or_insert_with(|| {
                let declaration = RecordingTrack {
                    id: track.id.clone(),
                    channel_id: ch.0.id.to_string(),
                    participant_id: Some(track.participant_id.to_string()),
                    kind: "audio".into(),
                    sample_rate: Some(frame.sample_rate),
                    channels: Some(frame.channels),
                    codec: frame.format.clone(),
                    ..Default::default()
                };
                Writer::start(
                    ch,
                    unit,
                    track.clone(),
                    declaration,
                    recordings,
                    Arc::clone(&self.dropped),
                )
            });
        writer.submit(frame);
    }
}
pub(super) fn input(frame: &AudioFrame) -> AudioChunk {
    AudioChunk {
        data: frame.data.clone(),
        sample_rate: frame.sample_rate,
        channels: frame.channels,
        format: match frame.sample_width {
            1 => "pcm_s8",
            4 => "pcm_s32le",
            _ => "pcm_s16le",
        }
        .into(),
        timestamp_ms: None,
        is_final: false,
    }
}
impl<S: ConversationStore> ConferenceChannel<S> {
    async fn within_budget(&self, work: impl Future<Output = ()>) -> bool {
        if let Some(kit) = self.0.kit.get().and_then(crate::WeakRoomKit::upgrade) {
            let wiring = kit.inner.wiring();
            tokio::select! {biased; ()=work=>true,()=wiring.voice_sleep(DRAIN)=>false}
        } else {
            tokio::time::timeout(DRAIN, work).await.is_ok()
        }
    }
    pub(super) fn record_bot(&self, bot: &BotSession, frame: &AudioChunk) {
        let mut state = self.state();
        let Some(records) = state.media.recording.clone() else {
            return;
        };
        let Some(a) = state
            .rooms
            .get_mut(&bot.room_id)
            .filter(|a| a.collecting && a.meeting.bot.as_ref().is_some_and(|b| b.id == bot.id))
        else {
            return;
        };
        let Ok(who) = ParticipantId::new(&bot.identity) else {
            return;
        };
        let track = ConferenceTrack::new(
            format!("bot:{}", bot.id),
            bot.room_id.clone(),
            who,
            TrackKind::Audio,
        );
        a.meeting
            .captures
            .feed(self, &records, a.unit, &track, frame.clone(), Source::Bot);
    }

    async fn recording_opened(
        &self,
        unit: Unit,
        track: &ConferenceTrack,
        spec: &RecordingTrack,
        id: &str,
    ) {
        let Ok(kit) = self.kit() else {
            return;
        };
        let event = ConferenceRecordingStarted {
            room_id: track.room_id.clone(),
            track_id: track.id.clone(),
            participant_id: track.participant_id.clone(),
            id: id.into(),
            kind: spec.kind.clone(),
            sample_rate: spec.sample_rate,
            channels: spec.channels,
            codec: spec.codec.clone(),
        };
        kit.inner
            .wiring()
            .channel_hooks(&track.room_id, &self.0.id, &ChannelType::CONFERENCE)
            .observe_and_wait(&event)
            .await;
        if kit.inner.open().is_ok() {
            self.announce(
                &track.room_id,
                unit,
                "recording_started",
                json!({"id":id,"track_id":track.id,"participant_id":track.participant_id}),
            )
            .await;
        }
    }
    async fn recording_finished(
        &self,
        unit: Unit,
        track: &ConferenceTrack,
        result: MediaRecordingResult,
    ) {
        let Some(kit) = self.0.kit.get().and_then(crate::WeakRoomKit::upgrade) else {
            return;
        };
        let event = ConferenceRecordingStopped {
            room_id: track.room_id.clone(),
            track_id: track.id.clone(),
            participant_id: track.participant_id.clone(),
            id: result.id,
            url: result.url,
            format: result.format,
            duration_seconds: result.duration_seconds,
            size_bytes: result.size_bytes,
        };
        kit.inner
            .wiring()
            .channel_hooks(&track.room_id, &self.0.id, &ChannelType::CONFERENCE)
            .observe_and_wait(&event)
            .await;
        self.announce(&track.room_id,unit,"recording_stopped",json!({"id":event.id,"track_id":track.id,"participant_id":track.participant_id,"url":event.url,"duration_seconds":event.duration_seconds,"size_bytes":event.size_bytes})).await;
    }

    pub(super) async fn finish_captures(&self, room: &RoomId) {
        let captures = self
            .state()
            .rooms
            .get_mut(room)
            .map(|a| a.meeting.captures.take());
        if let Some(c) = captures {
            c.finish(self).await;
        }
    }

    pub(crate) async fn drain_recordings(&self, ids: Option<&[String]>) {
        // A binding update removes the writers before awaiting their stop.
        // Settle that work before taking the snapshot of remaining queues.
        let rooms: Vec<_> = self
            .state()
            .rooms
            .values()
            .map(|a| a.work.clone())
            .collect();
        for work in rooms {
            work.closed().await;
        }
        let waiting: Vec<_> = self
            .state()
            .rooms
            .values()
            .flat_map(|a| a.meeting.captures.writers.iter())
            .filter(|(k, _)| ids.is_none_or(|list| list.contains(&k.1)))
            .map(|(_, w)| w.idle())
            .collect();
        for mut signal in waiting {
            let _idle = signal.wait_for(|done| *done).await;
        }
    }
}
