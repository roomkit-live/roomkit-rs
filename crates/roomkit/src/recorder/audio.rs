//! One track per admitted participant (RFC §12.11).
use super::{RecordingTrack, RoomRecordingFeed};
use crate::clock::{Clock, TokioClock};
use crate::{
    ChannelError, RoomKitError,
    turns::TurnWiring,
    voice::{
        AudioFrame, AudioFrameOptions, VoiceSession,
        pipeline::{ResamplerProvider, SincResamplerProvider},
    },
};
use bytes::Bytes;
use std::{borrow::Cow, collections::VecDeque};
use tokio::time::Instant;

// Audio and video timestamps use the same monotonic clock.
pub(super) fn media_time_ms() -> f64 {
    static ORIGIN: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    TokioClock
        .now()
        .saturating_duration_since(*ORIGIN.get_or_init(|| TokioClock.now()))
        .as_secs_f64()
        * 1000.0
}

/// One session's room recording, shared with the realtime channel (RFC §12.11).
#[derive(Debug)]
pub struct SessionAudio {
    feed: RoomRecordingFeed,
}

impl TurnWiring {
    /// Hold the scoped identity before a realtime transport connects (RFC §12.11).
    /// # Errors
    /// The store failed or the requested room belongs to another organization.
    #[doc(hidden)]
    pub async fn recording_identity(
        &self,
        id: &crate::model::RoomId,
        scope: Option<&str>,
    ) -> Result<Option<super::RoomKey>, RoomKitError> {
        let room = self.kit.room(id.clone()).await?;
        if room
            .as_ref()
            .is_some_and(|r| !roomkit_core::rules::organizations::admits(scope, r))
        {
            return Err(RoomKitError::RoomNotFound(id.clone()));
        }
        Ok(room.as_ref().map(super::RoomKey::from))
    }

    /// Declare a track after the scoped session admission (RFC §12.11).
    /// # Errors
    /// A recorder refused the track.
    #[doc(hidden)]
    pub async fn recording_audio(
        &self,
        session: &VoiceSession,
        rate: u32,
        admitted: Option<&super::RoomKey>,
    ) -> Result<Option<SessionAudio>, RoomKitError> {
        self.recording_audio_on(session, session.routing_channel(), rate, admitted)
            .await
    }

    pub(crate) async fn recording_audio_on(
        &self,
        session: &VoiceSession,
        channel: &crate::model::ChannelId,
        rate: u32,
        admitted: Option<&super::RoomKey>,
    ) -> Result<Option<SessionAudio>, RoomKitError> {
        // A pushed call can be recorded before its start hook publishes the binding.
        let room_id = &admitted.map_or_else(|| session.routing_room(), |key| key.id.clone());
        let Some(tracks) = self.kit.recording_room(room_id)? else {
            return Ok(None);
        };
        let room = self.kit.room(room_id.clone()).await?;
        if Some(&tracks.key) != admitted || !room.is_some_and(|r| tracks.key.matches(&r)) {
            return Err(RoomKitError::RoomNotFound(room_id.clone()));
        }
        let track = RecordingTrack {
            id: format!("audio:{}", session.id),
            kind: "audio".into(),
            participant_id: Some(session.participant_id.to_string()),
            channel_id: channel.to_string(),
            codec: "pcm_s16le".into(),
            sample_rate: Some(rate),
            ..Default::default()
        };
        Ok(tracks
            .add(tracks.key.owner.as_deref(), track)
            .await?
            .map(|feed| SessionAudio { feed }))
    }
}

#[derive(Clone, Copy)]
pub(super) enum Source {
    Microphone,
    Playback,
    RealtimeInput,
    RealtimeOutput,
}

impl SessionAudio {
    /// Mark the consent boundary before an audio block enters a queue.
    #[must_use]
    pub fn epoch(&self) -> u64 {
        self.feed.epoch()
    }
    pub(crate) fn playback(&self, frame: &AudioFrame, epoch: u64) {
        self.submit(frame, Source::Playback, epoch);
    }
    pub(crate) fn microphone(&self, frame: &AudioFrame, epoch: u64) {
        self.submit(frame, Source::Microphone, epoch);
    }
    /// Record one direction of a realtime conversation.
    pub fn realtime(&self, data: &Bytes, rate: u32, output: bool, epoch: u64) {
        match AudioFrame::new(
            data.clone(),
            AudioFrameOptions {
                sample_rate: rate,
                ..Default::default()
            },
        ) {
            Ok(frame) => self.submit(
                &frame,
                if output {
                    Source::RealtimeOutput
                } else {
                    Source::RealtimeInput
                },
                epoch,
            ),
            Err(error) => tracing::warn!(%error,"unusable realtime recording frame"),
        }
    }
    fn submit(&self, frame: &AudioFrame, source: Source, epoch: u64) {
        if epoch == 0 || frame.data.is_empty() {
            return;
        }
        let at = media_time_ms();
        self.feed.voice(frame, source, epoch, at);
    }
    pub(crate) async fn drain(&self) {
        self.feed.drain().await;
    }
    /// End this track before retiring its session.
    pub fn close(&self) {
        self.feed.close();
    }
}

/// The filter history, like the playback queue, belongs to one handle and track.
pub(super) struct Mix {
    rate: u32,
    playback: Playback,
    converter: SincResamplerProvider,
}
impl Mix {
    pub(super) fn new(rate: u32) -> Self {
        Self {
            rate,
            playback: Playback::default(),
            converter: SincResamplerProvider::default(),
        }
    }
    pub(super) fn convert(
        &mut self,
        frame: &AudioFrame,
        source: Source,
    ) -> Result<Option<Bytes>, ChannelError> {
        let direction = match source {
            Source::Microphone | Source::RealtimeInput => "input",
            Source::Playback | Source::RealtimeOutput => "output",
        };
        let pcm = self
            .converter
            .resample(frame, self.rate, 1, 2, direction)?
            .data;
        match source {
            Source::Playback => {
                self.playback.push(&pcm, self.rate);
                Ok(None)
            }
            Source::Microphone => Ok(Some(self.mixed(pcm))),
            Source::RealtimeInput | Source::RealtimeOutput => Ok(Some(pcm)),
        }
    }
    fn mixed(&mut self, pcm: Bytes) -> Bytes {
        if self.playback.0.is_empty() {
            return pcm;
        }
        self.playback.mix(&pcm).into_owned().into()
    }
    pub(super) fn finish(mut self) -> Vec<Result<Bytes, ChannelError>> {
        let mut tail = Vec::new();
        for direction in ["input", "output"] {
            match self.converter.flush(self.rate, 1, 2, direction) {
                Ok(Some(frame)) if !frame.data.is_empty() => tail.push(Ok(self.mixed(frame.data))),
                Err(error) => tail.push(Err(error)),
                _ => {}
            }
        }
        tail
    }
}

// Keep each mix on the microphone clock of its track. Playback queued
// before another recorder's consent must never reach that recorder.
#[derive(Debug, Default)]
pub(super) struct Playback(VecDeque<i16>);
impl Playback {
    pub(super) fn push(&mut self, data: &[u8], rate: u32) {
        let limit = rate as usize * 5;
        let samples = data.as_chunks::<2>().0;
        let tail = samples
            .get(samples.len().saturating_sub(limit)..)
            .unwrap_or_default();
        let overflow = (self.0.len() + tail.len()).saturating_sub(limit);
        self.0.drain(..overflow);
        self.0.extend(tail.iter().copied().map(i16::from_le_bytes));
    }

    pub(super) fn mix<'a>(&mut self, input: &'a [u8]) -> Cow<'a, [u8]> {
        if self.0.is_empty() {
            return Cow::Borrowed(input);
        }
        let mut mixed = input.to_vec();
        for bytes in mixed.as_chunks_mut::<2>().0 {
            let Some(other) = self.0.pop_front() else {
                break;
            };
            *bytes = i16::from_le_bytes(*bytes)
                .saturating_add(other)
                .to_le_bytes();
        }
        Cow::Owned(mixed)
    }
}
