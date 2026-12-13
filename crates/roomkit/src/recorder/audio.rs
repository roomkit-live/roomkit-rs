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

/// One session's room recording, shared with the realtime channel (RFC §12.11).
#[derive(Debug)]
pub struct SessionAudio {
    feed: RoomRecordingFeed,
    rate: u32,
    converter: SincResamplerProvider,
}

impl TurnWiring {
    /// Declare a track after the scoped session admission (RFC §12.11).
    /// # Errors
    /// A recorder refused the track.
    #[doc(hidden)]
    pub fn recording_audio(
        &self,
        session: &VoiceSession,
        rate: u32,
        organization: Option<&str>,
    ) -> Result<Option<SessionAudio>, RoomKitError> {
        let track = RecordingTrack {
            id: format!("audio:{}", session.id),
            kind: "audio".into(),
            participant_id: Some(session.participant_id.to_string()),
            channel_id: session.channel_id.to_string(),
            codec: "pcm_s16le".into(),
            sample_rate: Some(rate),
            ..Default::default()
        };
        Ok(self
            .kit
            .recording_track(&session.room_id, organization, track)?
            .map(|feed| SessionAudio {
                feed,
                rate,
                converter: SincResamplerProvider::default(),
            }))
    }
}

impl SessionAudio {
    fn pcm(&self, frame: &AudioFrame, stream: &str) -> Result<Bytes, ChannelError> {
        if (frame.sample_rate, frame.channels, frame.sample_width) == (self.rate, 1, 2) {
            return Ok(frame.data.clone());
        }
        Ok(self
            .converter
            .resample(frame, self.rate, 1, 2, stream)?
            .data)
    }

    /// Keep at most five seconds of playback ahead of the microphone clock.
    pub(crate) fn playback(&self, frame: &AudioFrame) {
        match self.pcm(frame, "output") {
            Ok(data) => self.feed.playback(&data, self.rate),
            Err(error) => tracing::warn!(%error,"unusable room recording playback"),
        }
    }

    pub(crate) fn microphone(&self, frame: &AudioFrame) {
        match self.pcm(frame, "input") {
            Ok(data) => self.write(&data),
            Err(error) => tracing::warn!(%error,"unusable room recording input"),
        }
    }

    /// Realtime sends the two directions on the same timestamped track.
    pub fn realtime(&self, data: &Bytes, rate: u32, output: bool) {
        let result = AudioFrame::new(
            data.clone(),
            AudioFrameOptions {
                sample_rate: rate,
                ..Default::default()
            },
        )
        .map_err(ChannelError::from)
        .and_then(|frame| self.pcm(&frame, if output { "output" } else { "input" }));
        match result {
            Ok(bytes) => self.write(&bytes),
            Err(error) => tracing::warn!(%error,"unusable realtime recording frame"),
        }
    }
    fn write(&self, bytes: &[u8]) {
        static ORIGIN: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
        let timestamp = TokioClock
            .now()
            .saturating_duration_since(*ORIGIN.get_or_init(|| TokioClock.now()))
            .as_secs_f64()
            * 1000.0;
        if !bytes.is_empty()
            && let Err(error) = self.feed.feed(
                bytes,
                super::FeedOptions {
                    timestamp_ms: Some(timestamp),
                },
            )
        {
            tracing::warn!(%error,"room recording write failed");
        }
    }
    /// End this track before retiring its session.
    pub fn close(&self) {
        self.feed.close();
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
