use super::{AudioChunk, AudioFrame, ChannelError, ConferenceTrack, MockConferenceBackend, lock};
use crate::conference::TrackKind;
use crate::voice::AudioFrameOptions;
use tokio::time::{Duration, Instant};

/// Wire format negotiated by one publisher.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MockTrackFormat {
    /// Samples per second.
    pub sample_rate: u32,
    /// One or two interleaved channels.
    pub channels: u16,
    /// Signed sample width in bytes.
    pub sample_width: u16,
}
impl Default for MockTrackFormat {
    fn default() -> Self {
        Self {
            sample_rate: 16000,
            channels: 1,
            sample_width: 2,
        }
    }
}
impl MockTrackFormat {
    pub(super) fn validate(self) -> Result<(), ChannelError> {
        if !(1..=192_000).contains(&self.sample_rate)
            || !matches!(self.channels, 1 | 2)
            || !matches!(self.sample_width, 1 | 2 | 4)
        {
            return Err(format!("invalid PCM format {}", self.describe()).into());
        }
        Ok(())
    }
    /// Whether the negotiated format permits this frame.
    pub fn matches(&self, frame: &AudioFrame) -> bool {
        (self.sample_rate, self.channels, self.sample_width)
            == (frame.sample_rate, frame.channels, frame.sample_width)
    }
    /// A description suitable for diagnostics.
    pub fn describe(&self) -> String {
        format!(
            "{} Hz, {} ch, {}-bit",
            self.sample_rate,
            self.channels,
            u32::from(self.sample_width) * 8
        )
    }
}
/// One publication sequence on a bot track.
#[derive(Clone, Debug)]
pub struct MockUtterance {
    /// Publisher.
    pub bot_id: String,
    /// All chunks, including an empty final chunk.
    pub chunks: Vec<AudioChunk>,
    /// Whether the final chunk arrived.
    pub complete: bool,
}
impl MockUtterance {
    /// Begin an empty utterance.
    pub fn new(bot_id: String) -> Self {
        Self {
            bot_id,
            chunks: vec![],
            complete: false,
        }
    }
    /// Join all its PCM bytes.
    pub fn data(&self) -> Vec<u8> {
        self.chunks
            .iter()
            .flat_map(|c| c.data.iter().copied())
            .collect()
    }
}
/// Time spent delivering a subscribed frame, including its subscribers.
#[derive(Clone, Debug)]
pub struct MockDelivery {
    /// Publisher's track ID.
    pub track_id: String,
    /// Type of media.
    pub kind: TrackKind,
    /// Monotonic start time.
    pub started_at: Instant,
    /// How long the delivery took.
    pub elapsed: Duration,
}
/// Settings for a square wave in the publisher's PCM format.
#[derive(Clone, Copy, Debug)]
pub struct FrameForOptions {
    /// Duration in milliseconds.
    pub ms: u32,
    /// Fraction of full scale.
    pub amplitude: f64,
}
impl Default for FrameForOptions {
    fn default() -> Self {
        Self {
            ms: 20,
            amplitude: 0.25,
        }
    }
}
impl MockConferenceBackend {
    /// Generate a signed little-endian PCM test frame.
    ///
    /// # Errors
    /// Invalid amplitude or an unrepresentable frame size.
    pub fn frame_for(
        &self,
        track: &ConferenceTrack,
        options: FrameForOptions,
    ) -> Result<AudioFrame, ChannelError> {
        let format = lock(&self.state)
            .track_formats
            .get(&track.id)
            .copied()
            .unwrap_or_default();
        format.validate()?;
        if !(0.0..=1.).contains(&options.amplitude) {
            return Err("amplitude must be in [0,1]".into());
        }
        let count =
            usize::try_from((u64::from(format.sample_rate) * u64::from(options.ms) / 1000).max(1))?;
        let stride = usize::from(format.channels * format.sample_width);
        let mut data = Vec::new();
        data.try_reserve_exact(count.checked_mul(stride).ok_or("PCM frame too large")?)?;
        let scale = (1_u32 << (8 * format.sample_width - 1)) - 1;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "a bounded signed sample truncated toward zero just like Python int()"
        )]
        let peak = (f64::from(scale) * options.amplitude) as i32;
        for i in 0..count {
            let sample = if i % 2 == 0 { peak } else { -peak };
            for _ in 0..format.channels {
                data.extend(
                    sample
                        .to_le_bytes()
                        .into_iter()
                        .take(usize::from(format.sample_width)),
                );
            }
        }
        Ok(AudioFrame::new(
            data.into(),
            AudioFrameOptions {
                sample_rate: format.sample_rate,
                channels: format.channels,
                sample_width: format.sample_width,
                ..Default::default()
            },
        )?)
    }
}
