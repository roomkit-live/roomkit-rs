//! In-memory RGB frames for testing the avatar contract without an image decoder.
use super::{AvatarProvider, AvatarStartOptions, FeedAudioOptions, VideoFrame, VideoFuture};
use crate::{
    ChannelError,
    video::{VideoFrameOptions, lock},
};
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering::Relaxed},
};

/// Colors and frame rate used by the test avatar.
#[derive(Debug, Clone, Copy)]
pub struct MockAvatarProviderOptions {
    /// Frames per second.
    pub fps: u32,
    /// RGB color during speech.
    pub color: (u8, u8, u8),
    /// Color to send when idle. None disables idle frames.
    pub idle_color: Option<(u8, u8, u8)>,
}
impl Default for MockAvatarProviderOptions {
    fn default() -> Self {
        Self {
            fps: 30,
            color: (0, 200, 0),
            idle_color: Some((128, 128, 128)),
        }
    }
}
#[derive(Debug)]
struct Frames {
    speech: VideoFrame,
    idle: Option<VideoFrame>,
}

/// The solid-color mode of Python's test avatar. The reference image is opaque.
#[derive(Debug, Default)]
pub struct MockAvatarProvider {
    options: MockAvatarProviderOptions,
    frames: Mutex<Option<Frames>>,
    feed_count: AtomicU64,
    total_audio_bytes: AtomicU64,
    flush_count: AtomicU64,
    idle_count: AtomicU64,
}

fn solid(size: AvatarStartOptions, color: (u8, u8, u8)) -> Result<VideoFrame, ChannelError> {
    let pixels = usize::try_from(u64::from(size.width) * u64::from(size.height))?;
    let mut data = Vec::new();
    data.try_reserve_exact(pixels.checked_mul(3).ok_or("RGB frame size overflow")?)?;
    for _ in 0..pixels {
        data.extend_from_slice(&[color.0, color.1, color.2]);
    }
    Ok(VideoFrame::new(
        data.into(),
        VideoFrameOptions {
            codec: "raw_rgb24".into(),
            width: size.width,
            height: size.height,
            keyframe: true,
            ..Default::default()
        },
    )?)
}

impl MockAvatarProvider {
    /// Construct an inactive test double.
    pub fn new(options: MockAvatarProviderOptions) -> Self {
        Self {
            options,
            ..Self::default()
        }
    }
    /// Number of speech blocks accepted.
    pub fn feed_count(&self) -> u64 {
        self.feed_count.load(Relaxed)
    }
    /// PCM bytes accepted.
    pub fn total_audio_bytes(&self) -> u64 {
        self.total_audio_bytes.load(Relaxed)
    }
    /// Flushes performed while running.
    pub fn flush_count(&self) -> u64 {
        self.flush_count.load(Relaxed)
    }
    /// Idle images emitted.
    pub fn idle_count(&self) -> u64 {
        self.idle_count.load(Relaxed)
    }
    fn speech(&self, bytes: Option<usize>) -> Vec<VideoFrame> {
        let Some(mut frame) = lock(&self.frames).as_ref().map(|f| f.speech.clone()) else {
            return Vec::new();
        };
        frame.sequence = if let Some(bytes) = bytes {
            self.total_audio_bytes.fetch_add(bytes as u64, Relaxed);
            self.feed_count.fetch_add(1, Relaxed) + 1
        } else {
            self.flush_count.fetch_add(1, Relaxed);
            self.feed_count.load(Relaxed)
        };
        vec![frame]
    }
}
impl AvatarProvider for MockAvatarProvider {
    fn name(&self) -> &'static str {
        "mock"
    }
    fn fps(&self) -> u32 {
        self.options.fps
    }
    fn is_started(&self) -> bool {
        lock(&self.frames).is_some()
    }
    fn start<'a>(
        &'a self,
        _reference_image: &'a [u8],
        options: AvatarStartOptions,
    ) -> VideoFuture<'a> {
        Box::pin(async move {
            let speech = solid(options, self.options.color)?;
            let idle = self
                .options
                .idle_color
                .map(|color| solid(options, color))
                .transpose()?;
            *lock(&self.frames) = Some(Frames { speech, idle });
            Ok(())
        })
    }
    fn feed_audio(
        &self,
        pcm_data: &[u8],
        _options: FeedAudioOptions,
    ) -> Result<Vec<VideoFrame>, ChannelError> {
        Ok(self.speech(Some(pcm_data.len())))
    }
    fn get_idle_frame(&self) -> Option<VideoFrame> {
        let mut frame = lock(&self.frames).as_ref()?.idle.clone()?;
        frame.sequence = self.feed_count.load(Relaxed);
        self.idle_count.fetch_add(1, Relaxed);
        Some(frame)
    }
    fn flush(&self) -> Result<Vec<VideoFrame>, ChannelError> {
        Ok(self.speech(None))
    }
    fn stop(&self) -> VideoFuture<'_> {
        Box::pin(async {
            *lock(&self.frames) = None;
            Ok(())
        })
    }
}
