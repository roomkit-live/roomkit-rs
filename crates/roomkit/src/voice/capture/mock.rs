use super::{AudioCaptureSource, AudioFrame, CaptureBuffer, CaptureOptions};
use crate::ChannelError;
use bytes::Bytes;
use std::sync::Mutex;

/// Device-free source driven by explicit feed calls.
#[derive(Debug)]
pub struct MockCaptureSource {
    buffer: CaptureBuffer,
    lifecycle: Mutex<(bool, usize)>,
}
impl MockCaptureSource {
    /// Construct a mock with the specified format and backlog.
    ///
    /// # Errors
    /// The source options are invalid.
    pub fn new(options: CaptureOptions) -> Result<Self, ChannelError> {
        if options.sample_width != 2 {
            return Err("mock capture emits PCM16".into());
        }
        Ok(Self {
            buffer: CaptureBuffer::new(options)?,
            lifecycle: Mutex::default(),
        })
    }
    fn lifecycle(&self) -> std::sync::MutexGuard<'_, (bool, usize)> {
        self.lifecycle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// True between start and stop.
    pub fn started(&self) -> bool {
        self.lifecycle().0
    }
    /// Number of times capture transitioned to started.
    pub fn start_count(&self) -> usize {
        self.lifecycle().1
    }
    /// Byte length of one nominal block.
    pub fn block_bytes(&self) -> usize {
        let samples = u64::from(self.sample_rate()) * u64::from(self.block_duration_ms()) / 1000;
        usize::try_from(
            samples
                .saturating_mul(u64::from(self.channels()))
                .saturating_mul(u64::from(self.sample_width())),
        )
        .unwrap_or(usize::MAX)
    }
    /// Dispatch PCM with this source's format.
    ///
    /// # Errors
    /// The bytes do not form complete samples.
    pub fn feed(&self, data: Bytes) -> Result<(), ChannelError> {
        self.feed_frame(&AudioFrame::new(
            data,
            self.buffer.options().frame_options(),
        )?);
        Ok(())
    }
    /// Dispatch an existing frame with its metadata intact.
    pub fn feed_frame(&self, frame: &AudioFrame) {
        self.buffer.dispatch(frame);
    }
    /// Emit distinguishable blocks starting with the given byte and return their payloads.
    ///
    /// # Errors
    /// The configured source format cannot form an audio frame or the block is too large.
    pub fn feed_blocks(
        &self,
        count: usize,
        options: super::FeedBlocksOptions,
    ) -> Result<Vec<Bytes>, ChannelError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        AudioFrame::new(Bytes::new(), self.buffer.options().frame_options())?;
        (0..count)
            .zip((0..=u8::MAX).cycle())
            .map(|(_, index)| {
                let mut block = Vec::new();
                block.try_reserve_exact(self.block_bytes())?;
                block.resize(self.block_bytes(), options.fill.wrapping_add(index));
                let bytes = Bytes::from(block);
                self.feed(bytes.clone())?;
                Ok(bytes)
            })
            .collect()
    }
}
impl AudioCaptureSource for MockCaptureSource {
    fn buffer(&self) -> &CaptureBuffer {
        &self.buffer
    }
    fn start(&self) -> Result<(), ChannelError> {
        let mut state = self.lifecycle();
        if !state.0 {
            state.0 = true;
            state.1 += 1;
        }
        Ok(())
    }
    fn stop(&self) {
        self.lifecycle().0 = false;
    }
}
