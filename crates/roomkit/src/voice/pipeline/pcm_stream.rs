use super::ResamplerProvider;
use crate::{
    ChannelError,
    voice::{AudioFormat, AudioFrame},
};
use std::sync::Arc;

/// The last holder releases this producer, including a blocking job that outlives cancellation.
#[derive(Debug)]
pub(in crate::voice) struct PcmStream {
    provider: Arc<dyn ResamplerProvider>,
    key: String,
    target: AudioFormat,
}

impl PcmStream {
    pub(in crate::voice) fn new(
        provider: Arc<dyn ResamplerProvider>,
        key: String,
        target: AudioFormat,
    ) -> Self {
        Self {
            provider,
            key,
            target,
        }
    }
    pub(in crate::voice) fn reset(&self) {
        self.provider.reset(Some(&self.key));
    }

    pub(in crate::voice) fn convert(&self, frame: &AudioFrame) -> Result<AudioFrame, ChannelError> {
        let target = &self.target;
        let out = self.provider.resample(
            frame,
            target.sample_rate,
            target.channels,
            target.sample_width,
            &self.key,
        )?;
        out.validate()?;
        if (out.sample_rate, out.channels, out.sample_width)
            != (target.sample_rate, target.channels, target.sample_width)
        {
            return Err("resampler returned an unexpected PCM format".into());
        }
        Ok(out)
    }
}

impl Drop for PcmStream {
    fn drop(&mut self) {
        self.reset();
    }
}
