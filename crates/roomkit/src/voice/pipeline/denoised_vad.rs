//! Speech decisions from a separate copy with recognition audio on the same timeline.
use super::{DenoiserProvider, VadConfig, VadEvent, VadEventType, VadProvider};
use crate::{ChannelError, voice::AudioFrame};
use bytes::{Buf, Bytes, BytesMut};
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, PoisonError},
};

const MAX_DELAY_MS: u32 = 30_000;
// Cover the energy detector's longest default segment plus pre-roll.
const HISTORY_SECONDS: usize = 65;
/// Timing of the copy used for detection.
#[derive(Default, Clone, Copy, Debug)]
pub struct DenoisedVadProviderOptions {
    /// Fixed latency of the detection denoiser, e.g. 50 ms for `DPDFNet`.
    pub delay_ms: u32,
}
struct History {
    format: (u32, u16, u16),
    data: BytesMut,
}

/// Use a denoised copy to locate speech, preserving recognition samples on both edges.
///
/// RFC §12.3.2 (RK-12.3.2-007) aligns the onset buffer through the current
/// block and the completed segment through the delayed detection boundary.
pub struct DenoisedVadProvider {
    vad: Arc<dyn VadProvider>,
    denoiser: Arc<dyn DenoiserProvider>,
    delay_ms: u32,
    streams: Mutex<Option<HashMap<String, History>>>,
}
impl fmt::Debug for DenoisedVadProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DenoisedVadProvider")
            .field("delay_ms", &self.delay_ms)
            .finish_non_exhaustive()
    }
}
fn format(frame: &AudioFrame) -> (u32, u16, u16) {
    (frame.sample_rate, frame.channels, frame.sample_width)
}
impl DenoisedVadProvider {
    /// Own both children. The detector includes the triggering frame in
    /// its buffers. Speech ends past the 65-second
    /// recognition history carry an empty buffer so listeners still hear the end.
    ///
    /// # Errors
    /// The detection delay is longer than 30 seconds.
    pub fn new(
        vad: Arc<dyn VadProvider>,
        denoiser: Arc<dyn DenoiserProvider>,
        options: DenoisedVadProviderOptions,
    ) -> Result<Self, ChannelError> {
        if options.delay_ms > MAX_DELAY_MS {
            return Err("delay_ms must be between 0 and 30000".into());
        }
        Ok(Self {
            vad,
            denoiser,
            delay_ms: options.delay_ms,
            streams: Mutex::new(Some(HashMap::new())),
        })
    }

    fn detect(
        &self,
        frame: &AudioFrame,
        stream: &str,
        rejections: bool,
    ) -> Result<Option<VadEvent>, ChannelError> {
        frame.validate()?;
        let stride = usize::from(frame.channels) * usize::from(frame.sample_width);
        let delay =
            usize::try_from(u64::from(frame.sample_rate) * u64::from(self.delay_ms) / 1000)?
                * stride;
        let limit = usize::try_from(frame.sample_rate)? * HISTORY_SECONDS * stride + delay;
        let changed = {
            let mut guard = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(streams) = guard.as_mut() else {
                return Ok(None);
            };
            let changed = streams
                .get(stream)
                .is_some_and(|s| s.format != format(frame));
            if changed {
                streams.remove(stream);
            }
            let history = streams.entry(stream.to_owned()).or_insert_with(|| History {
                format: format(frame),
                data: BytesMut::zeroed(delay),
            });
            history.data.extend_from_slice(&frame.data);
            if history.data.len() > limit {
                history.data.advance(history.data.len() - limit);
            }
            changed
        };
        if changed {
            self.denoiser.reset(stream);
            self.vad.reset(stream);
        }
        let copy = self.denoiser.process(frame, stream)?;
        if format(&copy) != format(frame) || copy.data.len() != frame.data.len() {
            self.reset(stream);
            return Err("detection denoiser changed the audio format or length".into());
        }
        let decision = if rejections {
            self.vad.process_with_rejections(&copy, stream)?
        } else {
            self.vad.process(&copy, stream)?
        };
        let Some(mut event) = decision else {
            return Ok(None);
        };
        if let Some(payload) = event.audio_bytes.as_ref().filter(|b| !b.is_empty()) {
            let guard = self.streams.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(history) = guard.as_ref().and_then(|map| map.get(stream)) else {
                return Ok(None);
            };
            let boundary = history.data.len() - delay;
            let end = if event.r#type == VadEventType::SpeechStart {
                history.data.len()
            } else {
                boundary
            };
            event.audio_bytes = if !payload.len().is_multiple_of(stride) {
                None
            } else if let Some(start) = boundary.checked_sub(payload.len()) {
                history.data.get(start..end).map(Bytes::copy_from_slice)
            } else {
                tracing::warn!("speech segment exceeds retained recognition audio");
                (event.r#type == VadEventType::SpeechEnd).then(Bytes::new)
            };
        }
        Ok(Some(event))
    }
}
impl VadProvider for DenoisedVadProvider {
    fn name(&self) -> &'static str {
        "denoised_vad"
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<Option<VadEvent>, ChannelError> {
        self.detect(frame, stream, false)
    }
    fn process_with_rejections(
        &self,
        frame: &AudioFrame,
        stream: &str,
    ) -> Result<Option<VadEvent>, ChannelError> {
        self.detect(frame, stream, true)
    }
    fn configure(&self, config: &VadConfig) -> Result<(), ChannelError> {
        self.vad.configure(config)
    }
    fn reset(&self, stream: &str) {
        if let Some(map) = self
            .streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_mut()
        {
            map.remove(stream);
        }
        self.denoiser.reset(stream);
        self.vad.reset(stream);
    }
    fn close(&self) {
        *self.streams.lock().unwrap_or_else(PoisonError::into_inner) = None;
        self.denoiser.close();
        self.vad.close();
    }
}
