use super::{FilterContext, VideoFrame};
use crate::ChannelError;

/// Decode a single source. Return None while buffering.
pub trait VideoDecoderProvider: Send + Sync {
    /// Name for diagnostics.
    fn name(&self) -> &str;
    /// Decode a single source. Return None while buffering.
    ///
    /// # Errors
    /// Decode failure drops this frame.
    fn decode(&self, frame: &VideoFrame) -> Result<Option<VideoFrame>, ChannelError>;
    /// Stateful decoders override this to isolate input streams.
    ///
    /// # Errors
    /// Decode failure drops this frame.
    fn decode_for_session(
        &self,
        _session_id: &str,
        frame: &VideoFrame,
    ) -> Result<Option<VideoFrame>, ChannelError> {
        self.decode(frame)
    }
    /// Drop only this source's state.
    fn reset_session(&self, _session_id: &str) {}
    /// Reset shared state when the last stream ends.
    fn reset(&self) {}
    /// Release stage resources.
    ///
    /// # Errors
    /// Report failure to release this stage.
    fn close(&self) -> Result<(), ChannelError> {
        Ok(())
    }
}

/// Resize raw pixels.
pub trait VideoResizerProvider: Send + Sync {
    /// Name for diagnostics.
    fn name(&self) -> &str;
    /// Resize raw pixels.
    ///
    /// # Errors
    /// On failure the pipeline retains the previous frame.
    fn resize(&self, frame: &VideoFrame) -> Result<VideoFrame, ChannelError>;
    /// Release stage resources.
    ///
    /// # Errors
    /// Report failure to release this stage.
    fn close(&self) -> Result<(), ChannelError> {
        Ok(())
    }
}

/// Apply a pixel transformation.
pub trait VideoTransformProvider: Send + Sync {
    /// Name for diagnostics.
    fn name(&self) -> &str;
    /// Apply a pixel transformation.
    ///
    /// # Errors
    /// On failure the pipeline retains the previous frame.
    fn transform(&self, frame: &VideoFrame) -> Result<VideoFrame, ChannelError>;
    /// Reset shared state when the last stream ends.
    fn reset(&self) {}
    /// Release stage resources.
    ///
    /// # Errors
    /// Report failure to release this stage.
    fn close(&self) -> Result<(), ChannelError> {
        Ok(())
    }
}

/// Inspect or replace the frame and enqueue detections.
pub trait VideoFilterProvider: Send + Sync {
    /// Name for diagnostics.
    fn name(&self) -> &str;
    /// Inspect or replace the frame and enqueue detections.
    ///
    /// # Errors
    /// On failure the pipeline retains the previous frame.
    fn filter(
        &self,
        frame: &VideoFrame,
        context: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError>;
    /// Drop only this source's state.
    fn reset_session(&self, _session_id: &str) {}
    /// Reset shared state when the last stream ends.
    fn reset(&self) {}
    /// Release stage resources.
    ///
    /// # Errors
    /// Report failure to release this stage.
    fn close(&self) -> Result<(), ChannelError> {
        Ok(())
    }
}

/// Encode raw frames into transport-specific units for outbound video.
pub trait VideoEncoderProvider: Send + Sync {
    /// Name for diagnostics.
    fn name(&self) -> &str;
    /// Return encoded units, or an empty collection while buffering.
    ///
    /// # Errors
    /// The frame cannot be encoded.
    fn encode(&self, frame: &VideoFrame) -> Result<Vec<bytes::Bytes>, ChannelError>;
    /// Drain units held by a buffering encoder.
    ///
    /// # Errors
    /// The encoder could not complete its buffered output.
    fn flush(&self) -> Result<Vec<bytes::Bytes>, ChannelError> {
        Ok(Vec::new())
    }
    /// Discard buffered frames.
    fn reset(&self) {}
    /// Release resources.
    ///
    /// # Errors
    /// The encoder could not release its resources.
    fn close(&self) -> Result<(), ChannelError> {
        Ok(())
    }
}
