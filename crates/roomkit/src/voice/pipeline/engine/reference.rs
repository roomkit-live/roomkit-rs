//! Reference feeding for standalone streams.
use super::{AudioFrame, AudioPipeline, PoisonError, Stream};

impl AudioPipeline {
    /// Whether echo cancellation is supplied by the pipeline.
    pub fn runs_aec(&self) -> bool {
        self.echo.is_some()
    }

    /// Switch the reference from generated audio to the samples reported by the speaker.
    pub fn enable_playback_aec_feed(&self) {
        if let Some(route) = &self.echo {
            route.enable_playback();
        }
    }

    /// Feed a speaker block to the canceller for the session that heard it.
    pub fn feed_aec_reference(&self, frame: &AudioFrame, stream: &str) {
        if self.echo.is_none() || self.options.backend_feeds_aec_reference {
            return;
        }
        drop(self.streams.with(stream, |slot, ended| {
            if ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(stream)
                .is_none()
            {
                let state = slot.get_or_insert_with(Stream::default);
                self.ensure_echo(state, stream);
                if let Some(echo) = &state.echo {
                    echo.feed(frame, true);
                }
            }
            Ok(())
        }));
    }

    pub(super) fn ensure_echo(&self, state: &mut Stream, stream: &str) {
        if let Some(route) = &self.echo {
            state.echo.get_or_insert_with(|| route.stream(stream));
        }
    }
}
