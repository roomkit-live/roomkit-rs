//! Reference feeding for standalone streams.
use super::{AudioFrame, AudioPipeline, PoisonError};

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
        self.with_echo(stream, true, |echo| echo.feed(frame, true));
    }

    /// Track a playback source. With no source specified, the source is `playback`.
    pub fn set_aec_active(&self, stream: &str, active: bool, source: Option<&str>) {
        self.with_echo(stream, active, |echo| {
            echo.set_active(active, source.unwrap_or("playback"));
        });
    }

    fn with_echo(
        &self,
        stream: &str,
        admit: bool,
        action: impl FnOnce(&super::super::echo::EchoStream),
    ) {
        if self.echo.is_none() || self.streams.preparing_here(stream) {
            return;
        }
        drop(self.with_stream(stream, |slot, ended| {
            if !ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .rejects_input(stream)
            {
                if admit && slot.is_none() {
                    slot.replace(self.new_stream(stream));
                }
                if !ended
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .rejects_input(stream)
                    && let Some(echo) = slot.as_ref().and_then(|s| s.echo.as_ref())
                {
                    action(echo);
                }
            }
            Ok(())
        }));
    }
}
