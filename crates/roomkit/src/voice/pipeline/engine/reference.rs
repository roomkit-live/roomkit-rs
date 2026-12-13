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

    /// Prime the reference converter before the first greeting.
    #[doc(hidden)]
    pub fn realtime_capture_rate(&self, stream: &str, hz: u32) {
        self.with_echo(stream, false, |echo| echo.negotiated_capture(hz));
    }

    /// A device can deliver its last reference samples and end marker together.
    #[doc(hidden)]
    pub fn realtime_played(&self, stream: &str, frame: &AudioFrame) {
        let marked =
            |key: &str| frame.metadata.get(key).and_then(serde_json::Value::as_bool) == Some(true);
        self.with_echo(stream, false, |echo| {
            if !marked("capture_paused") {
                echo.feed(frame, true);
            }
            if marked("playback_ended") {
                echo.playback_marker(marked("reference_continues"));
            }
        });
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
        if self.echo.is_none() || self.preparing_here(stream) {
            return;
        }
        drop(self.with_stream(stream, |slot, ended| {
            if !ended
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .rejects_input(stream)
            {
                if admit && slot.is_none() {
                    slot.replace(self.new_lane(stream));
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
