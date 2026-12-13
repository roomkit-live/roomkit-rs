//! Estimate the portion of an interrupted reply retained in the model's context.
use super::{Inner, lock};
use roomkit::voice::{AudioFrame, pipeline::AudioPipeline};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

#[derive(Default)]
pub(super) struct Position {
    audio: Duration,
    first: Option<Instant>,
    buffered: Option<(Instant, Duration)>,
}

impl Position {
    pub(super) fn submitted(&mut self, bytes: usize, hz: u32) {
        self.first.get_or_insert_with(Instant::now);
        self.add(u64::try_from(bytes / 2).unwrap_or_default(), hz);
    }

    fn add(&mut self, samples: u64, hz: u32) {
        let nanos = samples.saturating_mul(1_000_000_000) / u64::from(hz).max(1);
        self.audio = self.audio.saturating_add(Duration::from_nanos(nanos));
    }

    pub(super) fn rendered(&mut self, frame: &AudioFrame) {
        let bytes = frame
            .metadata
            .get("played_bytes")
            .and_then(serde_json::Value::as_u64)
            .unwrap_or_else(|| {
                if frame.data.iter().any(|b| *b != 0) {
                    u64::try_from(frame.data.len()).unwrap_or_default()
                } else {
                    0
                }
            });
        if bytes == 0 {
            return;
        }
        let stride = u64::from(frame.channels) * u64::from(frame.sample_width);
        self.add(bytes / stride.max(1), frame.sample_rate);
        if let Some(ms) = frame
            .metadata
            .get("playback_buffer_ms")
            .and_then(serde_json::Value::as_f64)
            && let Ok(duration) = Duration::try_from_secs_f64(ms / 1000.0)
        {
            self.buffered = Some((Instant::now(), duration));
        }
    }

    pub(super) fn millis(self) -> u64 {
        let heard = if let Some((stamp, queued)) = self.buffered {
            self.audio
                .saturating_sub(queued.saturating_sub(stamp.elapsed()))
        } else {
            self.first
                .map_or(self.audio, |first| first.elapsed().min(self.audio))
        };
        u64::try_from(heard.as_millis()).unwrap_or(u64::MAX)
    }
}

impl Inner {
    pub(super) fn observe_playback(self: &Arc<Self>, engine: &AudioPipeline) {
        if !self.transport.supports_playback_callback() {
            return;
        }
        if engine.runs_aec() && !self.transport.feeds_aec_reference() {
            engine.enable_playback_aec_feed();
        }
        let weak = Arc::downgrade(self);
        self.unsubscribe_with(
            self.transport
                .on_audio_played(Arc::new(move |session, frame| {
                    let Some(inner) = weak.upgrade() else { return };
                    let Some(entry) = inner.entry(&session).filter(|e| e.live()) else {
                        return;
                    };
                    let Some(processing) = &inner.audio else {
                        return;
                    };
                    let playing = lock(&entry.flows.playback).rendered(frame);
                    if playing {
                        processing.engine.feed_aec_reference(frame, &session.id);
                    } else {
                        processing.engine.set_aec_active(&session.id, false, None);
                    }
                })),
        );
    }
}
