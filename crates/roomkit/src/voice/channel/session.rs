//! Input and completion for a single bound voice session.
use super::{Bound, lock};
use crate::{
    ChannelError,
    voice::{AudioChunk, AudioFrame},
};
use std::sync::Arc;

/// The recognition task of one bound session. A recording can close its input
/// and await the last reply; a live transport can observe recognition failures.
#[derive(Clone)]
pub struct VoiceChannelSession(pub(super) Arc<Bound>);

impl std::fmt::Debug for VoiceChannelSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("VoiceChannelSession")
            .field(&self.0.session.id)
            .finish()
    }
}
impl VoiceChannelSession {
    pub(crate) fn pending_work(&self, include_turns: bool) -> bool {
        let bound = &self.0;
        !*bound.stopped.borrow()
            && (bound
                .native_report
                .as_ref()
                .is_some_and(super::native_report::Monitor::ready)
                || *bound.session.playback.pending_cuts.borrow() != 0
                || include_turns && bound.unheard.working())
    }

    pub(crate) async fn settle(&self) {
        self.settle_input().await;
        if let Some(track) = self.0.room_audio.get() {
            track.drain().await;
        }
    }

    async fn settle_input(&self) {
        let Some(probes) = self.0.probes.get() else {
            return;
        };
        // A recognition poll can wake the other branch of try_join after that
        // branch yielded. Cross the capture, recognition and routing boundaries.
        for _ in 0..3 {
            let (ack, done) = tokio::sync::oneshot::channel();
            if probes.send(ack).await.is_err() || done.await.is_err() {
                return;
            }
        }
    }

    /// Submit PCM from a recording or an application-owned source.
    ///
    /// # Errors
    /// Input has ended or this session has no active recognizer.
    pub async fn feed_audio(&self, chunk: AudioChunk) -> Result<(), ChannelError> {
        self.submit(chunk, None).await
    }

    pub(super) async fn submit(
        &self,
        chunk: AudioChunk,
        native: Option<Arc<(AudioFrame, AudioFrame)>>,
    ) -> Result<(), ChannelError> {
        if !self.0.accepts_microphone()
            || self
                .0
                .frame_limit
                .as_ref()
                .is_some_and(|limit| limit.exceeded(self.0.activity.now().into_std()))
        {
            return Ok(());
        }
        let epoch = self
            .0
            .room_audio
            .get()
            .map_or(0, crate::recorder::SessionAudio::epoch);
        self.0.level::<true>(&chunk.data).await;
        let sender = lock(&self.0.audio).clone().ok_or("voice input closed")?;
        let bound = &self.0;
        let normalize = bound.input_format.is_some();
        let record = bound
            .recording
            .as_ref()
            .filter(|r| r.accepts_input())
            .cloned();
        let order = if normalize {
            Some(bound.feed_order.lock().await)
        } else {
            None
        };
        let receipt = bound
            .batch
            .as_ref()
            .map(|_| tokio::sync::oneshot::channel());
        let (buffered, done) = receipt.unzip();
        let mut input = super::capture::Input {
            epoch,
            buffered,
            chunk,
            native,
            normalized: None,
        };
        if !input.chunk.data.is_empty() && (normalize || record.is_some()) {
            let bound = Arc::clone(bound);
            input = self
                .0
                .dsp
                .run(move || -> Result<_, ChannelError> {
                    let frame = super::capture::to_frame(&input.chunk)?;
                    let frame = if normalize {
                        let frame = lock(&bound.capture).normalize_capture(
                            frame,
                            input.epoch,
                            record.is_some(),
                        )?;
                        super::formats::write_frame(&mut input.chunk, &frame)?;
                        input.normalized = Some(frame.clone());
                        frame
                    } else {
                        frame
                    };
                    if let Some(recording) = record {
                        recording.tap_input(&frame);
                    }
                    Ok(input)
                })
                .await??;
        }
        let slot = sender
            .reserve()
            .await
            .map_err(|_| "voice recognition stopped")?;
        if let Some(monitor) = &bound.native_report {
            monitor.audio(&input.chunk);
        }
        slot.send(input);
        drop(order);
        if let Some(done) = done {
            done.await.map_err(|_| "voice batch capture stopped")?;
        }
        Ok(())
    }

    /// End a finite audio source. Recognition and the last delivery can drain.
    /// With a local VAD, include trailing silence so it can confirm the final speech end.
    /// Closing the source discards a segment the detector has not accepted.
    pub fn finish_input(&self) {
        lock(&self.0.audio).take();
    }

    /// Wait until input and reply delivery finish, or the session stops.
    ///
    /// # Errors
    /// Returns the recognizer or room delivery error that ended the session.
    pub async fn wait(&self) -> Result<(), ChannelError> {
        let mut finished = self.0.finished.subscribe();
        let result = finished.wait_for(Option::is_some).await?.clone();
        if let Some(track) = self.0.room_audio.get() {
            track.drain().await;
        }
        result.unwrap_or(Ok(())).map_err(Into::into)
    }
}

pub(super) struct FrameLimit {
    max: usize,
    window: std::sync::Mutex<Option<(std::time::Instant, usize)>>,
}

impl FrameLimit {
    pub(super) fn new(max: usize) -> Self {
        Self {
            max,
            window: std::sync::Mutex::default(),
        }
    }
    fn exceeded(&self, now: std::time::Instant) -> bool {
        let mut window = lock(&self.window);
        let state = window.get_or_insert((now, 0));
        if now.saturating_duration_since(state.0) >= std::time::Duration::from_secs(1) {
            *state = (now, 0);
        }
        if state.1 >= self.max {
            return true;
        }
        state.1 += 1;
        false
    }
}

#[cfg(test)]
mod frame_limits {
    use super::FrameLimit;
    #[test]
    fn a_new_second_restores_the_full_microphone_budget() {
        let limit = FrameLimit::new(1);
        let now = tokio::time::Instant::now().into_std();
        assert!(!limit.exceeded(now));
        assert!(limit.exceeded(now + std::time::Duration::from_millis(999)));
        assert!(!limit.exceeded(now + std::time::Duration::from_secs(1)));
        assert!(FrameLimit::new(0).exceeded(now));
    }
}
