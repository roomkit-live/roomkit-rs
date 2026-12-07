//! Input and completion for a single bound voice session.
use super::{Bound, lock};
use crate::{ChannelError, voice::AudioChunk};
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
    /// Submit PCM from a recording or an application-owned source.
    ///
    /// # Errors
    /// Input has ended or this session has no active recognizer.
    pub async fn feed_audio(&self, chunk: AudioChunk) -> Result<(), ChannelError> {
        let sender = {
            let b = lock(&self.0.binding);
            if b.muted || !b.access.writes() {
                return Ok(());
            }
            lock(&self.0.audio).clone()
        }
        .ok_or("voice input closed")?;
        if let Some(recording) = self.0.recording.as_ref().filter(|r| r.accepts_input())
            && !chunk.data.is_empty()
        {
            let frame = super::capture::to_frame(&chunk)?;
            let recording = Arc::clone(recording);
            tokio::task::spawn_blocking(move || recording.tap(&frame, false)).await?;
        }
        Ok(sender
            .send(chunk)
            .await
            .map_err(|_| "voice recognition stopped")?)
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
        let result = finished.wait_for(Option::is_some).await?;
        result.clone().unwrap_or(Ok(())).map_err(Into::into)
    }
}
