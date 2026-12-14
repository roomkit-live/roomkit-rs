use super::{Arc, ChannelError, Inner, VideoChannel, VideoRecordingHandle, Weak, lock, watch};

/// Frames borrow their source until every synchronous callback returns.
/// Disconnect removes the binding immediately, but a recorder callback may
/// itself disconnect, so teardown must neither wait there nor stop mid-write.
pub(super) struct Source {
    pub(super) recording: Option<VideoRecordingHandle>,
    owner: Weak<Inner>,
    id: String,
    _active: watch::Receiver<()>,
}

impl Source {
    pub(super) fn new(
        channel: &VideoChannel,
        id: String,
        recording: Option<VideoRecordingHandle>,
        active: watch::Receiver<()>,
    ) -> Arc<Self> {
        Arc::new(Self {
            owner: Arc::downgrade(&channel.0),
            id,
            recording,
            _active: active,
        })
    }

    pub(super) fn release(source: Arc<Self>) -> Result<(), ChannelError> {
        // Report synchronous failures to the caller. If a frame still owns
        // the source, its final drop will finish and report failures instead.
        Arc::into_inner(source).map_or(Ok(()), |mut source| source.finish())
    }

    fn finish(&mut self) -> Result<(), ChannelError> {
        let Some(inner) = std::mem::take(&mut self.owner).upgrade() else {
            return Ok(());
        };
        let channel = VideoChannel(inner);
        let result = channel.finish_recording(self.recording.take());
        if !lock(&channel.0.state).closed {
            channel.0.pipeline.reset(&self.id);
        }
        lock(&channel.0.state).admitting.remove(&self.id);
        result
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        if let Err(error) = self.finish() {
            tracing::warn!(%error,"video recorder failed to stop");
        }
    }
}
