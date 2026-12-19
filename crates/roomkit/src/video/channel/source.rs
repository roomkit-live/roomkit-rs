use super::{Arc, ChannelError, Inner, VideoChannel, VideoRecordingHandle, Weak, lock, watch};

/// Frames borrow their source until every synchronous callback returns.
/// Disconnect removes the binding immediately, but a recorder callback may
/// itself disconnect, so teardown must neither wait there nor stop mid-write.
pub(super) struct Source {
    pub(super) recording: Option<VideoRecordingHandle>,
    owner: Weak<Inner>,
    id: String,
    _active: watch::Receiver<()>,
    pub(super) released: watch::Sender<()>,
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
            released: watch::Sender::new(()),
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

/// A failed start leaves the old recorder and both live bridges untouched.
/// Cancellation before adoption closes only this tentative recording.
pub(crate) struct PendingVideo {
    pub(super) recording: Option<VideoRecordingHandle>,
    pub(super) released: watch::Receiver<()>,
    pub(super) channel: VideoChannel,
    pub(super) session: Arc<super::VideoSession>,
    pub(crate) announced: bool,
}

impl PendingVideo {
    pub(crate) async fn drained(&mut self) {
        let _ = self.released.changed().await;
    }
}
impl Drop for PendingVideo {
    fn drop(&mut self) {
        if let Err(error) = self.channel.finish_recording(self.recording.take()) {
            tracing::warn!(%error, "could not close unused video recording");
        }
    }
}
