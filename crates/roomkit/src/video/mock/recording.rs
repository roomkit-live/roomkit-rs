use crate::{
    ChannelError,
    video::{
        VideoFrame, VideoRecorder, VideoRecordingConfig, VideoRecordingHandle,
        VideoRecordingResult, VideoSession, lock,
    },
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::{collections::BTreeMap, sync::Mutex};

/// A snapshot of a session recording, including its current state.
#[derive(Debug, Clone)]
pub struct MockRecordingEntry {
    /// The recorder's copy of the handle.
    pub handle: VideoRecordingHandle,
    /// Frames received in delivery order.
    pub frames: Vec<VideoFrame>,
}

/// Records frames in memory without opening a file.
#[derive(Debug, Default)]
pub struct MockVideoRecorder {
    entries: Mutex<BTreeMap<String, MockRecordingEntry>>,
}
impl MockVideoRecorder {
    /// Inspect recordings by handle ID, including finalized ones.
    pub fn recordings(&self) -> BTreeMap<String, MockRecordingEntry> {
        lock(&self.entries).clone()
    }
}
impl VideoRecorder for MockVideoRecorder {
    fn name(&self) -> &'static str {
        "MockVideoRecorder"
    }
    fn start(
        &self,
        session: &VideoSession,
        config: &VideoRecordingConfig,
    ) -> Result<VideoRecordingHandle, ChannelError> {
        let mut entries = lock(&self.entries);
        let id = format!("rec_{}", entries.len() + 1);
        let mut handle = VideoRecordingHandle::new(id.clone(), session.id.clone());
        handle.started_at = Some(SystemEnvironment.now());
        let storage = if config.storage.is_empty() {
            "mock"
        } else {
            &config.storage
        };
        handle.path = format!("{storage}/{id}.{}", config.format);
        entries.insert(
            id,
            MockRecordingEntry {
                handle: handle.clone(),
                frames: Vec::new(),
            },
        );
        Ok(handle)
    }
    fn tap_frame(
        &self,
        handle: &VideoRecordingHandle,
        frame: &VideoFrame,
    ) -> Result<(), ChannelError> {
        if let Some(entry) = lock(&self.entries).get_mut(&handle.id) {
            entry.frames.push(frame.clone());
        }
        Ok(())
    }
    fn stop(&self, handle: &VideoRecordingHandle) -> Result<VideoRecordingResult, ChannelError> {
        let mut result = VideoRecordingResult::new(handle.id.clone());
        result.url.clone_from(&handle.path);
        if let Some(entry) = lock(&self.entries).get_mut(&handle.id) {
            entry.handle.state = "stopped".into();
            let frames = u32::try_from(entry.frames.len())?;
            result.frame_count = u64::from(frames);
            result.duration_seconds = f64::from(frames) / 15.;
            result.size_bytes = result.frame_count * 921_600;
        }
        Ok(result)
    }
}
