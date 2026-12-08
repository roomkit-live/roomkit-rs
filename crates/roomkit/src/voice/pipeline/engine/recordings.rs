//! Keep admitted recorder handles reachable even when DSP owns a stream slot.
use super::{
    AudioPipeline, ChannelError, VoiceSession,
    recording::{Recording, Report},
    streams::Ended,
};
use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
};

#[derive(Default)]
pub(super) struct OpenRecordings {
    generation: AtomicU64,
    handles: Mutex<Handles>,
}

#[derive(Default)]
struct Handles {
    open: BTreeMap<String, Arc<Recording>>,
    invalidated: Vec<Arc<Recording>>,
}

impl OpenRecordings {
    pub(super) fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub(super) fn invalidate(&self) {
        let mut handles = self.handles.lock().unwrap_or_else(PoisonError::into_inner);
        self.generation.fetch_add(1, Ordering::AcqRel);
        let open = std::mem::take(&mut handles.open);
        handles.invalidated.extend(open.into_values());
    }

    pub(super) fn attach(&self, key: &str, recording: &Arc<Recording>) -> bool {
        let mut handles = self.handles.lock().unwrap_or_else(PoisonError::into_inner);
        if recording.epoch != self.generation() {
            return false;
        }
        handles.open.insert(key.into(), Arc::clone(recording));
        true
    }

    pub(super) fn finish(
        &self,
        key: &str,
        recording: &Arc<Recording>,
        report: bool,
    ) -> Option<Report> {
        let mut handles = self.handles.lock().unwrap_or_else(PoisonError::into_inner);
        if !handles
            .open
            .get(key)
            .is_some_and(|current| Arc::ptr_eq(current, recording))
        {
            return None;
        }
        handles.open.remove(key);
        drop(handles);
        recording.finish(report)
    }

    pub(super) fn report_invalidated(&self) {
        let recordings = {
            let mut handles = self.handles.lock().unwrap_or_else(PoisonError::into_inner);
            std::mem::take(&mut handles.invalidated)
        };
        let reports: Vec<_> = recordings
            .into_iter()
            .filter_map(|r| r.finish(true))
            .collect();
        for report in reports {
            report.deliver();
        }
    }
}

impl AudioPipeline {
    pub(super) fn open_recording(
        &self,
        session: &VoiceSession,
        shared: Option<&Arc<VoiceSession>>,
        ended: &Mutex<Ended>,
        epoch: u64,
    ) -> Result<Option<Arc<Recording>>, ChannelError> {
        let (Some(provider), Some(config)) = (
            self.recording_provider
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
            &self.config.recording_config,
        ) else {
            return Ok(None);
        };
        let handle = provider.0.start(session, config)?;
        let recording = Recording::new(
            handle,
            epoch,
            provider,
            shared.cloned(),
            Arc::clone(&self.recording_listeners),
            tokio::runtime::Handle::try_current()
                .ok()
                .or_else(|| self.callback_home.clone()),
        );
        let released = ended
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .released(&session.id);
        if released || !self.recordings.attach(&session.id, &recording) {
            let _guard = self.streams.prepare(&session.id);
            recording.finish(false);
            return Ok(None);
        }
        Ok(Some(recording))
    }
}
