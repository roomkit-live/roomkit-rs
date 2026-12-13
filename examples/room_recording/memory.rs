//! A one-room example sink for short, opt-in recordings. No files are written.
use roomkit::{
    ChannelError,
    recorder::{
        MediaRecorder, MediaRecordingConfig, MediaRecordingHandle, MediaRecordingResult,
        RecordingTrack,
    },
};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    sync::Mutex,
};

const LIMIT: u64 = 60 * 32_000;

#[derive(Debug, Default)]
pub(super) struct Recorder(Mutex<BTreeMap<String, (RecordingTrack, Vec<u8>)>>);

impl Recorder {
    pub(super) fn bytes(&self, id: &str) -> Result<Vec<u8>, ChannelError> {
        let held = self.0.lock().map_err(|_| "recorder unavailable")?;
        Ok(held.get(id).ok_or("unknown track")?.1.clone())
    }
}

impl MediaRecorder for Recorder {
    fn name(&self) -> &'static str {
        "memory"
    }
    fn on_recording_start(
        &self,
        _: &MediaRecordingConfig,
    ) -> Result<MediaRecordingHandle, ChannelError> {
        Ok(MediaRecordingHandle::new("demo".into(), String::new()))
    }
    fn on_track_added(
        &self,
        _: &MediaRecordingHandle,
        track: &RecordingTrack,
    ) -> Result<(), ChannelError> {
        self.0
            .lock()
            .map_err(|_| "recorder unavailable")?
            .insert(track.id.clone(), (track.clone(), Vec::new()));
        Ok(())
    }
    fn on_data(
        &self,
        _: &MediaRecordingHandle,
        track: &RecordingTrack,
        data: &[u8],
        _: Option<f64>,
    ) -> Result<(), ChannelError> {
        let mut held = self.0.lock().map_err(|_| "recorder unavailable")?;
        let (_, audio) = held.get_mut(&track.id).ok_or("unknown track")?;
        audio.extend_from_slice(data);
        Ok(())
    }
    fn on_track_removed(
        &self,
        _: &MediaRecordingHandle,
        _: &RecordingTrack,
    ) -> Result<(), ChannelError> {
        Ok(())
    }
    fn on_recording_stop(
        &self,
        h: &MediaRecordingHandle,
    ) -> Result<MediaRecordingResult, ChannelError> {
        let held = self.0.lock().map_err(|_| "recorder unavailable")?;
        Ok(MediaRecordingResult {
            id: h.id.clone(),
            format: "pcm_s16le".into(),
            tracks: held.values().map(|(track, _)| track.clone()).collect(),
            size_bytes: held.values().map(|(_, data)| data.len() as u64).sum(),
            ..Default::default()
        })
    }
}

pub(super) fn read_pcm() -> Result<Vec<u8>, ChannelError> {
    let mut samples = Vec::new();
    io::stdin()
        .lock()
        .take(LIMIT + 1)
        .read_to_end(&mut samples)?;
    if samples.is_empty() || samples.len() as u64 > LIMIT || !samples.len().is_multiple_of(2) {
        return Err("expected up to 60 seconds of mono PCM16 at 16 kHz".into());
    }
    Ok(samples)
}

pub(super) fn send_wav(samples: &[u8]) -> Result<(), ChannelError> {
    let size = u32::try_from(samples.len())?;
    let mut out = io::stdout().lock();
    out.write_all(b"RIFF")?;
    out.write_all(&size.checked_add(36).ok_or("too large")?.to_le_bytes())?;
    out.write_all(b"WAVEfmt ")?;
    out.write_all(&16_u32.to_le_bytes())?;
    out.write_all(&[1, 0, 1, 0])?; // PCM, one channel
    out.write_all(&16_000_u32.to_le_bytes())?;
    out.write_all(&32_000_u32.to_le_bytes())?;
    out.write_all(&[2, 0, 16, 0])?; // two bytes per sample, 16 bits
    out.write_all(b"data")?;
    out.write_all(&size.to_le_bytes())?;
    out.write_all(samples)?;
    out.flush()?;
    Ok(())
}
