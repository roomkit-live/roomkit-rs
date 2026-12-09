//! Diagnostic WAV captures at inbound stage boundaries (RFC §12.3.15).
mod queued;
mod wav;
use crate::{ChannelError, voice::AudioFrame};
use std::{
    fs, io,
    path::{Component, Path, PathBuf},
    sync::{Arc, Mutex, PoisonError},
};
use wav::PcmWav;

/// Select which microphone stages to capture. An empty directory disables capture.
#[derive(Clone, Debug)]
pub struct PipelineDebugTaps {
    /// Directory for the WAV files. Parent path components are refused.
    pub output_dir: String,
    /// Selected stage names, or `all`. Capture supplies `raw`, `post_aec`,
    /// `post_agc` and `post_denoiser`. A transport with native echo cancellation
    /// can also supply `transport_raw` and `aec_reference`. An application can write
    /// frames to a named stage with `AudioPipeline::debug_tap`.
    pub stages: Vec<String>,
    /// Prefix filenames with the sanitized session id.
    pub session_scoped: bool,
}
impl Default for PipelineDebugTaps {
    fn default() -> Self {
        Self {
            output_dir: String::new(),
            stages: vec!["all".into()],
            session_scoped: true,
        }
    }
}

const STAGES: [(&str, &str); 9] = [
    ("raw", "01_raw"),
    ("post_aec", "02_post_aec"),
    ("post_agc", "03_post_agc"),
    ("post_denoiser", "04_post_denoiser"),
    ("transport_raw", "00_transport_raw"),
    ("aec_reference", "08_aec_reference"),
    ("post_vad_speech", "05_post_vad_speech"),
    ("outbound_raw", "06_outbound_raw"),
    ("outbound_final", "07_outbound_final"),
];

impl PipelineDebugTaps {
    pub(crate) fn validate(&self) -> Result<(), ChannelError> {
        if Path::new(&self.output_dir)
            .components()
            .any(|c| c == Component::ParentDir)
        {
            return Err("debug taps output_dir must not contain '..'".into());
        }
        Ok(())
    }

    pub(crate) fn session(&self, id: &str) -> Option<DebugTapSession> {
        self.select(id, &STAGES[..4]).map(DebugTapSession::direct)
    }

    pub(in crate::voice) fn wants_aec_input(&self) -> bool {
        !self.output_dir.is_empty()
            && (self.stages.is_empty()
                || self
                    .stages
                    .iter()
                    .any(|s| matches!(s.as_str(), "all" | "transport_raw" | "aec_reference")))
    }

    pub(in crate::voice) fn native_aec_session(&self, id: &str) -> Option<DebugTapSession> {
        let writers = self.select(id, &STAGES[..6])?;
        if self.wants_aec_input() {
            queued::Writer::start(writers)
                .map(|writer| DebugTapSession(Sink::Queued(Arc::new(writer))))
        } else {
            Some(DebugTapSession::direct(writers))
        }
    }

    pub(super) fn standalone_session(&self, id: &str) -> Option<DebugTapSession> {
        self.select(id, &STAGES).map(DebugTapSession::direct)
    }

    fn select(&self, id: &str, stages: &[(&'static str, &str)]) -> Option<Vec<Tap>> {
        if self.output_dir.is_empty() {
            return None;
        }
        let all = self.stages.is_empty() || self.stages.iter().any(|s| s == "all");
        for requested in &self.stages {
            if requested != "all" && !stages.iter().any(|(name, _)| name == requested) {
                tracing::warn!(stage = requested, "unavailable microphone debug tap");
            }
        }
        let mut prefix = String::new();
        if self.session_scoped {
            for byte in id.bytes() {
                if byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_' | b'.')
                {
                    prefix.push(char::from(byte));
                } else {
                    use std::fmt::Write as _;
                    write!(prefix, "%{byte:02X}").ok()?;
                }
            }
            prefix.push('_');
        }
        let writers: Vec<_> = stages
            .iter()
            .filter(|(name, _)| all || self.stages.iter().any(|s| s == name))
            .map(|&(name, label)| Tap {
                stage: name,
                path: Path::new(&self.output_dir).join(format!("{prefix}{label}.wav")),
                writer: None,
            })
            .collect();
        (!writers.is_empty()).then_some(writers)
    }
}

/// Both automatic capture and transport-supplied frames use the same stage writers.
#[derive(Clone)]
pub(crate) struct DebugTapSession(Sink);

#[derive(Clone)]
enum Sink {
    Direct(Arc<Mutex<Vec<Tap>>>),
    Queued(Arc<queued::Writer>),
}

impl DebugTapSession {
    fn direct(taps: Vec<Tap>) -> Self {
        Self(Sink::Direct(Arc::new(Mutex::new(taps))))
    }

    pub(crate) fn record(
        &self,
        before: &AudioFrame,
        echo: &AudioFrame,
        gained: &AudioFrame,
        after: &AudioFrame,
        native: Option<&(AudioFrame, AudioFrame)>,
    ) {
        if before.data.is_empty() {
            return;
        }
        let stages = [
            ("raw", before),
            ("post_aec", echo),
            ("post_agc", gained),
            ("post_denoiser", after),
        ];
        if let Some((mic, reference)) = native {
            let mut batch = Vec::with_capacity(6);
            batch.extend(stages);
            batch.extend([("transport_raw", mic), ("aec_reference", reference)]);
            self.write(&batch);
        } else {
            self.write(&stages);
        }
    }

    pub(super) fn tap(&self, stage: &str, frame: &AudioFrame) {
        if frame.data.is_empty() {
            return;
        }
        if let Err(error) = frame.validate() {
            tracing::warn!(stage, %error, "invalid diagnostic frame");
            return;
        }
        if let Some(&(name, _)) = STAGES.iter().find(|(name, _)| *name == stage) {
            self.write(&[(name, frame)]);
        }
    }

    fn write(&self, frames: &[(&'static str, &AudioFrame)]) {
        let taps = match &self.0 {
            Sink::Queued(writer) => return writer.submit(frames),
            Sink::Direct(taps) => taps,
        };
        let result = {
            let mut taps = taps.lock().unwrap_or_else(PoisonError::into_inner);
            let result = write_frames(&mut taps, frames);
            if result.is_err() {
                taps.clear();
            }
            result
        };
        if let Err(error) = result {
            tracing::warn!(%error, "disabling microphone WAV capture for this session");
        }
    }

    pub(super) fn close(&self) {
        match &self.0 {
            Sink::Direct(taps) => taps.lock().unwrap_or_else(PoisonError::into_inner).clear(),
            Sink::Queued(writer) => writer.close(),
        }
    }
}

fn write_frames(taps: &mut [Tap], frames: &[(&str, &AudioFrame)]) -> io::Result<()> {
    // Reserve all new paths in this batch before appending to any file. On a
    // collision, remove only files just created here, never an earlier stage's audio.
    let mut reserved = Vec::new();
    for (index, tap) in taps.iter_mut().enumerate() {
        if tap.writer.is_some() {
            continue;
        }
        if let Some((_, frame)) = frames.iter().find(|(stage, _)| *stage == tap.stage) {
            match PcmWav::open(&tap.path, frame) {
                Ok(writer) => {
                    tap.writer = Some(writer);
                    reserved.push(index);
                }
                Err(error) => {
                    let error =
                        io::Error::new(error.kind(), format!("{}: {error}", tap.path.display()));
                    for i in reserved {
                        if let Some(reserved_tap) = taps.get_mut(i) {
                            drop(reserved_tap.writer.take());
                            let _removed = fs::remove_file(&reserved_tap.path);
                        }
                    }
                    return Err(error);
                }
            }
        }
    }
    for tap in taps {
        if let Some(writer) = &mut tap.writer
            && let Some((_, frame)) = frames.iter().find(|(stage, _)| *stage == tap.stage)
        {
            writer.append(frame)?;
        }
    }
    Ok(())
}

struct Tap {
    stage: &'static str,
    path: PathBuf,
    writer: Option<PcmWav>,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn distinct_streams_have_distinct_safe_wav_paths() -> Result<(), ChannelError> {
        let config = PipelineDebugTaps {
            output_dir: "capture".into(),
            stages: vec!["raw".into()],
            ..Default::default()
        };
        for (id, expected) in [
            ("m/i", "m%2Fi"),
            ("m_i", "m_i"),
            ("m%2Fi", "m%252%46i"),
            ("Alice", "%41lice"),
            ("alice", "alice"),
        ] {
            let session = config.session(id).ok_or("expected an active tap")?;
            let Sink::Direct(writers) = session.0 else {
                return Err("expected direct taps".into());
            };
            assert_eq!(
                writers.lock().unwrap().first().map(|t| t.path.clone()),
                Some(Path::new("capture").join(format!("{expected}_01_raw.wav")))
            );
        }
        Ok(())
    }
}
