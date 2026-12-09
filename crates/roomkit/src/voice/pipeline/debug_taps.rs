//! Diagnostic WAV captures at audio stage boundaries (RFC §12.3.15).
mod queued;
mod tracks;
mod wav;
use crate::{ChannelError, voice::AudioFrame};
use std::{
    path::{Component, Path},
    sync::{Arc, Mutex, PoisonError},
};
use tracks::{Tap, Tracks};

/// Select which audio stages to capture. An empty directory disables capture.
#[derive(Clone, Debug)]
pub struct PipelineDebugTaps {
    /// Directory for the WAV files. Parent path components are refused.
    pub output_dir: String,
    /// Selected stage names, or `all`. Capture supplies `raw`, `post_aec`,
    /// `post_agc` and `post_denoiser`. A transport with native echo cancellation
    /// can also supply `transport_raw` and `aec_reference`. An application can write
    /// frames to a named stage with `AudioPipeline::debug_tap`. A local VAD
    /// supplies a separate numbered `post_vad_speech` WAV for each completed segment.
    /// Playback supplies `outbound_raw` before postprocessing and `outbound_final` before resampling.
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

    pub(in crate::voice) fn channel_session(
        &self,
        id: &str,
        native_aec: bool,
        local_vad: bool,
    ) -> Option<DebugTapSession> {
        let stages = STAGES
            .iter()
            .copied()
            .filter(|(stage, _)| match *stage {
                "transport_raw" | "aec_reference" => native_aec,
                "post_vad_speech" => local_vad,
                _ => true,
            })
            .collect::<Vec<_>>();
        let taps = self.select(id, &stages)?;
        if (native_aec && self.wants_aec_input())
            || taps.iter().any(|t| {
                matches!(
                    t.stage,
                    "post_vad_speech" | "outbound_raw" | "outbound_final"
                )
            })
        {
            DebugTapSession::queued(taps)
        } else {
            Some(DebugTapSession::direct(taps))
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
                tracing::warn!(stage = requested, "unavailable audio debug tap");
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
pub(crate) struct DebugTapSession {
    sink: Sink,
    pub(super) segments: bool,
    pub(super) capture_frames: bool,
    playback: PlaybackStages,
}

#[derive(Clone, Copy)]
struct PlaybackStages {
    raw: bool,
    final_audio: bool,
}

impl PlaybackStages {
    fn selected(taps: &[Tap]) -> Self {
        Self {
            raw: taps.iter().any(|t| t.stage == "outbound_raw"),
            final_audio: taps.iter().any(|t| t.stage == "outbound_final"),
        }
    }
}

#[derive(Clone)]
enum Sink {
    Direct(Arc<Mutex<Tracks>>),
    Queued(Arc<queued::Writer>),
}

impl DebugTapSession {
    fn direct(taps: Vec<Tap>) -> Self {
        let tracks = Tracks::new(taps);
        Self {
            playback: PlaybackStages::selected(&tracks.taps),
            segments: tracks.has_segments(),
            capture_frames: tracks.has_capture_frames(),
            sink: Sink::Direct(Arc::new(Mutex::new(tracks))),
        }
    }

    fn queued(taps: Vec<Tap>) -> Option<Self> {
        let tracks = Tracks::new(taps);
        Some(Self {
            playback: PlaybackStages::selected(&tracks.taps),
            segments: tracks.has_segments(),
            capture_frames: tracks.has_capture_frames(),
            sink: Sink::Queued(Arc::new(queued::Writer::start(tracks)?)),
        })
    }

    pub(in crate::voice) fn captures_output(&self) -> bool {
        self.playback.raw || self.playback.final_audio
    }

    pub(in crate::voice) fn before_postprocessors(&self, frame: &AudioFrame) {
        if self.playback.raw && !frame.data.is_empty() {
            self.write(&[("outbound_raw", frame)]);
        }
    }

    pub(in crate::voice) fn after_postprocessors(&self, frame: &AudioFrame) {
        if self.playback.final_audio && !frame.data.is_empty() {
            self.write(&[("outbound_final", frame)]);
        }
    }

    pub(in crate::voice) fn speech_end(&self, event: &super::VadEvent, frame: &AudioFrame) {
        if !self.segments || event.r#type != super::VadEventType::SpeechEnd {
            return;
        }
        let Some(data) = event.audio_bytes.clone() else {
            return;
        };
        let segment = AudioFrame {
            data,
            sample_rate: frame.sample_rate,
            sample_width: frame.sample_width,
            channels: frame.channels,
            timestamp_ms: None,
            metadata: crate::model::Metadata::new(),
        };
        match &self.sink {
            Sink::Direct(tracks) => tracks
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .segment(&segment),
            Sink::Queued(writer) => writer.segment(segment),
        }
    }

    pub(crate) fn record(
        &self,
        before: &AudioFrame,
        echo: &AudioFrame,
        gained: &AudioFrame,
        after: &AudioFrame,
        native: Option<&(AudioFrame, AudioFrame)>,
    ) {
        if !self.capture_frames || before.data.is_empty() {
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
        let taps = match &self.sink {
            Sink::Queued(writer) => return writer.submit(frames),
            Sink::Direct(taps) => taps,
        };
        taps.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .frames(frames);
    }

    pub(super) fn close(&self) {
        match &self.sink {
            Sink::Direct(taps) => taps.lock().unwrap_or_else(PoisonError::into_inner).clear(),
            Sink::Queued(writer) => writer.close(),
        }
    }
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
            let Sink::Direct(writers) = session.sink else {
                return Err("expected direct taps".into());
            };
            assert_eq!(
                writers.lock().unwrap().taps.first().map(|t| t.path.clone()),
                Some(Path::new("capture").join(format!("{expected}_01_raw.wav")))
            );
        }
        Ok(())
    }
}
