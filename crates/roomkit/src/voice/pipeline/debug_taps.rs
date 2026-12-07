//! Diagnostic WAV captures at inbound stage boundaries (RFC §12.3.15).
use crate::{ChannelError, voice::AudioFrame};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::{Component, Path, PathBuf},
};

/// Select which microphone stages to capture. An empty directory disables capture.
#[derive(Clone, Debug)]
pub struct PipelineDebugTaps {
    /// Directory for the WAV files. Parent path components are refused.
    pub output_dir: String,
    /// Stage names, or `all` for every available capture point.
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

const INBOUND: [(&str, &str); 4] = [
    ("raw", "01_raw"),
    ("post_aec", "02_post_aec"),
    ("post_agc", "03_post_agc"),
    ("post_denoiser", "04_post_denoiser"),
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
        if self.output_dir.is_empty() {
            return None;
        }
        let all = self.stages.is_empty() || self.stages.iter().any(|s| s == "all");
        for requested in &self.stages {
            if requested != "all" && !INBOUND.iter().any(|(name, _)| name == requested) {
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
        let writers: Vec<_> = INBOUND
            .iter()
            .filter(|(name, _)| all || self.stages.iter().any(|s| s == name))
            .map(|&(name, label)| Tap {
                stage: match name {
                    "post_aec" => CaptureStage::Echo,
                    "post_agc" => CaptureStage::Gain,
                    "post_denoiser" => CaptureStage::Denoised,
                    _ => CaptureStage::Input,
                },
                path: Path::new(&self.output_dir).join(format!("{prefix}{label}.wav")),
                writer: None,
            })
            .collect();
        (!writers.is_empty()).then_some(DebugTapSession(writers))
    }
}

pub(crate) struct DebugTapSession(Vec<Tap>);
impl DebugTapSession {
    pub(crate) fn record(
        &mut self,
        before: &AudioFrame,
        echo: &AudioFrame,
        gained: &AudioFrame,
        after: &AudioFrame,
    ) {
        if before.data.is_empty() {
            return;
        }
        if let Err(error) = self.write(before, echo, gained, after) {
            tracing::warn!(%error, "disabling microphone WAV capture for this session");
            self.close();
        }
    }

    fn write(
        &mut self,
        before: &AudioFrame,
        echo: &AudioFrame,
        gained: &AudioFrame,
        after: &AudioFrame,
    ) -> io::Result<()> {
        // Reserve the whole take before writing samples. An occupied path
        // leaves neither a new recording nor an unrelated partial pair.
        if self.0.first().is_some_and(|tap| tap.writer.is_none()) {
            self.open(before)?;
        }
        for tap in &mut self.0 {
            if let Some(writer) = &mut tap.writer {
                writer.append(match tap.stage {
                    CaptureStage::Input => before,
                    CaptureStage::Echo => echo,
                    CaptureStage::Gain => gained,
                    CaptureStage::Denoised => after,
                })?;
            }
        }
        Ok(())
    }

    fn open(&mut self, frame: &AudioFrame) -> io::Result<()> {
        for tap in &mut self.0 {
            match PcmWav::open(&tap.path, frame) {
                Ok(writer) => tap.writer = Some(writer),
                Err(error) => {
                    let error =
                        io::Error::new(error.kind(), format!("{}: {error}", tap.path.display()));
                    for reserved in &mut self.0 {
                        if reserved.writer.take().is_some() {
                            let _removed = fs::remove_file(&reserved.path);
                        }
                    }
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn close(&mut self) {
        self.0.clear();
    }
}

enum CaptureStage {
    Echo,
    Input,
    Gain,
    Denoised,
}

struct Tap {
    stage: CaptureStage,
    path: PathBuf,
    writer: Option<PcmWav>,
}

struct PcmWav {
    file: File,
    format: (u32, u16, u16),
    length: u32,
}
impl PcmWav {
    fn open(path: &Path, f: &AudioFrame) -> io::Result<Self> {
        if let Some(dir) = path.parent() {
            fs::create_dir_all(dir)?;
        }
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = options.open(path)?;
        let align = f.channels * f.sample_width;
        file.write_all(b"RIFF\x24\0\0\0WAVEfmt \x10\0\0\0\x01\0")?;
        file.write_all(&f.channels.to_le_bytes())?;
        file.write_all(&f.sample_rate.to_le_bytes())?;
        file.write_all(&(f.sample_rate * u32::from(align)).to_le_bytes())?;
        file.write_all(&align.to_le_bytes())?;
        file.write_all(&(8 * f.sample_width).to_le_bytes())?;
        file.write_all(b"data\0\0\0\0")?;
        Ok(Self {
            file,
            format: (f.sample_rate, f.channels, f.sample_width),
            length: 0,
        })
    }

    fn append(&mut self, f: &AudioFrame) -> io::Result<()> {
        if self.format != (f.sample_rate, f.channels, f.sample_width) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "audio format changed during capture",
            ));
        }
        let length = u32::try_from(f.data.len())
            .ok()
            .and_then(|n| self.length.checked_add(n))
            .filter(|n| *n <= u32::MAX - 36)
            .ok_or_else(|| io::Error::other("WAV file size limit reached"))?;
        self.file.write_all(&f.data)?;
        // Keep the header playable between frames, including after an interrupted call.
        self.file.seek(SeekFrom::Start(4))?;
        self.file.write_all(&(36 + length).to_le_bytes())?;
        self.file.seek(SeekFrom::Start(40))?;
        self.file.write_all(&length.to_le_bytes())?;
        self.file.seek(SeekFrom::Start(44 + u64::from(length)))?;
        self.length = length;
        Ok(())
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
            assert_eq!(
                session.0.first().map(|t| t.path.clone()),
                Some(Path::new("capture").join(format!("{expected}_01_raw.wav")))
            );
        }
        Ok(())
    }
}
