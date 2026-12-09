//! Continuous WAV tracks and the independent segment number for one capture.
use super::{AudioFrame, wav::PcmWav};
use std::{fs, io, path::PathBuf};

pub(super) struct Tracks {
    pub(super) taps: Vec<Tap>,
    segments: Option<SegmentFiles>,
}

struct SegmentFiles {
    stem: std::ffi::OsString,
    next: u64,
}

impl Tracks {
    pub(super) fn new(taps: Vec<Tap>) -> Self {
        let segments = taps
            .iter()
            .find(|tap| tap.stage == "post_vad_speech")
            .map(|tap| SegmentFiles {
                stem: tap.path.with_extension("").into_os_string(),
                next: 1,
            });
        Self { taps, segments }
    }

    pub(super) fn has_segments(&self) -> bool {
        self.segments.is_some()
    }

    pub(super) fn has_capture_frames(&self) -> bool {
        self.taps.iter().any(|tap| {
            matches!(
                tap.stage,
                "raw"
                    | "post_aec"
                    | "post_agc"
                    | "post_denoiser"
                    | "transport_raw"
                    | "aec_reference"
            )
        })
    }

    pub(super) fn frames(&mut self, frames: &[(&str, &AudioFrame)]) {
        if let Err(error) = write_frames(&mut self.taps, frames) {
            tracing::warn!(%error, "disabling microphone WAV tracks for this session");
            self.taps.clear();
        }
    }

    pub(super) fn segment(&mut self, frame: &AudioFrame) {
        let Some(files) = &mut self.segments else {
            return;
        };
        let number = files.next;
        files.next += 1;
        if frame.data.is_empty() {
            return;
        }
        let mut name = files.stem.clone();
        name.push(format!("_{number:03}.wav"));
        let path = PathBuf::from(name);
        if let Err(error) = PcmWav::open(&path, frame).and_then(|mut wav| wav.append(frame)) {
            tracing::warn!(path = %path.display(), %error, "could not record VAD speech segment");
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.taps.is_empty() && self.segments.is_none()
    }

    pub(super) fn clear(&mut self) {
        self.segments = None;
        self.taps.clear();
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

pub(super) struct Tap {
    pub(super) stage: &'static str,
    pub(super) path: PathBuf,
    pub(super) writer: Option<PcmWav>,
}
