//! Capture successive microphone takes at one diagnostic WAV path.
use super::{ChannelError, Value, field, json};
use crate::warnings::Warnings;
use roomkit::voice::{
    AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineOptions, VoiceSession,
    VoiceSessionOptions,
    pipeline::{AudioPipelineConfig, PipelineDebugTaps},
};
use std::{fs, path::Path};

pub(super) fn run(spec: &Value) -> Result<Value, ChannelError> {
    let samples: Vec<i16> = field(spec, "takes")?;
    let directory = std::env::temp_dir().join(format!("roomkit-debug-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&directory)?;
    let result = capture(&directory, &samples);
    fs::remove_dir_all(directory)?;
    result
}

fn capture(directory: &Path, samples: &[i16]) -> Result<Value, ChannelError> {
    let path = directory.join("take_01_raw.wav");
    let (&first, later) = samples.split_first().ok_or("a debug take needs a sample")?;
    let mut processed = vec![take(directory, first)?];
    let original = fs::read(&path)?;
    let (warnings, _capture) = Warnings::capture();
    for &sample in later {
        processed.push(take(directory, sample)?);
    }
    Ok(json!({
        "first_wav_preserved": original.starts_with(b"RIFF") && fs::read(&path)? == original,
        "collision_reported": !warnings.containing(&path.to_string_lossy()).is_empty(),
        "processed_samples": processed,
    }))
}

fn take(directory: &Path, sample: i16) -> Result<i16, ChannelError> {
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            debug_taps: Some(PipelineDebugTaps {
                output_dir: directory.to_string_lossy().into_owned(),
                stages: vec!["raw".into()],
                ..Default::default()
            }),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )?;
    let session = VoiceSession::new(
        "take".into(),
        "room".parse()?,
        "caller".parse()?,
        "voice".parse()?,
        VoiceSessionOptions::default(),
    );
    pipeline.on_session_active(&session)?;
    let frame = AudioFrame::new(
        sample.to_le_bytes().to_vec().into(),
        AudioFrameOptions::default(),
    )?;
    let processed = pipeline.process_inbound_stream(&session.id, &frame)?.frame;
    pipeline.close();
    Ok(i16::from_le_bytes(processed.data.as_ref().try_into()?))
}
