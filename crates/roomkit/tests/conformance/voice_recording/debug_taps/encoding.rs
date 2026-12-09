//! Read the bytes that a WAV player will decode for each processing stage.
use super::super::capture::detectors::Detector;
use super::{
    AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineConfig, AudioPipelineOptions,
    ChannelError, PipelineDebugTaps, Value, VoiceSession, VoiceSessionOptions, field, filenames,
    in_directory, json,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::{fs, path::Path, sync::Arc};

pub(in super::super) fn run(spec: &Value) -> Result<Value, ChannelError> {
    let encoded: String = field(spec, "audio_bytes")?;
    let frame = AudioFrame::new(
        STANDARD.decode(&encoded)?.into(),
        AudioFrameOptions {
            sample_rate: 8000,
            channels: 2,
            sample_width: 1,
            ..Default::default()
        },
    )?;
    let end = json!({"type": "speech_end", "audio_bytes": encoded});
    in_directory(|dir| capture(dir, &frame, end))
}

fn capture(dir: &Path, frame: &AudioFrame, end: Value) -> Result<Value, ChannelError> {
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            vad: Some(Arc::new(Detector::from_steps(&[end])?)),
            debug_taps: Some(PipelineDebugTaps {
                output_dir: dir.to_string_lossy().into_owned(),
                stages: ["raw", "post_vad_speech", "outbound_final"]
                    .map(str::to_owned)
                    .to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )?;
    let session = VoiceSession::new(
        "call".into(),
        "room".parse()?,
        "caller".parse()?,
        "voice".parse()?,
        VoiceSessionOptions::default(),
    );
    pipeline.on_session_active(&session)?;
    let microphone = pipeline.process_inbound_stream(&session.id, frame)?.frame;
    let playback = pipeline.process_outbound(&session, frame)?;
    pipeline.on_session_ended(&session);
    pipeline.close();
    Ok(json!({
        "microphone": STANDARD.encode(microphone.data),
        "playback": STANDARD.encode(playback.data),
        "wavs": read_wavs(dir)?,
    }))
}

fn read_wavs(dir: &Path) -> Result<Value, ChannelError> {
    let mut wavs = serde_json::Map::new();
    for name in filenames(dir)? {
        let bytes = fs::read(dir.join(&name))?;
        let (header, data) = bytes.split_at_checked(44).ok_or("incomplete WAV header")?;
        let length = u32::from_le_bytes(header[40..44].try_into()?);
        if usize::try_from(length)? != data.len() {
            return Err("invalid WAV data length".into());
        }
        let key = name.trim_start_matches("call_").trim_end_matches(".wav");
        wavs.insert(
            key.to_owned(),
            json!({
                "bits_per_sample": u16::from_le_bytes(header[34..36].try_into()?),
                "audio_bytes": STANDARD.encode(data),
            }),
        );
    }
    Ok(wavs.into())
}
