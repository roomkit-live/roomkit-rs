//! Capture audio through the public diagnostic WAV paths.
pub(super) mod encoding;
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
    in_directory(|directory| capture(directory, &samples))
}

fn in_directory(
    capture: impl FnOnce(&Path) -> Result<Value, ChannelError>,
) -> Result<Value, ChannelError> {
    let directory = std::env::temp_dir().join(format!("roomkit-debug-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&directory)?;
    let result = capture(&directory);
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

pub(super) fn transport(spec: &Value) -> Result<Value, ChannelError> {
    let blocks: Vec<[i16; 3]> = field(spec, "blocks")?;
    in_directory(|dir| transport_capture(dir, &blocks))
}

fn filenames(dir: &Path) -> Result<Vec<String>, ChannelError> {
    let mut names = fs::read_dir(dir)?
        .map(|p| p.map(|p| p.file_name().to_string_lossy().into_owned()))
        .collect::<Result<Vec<_>, _>>()?;
    names.sort();
    Ok(names)
}

fn pcm(bytes: Vec<u8>) -> Result<AudioFrame, ChannelError> {
    Ok(AudioFrame::new(
        bytes.into(),
        AudioFrameOptions {
            sample_rate: 8000,
            ..Default::default()
        },
    )?)
}

fn transport_capture(dir: &Path, blocks: &[[i16; 3]]) -> Result<Value, ChannelError> {
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            debug_taps: Some(PipelineDebugTaps {
                output_dir: dir.to_string_lossy().into_owned(),
                stages: ["transport_raw", "raw", "aec_reference"]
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
    let marker = pcm(999_i16.to_le_bytes().to_vec())?;
    pipeline.debug_tap(&session.id, "transport_raw", &marker);
    pipeline.on_session_active(&session)?;
    pipeline.debug_tap(&session.id, "transport_raw", &pcm(vec![])?);
    pipeline.debug_tap(&session.id, "post_agc", &marker);
    let before = filenames(dir)?;
    for [microphone, reference, processed] in blocks {
        pipeline.debug_tap(
            &session.id,
            "transport_raw",
            &pcm(microphone.to_le_bytes().to_vec())?,
        );
        pipeline.debug_tap(
            &session.id,
            "aec_reference",
            &pcm(reference.to_le_bytes().to_vec())?,
        );
        pipeline.process_inbound_stream(&session.id, &pcm(processed.to_le_bytes().to_vec())?)?;
    }
    pipeline.on_session_ended(&session);
    pipeline.debug_tap(&session.id, "aec_reference", &marker);
    pipeline.close();
    read_tracks(dir, &before)
}

fn read_tracks(dir: &Path, before: &[String]) -> Result<Value, ChannelError> {
    let files = filenames(dir)?;
    let mut tracks = serde_json::Map::new();
    let mut rates = Vec::new();
    for name in &files {
        let data = fs::read(dir.join(name))?;
        let header = data.get(..44).ok_or("incomplete WAV header")?;
        let size = usize::try_from(u32::from_le_bytes(header[40..44].try_into()?))?;
        let samples = data
            .get(44..)
            .filter(|pcm| pcm.len() == size)
            .ok_or("invalid WAV data size")?;
        rates.push(u32::from_le_bytes(header[24..28].try_into()?));
        tracks.insert(
            name.trim_start_matches("call_")
                .trim_end_matches(".wav")
                .into(),
            json!(
                samples
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .copied()
                    .map(i16::from_le_bytes)
                    .collect::<Vec<_>>()
            ),
        );
    }
    Ok(json!({"files_before_audio":before, "files":files, "tracks":tracks, "rates_hz":rates}))
}

pub(super) fn vad_segments(spec: &Value) -> Result<Value, ChannelError> {
    use super::capture::detectors::Detector;
    let events = spec["vad"].as_array().ok_or("vad must be an array")?;
    in_directory(|dir| {
        let pipeline = AudioPipeline::new(
            AudioPipelineConfig {
                vad: Some(std::sync::Arc::new(Detector::from_steps(events)?)),
                debug_taps: Some(PipelineDebugTaps {
                    output_dir: dir.to_string_lossy().into_owned(),
                    stages: vec!["post_vad_speech".into()],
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
        let before = filenames(dir)?;
        let marker = pcm(999_i16.to_le_bytes().to_vec())?;
        for _ in events {
            pipeline.process_inbound_stream(&session.id, &marker)?;
        }
        pipeline.on_session_ended(&session);
        pipeline.close();
        read_tracks(dir, &before)
    })
}

#[derive(Debug)]
struct HalfGain;

impl roomkit::voice::AudioPostProcessor for HalfGain {
    fn name(&self) -> &'static str {
        "half_gain"
    }

    fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        let samples: Vec<_> = frame
            .data
            .as_chunks::<2>()
            .0
            .iter()
            .flat_map(|pair| (i16::from_le_bytes(*pair) / 2).to_le_bytes())
            .collect();
        Ok(AudioFrame {
            data: samples.into(),
            ..frame.clone()
        })
    }
}

pub(super) fn outbound(spec: &Value) -> Result<Value, ChannelError> {
    use roomkit::voice::{AudioFormat, AudioPipelineContract};

    let samples: Vec<i16> = field(spec, "samples")?;
    in_directory(|dir| {
        let pipeline = AudioPipeline::new(
            AudioPipelineConfig {
                contract: Some(AudioPipelineContract {
                    transport_outbound_format: AudioFormat {
                        sample_rate: 16000,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
                debug_taps: Some(PipelineDebugTaps {
                    output_dir: dir.to_string_lossy().into_owned(),
                    stages: vec!["outbound_raw".into(), "outbound_final".into()],
                    ..Default::default()
                }),
                postprocessors: vec![std::sync::Arc::new(HalfGain)],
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
        let before = filenames(dir)?;
        let mut rate = None;
        for sample in samples {
            let output =
                pipeline.process_outbound(&session, &pcm(sample.to_le_bytes().to_vec())?)?;
            rate = Some(output.sample_rate);
        }
        pipeline.on_session_ended(&session);
        pipeline.close();
        let mut result = read_tracks(dir, &before)?;
        result["returned_rate_hz"] = json!(rate);
        Ok(result)
    })
}
