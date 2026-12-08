//! Drive session observers and the lane return path through the same capture stages.
use super::{ChannelError, STANDARD, VoiceSession, VoiceSessionOptions, field, lock, optional};
use base64::Engine;
use roomkit::{
    model::{ChannelId, ParticipantId, RoomId},
    voice::{
        AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineOptions,
        pipeline::{AudioPipelineConfig, DenoiserProvider},
    },
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
struct Denoiser(Option<bytes::Bytes>);

impl DenoiserProvider for Denoiser {
    fn name(&self) -> &'static str {
        "denoiser"
    }

    fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        let mut frame = frame.clone();
        if let Some(output) = &self.0 {
            frame.data = output.clone();
        }
        Ok(frame)
    }
}

fn frame_record(frame: &AudioFrame) -> Value {
    json!({"data":STANDARD.encode(&frame.data), "timestamp_ms":frame.timestamp_ms,
        "sample_rate":frame.sample_rate, "channels":frame.channels,
        "sample_width":frame.sample_width, "metadata":frame.metadata})
}

pub(super) fn process(spec: &Value) -> Result<Value, ChannelError> {
    let mut config = AudioPipelineConfig::default();
    if let Some(denoiser) = spec.get("denoiser") {
        let output = optional::<String>(denoiser, "output")?
            .map(|value| STANDARD.decode(value))
            .transpose()?
            .map(Into::into);
        config.denoiser = Some(Arc::new(Denoiser(output)));
    }
    let pipeline = AudioPipeline::new(config, AudioPipelineOptions::default())?;
    let callbacks = Arc::new(Mutex::new(Vec::new()));
    let observed = Arc::clone(&callbacks);
    pipeline.on_processed_frame(move |session, frame| {
        lock(&observed).push(json!({"session":session.id,"frame":frame_record(frame)}));
    });
    let mut returned = Vec::new();
    for item in field::<Vec<Value>>(spec, "inputs")? {
        let frame = AudioFrame::new(
            STANDARD.decode(field::<String>(&item, "data")?)?.into(),
            AudioFrameOptions {
                timestamp_ms: optional(&item, "timestamp_ms")?,
                ..Default::default()
            },
        )?;
        if let Some(id) = optional::<String>(&item, "session")? {
            let session = VoiceSession::new(
                id.clone(),
                RoomId::new("room")?,
                ParticipantId::new(id)?,
                ChannelId::new("voice")?,
                VoiceSessionOptions::default(),
            );
            pipeline.process_inbound(&session, &frame)?;
        } else {
            let lane: String = field(&item, "stream")?;
            let result = pipeline.process_inbound_stream(&lane, &frame)?;
            returned.push(json!({"stream":lane,"frame":frame_record(&result.frame)}));
        }
    }
    pipeline.close();
    Ok(json!({"callbacks":*lock(&callbacks),"returned":returned}))
}
