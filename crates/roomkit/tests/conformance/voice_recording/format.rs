//! Run an independent PCM frame through the SDK's public standalone pipeline.
use super::{STANDARD, VoiceSession, audio_format, field, optional};
use base64::Engine;
use roomkit::{
    ChannelError,
    model::{ChannelId, ParticipantId, RoomId},
    voice::{
        AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineContract,
        pipeline::AudioPipelineConfig,
    },
};
use serde_json::{Value, json};

pub(super) fn process(spec: &Value) -> Result<Value, ChannelError> {
    let frame = &spec["frame"];
    let format = audio_format(frame)?;
    let frame = AudioFrame::new(
        STANDARD.decode(field::<String>(frame, "data")?)?.into(),
        AudioFrameOptions {
            sample_rate: format.sample_rate,
            channels: format.channels,
            sample_width: format.sample_width,
            timestamp_ms: optional(frame, "timestamp_ms")?,
            ..Default::default()
        },
    )?;
    let config = AudioPipelineConfig {
        contract: Some(AudioPipelineContract {
            transport_outbound_format: audio_format(&spec["transport_outbound_format"])?,
            ..Default::default()
        }),
        ..Default::default()
    };
    let pipeline = AudioPipeline::new(config, roomkit::voice::AudioPipelineOptions::default())?;
    let session = VoiceSession::new(
        "stream".into(),
        RoomId::new("room")?,
        ParticipantId::new("caller")?,
        ChannelId::new("voice")?,
        roomkit::voice::VoiceSessionOptions::default(),
    );
    let out = pipeline.process_outbound(&session, &frame)?;
    Ok(
        json!({"data":STANDARD.encode(out.data),"sample_rate":out.sample_rate,"sample_width":out.sample_width,"channels":out.channels,"timestamp_ms":out.timestamp_ms}),
    )
}
