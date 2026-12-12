mod admission;
mod debug_taps;
mod dtmf;
mod echo;
mod processed;
mod recording;
mod speakers;
mod speech;
mod telemetry;
mod workers;
use super::*;
use crate::{
    model::{ChannelId, ParticipantId, RoomId},
    voice::{
        AudioFrameOptions, AudioPipelineContract, VoiceSessionOptions,
        pipeline::{VadConfig, VadEvent, VadEventType, VadProvider},
    },
};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

pub(super) fn session(id: &str) -> VoiceSession {
    VoiceSession::new(
        id.into(),
        RoomId::new("room").unwrap(),
        ParticipantId::new("caller").unwrap(),
        ChannelId::new("channel").unwrap(),
        VoiceSessionOptions::default(),
    )
}

pub(super) fn frame(value: i16) -> AudioFrame {
    AudioFrame::new(
        value.to_le_bytes().repeat(320).into(),
        AudioFrameOptions::default(),
    )
    .unwrap()
}

#[test]
fn an_inbound_lane_cannot_read_the_default_outbound_converter_history() {
    let mut contract = AudioPipelineContract::default();
    contract.internal_format.sample_rate = 8_000;
    contract.transport_outbound_format.sample_rate = 8_000;
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            contract: Some(contract),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    pipeline
        .process_outbound(&session("abc"), &frame(20_000))
        .unwrap();
    let inbound = pipeline
        .process_inbound_stream("3:abc>out", &frame(0))
        .unwrap();
    assert!(inbound.frame.data.iter().all(|&byte| byte == 0));
}

#[derive(Debug, Default)]
struct Detector {
    configured: AtomicBool,
    calls: AtomicUsize,
}

impl VadProvider for Detector {
    fn name(&self) -> &'static str {
        "test-vad"
    }
    fn configure(&self, config: &VadConfig) -> Result<(), ChannelError> {
        self.configured
            .store(config.speech_pad_ms == Some(25), Ordering::SeqCst);
        Ok(())
    }
    fn process(&self, _: &AudioFrame, _: &str) -> Result<Option<VadEvent>, ChannelError> {
        Ok(match self.calls.fetch_add(1, Ordering::SeqCst) {
            0 => Some(VadEvent::new(VadEventType::SpeechStart)),
            2 => Some(VadEvent::new(VadEventType::SpeechEnd)),
            _ => None,
        })
    }
}

#[test]
fn a_session_stops_admitting_input_until_reactivated() {
    let vad = Arc::new(Detector::default());
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            vad: Some(Arc::<Detector>::clone(&vad)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    let caller = session("s");
    pipeline.process_inbound(&caller, &frame(0)).unwrap();
    pipeline.on_session_ending(&caller);
    pipeline.process_inbound(&caller, &frame(0)).unwrap();
    pipeline.on_session_ended(&caller);
    pipeline.process_frame(&caller, &frame(0)).unwrap();
    assert_eq!(vad.calls.load(Ordering::SeqCst), 1);
    pipeline.on_session_active(&caller).unwrap();
    pipeline.process_frame(&caller, &frame(0)).unwrap();
    assert_eq!(vad.calls.load(Ordering::SeqCst), 2);
}

#[derive(Debug, Default)]
struct Diarizer;
impl crate::voice::pipeline::DiarizationProvider for Diarizer {
    fn name(&self) -> &'static str {
        "test-diarizer"
    }
    fn process(
        &self,
        frame: &AudioFrame,
        _: &str,
    ) -> Result<Option<crate::voice::pipeline::DiarizationResult>, ChannelError> {
        assert!(
            frame.metadata.contains_key("vad_is_speech")
                || frame.metadata.contains_key("vad_speech_end")
        );
        Ok(None)
    }
}

#[test]
fn the_configured_vad_marks_onset_speech_and_end_before_diarization() {
    let vad = Arc::new(Detector::default());
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            vad: Some(Arc::<Detector>::clone(&vad)),
            vad_config: Some(VadConfig {
                speech_pad_ms: Some(25),
                ..Default::default()
            }),
            diarization: Some(Arc::new(Diarizer)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
    .unwrap();
    assert!(vad.configured.load(Ordering::SeqCst));
    for (name, speech) in [
        (Some("speech_start"), true),
        (None, true),
        (Some("speech_end"), false),
    ] {
        let got = pipeline
            .process_inbound_stream("lane", &frame(0))
            .unwrap()
            .frame;
        assert_eq!(
            got.metadata.get("vad").and_then(|v| v["type"].as_str()),
            name
        );
        assert_eq!(got.metadata.contains_key("vad_is_speech"), speech);
        assert_eq!(got.metadata.contains_key("vad_speech_end"), !speech);
    }
}
