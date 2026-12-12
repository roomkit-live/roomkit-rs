//! Scripted detections; the actual channel annotates the frame and fires the hook.
use super::{Arc, ChannelError, Value, capture::detectors::Detector, field, optional};
use roomkit::voice::{AudioFrame, DtmfDetector, DtmfEvent, pipeline::DtmfRedaction};

#[derive(Debug)]
struct Tones {
    events: Detector<DtmfEvent>,
    recorder: Arc<super::Recorder>,
}
impl DtmfDetector for Tones {
    fn close(&self) {
        self.recorder.log_stage("dtmf", "close", "", None);
    }
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<Option<DtmfEvent>, ChannelError> {
        self.recorder
            .log_stage("dtmf", "process", stream, Some(frame));
        Ok(self.events.next(stream))
    }
    fn reset(&self, stream: &str) {
        self.events.restart(stream);
        self.recorder.log_stage("dtmf", "reset", stream, None);
    }
}

pub(super) fn detector(
    spec: &Value,
    recorder: &Arc<super::Recorder>,
) -> Result<Option<Arc<dyn DtmfDetector>>, ChannelError> {
    let Some(tones) = optional::<Vec<Value>>(spec, "tones")? else {
        return Ok(None);
    };
    let mut events = Vec::new();
    for tone in tones {
        let mut event = DtmfEvent::new(
            field::<String>(&tone, "digit")?,
            field(&tone, "duration_ms")?,
        );
        if let Some(confidence) = optional(&tone, "confidence")? {
            event.confidence = confidence;
        }
        events.push(Some(event));
    }
    Ok(Some(Arc::new(Tones {
        events: Detector::new(events),
        recorder: Arc::clone(recorder),
    })))
}

pub(super) fn redaction(spec: &Value) -> Result<Option<DtmfRedaction>, ChannelError> {
    match spec.get("dtmf_redaction") {
        None => Ok(None),
        Some(value) if value == &serde_json::json!({}) => Ok(Some(DtmfRedaction::default())),
        Some(_) => Err("voice fixture supports the default redaction policy".into()),
    }
}

pub(super) fn capabilities(spec: &Value) -> Result<roomkit::voice::VoiceCapability, ChannelError> {
    use roomkit::voice::VoiceCapability as C;
    let Some(names) = optional::<Vec<String>>(spec, "capabilities")? else {
        return Ok(C::BARGE_IN | C::INTERRUPTION);
    };
    let mut flags = C::NONE;
    for name in names {
        flags = flags
            | match name.as_str() {
                "interruption" => C::INTERRUPTION,
                "barge_in" => C::BARGE_IN,
                "native_aec" => C::NATIVE_AEC,
                "native_agc" => C::NATIVE_AGC,
                "dtmf_signaling" => C::DTMF_SIGNALING,
                _ => return Err(format!("unsupported transport capability {name}").into()),
            };
    }
    Ok(flags)
}
