//! Scripted detections; the actual channel annotates the frame and fires the hook.
use super::{Arc, ChannelError, Value, capture::detectors::Detector, field, optional};
use roomkit::voice::{AudioFrame, DtmfDetector, DtmfEvent, pipeline::DtmfRedaction};

#[derive(Debug)]
struct Tones {
    events: Detector<DtmfEvent>,
    recorder: Arc<super::Recorder>,
}
impl DtmfDetector for Tones {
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
