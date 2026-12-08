//! Scripted detections; the actual channel annotates the frame and fires the hook.
use super::{Arc, ChannelError, Mutex, Value, field, lock, optional};
use roomkit::voice::{AudioFrame, DtmfDetector, DtmfEvent, pipeline::DtmfRedaction};
use std::collections::VecDeque;

#[derive(Debug)]
struct Tones(Mutex<VecDeque<DtmfEvent>>);
impl DtmfDetector for Tones {
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn process(&self, _: &AudioFrame, _: &str) -> Result<Option<DtmfEvent>, ChannelError> {
        Ok(lock(&self.0).pop_front())
    }
}

pub(super) fn detector(spec: &Value) -> Result<Option<Arc<dyn DtmfDetector>>, ChannelError> {
    let Some(tones) = optional::<Vec<Value>>(spec, "tones")? else {
        return Ok(None);
    };
    let mut events = VecDeque::new();
    for tone in tones {
        let mut event = DtmfEvent::new(
            field::<String>(&tone, "digit")?,
            field(&tone, "duration_ms")?,
        );
        if let Some(confidence) = optional(&tone, "confidence")? {
            event.confidence = confidence;
        }
        events.push_back(event);
    }
    Ok(Some(Arc::new(Tones(Mutex::new(events)))))
}

pub(super) fn redaction(spec: &Value) -> Result<Option<DtmfRedaction>, ChannelError> {
    match spec.get("dtmf_redaction") {
        None => Ok(None),
        Some(value) if value == &serde_json::json!({}) => Ok(Some(DtmfRedaction::default())),
        Some(_) => Err("voice fixture supports the default redaction policy".into()),
    }
}
