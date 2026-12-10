//! Drive the public interruption strategies with the corpus's scripted verdicts.
use super::{ChannelError, InterruptionConfig, InterruptionStrategy, Value, optional};
use roomkit::voice::pipeline::{BackchannelContext, BackchannelDecision, BackchannelDetector};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

#[derive(Debug)]
pub(super) struct Detector {
    decisions: Mutex<VecDeque<bool>>,
    contexts: Mutex<Vec<Value>>,
}
impl Detector {
    pub(super) fn parse(spec: &Value) -> Result<Option<Arc<Self>>, ChannelError> {
        Ok(optional(spec, "backchannels")?.map(|decisions| {
            Arc::new(Self {
                decisions: Mutex::new(decisions),
                contexts: Mutex::default(),
            })
        }))
    }

    pub(super) fn contexts(&self) -> Vec<Value> {
        crate::run::lock(&self.contexts).clone()
    }
}
impl BackchannelDetector for Detector {
    fn name(&self) -> &'static str {
        "scripted backchannel detector"
    }

    fn classify(&self, context: &BackchannelContext) -> BackchannelDecision {
        let text = context.transcript.as_deref().filter(|s| !s.is_empty());
        let record = serde_json::json!({
            "transcript": text,
            "is_final": context.is_final,
            "speech_duration_ms": context.speech_duration_ms,
        });
        let mut seen = crate::run::lock(&self.contexts);
        if seen.last().is_none_or(|last| {
            last["transcript"] != record["transcript"] || last["is_final"] != record["is_final"]
        }) {
            seen.push(record);
        }
        BackchannelDecision::new(
            crate::run::lock(&self.decisions)
                .pop_front()
                .unwrap_or(false),
        )
    }
}

pub(super) fn config(
    spec: &Value,
    detector: Option<Arc<Detector>>,
) -> Result<Option<InterruptionConfig>, ChannelError> {
    if spec.get("interruption") == Some(&Value::Null) {
        return Ok(None);
    }
    let given = &spec["interruption"];
    let default = if detector.is_some() {
        "semantic"
    } else {
        "immediate"
    };
    let strategy = match given["strategy"].as_str().unwrap_or(default) {
        "immediate" => InterruptionStrategy::Immediate,
        "confirmed" => InterruptionStrategy::Confirmed,
        "semantic" => InterruptionStrategy::Semantic,
        "disabled" => InterruptionStrategy::Disabled,
        other => return Err(format!("unknown interruption strategy {other}").into()),
    };
    let defaults = InterruptionConfig::default();
    Ok(Some(InterruptionConfig {
        allow_during_first_ms: optional(given, "allow_during_first_ms")?
            .unwrap_or(defaults.allow_during_first_ms),
        strategy,
        min_speech_ms: optional(given, "min_speech_ms")?.unwrap_or(defaults.min_speech_ms),
        backchannel_detector: detector.map(|d| -> Arc<dyn BackchannelDetector> { d }),
        ..defaults
    }))
}
