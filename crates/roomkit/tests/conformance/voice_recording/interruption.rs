//! Drive the public interruption strategies with the corpus's scripted verdicts.
use super::{ChannelError, InterruptionConfig, InterruptionStrategy, Value, optional};
use roomkit::voice::pipeline::{BackchannelContext, BackchannelDecision, BackchannelDetector};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

#[derive(Debug)]
struct Detector(Mutex<VecDeque<bool>>);
impl BackchannelDetector for Detector {
    fn name(&self) -> &'static str {
        "scripted backchannel detector"
    }

    fn classify(&self, _: &BackchannelContext) -> BackchannelDecision {
        BackchannelDecision::new(crate::run::lock(&self.0).pop_front().unwrap_or(false))
    }
}

pub(super) fn config(spec: &Value) -> Result<InterruptionConfig, ChannelError> {
    let decisions = optional::<VecDeque<bool>>(spec, "backchannels")?;
    let given = &spec["interruption"];
    let default = if decisions.is_some() {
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
    Ok(InterruptionConfig {
        strategy,
        min_speech_ms: optional(given, "min_speech_ms")?.unwrap_or(defaults.min_speech_ms),
        backchannel_detector: decisions.map(|values| -> Arc<dyn BackchannelDetector> {
            Arc::new(Detector(Mutex::new(values)))
        }),
        ..defaults
    })
}

pub(super) fn playback_gates(spec: &Value) -> Result<VecDeque<Option<String>>, ChannelError> {
    if let Some(gates) = optional(spec, "playback_gates")? {
        return Ok(gates);
    }
    Ok(optional::<String>(spec, "playback_gate")?
        .map(Some)
        .into_iter()
        .collect())
}
