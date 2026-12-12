//! Drive the public interruption strategies with the corpus's scripted verdicts.
use super::{ChannelError, InterruptionConfig, InterruptionStrategy, Value, optional};
use roomkit::voice::pipeline::{BackchannelContext, BackchannelDecision, BackchannelDetector};
use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
};

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ScriptedDecision {
    transcript: Option<String>,
    is_backchannel: bool,
    #[serde(default)]
    pending: bool,
}

#[derive(Debug)]
pub(super) struct Detector {
    by_words: HashMap<String, BackchannelDecision>,
    decisions: Mutex<VecDeque<BackchannelDecision>>,
    contexts: Mutex<Vec<Value>>,
}
impl Detector {
    pub(super) fn parse(spec: &Value) -> Result<Option<Arc<Self>>, ChannelError> {
        let mut by_words = HashMap::new();
        let mut decisions = VecDeque::new();
        if let Some(script) = optional::<Vec<ScriptedDecision>>(spec, "backchannel_decisions")? {
            for item in script {
                let decision = BackchannelDecision {
                    pending: item.pending,
                    ..BackchannelDecision::new(item.is_backchannel)
                };
                if let Some(words) = item.transcript {
                    by_words.insert(words, decision);
                } else {
                    decisions.push_back(decision);
                }
            }
        } else if let Some(flags) = optional::<Vec<bool>>(spec, "backchannels")? {
            decisions.extend(flags.into_iter().map(BackchannelDecision::new));
        } else {
            return Ok(None);
        }
        Ok(Some(Arc::new(Self {
            by_words,
            decisions: Mutex::new(decisions),
            contexts: Mutex::default(),
        })))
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
        self.by_words
            .get(text.unwrap_or_default())
            .cloned()
            .or_else(|| crate::run::lock(&self.decisions).pop_front())
            .unwrap_or_else(|| BackchannelDecision::new(false))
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
        transcript_wait_ms: optional(given, "transcript_wait_ms")?
            .unwrap_or(defaults.transcript_wait_ms),
        echo_guard_ms: optional(given, "echo_guard_ms")?.unwrap_or(defaults.echo_guard_ms),
        flush_partial_tts: optional(given, "flush_partial_tts")?
            .unwrap_or(defaults.flush_partial_tts),
        keep_partial_transcript: optional(given, "keep_partial_transcript")?
            .unwrap_or(defaults.keep_partial_transcript),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_words_leave_the_next_unkeyed_decision_available() -> Result<(), ChannelError> {
        let detector = Detector::parse(&serde_json::json!({
            "backchannel_decisions": [
                {"transcript": "D", "is_backchannel": false, "pending": true},
                {"is_backchannel": true}
            ]
        }))?
        .unwrap();
        let words = BackchannelContext {
            transcript: Some("D".into()),
            ..Default::default()
        };
        assert!(detector.classify(&words).pending);
        assert!(detector.classify(&words).pending);
        assert!(
            detector
                .classify(&BackchannelContext::default())
                .is_backchannel
        );
        assert!(
            !detector
                .classify(&BackchannelContext::default())
                .is_backchannel
        );
        Ok(())
    }
}
