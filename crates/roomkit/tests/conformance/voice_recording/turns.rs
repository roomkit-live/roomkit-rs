//! The verdict returned by each evaluation of a cascaded voice turn.
use super::{ChannelError, Run, Value, lock, optional, stages::Recorder};
use roomkit::voice::pipeline::{TurnContext, TurnDecision, TurnDetector};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

#[derive(Debug, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Verdict {
    is_complete: bool,
    confidence: Option<f64>,
    suggested_wait_ms: Option<f64>,
    gate: Option<String>,
}

impl From<bool> for Verdict {
    fn from(is_complete: bool) -> Self {
        Self {
            is_complete,
            confidence: None,
            suggested_wait_ms: None,
            gate: None,
        }
    }
}

#[derive(Debug)]
pub(super) struct Detector {
    recorder: Arc<Recorder>,
    run: Weak<Run>,
    decisions: Vec<Verdict>,
    index: Mutex<usize>,
}

impl Detector {
    pub(super) fn from_spec(
        run: &Arc<Run>,
        spec: &Value,
        recorder: &Arc<Recorder>,
    ) -> Result<Option<Arc<dyn TurnDetector>>, ChannelError> {
        let decisions = match optional(spec, "turn_decisions")? {
            Some(decisions) => Some(decisions),
            None => optional::<Vec<bool>>(spec, "turns")?
                .map(|items| items.into_iter().map(Verdict::from).collect()),
        };
        Ok(decisions.map(|decisions| -> Arc<dyn TurnDetector> {
            Arc::new(Self {
                recorder: Arc::clone(recorder),
                run: Arc::downgrade(run),
                decisions,
                index: Mutex::default(),
            })
        }))
    }
}

impl TurnDetector for Detector {
    fn close(&self) {
        self.recorder.log_stage("turn_detector", "close", "", None);
    }
    fn name(&self) -> &'static str {
        "scripted turn detector"
    }

    fn evaluate(&self, _: &TurnContext) -> Result<TurnDecision, ChannelError> {
        let entry = {
            let mut index = lock(&self.index);
            let entry = self.decisions.get(*index);
            *index += 1;
            entry
        };
        let Some(entry) = entry else {
            return Ok(TurnDecision::new(true));
        };
        if let Some(gate) = &entry.gate {
            let run = self.run.upgrade().ok_or("scenario ended")?;
            tokio::runtime::Handle::current().block_on(async {
                tokio::time::timeout(Duration::from_secs(10), run.gates.hold(gate)).await
            })?;
        }
        self.recorder.judgments.send_modify(|n| *n += 1);
        Ok(TurnDecision {
            confidence: entry.confidence.unwrap_or(1.0),
            suggested_wait_ms: entry.suggested_wait_ms,
            ..TurnDecision::new(entry.is_complete)
        })
    }

    fn reset(&self) {
        *lock(&self.index) = 0;
        lock(&self.recorder.rows).push(serde_json::json!({"stage":"turn_detector","call":"reset"}));
    }
}
