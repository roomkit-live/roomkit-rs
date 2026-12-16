//! Delegate a discussion turn with a single classifier call (§19.7.5 rule 18).
use crate::{
    Classifier, YesNoQuestion,
    classifiers::{Question, Questions, SharedState},
    transcript_content::content_text,
};
use roomkit::{
    model::RoomEvent,
    orchestration::{
        DispatchCandidate, DispatchDecision, DispatchError, DispatchFuture, DispatchPolicy,
        DispatchTurn,
    },
};
use serde_json::{Value, json};
use std::sync::Arc;

/// How many participants to wake and how much context to show.
#[derive(Clone, Copy, Debug)]
pub struct ClassifierDispatchPolicyOptions {
    /// Minimum probability, inclusive.
    pub threshold: f64,
    /// Maximum simultaneous recipients.
    pub max_agents: usize,
    /// Number of preceding readable messages to include.
    pub recent: usize,
}
impl Default for ClassifierDispatchPolicyOptions {
    fn default() -> Self {
        Self {
            threshold: 0.5,
            max_agents: 2,
            recent: 8,
        }
    }
}

/// Ask one question per candidate in a single request to any classifier.
pub struct ClassifierDispatchPolicy {
    classifier: Arc<dyn Classifier>,
    options: ClassifierDispatchPolicyOptions,
}

impl std::fmt::Debug for ClassifierDispatchPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClassifierDispatchPolicy")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl ClassifierDispatchPolicy {
    /// Configure the policy.
    ///
    /// # Errors
    /// The threshold must lie in (0,1] and at least one recipient must be allowed.
    pub fn new(
        classifier: Arc<dyn Classifier>,
        options: ClassifierDispatchPolicyOptions,
    ) -> Result<Self, DispatchError> {
        if !(options.threshold > 0.0 && options.threshold <= 1.0) {
            return Err("threshold must be in (0, 1]".into());
        }
        if options.max_agents == 0 {
            return Err("max_agents must be at least 1".into());
        }
        Ok(Self {
            classifier,
            options,
        })
    }

    /// Team, recent readable conversation and current message, named by speaker.
    pub fn state(&self, turn: &DispatchTurn) -> SharedState {
        let team: Vec<_> = turn
            .candidates
            .iter()
            .map(|c| member(c, turn.asked.contains(&c.channel_id)))
            .collect();
        let line = |e: &RoomEvent, text: String| json!({"speaker":turn.speakers.get(&e.id).map_or("",String::as_str),"text":text});
        let mut conversation: Vec<_> = turn
            .recent
            .iter()
            .rev()
            .filter_map(|e| {
                let text = content_text(&e.content).filter(|text| !text.is_empty())?;
                Some(line(e, text))
            })
            .take(self.options.recent)
            .collect();
        conversation.reverse();
        let message = line(
            &turn.event,
            content_text(&turn.event.content).unwrap_or_default(),
        );
        SharedState::new(json!({"team":team,"conversation":conversation,"message":message}))
    }
}

impl DispatchPolicy for ClassifierDispatchPolicy {
    fn decide(&self, turn: DispatchTurn) -> DispatchFuture<'_> {
        Box::pin(async move {
            if turn.candidates.is_empty() {
                return Ok(DispatchDecision {
                    reason: "no candidate".into(),
                    ..DispatchDecision::default()
                });
            }
            let questions: Questions = turn
                .candidates
                .iter()
                .enumerate()
                .map(|(i, c)| (format!("agent_{i}"), question(c)))
                .collect();
            let answers = self
                .classifier
                .classify(&self.state(&turn), &questions)
                .await?;
            let mut order = Vec::new();
            let mut judgments = std::collections::BTreeMap::new();
            for (i, c) in turn.candidates.into_iter().enumerate() {
                let value = answers.yes(&format!("agent_{i}"))?;
                let p = format!("{value:.3}").parse::<f64>()?;
                if judgments.insert(c.channel_id.to_string(), p).is_none() {
                    order.push(c.channel_id);
                }
            }
            let mut chosen: Vec<_> = order
                .into_iter()
                .filter_map(|id| {
                    let p = *judgments.get(id.as_str())?;
                    (p >= self.options.threshold).then_some((id, p))
                })
                .collect();
            chosen.sort_by(|a, b| b.1.total_cmp(&a.1));
            let reason = if chosen.is_empty() {
                "nobody above threshold"
            } else {
                "above threshold"
            }
            .to_owned();
            let agents = chosen
                .into_iter()
                .take(self.options.max_agents)
                .map(|(id, _)| id)
                .collect();
            Ok(DispatchDecision {
                agents,
                reason,
                judgments,
            })
        })
    }
}

fn member(c: &DispatchCandidate, waits: bool) -> Value {
    let mut entry = serde_json::Map::new();
    entry.insert("agent".into(), c.label().into());
    for (key, value) in [
        ("name", &c.name),
        ("role", &c.role),
        ("can", &c.description),
    ] {
        if let Some(value) = value.as_ref().filter(|s| !s.is_empty()) {
            entry.insert(key.to_owned(), json!(value));
        }
    }
    if waits {
        entry.insert(
            "waits_for_an_answer_from_the_speaker".into(),
            Value::Bool(true),
        );
    }
    Value::Object(entry)
}

fn question(c: &DispatchCandidate) -> Question {
    let handle = c.label();
    let name = c
        .name
        .as_deref()
        .filter(|s| !s.is_empty())
        .or(c.role.as_deref());
    let who = [name, c.description.as_deref()]
        .into_iter()
        .flatten()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join(": ");
    let named = if who.is_empty() {
        handle.clone()
    } else {
        format!("{handle} ({who})")
    };
    Question::YesNo(YesNoQuestion {
        instructions: format!(
            "Should {named} take the latest message, that is act on it or answer it, given what {handle} can do and what the others can do?"
        ),
        yes: Some("the message asks for, or plainly falls within, this agent's part".into()),
        no: Some("it is another agent's part, or nobody needs to act (thanks, small talk)".into()),
    })
}
