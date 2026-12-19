//! A progress-sensitive alternative for hosts with mutable observations.
//! Compare in declaration order, independently of handler completion order.
//! Only retain a fingerprint of the previous round.
use super::{FORCE_STOP_NUDGE, RepeatGuard, ToolRepeatPolicy, lock, sorted_json};
use crate::tool_loop::ToolEnd;
use crate::{ToolResult, ToolResultPart};
use roomkit::model::ToolCallOutcome;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::Ordering;

const WARN: u8 = 3;
const STOP: u8 = 8;
const WARNING: &str = "\n\n[The last three tool rounds returned the same results. Check whether you have enough information, try a different approach or wait for a pending event.]";

#[derive(Default, Debug)]
pub(super) struct Streak {
    previous: Option<u64>,
    count: u8,
}

impl Streak {
    fn record(&mut self, signature: u64) -> u8 {
        if self.previous.replace(signature) != Some(signature) {
            self.count = 0;
        }
        self.count = self.count.saturating_add(1);
        self.count
    }
}

fn fingerprint(ends: &[ToolEnd]) -> u64 {
    let mut hash = DefaultHasher::new();
    for end in ends {
        end.call.name.hash(&mut hash);
        sorted_json(&end.call.arguments).hash(&mut hash);
        end.outcome.hash(&mut hash);
        end.structured_content.hash(&mut hash);
        end.whole_answer
            .unwrap_or_else(|| answer_digest(&end.result))
            .hash(&mut hash);
    }
    hash.finish()
}

pub(in crate::tool_loop) fn answer_digest(result: &ToolResult) -> u64 {
    let mut hash = DefaultHasher::new();
    std::mem::discriminant(result).hash(&mut hash);
    match result {
        ToolResult::Text(text) => text.hash(&mut hash),
        ToolResult::Json(data) => data.hash(&mut hash),
        ToolResult::Parts(parts) => {
            for part in parts {
                std::mem::discriminant(part).hash(&mut hash);
                match part {
                    ToolResultPart::Text(text) => text.text.hash(&mut hash),
                    ToolResultPart::Image(image) => image.url.hash(&mut hash),
                }
            }
        }
    }
    hash.finish()
}

impl RepeatGuard {
    pub(in crate::tool_loop) fn guards_rounds(&self) -> bool {
        matches!(self.policy, ToolRepeatPolicy::ConsecutiveRounds { .. })
    }

    // Keep the pre-execution brake for a tool explicitly marked as a mutation.
    // It applies only while this change is being repeated in consecutive rounds.
    pub(in crate::tool_loop) fn repeated_change(
        &self,
        name: &str,
        arguments: &roomkit::model::Metadata,
    ) -> Option<String> {
        let mut counts = lock(&self.calls);
        let count = counts
            .entry((name.to_owned(), sorted_json(arguments)))
            .or_default();
        *count += 1;
        (*count >= super::REPEAT_CALL_LIMIT).then(|| {
            format!("Repeated change '{name}' skipped. Verify the previous result before taking another action.")
        })
    }

    pub(in crate::tool_loop) fn observe_round(&self, ends: &mut [ToolEnd]) {
        let ToolRepeatPolicy::ConsecutiveRounds { is_wait } = self.policy else {
            return;
        };
        lock(&self.calls).retain(|(name, args), _| {
            ends.iter()
                .any(|end| end.call.name == *name && sorted_json(&end.call.arguments) == *args)
        });
        if ends.is_empty()
            || ends.iter().any(|end| {
                end.outcome == ToolCallOutcome::Served
                    && crate::execution::host_decision("is_wait", || {
                        is_wait(&end.call.name, &end.call.arguments, end.duration)
                    })
                    .unwrap_or(false)
            })
        {
            self.restart_rounds();
            return;
        }
        let signature = fingerprint(ends);
        let count = lock(&self.streak).record(signature);
        if count == WARN {
            // The advisory is for the model only. Never replace a structured
            // result or an image, or let this note feed the next comparison.
            if let Some(text) = ends
                .iter_mut()
                .rev()
                .filter(|end| end.structured_content.is_none())
                .find_map(|end| match &mut end.result {
                    ToolResult::Text(text) => Some(text),
                    ToolResult::Json(_) | ToolResult::Parts(_) => None,
                })
            {
                text.push_str(WARNING);
            }
        } else if count >= STOP {
            self.force_stop.store(true, Ordering::SeqCst);
        }
    }

    pub(in crate::tool_loop) fn restart_rounds(&self) {
        if self.guards_rounds() {
            lock(&self.calls).clear();
            *lock(&self.streak) = Streak::default();
            self.force_stop.store(false, Ordering::SeqCst);
        }
    }

    pub(in crate::tool_loop) fn stop_nudge(&self) -> &'static str {
        match self.policy {
            ToolRepeatPolicy::PerCall => FORCE_STOP_NUDGE,
            ToolRepeatPolicy::ConsecutiveRounds { .. } => {
                "Eight consecutive tool rounds returned unchanged results. Finish this turn without more tools. Summarize what you verified and what is still pending."
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use roomkit::model::{Metadata, ToolCall};
    use std::time::Duration;

    fn guard() -> RepeatGuard {
        RepeatGuard::new(ToolRepeatPolicy::ConsecutiveRounds {
            is_wait: |name, _, elapsed| name == "wait" && elapsed.as_secs() > 0,
        })
    }

    fn call(name: &str, result: &str) -> ToolEnd {
        ToolEnd {
            call: ToolCall::new("id", name, Metadata::new()),
            result: ToolResult::Text(result.into()),
            outcome: ToolCallOutcome::Served,
            duration: Duration::ZERO,
            announced_only: false,
            whole_answer: None,
            structured_content: None,
            references: Vec::new(),
        }
    }

    #[test]
    fn structured_progress_is_neither_lost_on_eviction_nor_rewritten() {
        for changing in [true, false] {
            let guard = guard();
            for n in 1..=STOP {
                let mut page = call("read", "evicted");
                page.whole_answer = Some(answer_digest(&ToolResult::Text("large".into())));
                page.structured_content =
                    Some(serde_json::json!({"page": if changing { n } else { 1 }}));
                guard.observe_round(std::slice::from_mut(&mut page));
                assert_eq!(page.result.as_text(), "evicted");
            }
            assert_eq!(guard.force_stopped(), !changing);
        }
    }

    #[test]
    fn actual_waits_clear_the_streak_but_fast_duplicate_polls_still_have_a_limit() {
        let guard = guard();
        for _ in 0..12 {
            let mut waiting = call("wait", "running");
            waiting.duration = Duration::from_secs(5);
            guard.observe_round(&mut [waiting]);
            guard.observe_round(&mut [call("wait", "running")]);
        }
        assert!(!guard.force_stopped());
        guard.restart_rounds();
        for n in 1..=STOP {
            let mut batch = [call("wait", "running")];
            batch[0].call.id = n.to_string();
            guard.observe_round(&mut batch);
            assert_eq!(batch[0].result.as_text().contains(WARNING), n == WARN);
            assert_eq!(guard.force_stopped(), n == STOP);
        }
        guard.restart_rounds();
        assert!(!guard.force_stopped());
    }

    #[test]
    fn duplicate_changes_are_stopped_locally_until_the_model_moves_on() {
        let guard = guard();
        let args = Metadata::new();
        for _ in 0..2 {
            assert!(guard.repeated_change("write", &args).is_none());
            guard.observe_round(&mut [call("write", "done")]);
        }
        assert!(guard.repeated_change("write", &args).is_some());
        assert!(!guard.force_stopped());
        guard.observe_round(&mut [call("status", "ready")]);
        assert!(guard.repeated_change("write", &args).is_none());
    }

    #[test]
    fn other_work_new_arguments_or_new_answers_break_a_streak() {
        let guard = guard();
        for n in 0..30 {
            let mut other = call("read", if n % 2 == 0 { "a" } else { "b" });
            guard.observe_round(&mut [call("status", "running"), other.clone()]);
            other.call.arguments.insert("offset".into(), n.into());
            guard.observe_round(&mut [call("status", "running"), other]);
            guard.observe_round(&mut [call("status", "running")]);
        }
        assert!(!guard.force_stopped());
    }
}
