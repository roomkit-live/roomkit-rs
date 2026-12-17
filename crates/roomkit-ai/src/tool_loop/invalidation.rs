//! Model-facing copies of observations in this turn (RFC §6.4).
//! Neither stored outcomes nor hook arguments are rewritten.

use std::sync::Arc;

use roomkit::model::ToolCallOutcome;

use super::ToolSchedule;
use super::hooks::Ran;
use crate::ToolConcurrency;
use crate::provider::{AiContentPart, AiMessage, AiMessageContent, AiRole, AiToolResultPart};
use crate::tools::ToolResult;

const STALE: &str =
    "[stale_tool_result] State changed. Read again before relying on this observation.";

#[derive(Clone)]
struct Slot {
    id: String,
    name: String,
    local_read: bool,
    stale: bool,
}

impl Slot {
    fn matches(&self, part: &AiContentPart) -> bool {
        matches!(part, AiContentPart::ToolResult(r)
            if r.tool_call_id == self.id && r.name == self.name)
    }

    fn new(result: &AiToolResultPart, local_read: bool) -> Self {
        Self {
            id: result.tool_call_id.clone(),
            name: result.name.clone(),
            local_read,
            stale: false,
        }
    }
}

/// Keep the positions including provider answers, since ids can be reused
/// in later rounds. No result content or screenshot is retained here.
#[derive(Clone, Default)]
pub(crate) struct Observations(Vec<Vec<Slot>>);

impl Observations {
    pub(super) fn record(&mut self, ran: &Ran, schedule: &ToolSchedule) {
        if schedule.invalidation.is_empty() || ran.results.is_empty() {
            return;
        }
        let mut round: Vec<_> = ran.answered.iter().map(|r| Slot::new(r, false)).collect();
        round.extend(ran.results.iter().map(|result| {
            let read = result.outcome == Some(ToolCallOutcome::Served)
                && schedule
                    .invalidation
                    .values()
                    .any(|targets| targets.contains(&result.name));
            Slot::new(result, read)
        }));
        for (writer, result) in ran.results.iter().enumerate() {
            let Some(targets) = schedule.invalidation.get(&result.name) else {
                continue;
            };
            if result.outcome != Some(ToolCallOutcome::Served) {
                continue;
            }
            for prior in self.0.iter_mut().flatten() {
                if prior.local_read && targets.contains(&prior.name) {
                    prior.stale = true;
                }
            }
            for (i, read) in round.iter_mut().skip(ran.answered.len()).enumerate() {
                if read.local_read
                    && targets.contains(&read.name)
                    && i != writer
                    && !ordered_after(&ran.results, schedule, i, writer)
                {
                    read.stale = true;
                }
            }
        }
        self.0.push(round);
    }

    /// Compaction can replace the prefix. Only match the retained suffix
    /// of this turn's tool rounds and stop at the first mismatch.
    pub(super) fn project(&self, messages: &mut [AiMessage]) {
        let tool_messages = messages.iter_mut().rev().filter(|m| m.role == AiRole::Tool);
        for (slots, message) in self.0.iter().rev().zip(tool_messages) {
            let AiMessageContent::Parts(parts) = &mut message.content else {
                break;
            };
            if parts.len() != slots.len()
                || !parts
                    .iter()
                    .zip(slots)
                    .all(|(part, slot)| slot.matches(part))
            {
                break;
            }
            for (slot, part) in slots.iter().zip(parts) {
                if slot.stale
                    && let AiContentPart::ToolResult(result) = part
                {
                    result.result = ToolResult::Text(STALE.to_owned());
                    result.structured_content = None;
                }
            }
        }
    }
}

/// Within a concurrent batch only a common exclusive group establishes
/// order. A sequential barrier includes the writer and reader themselves.
fn ordered_after(
    results: &[AiToolResultPart],
    schedule: &ToolSchedule,
    reader: usize,
    writer: usize,
) -> bool {
    let Some(span) = results.get(writer..=reader) else {
        return false;
    };
    let mode = |r: &AiToolResultPart| schedule.concurrency.get(&r.name);
    if let (Some(ToolConcurrency::Exclusive(a)), Some(ToolConcurrency::Exclusive(b))) =
        (span.first().and_then(mode), span.last().and_then(mode))
        && Arc::ptr_eq(a, b)
    {
        return true;
    }
    span.iter()
        .any(|r| matches!(mode(r), Some(ToolConcurrency::Sequential)))
}
