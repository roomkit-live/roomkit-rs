//! Deferred declarations and reveal references, which a later turn's history
//! replays. Mirrors Python's `_ai_policy` (RFC §6.4).
use std::collections::HashSet;
use std::sync::{Mutex, PoisonError};

use roomkit_core::rules::transcript::Message;

use super::Loop;
use crate::loop_events::{DeclaredTool, FromToolOptions};
use crate::provider::{AiContentPart, AiContext, AiMessage, AiMessageContent, AiToolResultPart};
use crate::tools::AiTool;

#[derive(Debug, Default)]
pub(crate) struct DeferredTools {
    first: Option<HashSet<String>>,
    referenced: Mutex<HashSet<String>>,
    /// Visible definitions, in the order the model first received them.
    declared: Mutex<Vec<DeclaredTool>>,
}

impl Loop {
    /// Record only ordinary declarations or newly granted references.
    pub(super) fn record_tools<'a>(&self, tools: impl IntoIterator<Item = &'a AiTool>) {
        let mut declared = self
            .deferred
            .declared
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        for tool in tools {
            if !tool.defer_loading && !declared.iter().any(|known| known.name == tool.name) {
                let origin = self.search.origin(&tool.name);
                declared.push(DeclaredTool::from_tool(tool, FromToolOptions { origin }));
                if self.toolbox.permits(&self.policy, &tool.name) {
                    crate::tools::record_tool_declaration(&tool.name);
                }
            }
        }
    }

    pub(super) fn reported_tools(&self) -> Vec<DeclaredTool> {
        self.deferred
            .declared
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(super) fn keep_round_results(&mut self, at: usize, results: &[AiToolResultPart]) {
        self.media.keep_results(at, results);
        for (offset, result) in results.iter().enumerate() {
            // The transcript carries the outcome, but only this turn keeps
            // the structured copy beside its model-facing result text.
            if !result.references.is_empty() || result.structured_content.is_some() {
                self.said.insert(
                    at + 1 + offset,
                    vec![AiContentPart::ToolResult(result.clone())],
                );
            }
        }
    }

    /// Fix what the turn shows from its first round on: its toolset, but the
    /// tools its history's results reference, held as the turn that opened
    /// them held them.
    ///
    /// The declaration, the head of the prefix a provider caches, is then the
    /// same from one turn to the next, whichever process serves the room: it
    /// reads off the history. A tool whose result left the history is shown.
    /// Python's `_open_turn_declaration`.
    pub(super) fn open_declaration(&mut self, messages: &mut [Message]) {
        let first = self
            .round_context(messages, self.system_prompt.clone())
            .messages;
        self.find_turn_input(&first);
        if !self.provider.dyn_supports_deferred_tools() {
            return;
        }
        let opened = self.replayed_tools(references(&first), messages);
        let mut shown = self.first_declaration();
        shown.retain(|tool| !opened.contains(&tool.name));
        self.deferred.first = Some(shown.iter().map(|tool| tool.name.clone()).collect());
        if opened.is_empty() {
            return;
        }
        for name in &opened {
            self.search.retain(name);
        }
        // The round's own declaration first, then what the history opened.
        self.record_tools(&shown);
        let held = self.declared();
        self.record_tools(held.iter().filter(|tool| opened.contains(&tool.name)));
        self.deferred
            .referenced
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend(opened);
    }

    /// The tools the turn holds among those its history's results reference,
    /// `referenced`. The references to what the turn cannot call (the policy
    /// denies it, its skill closed) leave the history: they would show it to
    /// the model. Python's `_replayed_tools`.
    fn replayed_tools(
        &mut self,
        mut referenced: HashSet<String>,
        messages: &mut [Message],
    ) -> HashSet<String> {
        if referenced.is_empty() {
            return referenced;
        }
        let callable: HashSet<String> = self.reachable().into_iter().map(|t| t.name).collect();
        if !referenced.is_subset(&callable) {
            for message in messages {
                message.references.retain(|name| callable.contains(name));
            }
            retain_references(&mut self.remembered, |name| callable.contains(name));
            if let Some((given, _)) = &mut self.adopted.messages {
                retain_references(given, |name| callable.contains(name));
            }
        }
        let never = self.search.never_held();
        referenced.retain(|name| callable.contains(name) && !never.contains(name));
        referenced
    }

    /// Held definitions remain in their initial order as references reveal them.
    pub(super) fn held_declaration(&self, shown: Vec<AiTool>) -> Vec<AiTool> {
        let Some(first) = &self.deferred.first else {
            return shown;
        };
        let ordinary = shown.into_iter().filter(|tool| first.contains(&tool.name));
        let held = self
            .declared()
            .into_iter()
            .filter(|tool| !first.contains(&tool.name))
            .map(|tool| AiTool {
                defer_loading: true,
                ..tool
            });
        ordinary.chain(held).collect()
    }

    /// Called after each individual call settles, before a sibling can reveal
    /// its own result. A held tool is referenced once per turn.
    pub(super) fn reference_shown(&self) -> Vec<String> {
        let Some(first) = &self.deferred.first else {
            return Vec::new();
        };
        let mut referenced = self
            .deferred
            .referenced
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let shown: Vec<AiTool> = self
            .search
            .collapsed(self.reachable())
            .into_iter()
            .filter(|tool| !first.contains(&tool.name) && referenced.insert(tool.name.clone()))
            .collect();
        self.record_tools(&shown);
        shown.into_iter().map(|tool| tool.name).collect()
    }

    /// References removed by summarization must become ordinary declarations.
    pub(super) fn show_lost_references(
        &mut self,
        before: &[AiMessage],
        after: &[AiMessage],
        tools: &mut [AiTool],
    ) {
        let Some(first) = &mut self.deferred.first else {
            return;
        };
        let kept = references(after);
        first.extend(references(before).difference(&kept).cloned());
        for tool in tools {
            if first.contains(&tool.name) {
                tool.defer_loading = false;
            }
        }
    }
}

pub(super) fn references(messages: &[AiMessage]) -> HashSet<String> {
    messages
        .iter()
        .flat_map(AiMessage::tool_results)
        .flat_map(|result| result.references.iter().cloned())
        .collect()
}

/// The turn as its provider can take it: without the references to the tools
/// it no longer declares, or, for a fallback or gateway that cannot consume
/// references, with the referenced tools declared plainly.
pub(super) fn declared_for(supports_deferred: bool, context: &AiContext) -> AiContext {
    let mut context = context.clone();
    if supports_deferred {
        // A vendor refuses a request that references a tool a hook withdrew.
        let declared: HashSet<&str> = context.tools.iter().map(|t| t.name.as_str()).collect();
        retain_references(&mut context.messages, |name| declared.contains(name));
        return context;
    }
    let referenced = references(&context.messages);
    if referenced.is_empty() && !context.tools.iter().any(|tool| tool.defer_loading) {
        return context;
    }
    context
        .tools
        .retain(|tool| !tool.defer_loading || referenced.contains(&tool.name));
    for tool in &mut context.tools {
        tool.defer_loading = false;
    }
    retain_references(&mut context.messages, |_| false);
    context
}

fn retain_references(messages: &mut [AiMessage], kept: impl Fn(&str) -> bool) {
    for message in messages {
        if let AiMessageContent::Parts(parts) = &mut message.content {
            for part in parts {
                if let AiContentPart::ToolResult(result) = part {
                    result.references.retain(|name| kept(name));
                }
            }
        }
    }
}
