//! Per-session conversation, including calls a dropped delegation announced.
use crate::mock::lock;
use roomkit::model::{ToolCall, ToolCallOutcome};
use roomkit_ai::{AiMessage, DrivenTurn};
use roomkit_core::rules::transcript::{Message, Role};
use std::sync::{Arc, Mutex};
use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

#[derive(Default)]
pub(super) struct Conversation {
    messages: Mutex<Vec<AiMessage>>,
    serial: Arc<AsyncMutex<()>>,
}

pub(super) struct TurnHistory {
    session: Arc<Conversation>,
    prior: Vec<AiMessage>,
    committed: Vec<AiMessage>,
    messages: Vec<Message>,
    text: String,
    round_text: String,
    calls: Vec<(ToolCall, Option<Message>)>,
    _serial: OwnedMutexGuard<()>,
}

impl Conversation {
    pub(super) async fn reserve(&self) -> OwnedMutexGuard<()> {
        Arc::clone(&self.serial).lock_owned().await
    }
    pub(super) fn prior(&self) -> Vec<AiMessage> {
        lock(&self.messages).clone()
    }
}
impl TurnHistory {
    pub(super) fn begin(
        session: Arc<Conversation>,
        transcript: String,
        serial: OwnedMutexGuard<()>,
    ) -> Self {
        let prior = std::mem::take(&mut *lock(&session.messages));
        let messages = vec![Message::new(Role::User, transcript)];
        Self {
            session,
            prior,
            committed: Vec::new(),
            messages,
            text: String::new(),
            round_text: String::new(),
            calls: Vec::new(),
            _serial: serial,
        }
    }
    pub(super) fn commit(&mut self, current: Vec<AiMessage>) {
        self.committed = current;
        self.messages.clear();
        self.calls.clear();
        self.round_text.clear();
    }
    pub(super) fn text(&mut self, delta: &str) {
        self.finish_round();
        self.text.push_str(delta);
    }
    pub(super) fn start(&mut self, call: ToolCall) -> String {
        if self.calls.iter().all(|(_, result)| result.is_some()) {
            self.finish_round();
        }
        let progress = std::mem::take(&mut self.text);
        if self.calls.is_empty() {
            self.round_text.clone_from(&progress);
        }
        self.calls.push((call, None));
        progress.trim().to_owned()
    }
    pub(super) fn result(&mut self, id: &str, outcome: ToolCallOutcome, text: &str) {
        if let Some((_, slot)) = self
            .calls
            .iter_mut()
            .find(|(call, slot)| call.id == id && slot.is_none())
        {
            let mut msg = Message::tool_result(id, text);
            msg.is_error = outcome != ToolCallOutcome::Served;
            msg.outcome = Some(outcome);
            *slot = Some(msg);
        }
    }
    pub(super) fn segment(&mut self) -> String {
        self.finish_round();
        std::mem::take(&mut self.text).trim().to_owned()
    }
    pub(super) fn answer(&self) -> String {
        self.text.trim().to_owned()
    }

    fn finish_round(&mut self) {
        if self.calls.is_empty() {
            return;
        }
        let pending = std::mem::take(&mut self.calls);
        let (calls, results): (Vec<_>, Vec<_>) = pending
            .into_iter()
            .map(|(call, supplied)| {
                let result = supplied.unwrap_or_else(|| {
                    let mut message =
                        Message::tool_result(&call.id, r#"{"error": "Tool call aborted"}"#);
                    message.is_error = true;
                    message.outcome = Some(ToolCallOutcome::Cancelled);
                    message
                });
                (call, result)
            })
            .unzip();
        self.messages.push(Message::assistant_calls(
            std::mem::take(&mut self.round_text),
            calls,
        ));
        self.messages.extend(results);
    }
}
impl Drop for TurnHistory {
    fn drop(&mut self) {
        self.finish_round();
        let closing = self.text.trim();
        self.messages.push(Message::new(
            Role::Assistant,
            if closing.is_empty() {
                "(no answer)"
            } else {
                closing
            },
        ));
        self.prior.append(&mut self.committed);
        self.prior.extend(DrivenTurn::read_partial(&self.messages));
        *lock(&self.session.messages) = std::mem::take(&mut self.prior);
    }
}
