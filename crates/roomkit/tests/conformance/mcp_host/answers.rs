//! The host's scripted answers to what an MCP server asks (RFC §21.2).

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use roomkit_mcp::{McpAnswer, McpQuestion, McpQuestionHandler};
use serde_json::{Value, json};

/// The answers left, and what the host was asked.
#[derive(Default)]
struct State {
    left: VecDeque<Value>,
    unscripted: bool,
    questions: Vec<Value>,
}

/// The provider's `question_handler`: each question takes the next answer of
/// the script, and is kept as the host was asked it.
#[derive(Clone)]
pub(super) struct ScriptedAnswers(Arc<Mutex<State>>);

impl ScriptedAnswers {
    pub(super) fn new(script: &[Value]) -> Self {
        Self(Arc::new(Mutex::new(State {
            left: script.iter().cloned().collect(),
            ..State::default()
        })))
    }

    pub(super) fn handler(&self) -> McpQuestionHandler {
        let state = Arc::clone(&self.0);
        McpQuestionHandler::new(move |question| {
            let state = Arc::clone(&state);
            async move {
                let answer = {
                    let mut state = state.lock().unwrap();
                    state.questions.push(shown(&question));
                    let answer = state.left.pop_front();
                    state.unscripted |= answer.is_none();
                    answer
                };
                let Some(answer) = answer else {
                    return Ok(McpAnswer::cancel());
                };
                let after = answer["after_ms"].as_u64().unwrap_or_default();
                tokio::time::sleep(Duration::from_millis(after)).await;
                Ok(match answer["action"].as_str() {
                    Some("accept") => McpAnswer::accept(answer["content"].as_object().cloned()),
                    Some("decline") => McpAnswer::decline(),
                    _ => McpAnswer::cancel(),
                })
            }
        })
    }

    /// What the host was asked, in order.
    pub(super) fn questions(&self) -> Value {
        json!(self.0.lock().unwrap().questions)
    }

    /// What makes the script another than the questions asked.
    pub(super) fn problems(&self) -> Vec<&'static str> {
        let state = self.0.lock().unwrap();
        let mut found = Vec::new();
        if !state.left.is_empty() {
            found.push("MCP host has unconsumed scripted answers");
        }
        if state.unscripted {
            found.push("MCP host was asked more than it has scripted answers for");
        }
        found
    }
}

/// `question` with its members as the host reads them, null for none.
fn shown(question: &McpQuestion) -> Value {
    json!({
        "server": question.server, "message": question.message,
        "tool": question.tool, "resource": question.resource,
        "schema": question.schema, "url": question.url,
    })
}
