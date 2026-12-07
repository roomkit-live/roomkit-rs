//! A tool call an MCP server answers with a task, followed to its result
//! (RFC §21.2): Python's `tools/_mcp_tasks.py`.
//!
//! On a connection of MCP 2026-07-28 the client declares the Tasks extension
//! ([`EXTENSION`]), and a server may answer a tool call with `resultType:
//! "task"` in the place of its result: the call goes on at the server, under
//! a `taskId`. The client asks where it stands (`tasks/get`) at the interval
//! the server gives, until the task ends with the call's result or with an
//! error.
//!
//! A task may ask for input on its way: the host answers as it answers what a
//! server asks before its result ([`crate::questions`]), and the answers go by
//! `tasks/update`. A call that ends before its task does has the server told
//! (`tasks/cancel`), which may then stop the work.

use std::collections::HashSet;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use rmcp::model::CallToolResult;
use roomkit::model::Metadata;
use serde_json::{Value, json};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::McpError;
use crate::host::validate_metadata;
use crate::questions::settling::{
    MAX_RETRIES, Questions, SHOWN, ServerTime, Subject, asked_wrongly, unanswered,
};
use crate::server::McpServer;
use crate::texts::bounded_message;

/// The Tasks extension's identifier.
pub(crate) const EXTENSION: &str = "io.modelcontextprotocol/tasks";

/// The wait between two `tasks/get` of a server that gives no interval.
const PAUSE: Duration = Duration::from_secs(1);

/// The least wait, whatever interval the server gives.
const LEAST_PAUSE: Duration = Duration::from_millis(50);

/// How long a server has to acknowledge a `tasks/cancel`: what closing the
/// connection waits at most for those still going out.
const CANCEL_TIME: Duration = Duration::from_secs(2);

/// What a server answers a tool call with, once it asks nothing more.
#[derive(Debug)]
pub(crate) enum Called {
    /// Its result.
    Result(Box<CallToolResult>),
    /// The task it runs the call as.
    Task {
        /// Its connection: no other knows the task.
        server: McpServer,
        /// Its `task` result, as it sent it.
        given: Metadata,
    },
}

/// Whether `result` is a task a server gives in the place of its result.
pub(crate) fn gives_a_task(result: &Metadata) -> bool {
    result.get("resultType").and_then(Value::as_str) == Some("task")
}

/// The tasks the server of one connection runs for its calls.
#[derive(Debug)]
pub(crate) struct Tasks {
    /// Where the connection runs: a call may be dropped outside of it, its
    /// own runtime gone.
    runtime: Handle,
    /// Those followed, until they end or the server is told to stop.
    running: Mutex<HashSet<String>>,
    /// The `tasks/cancel` going out.
    cancels: Mutex<Vec<JoinHandle<()>>>,
    /// Whether the connection closes.
    closing: watch::Sender<bool>,
}

fn lock<T>(value: &Mutex<T>) -> MutexGuard<'_, T> {
    value.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Tasks {
    /// Those of the connection opened in the current runtime.
    pub(crate) fn new() -> Self {
        Self {
            runtime: Handle::current(),
            running: Mutex::default(),
            cancels: Mutex::default(),
            closing: watch::Sender::default(),
        }
    }

    /// Waits `time`, or until the connection closes: the request made next
    /// then says that the provider is not connected.
    async fn pause(&self, time: Duration) {
        let mut closing = self.closing.subscribe();
        let _elapsed = tokio::time::timeout(time, closing.wait_for(|closing| *closing)).await;
    }
}

/// A task followed: dropped before the task is over, whatever ends the call,
/// it has the server told.
struct Followed<'a> {
    server: &'a McpServer,
    task_id: String,
}

impl Followed<'_> {
    /// The task reached its end: there is nothing to cancel.
    fn over(&self) {
        lock(&self.server.tasks().running).remove(&self.task_id);
    }
}

impl Drop for Followed<'_> {
    fn drop(&mut self) {
        self.server.cancel_task(&self.task_id);
    }
}

impl McpServer {
    /// The result the task `given` for `subject` ends with, within `time`.
    ///
    /// # Errors
    ///
    /// [`McpError::Call`] when the task failed, or when the server answers an
    /// error when asked where it stands; [`McpError::Task`] when the server
    /// cancelled it, or gives one the protocol does not have; what
    /// [`Questions`] returns for what it asks on the way; a timeout past
    /// `time`.
    pub(crate) async fn task_s_result(
        &self,
        given: Metadata,
        questions: &Questions,
        subject: &Subject,
        time: &mut ServerTime,
    ) -> Result<CallToolResult, McpError> {
        let Some(task_id) = text(&given, "taskId").filter(|id| !id.is_empty()) else {
            return Err(given_wrongly(subject, "it has no taskId"));
        };
        let followed = Followed {
            server: self,
            task_id: task_id.to_owned(),
        };
        lock(&self.tasks().running).insert(followed.task_id.clone());
        let ended = self
            .task_s_end(&followed, given, questions, subject, time)
            .await?;
        outcome(ended, subject)
    }

    /// The state the task ends in, asked for until then.
    async fn task_s_end(
        &self,
        followed: &Followed<'_>,
        given: Metadata,
        questions: &Questions,
        subject: &Subject,
        time: &mut ServerTime,
    ) -> Result<Metadata, McpError> {
        let named = Metadata::from_iter([("taskId".to_owned(), json!(followed.task_id))]);
        let mut answered = HashSet::new();
        let mut rounds = 0;
        // A task given as anything but at work has more to say at once.
        let mut due = text(&given, "status") != Some("working");
        let mut every = interval(&given, PAUSE);
        loop {
            if !due {
                self.tasks().pause(every.min(time.left())).await;
            }
            due = false;
            let task = self
                .ask_of_a_task("tasks/get", &named, subject, time)
                .await?;
            every = interval(&task, every);
            match text(&task, "status") {
                Some("working") => continue,
                Some("completed" | "failed" | "cancelled") => {
                    followed.over();
                    return Ok(task);
                }
                Some("input_required") => {}
                _ => return Err(given_wrongly(subject, "its status is none a task has")),
            }
            let Some(Value::Object(mut asked)) = task.get("inputRequests").cloned() else {
                return Err(asked_wrongly(subject, "inputRequests is no object"));
            };
            // The server repeats a question until it has read its answer.
            asked.retain(|key, _| !answered.contains(key));
            if asked.is_empty() {
                continue;
            }
            if rounds == MAX_RETRIES {
                return Err(unanswered(&format!(
                    "The MCP server gives no result for {subject} after {MAX_RETRIES} rounds of \
                     questions"
                )));
            }
            answered.extend(asked.keys().cloned());
            let answers = questions.answers(asked, subject).await?;
            rounds += 1;
            time.restart();
            let mut update = named.clone();
            update.insert("inputResponses".to_owned(), Value::Object(answers));
            self.ask_of_a_task("tasks/update", &update, subject, time)
                .await?;
        }
    }

    /// The server's answer to `method`, a request about a task it runs for
    /// `subject`, within what is left of `time`.
    async fn ask_of_a_task(
        &self,
        method: &str,
        params: &Metadata,
        subject: &Subject,
        time: &ServerTime,
    ) -> Result<Metadata, McpError> {
        if *self.tasks().closing.borrow() || !self.is_connected() {
            return Err(McpError::NotConnected);
        }
        let params = self.carrying_trace(Some(params.clone()));
        let late = || time.over(subject.name());
        let answer = self.asked(method, params, time.left(), late).await?;
        validate_metadata(&answer)?;
        Ok(answer)
    }

    /// Tells the server nobody waits for the task any more, unless it ended
    /// or was told already. The caller does not wait for the server.
    fn cancel_task(&self, task_id: &str) {
        if !lock(&self.tasks().running).remove(task_id) {
            return;
        }
        let named = Metadata::from_iter([("taskId".to_owned(), json!(task_id))]);
        let params = self.carrying_trace(Some(named));
        let server = self.clone();
        let cancel = self.tasks().runtime.spawn(async move {
            let late = || ServerTime::new(CANCEL_TIME).over("tasks/cancel");
            let sent = server.asked("tasks/cancel", params, CANCEL_TIME, late);
            if sent.await.is_err() {
                // The server may have forgotten the task, or be gone.
                tracing::debug!(target: "roomkit::mcp", "an MCP tasks/cancel failed");
            }
        });
        let mut cancels = lock(&self.tasks().cancels);
        cancels.retain(|cancel| !cancel.is_finished());
        cancels.push(cancel);
    }

    /// Tells the server to stop the tasks still followed, before the
    /// connection closes: it waits for what goes out, two seconds at most.
    pub(crate) async fn close_tasks(&self) {
        self.tasks().closing.send_replace(true);
        let running: Vec<String> = lock(&self.tasks().running).iter().cloned().collect();
        for task_id in running {
            self.cancel_task(&task_id);
        }
        let cancels = std::mem::take(&mut *lock(&self.tasks().cancels));
        let sent = async {
            for cancel in cancels {
                let _ended = cancel.await;
            }
        };
        let _elapsed = tokio::time::timeout(CANCEL_TIME, sent).await;
    }
}

fn text<'a>(task: &'a Metadata, member: &str) -> Option<&'a str> {
    task.get(member).and_then(Value::as_str)
}

/// The wait before the server is asked again: the one `task` gives, or else
/// the one `before`.
fn interval(task: &Metadata, before: Duration) -> Duration {
    let Some(milliseconds) = task.get("pollIntervalMs").and_then(Value::as_f64) else {
        return before;
    };
    let seconds = (milliseconds / 1000.0).max(LEAST_PAUSE.as_secs_f64());
    Duration::try_from_secs_f64(seconds).unwrap_or(Duration::MAX)
}

/// The result of a `task` that is over, or the error it ended with.
fn outcome(mut task: Metadata, subject: &Subject) -> Result<CallToolResult, McpError> {
    match text(&task, "status") {
        Some("completed") => {
            let result = task.shift_remove("result").unwrap_or_default();
            if !result.is_object() {
                let why = "it is completed without a result";
                return Err(given_wrongly(subject, why));
            }
            // The model reads one without content, which a call's has.
            result
                .get("content")
                .is_some()
                .then(|| serde_json::from_value(result).ok())
                .flatten()
                .ok_or_else(|| given_wrongly(subject, "its result is none of a tool"))
        }
        Some("failed") => {
            let error = task.get("error");
            let code = error.and_then(|error| error.get("code")?.as_i64());
            let message = error.and_then(|error| error.get("message")?.as_str());
            let (Some(_), Some(message)) = (code, message) else {
                return Err(given_wrongly(subject, "it failed without an error"));
            };
            Err(McpError::Call {
                message: bounded_message(message),
            })
        }
        _ => {
            let said: String = text(&task, "statusMessage")
                .into_iter()
                .flat_map(|said| said.chars().take(SHOWN))
                .collect();
            let why = if said.is_empty() { "" } else { ": " };
            Err(task_error(&format!(
                "The MCP server cancelled the task of {subject}{why}{said}"
            )))
        }
    }
}

fn given_wrongly(subject: &Subject, why: &str) -> McpError {
    task_error(&format!(
        "The MCP server gives a wrong task for {subject}: {why}"
    ))
}

fn task_error(words: &str) -> McpError {
    McpError::Task {
        message: bounded_message(words),
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    // Python: tests/tools/test_mcp_tasks.py::test_the_server_s_interval_is_kept_within_reason
    #[test]
    fn the_server_s_interval_is_kept_within_reason() {
        for (given, milliseconds) in [
            (json!({"pollIntervalMs":2500}), 2500),
            (json!({"pollIntervalMs":0}), 50),
            (json!({"pollIntervalMs":-1}), 50),
            (json!({}), 1000),
            (json!({"pollIntervalMs":null}), 1000),
            (json!({"pollIntervalMs":"5"}), 1000),
            (json!({"pollIntervalMs":true}), 1000),
        ] {
            let waited = interval(given.as_object().unwrap(), PAUSE);
            assert_eq!(waited, Duration::from_millis(milliseconds), "{given}");
        }
        let endless = json!({"pollIntervalMs":1e300});
        let waited = interval(endless.as_object().unwrap(), PAUSE);
        assert_eq!(waited, Duration::MAX);
    }
}
