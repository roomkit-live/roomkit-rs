//! A request made again as long as its server asks something first, the host
//! answering (RFC §21.2).

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::Metadata;
use serde_json::{Value, json};
use tokio::time::Instant;

use super::{McpAnswerAction, McpQuestion, McpQuestionHandler};
use crate::McpError;
use crate::output_schema::{OutputSchema, Unfit};
use crate::texts::bounded_message;

/// How many times a request is made again: what the MCP SDKs allow.
pub(crate) const MAX_RETRIES: usize = 10;

/// The wait before a request a server asked nothing for is made again,
/// doubled each time in a row up to [`PAUSE_LIMIT`], as the MCP SDKs wait.
const PAUSE: Duration = Duration::from_millis(50);
const PAUSE_LIMIT: Duration = Duration::from_millis(250);

/// The characters of the server's own words an error shows.
pub(crate) const SHOWN: usize = 200;

/// What a request made again carries beside what it carried at first.
#[derive(Debug, Default)]
pub(crate) struct Retry {
    pub(crate) answers: Option<Metadata>,
    pub(crate) state: Option<String>,
}

/// What a server answers a request with.
#[derive(Debug)]
pub(crate) enum Answered<T> {
    /// Its result.
    Result(T),
    /// What it asks first: its `input_required` result, as it sent it.
    InputRequired(Metadata),
}

/// Whether `result` is what a server asks in the place of its result.
pub(crate) fn asks(result: &Metadata) -> bool {
    result.get("resultType").and_then(Value::as_str) == Some("input_required")
}

/// What the server asks for: the request it has not answered yet.
#[derive(Debug)]
pub(crate) enum Subject {
    /// A call of this tool.
    Tool(String),
    /// A read of this URI.
    Resource(String),
}

impl Subject {
    pub(crate) fn name(&self) -> &str {
        let (Self::Tool(name) | Self::Resource(name)) = self;
        name
    }
}

impl fmt::Display for Subject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tool(name) => write!(f, "tool {name}"),
            Self::Resource(uri) => write!(f, "resource {uri}"),
        }
    }
}

/// How long a server has for what is asked of it, the whole of it again each
/// time the host answered a question of its.
#[derive(Debug)]
pub(crate) struct ServerTime {
    bound: Duration,
    started: Instant,
}

impl ServerTime {
    pub(crate) fn new(bound: Duration) -> Self {
        Self {
            bound,
            started: Instant::now(),
        }
    }

    pub(crate) fn left(&self) -> Duration {
        self.bound.saturating_sub(self.started.elapsed())
    }

    pub(crate) fn restart(&mut self) {
        self.started = Instant::now();
    }

    /// What a call of `name` fails with once none is left.
    pub(crate) fn over(&self, name: &str) -> McpError {
        McpError::CallTimeout {
            tool: name.to_owned(),
            after: self.bound,
        }
    }
}

/// Who asks, and who answers.
#[derive(Debug)]
pub(crate) struct Questions {
    /// The server, as a person the host asks reads it.
    pub(crate) server: String,
    pub(crate) handler: Option<McpQuestionHandler>,
}

impl Questions {
    /// What the server answers at last to the request `send` makes.
    ///
    /// `send` takes what the request carries besides, and how long it has:
    /// what is left of `time` for all the requests the server asks nothing
    /// between. The time the host takes to answer is not counted, and the
    /// next request has the whole of it again.
    ///
    /// # Errors
    ///
    /// What `send` fails with; [`McpError::InputRequired`] when the server
    /// asks what the host does not answer, without end, or wrongly;
    /// [`McpError::AnswerRefused`] when the answer breaks its form, and
    /// [`McpError::QuestionHandler`] when the host's handler fails.
    pub(crate) async fn settled<T, Sent>(
        &self,
        send: impl Fn(Retry, Duration) -> Sent,
        subject: &Subject,
        time: &mut ServerTime,
    ) -> Result<T, McpError>
    where
        Sent: Future<Output = Result<Answered<T>, McpError>>,
    {
        let mut pause = PAUSE;
        let mut answered = send(Retry::default(), time.left()).await?;
        for _ in 0..MAX_RETRIES {
            let asked = match answered {
                Answered::Result(result) => return Ok(result),
                Answered::InputRequired(asked) => asked,
            };
            let (requests, state) = read(asked, subject)?;
            let answers = if requests.is_empty() {
                tokio::time::sleep(pause.min(time.left())).await;
                pause = (pause * 2).min(PAUSE_LIMIT);
                None
            } else {
                let answers = self.answers(requests, subject).await?;
                time.restart();
                pause = PAUSE;
                Some(answers)
            };
            answered = send(Retry { answers, state }, time.left()).await?;
        }
        match answered {
            Answered::Result(result) => Ok(result),
            Answered::InputRequired(_) => Err(unanswered(&format!(
                "The MCP server gives no result for {subject} after {MAX_RETRIES} retries"
            ))),
        }
    }

    /// The host's answers to `requests`, asked one at a time. Each is read
    /// before the first is asked: nobody answers for a call that fails.
    pub(crate) async fn answers(
        &self,
        requests: Metadata,
        subject: &Subject,
    ) -> Result<Metadata, McpError> {
        let Some(handler) = &self.handler else {
            return Err(unanswered(&format!(
                "The MCP server asks for input to answer {subject}, and the provider has no \
                 question_handler"
            )));
        };
        let mut asked = Vec::with_capacity(requests.len());
        for (key, request) in requests {
            asked.push((key, self.question(&request, subject).await?));
        }
        let mut answers = Metadata::new();
        for (key, (question, form)) in asked {
            let answer = answer(handler, question, form.as_ref(), subject).await?;
            answers.insert(key, answer);
        }
        Ok(answers)
    }

    /// `request` as the host is asked it, with its form's schema, read.
    async fn question(
        &self,
        request: &Value,
        subject: &Subject,
    ) -> Result<(McpQuestion, Option<Arc<OutputSchema>>), McpError> {
        let Some(method) = request.get("method").and_then(Value::as_str) else {
            return Err(asked_wrongly(subject, "a request has no method"));
        };
        if method != "elicitation/create" {
            let method: String = method.chars().take(SHOWN).collect();
            return Err(unanswered(&format!(
                "The MCP server asks for {method} to answer {subject}, which the provider does \
                 not answer"
            )));
        }
        let params = request.get("params").unwrap_or(&Value::Null);
        let Some(message) = params.get("message").and_then(Value::as_str) else {
            return Err(asked_wrongly(subject, "a question has no message"));
        };
        let mut question = McpQuestion::new(self.server.as_str(), message);
        match subject {
            Subject::Tool(name) => question.tool = Some(name.clone()),
            Subject::Resource(uri) => question.resource = Some(uri.clone()),
        }
        let mode = params.get("mode").map_or(Some("form"), Value::as_str);
        if mode == Some("url") {
            question.url = web_page(params.get("url"));
            if question.url.is_none() {
                let why = "a page to open has no http or https URL";
                return Err(asked_wrongly(subject, why));
            }
            return Ok((question, None));
        }
        let (Some("form"), Some(Value::Object(schema))) = (mode, params.get("requestedSchema"))
        else {
            let why = "a question is neither a form nor a page";
            return Err(asked_wrongly(subject, why));
        };
        let form = Arc::new(OutputSchema::new(Value::Object(schema.clone())));
        form.read(subject.name())
            .await
            .map_err(|why| invalid_form(subject, &why))?;
        question.schema = Some(schema.clone());
        Ok((question, Some(form)))
    }
}

/// What the server asks, by key, and its state, which goes back as it came:
/// one of the two at least.
fn read(mut asked: Metadata, subject: &Subject) -> Result<(Metadata, Option<String>), McpError> {
    let requests = match asked.shift_remove("inputRequests") {
        None | Some(Value::Null) => Metadata::new(),
        Some(Value::Object(requests)) => requests,
        Some(_) => return Err(asked_wrongly(subject, "inputRequests is no object")),
    };
    let state = match asked.shift_remove("requestState") {
        None | Some(Value::Null) => None,
        Some(Value::String(state)) => Some(state),
        Some(_) => return Err(asked_wrongly(subject, "requestState is no string")),
    };
    if requests.is_empty() && state.is_none() {
        let why = "it holds neither inputRequests nor requestState";
        return Err(asked_wrongly(subject, why));
    }
    Ok((requests, state))
}

/// The host's answer to `question`, as it goes to the server.
async fn answer(
    handler: &McpQuestionHandler,
    question: McpQuestion,
    form: Option<&Arc<OutputSchema>>,
    subject: &Subject,
) -> Result<Value, McpError> {
    let answer = handler
        .call(question)
        .await
        .map_err(McpError::QuestionHandler)?;
    let action = answer.action.as_str();
    if answer.action != McpAnswerAction::Accept {
        return Ok(json!({ "action": action }));
    }
    let Some(form) = form else {
        if answer.content.is_some() {
            return Err(not_sent(subject, "a page to open takes no content"));
        }
        return Ok(json!({ "action": action }));
    };
    let content = Value::Object(answer.content.unwrap_or_default());
    check_form(&content, form, subject).await?;
    Ok(json!({ "action": action, "content": content }))
}

/// Refuses `content` when it does not fill in `form`. The error names the
/// field and the rule, never the value: the person gave it to the server,
/// not to who reads the error or the log.
async fn check_form(
    content: &Value,
    form: &Arc<OutputSchema>,
    subject: &Subject,
) -> Result<(), McpError> {
    let fields = content.as_object().into_iter().flatten();
    for (field, value) in fields {
        if !fills_in(value) {
            return Err(not_sent(
                subject,
                &format!(
                    "field {field} is neither a text, a number, a boolean nor a list of texts"
                ),
            ));
        }
    }
    form.fits(subject.name(), content, "answer")
        .await
        .map_err(|unfit| match unfit {
            Unfit::Invalid(why) => invalid_form(subject, &why),
            Unfit::Broken(broken) => {
                let field = broken
                    .member
                    .map_or_else(|| "it".to_owned(), |member| format!("field {member}"));
                not_sent(
                    subject,
                    &format!("{field} breaks the form's schema ({})", broken.keyword),
                )
            }
        })
}

/// Whether a form's field takes `value`: MCP's forms are flat.
fn fills_in(value: &Value) -> bool {
    match value {
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => true,
        Value::Array(values) => values.iter().all(Value::is_string),
        Value::Object(_) => false,
    }
}

/// `url`, normalized, when it is an `http` or `https` one; `None` for
/// anything else a server writes there.
fn web_page(url: Option<&Value>) -> Option<String> {
    let page = url::Url::parse(url?.as_str()?).ok()?;
    (matches!(page.scheme(), "http" | "https") && page.host_str().is_some()).then(|| page.into())
}

pub(crate) fn unanswered(words: &str) -> McpError {
    McpError::InputRequired {
        message: bounded_message(words),
    }
}

pub(crate) fn asked_wrongly(subject: &Subject, why: &str) -> McpError {
    unanswered(&format!(
        "The MCP server asks wrongly for input to answer {subject}: {why}"
    ))
}

fn invalid_form(subject: &Subject, why: &str) -> McpError {
    asked_wrongly(subject, &format!("a form's schema is invalid: {why}"))
}

fn not_sent(subject: &Subject, why: &str) -> McpError {
    McpError::AnswerRefused {
        message: bounded_message(&format!(
            "The answer to the MCP server's question for {subject} is not sent: {why}"
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use pretty_assertions::assert_eq;

    use super::*;
    use crate::McpAnswer;

    const TIMEOUT: Duration = Duration::from_secs(30);

    fn nobody() -> Questions {
        Questions {
            server: "bank".into(),
            handler: None,
        }
    }

    fn pay() -> Subject {
        Subject::Tool("pay".into())
    }

    /// A server that gives a state `times` times, then its result.
    async fn again(times: usize, timeout: Duration) -> (Result<&'static str, McpError>, Vec<u64>) {
        let started = Instant::now();
        let instants = Mutex::new(Vec::new());
        let send = |_retry: Retry, left: Duration| {
            let mut made = instants.lock().unwrap();
            made.push(u64::try_from(started.elapsed().as_millis()).unwrap());
            let answered = if left.is_zero() {
                Err(McpError::Cancelled)
            } else if made.len() > times {
                Ok(Answered::Result("paid"))
            } else {
                let asked = json!({"resultType":"input_required","requestState":"again"});
                Ok(Answered::InputRequired(asked.as_object().cloned().unwrap()))
            };
            std::future::ready(answered)
        };
        let mut time = ServerTime::new(timeout);
        let settled = nobody().settled(send, &pay(), &mut time).await;
        (settled, instants.into_inner().unwrap())
    }

    // Python: tests/tools/test_mcp_questions.py::test_requests_made_again_for_a_state_share_one_bound
    /// A server that only asks to be called again cannot hold a call past its
    /// bound, though it answers each request at once: the pauses count, and
    /// the last one ends with the bound.
    #[tokio::test(start_paused = true)]
    async fn requests_made_again_for_a_state_share_one_bound() {
        let (settled, sent) = again(10, Duration::from_millis(250)).await;
        assert!(matches!(settled, Err(McpError::Cancelled)), "{settled:?}");
        assert_eq!(sent, [0, 50, 150, 250]);
    }

    // Python: tests/tools/test_mcp_questions.py::test_the_request_made_after_an_answer_has_the_whole_bound
    /// Not what the server's first answer left of it.
    #[tokio::test(start_paused = true)]
    async fn the_request_made_after_an_answer_has_the_whole_bound() {
        let lefts = Mutex::new(Vec::new());
        let send = |_retry: Retry, left: Duration| {
            let mut made = lefts.lock().unwrap();
            made.push(left);
            let first = made.len() == 1;
            async move {
                if !first {
                    return Ok(Answered::Result("paid"));
                }
                tokio::time::sleep(TIMEOUT / 2).await;
                let question = json!({"method":"elicitation/create",
                    "params":{"message":"Your pin?","requestedSchema":{"type":"object"}}});
                let asked = json!({"inputRequests":{"0":question}});
                Ok(Answered::InputRequired(asked.as_object().cloned().unwrap()))
            }
        };
        let questions = Questions {
            handler: Some(McpQuestionHandler::new(|_question| async {
                tokio::time::sleep(TIMEOUT * 2).await;
                Ok(McpAnswer::decline())
            })),
            ..nobody()
        };
        let mut time = ServerTime::new(TIMEOUT);
        let settled = questions.settled(send, &pay(), &mut time).await;
        assert_eq!(settled.unwrap(), "paid");
        assert_eq!(lefts.into_inner().unwrap(), [TIMEOUT, TIMEOUT]);
    }

    /// The tenth retry's result is taken; a server that asks on after it
    /// fails the call, and is sent nothing more.
    #[tokio::test(start_paused = true)]
    async fn a_request_is_made_again_ten_times_at_most() {
        let (settled, sent) = again(10, TIMEOUT).await;
        assert_eq!(
            sent,
            [0, 50, 150, 350, 600, 850, 1100, 1350, 1600, 1850, 2100]
        );
        assert_eq!(settled.unwrap(), "paid");
        let (settled, sent) = again(11, TIMEOUT).await;
        assert_eq!(
            (settled.unwrap_err().to_string(), sent.len()),
            (
                "The MCP server gives no result for tool pay after 10 retries".to_owned(),
                11
            )
        );
    }
}
