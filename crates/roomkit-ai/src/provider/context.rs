//! What one generation is asked: Python's `AIContext` and its messages.

use std::collections::{HashMap, HashSet, VecDeque};

use roomkit::model::{
    ChannelCapabilities, ChannelMediaType, Metadata, ResponseMetadata, RoomContext, ToolCallOutcome,
};
use roomkit_core::rules::transcript::{Image, Message, Part, Role};
use serde_json::{Map, Value};

use crate::tools::{AiTool, ToolResult};

/// What one generation is asked (RFC §6.7): Python's `AIContext(*,
/// messages=[], system_prompt=None, temperature=0.7, max_tokens=None,
/// tools=[], response_schema=None, metadata={}, response_metadata=...)`.
#[derive(Clone, PartialEq)]
pub struct AiContext {
    /// The conversation, oldest first, the turn's rounds so far included.
    pub messages: Vec<AiMessage>,
    /// The system prompt, when there is one.
    pub system_prompt: Option<String>,
    /// How freely the model samples: Python's `float`, 0.7 by default.
    pub temperature: f64,
    /// The most tokens the generation writes; `None` leaves it to the
    /// provider's configuration.
    pub max_tokens: Option<u32>,
    /// The tokens the model may reason with this turn (RFC §6.7): 0 states
    /// off, above 0 on; `None` leaves it to `enable_thinking`. Python's
    /// `thinking_budget`.
    pub thinking_budget: Option<i64>,
    /// Whether the model reasons this turn (RFC §6.7), for a provider that
    /// exposes the switch; `None` defers to its configuration, then to the
    /// model's default. Python's `enable_thinking`.
    pub enable_thinking: Option<bool>,
    /// How hard a reasoning model thinks this turn (RFC §6.7), which a
    /// provider prefers over its configured effort; `None` leaves it to the
    /// provider's configuration.
    /// Python's `reasoning_effort`.
    pub reasoning_effort: Option<String>,
    /// The tools the model may call, in the toolset's order.
    pub tools: Vec<AiTool>,
    /// The room snapshot supplied to this turn; absent by default.
    pub room: Option<RoomContext>,
    /// The outgoing transports' shared capabilities; absent when there is no target.
    pub target_capabilities: Option<ChannelCapabilities>,
    /// The content categories shared by those transports, in no specified order.
    pub target_media_types: Vec<ChannelMediaType>,
    /// The JSON Schema the answer satisfies (RFC §6.7), within the portable
    /// subset of [`check_portable_schema`](crate::check_portable_schema):
    /// `generate` then returns one JSON document in its `content`, or fails
    /// with a [`ResponseSchemaError`](crate::ResponseSchemaError); a
    /// provider never ignores it. One outside the subset is refused before
    /// any request. Python's `response_schema`.
    pub response_schema: Option<Map<String, Value>>,
    /// The turn's data for the provider.
    pub metadata: Metadata,
    /// The turn's one record (RFC §6.7), shared by every writer of the turn:
    /// a generation hook writes it here.
    pub response_metadata: ResponseMetadata,
}

impl std::fmt::Debug for AiContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut metadata = self.metadata.clone();
        if metadata.contains_key("api_key") {
            metadata.insert("api_key".into(), "[REDACTED]".into());
        }
        f.debug_struct("AiContext")
            .field("messages", &self.messages)
            .field("system_prompt", &self.system_prompt)
            .field("temperature", &self.temperature)
            .field("max_tokens", &self.max_tokens)
            .field("thinking_budget", &self.thinking_budget)
            .field("enable_thinking", &self.enable_thinking)
            .field("reasoning_effort", &self.reasoning_effort)
            .field("tools", &self.tools)
            .field("room", &self.room)
            .field("target_capabilities", &self.target_capabilities)
            .field("target_media_types", &self.target_media_types)
            .field("response_schema", &self.response_schema)
            .field("metadata", &metadata)
            .field("response_metadata", &self.response_metadata)
            .finish()
    }
}

impl Default for AiContext {
    fn default() -> Self {
        Self {
            messages: Vec::new(),
            system_prompt: None,
            temperature: 0.7,
            max_tokens: None,
            thinking_budget: None,
            enable_thinking: None,
            reasoning_effort: None,
            tools: Vec::new(),
            room: None,
            target_capabilities: None,
            target_media_types: Vec::new(),
            response_schema: None,
            metadata: Metadata::new(),
            response_metadata: ResponseMetadata::default(),
        }
    }
}

/// One message of the conversation: Python's `AIMessage(*, role, content,
/// metadata={})`.
#[derive(Clone, Debug, PartialEq)]
pub struct AiMessage {
    /// Whose message it is.
    pub role: AiRole,
    /// What it says: a text, or its parts.
    pub content: AiMessageContent,
    /// Provider-owned data carried within the current tool loop (RFC §6.7),
    /// apart from the visible text and the room's history.
    pub metadata: Metadata,
}

impl AiMessage {
    /// A message of `role` saying `content`, with no metadata.
    pub fn new(role: AiRole, content: impl Into<AiMessageContent>) -> Self {
        Self {
            role,
            content: content.into(),
            metadata: Metadata::new(),
        }
    }

    /// The text the message says, its text parts and its tool results
    /// joined. For a test.
    #[doc(hidden)]
    pub fn text(&self) -> String {
        let results = self.tool_results();
        if results.is_empty() {
            return self.content.text();
        }
        results.iter().map(|result| result.as_text()).collect()
    }

    /// The calls the message makes, in order. For a test.
    #[doc(hidden)]
    pub fn tool_calls(&self) -> Vec<&AiToolCallPart> {
        self.parts()
            .filter_map(|part| match part {
                AiContentPart::ToolCall(call) => Some(call),
                AiContentPart::Text(_)
                | AiContentPart::Image(_)
                | AiContentPart::Thinking(_)
                | AiContentPart::ToolResult(_) => None,
            })
            .collect()
    }

    /// The result the message carries, when it is a tool's: the first of a
    /// round's. For a test.
    #[doc(hidden)]
    pub fn tool_result(&self) -> Option<&AiToolResultPart> {
        self.tool_results().into_iter().next()
    }

    /// The results the message carries, a round's in call order, when it
    /// is a tool's. For a test.
    #[doc(hidden)]
    pub fn tool_results(&self) -> Vec<&AiToolResultPart> {
        self.parts()
            .filter_map(|part| match part {
                AiContentPart::ToolResult(result) => Some(result),
                AiContentPart::Text(_)
                | AiContentPart::Image(_)
                | AiContentPart::Thinking(_)
                | AiContentPart::ToolCall(_) => None,
            })
            .collect()
    }

    /// The message's parts; none for a text alone.
    fn parts(&self) -> impl Iterator<Item = &AiContentPart> {
        match &self.content {
            AiMessageContent::Text(_) => [].iter(),
            AiMessageContent::Parts(parts) => parts.iter(),
        }
    }
}

/// Whose a message is: Python's `role`, `system`, `user`, `assistant` or
/// `tool`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum AiRole {
    /// The application's instructions.
    System,
    /// Someone other than the channel.
    User,
    /// The channel itself.
    Assistant,
    /// A tool's result.
    Tool,
}

impl AiRole {
    /// The role as Python writes it.
    #[doc(hidden)]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::System => "system",
            Self::User => "user",
            Self::Assistant => "assistant",
            Self::Tool => "tool",
        }
    }
}

/// What a message says: Python's `content`, a text or a list of parts.
#[derive(Clone, Debug, PartialEq)]
pub enum AiMessageContent {
    /// A text alone.
    Text(String),
    /// Its parts, in order.
    Parts(Vec<AiContentPart>),
}

impl AiMessageContent {
    /// The text the content says, its text parts joined.
    #[doc(hidden)]
    pub fn text(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Parts(parts) => parts
                .iter()
                .filter_map(|part| match part {
                    AiContentPart::Text(part) => Some(part.text.as_str()),
                    AiContentPart::Image(_)
                    | AiContentPart::Thinking(_)
                    | AiContentPart::ToolCall(_)
                    | AiContentPart::ToolResult(_) => None,
                })
                .collect(),
        }
    }
}

impl From<String> for AiMessageContent {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl From<&str> for AiMessageContent {
    fn from(text: &str) -> Self {
        Self::Text(text.to_owned())
    }
}

impl From<Vec<AiContentPart>> for AiMessageContent {
    fn from(parts: Vec<AiContentPart>) -> Self {
        Self::Parts(parts)
    }
}

/// One part of a message: Python's `AITextPart`, `AIImagePart`,
/// `AIThinkingPart`, `AIToolCallPart` or `AIToolResultPart`, tagged by its
/// `type`.
#[derive(Clone, Debug, PartialEq)]
pub enum AiContentPart {
    /// A text.
    Text(AiTextPart),
    /// An image (RFC §6.4).
    Image(AiImagePart),
    /// A call the assistant made.
    ToolCall(AiToolCallPart),
    /// A tool's result.
    ToolResult(AiToolResultPart),
    /// A reasoning block the model wrote, replayed within its turn (RFC
    /// §6.4).
    Thinking(AiThinkingPart),
}

/// A text part: Python's `AITextPart(*, text)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AiTextPart {
    /// The text.
    pub text: String,
}

impl AiTextPart {
    /// The part saying `text`.
    pub fn new(text: impl Into<String>) -> Self {
        Self { text: text.into() }
    }
}

/// An image part: Python's `AIImagePart(*, url, mime_type=None)`, a data or
/// HTTP URL the host resolved (RFC §6.4).
#[derive(Clone, PartialEq, Eq)]
pub struct AiImagePart {
    /// Where the image is: a `data:` or `https:` URL.
    pub url: String,
    /// Its media type, when known.
    pub mime_type: Option<String>,
}

impl AiImagePart {
    /// The image at `url`, its media type unknown.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            mime_type: None,
        }
    }
}

impl std::fmt::Debug for AiImagePart {
    /// The URL is left out: a data URL holds the whole image.
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AiImagePart")
            .field("mime_type", &self.mime_type)
            .finish_non_exhaustive()
    }
}

/// A reasoning block in the conversation (RFC §6.4): Python's
/// `AIThinkingPart(*, thinking, signature=None, redacted=None)`, kept across a
/// turn's rounds, as a vendor that signs its blocks requires.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AiThinkingPart {
    /// The reasoning text the model wrote.
    pub thinking: String,
    /// The vendor's opaque token for the block.
    pub signature: Option<String>,
    /// The opaque data of a block the vendor redacted, replayed as received;
    /// `thinking` is then empty.
    pub redacted: Option<String>,
}

impl AiThinkingPart {
    /// The block saying `thinking`.
    pub fn new(thinking: impl Into<String>) -> Self {
        Self {
            thinking: thinking.into(),
            ..Self::default()
        }
    }
}

/// A call the assistant made: Python's `AIToolCallPart(*, id, name,
/// arguments={}, metadata={})`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AiToolCallPart {
    /// The call's id.
    pub id: String,
    /// The tool called.
    pub name: String,
    /// Its arguments.
    pub arguments: Metadata,
    /// Provider-owned data of the call.
    pub metadata: Metadata,
}

impl AiToolCallPart {
    /// The call `id` of the tool `name`, with no arguments.
    pub fn new(id: impl Into<String>, name: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            name: name.into(),
            arguments: Metadata::new(),
            metadata: Metadata::new(),
        }
    }
}

/// A tool's result: Python's `AIToolResultPart(*, tool_call_id, name,
/// result, is_error=False, structured_content=None, outcome=None, references=[])`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AiToolResultPart {
    /// The call the result answers.
    pub tool_call_id: String,
    /// The tool that answered.
    pub name: String,
    /// What the model reads of the result: a text, or its text and image
    /// parts in order (RFC §6.4). The loop never hands a provider
    /// [`ToolResult::Json`]; a context built elsewhere may, read as its
    /// JSON.
    pub result: ToolResult,
    /// Whether the call failed.
    pub is_error: bool,
    /// The tool's structured copy, separate from its model-facing text
    /// (RFC §6.7). Carried within a turn, never rendered to the provider wire.
    pub structured_content: Option<Metadata>,
    /// How the call ended (RFC §6.7), carried without inferring it from
    /// result text. A result may have no recorded outcome.
    pub outcome: Option<ToolCallOutcome>,
    /// Deferred tools made callable by this result, in declaration order. A
    /// failed result may carry some: the called tool itself.
    pub references: Vec<String>,
}

impl AiToolResultPart {
    /// The result `result` of the call `tool_call_id` to `name`, not an
    /// error.
    pub fn new(
        tool_call_id: impl Into<String>,
        name: impl Into<String>,
        result: impl Into<ToolResult>,
    ) -> Self {
        Self {
            tool_call_id: tool_call_id.into(),
            name: name.into(),
            result: result.into(),
            is_error: false,
            structured_content: None,
            outcome: None,
            references: Vec::new(),
        }
    }

    /// The result as a provider that takes no image in a tool's result
    /// reads it: its texts and an `[image]` mark for each image, one per
    /// line. Python's `as_text()`.
    #[must_use]
    pub fn as_text(&self) -> String {
        self.result.as_text()
    }

    /// The text the tool message keeps and the images a provider sends
    /// after it, on a user message: the texts joined, one per line, or
    /// `[see image below]` for images alone. Python's
    /// `split_for_message()`.
    #[must_use]
    pub fn split_for_message(&self) -> (String, Vec<AiImagePart>) {
        self.result.split_for_message()
    }
}

/// `messages`, the conversation a turn reads, as its provider is handed
/// it: a text alone, or, for a message with images, calls or a call's
/// result, its parts; a result's tool is the one its call named. A round's
/// results, one transcript message each, are one tool message holding
/// them all, as Python's `_execute_round_tools` and `_tool_history._round`
/// build it.
pub(crate) fn ai_messages(messages: &[Message]) -> Vec<AiMessage> {
    ai_messages_with(messages, &HashMap::new(), &HashMap::new())
}

/// [`ai_messages`], the result at each index of `kept` being the one kept
/// there: a result of parts a call of the turn answered, which its
/// transcript message holds as its text. By index, never by call id: an id
/// is free again after its round (RFC §12.4). The message at each index of
/// `rounds` reads as the parts kept there: a round of the turn, its reasoning
/// and its text and calls in the order they came (RFC §6.4), which the
/// transcript does not hold and the store never sees.
pub(crate) fn ai_messages_with(
    messages: &[Message],
    kept: &HashMap<usize, ToolResult>,
    rounds: &HashMap<usize, Vec<AiContentPart>>,
) -> Vec<AiMessage> {
    let mut tools: HashMap<&str, VecDeque<&str>> = HashMap::new();
    let mut read: Vec<AiMessage> = Vec::with_capacity(messages.len());
    for (index, message) in messages.iter().enumerate() {
        take_calls(&mut tools, message);
        let name = message
            .tool_call_id
            .as_deref()
            .and_then(|id| tools.get_mut(id))
            .and_then(VecDeque::pop_front)
            .unwrap_or_default();
        let content = rounds.get(&index).map_or_else(
            || content(message, name, kept.get(&index)),
            |parts| AiMessageContent::Parts(parts.clone()),
        );
        if message.tool_call_id.is_some()
            && let Some(results) = read.last_mut().filter(|last| last.role == AiRole::Tool)
            && let (AiMessageContent::Parts(parts), AiMessageContent::Parts(more)) =
                (&mut results.content, &content)
        {
            parts.extend(more.iter().cloned());
            results.metadata.extend(message.metadata.clone());
            continue;
        }
        read.push(AiMessage {
            role: role(message.role),
            content,
            metadata: message.metadata.clone(),
        });
    }
    read
}

fn role(role: Role) -> AiRole {
    match role {
        Role::Assistant => AiRole::Assistant,
        Role::Tool => AiRole::Tool,
        Role::System => AiRole::System,
        // A role the transcript adds later reads as someone else's.
        Role::User | _ => AiRole::User,
    }
}

/// Takes the tools `message` calls: two calls under one id are two calls, whose
/// results come in their order, and an id a later round uses again is a new
/// call (RFC §12.4).
fn take_calls<'a>(tools: &mut HashMap<&'a str, VecDeque<&'a str>>, message: &'a Message) {
    let mut seen = HashSet::new();
    for call in &message.tool_calls {
        let names = tools.entry(&call.id).or_default();
        if seen.insert(call.id.as_str()) {
            names.clear();
        }
        names.push_back(&call.name);
    }
}

/// What `message` says, a result's tool `name`.
fn content(message: &Message, name: &str, kept: Option<&ToolResult>) -> AiMessageContent {
    if let Some(call_id) = &message.tool_call_id {
        return AiMessageContent::Parts(vec![AiContentPart::ToolResult(AiToolResultPart {
            tool_call_id: call_id.clone(),
            name: name.to_owned(),
            result: kept
                .cloned()
                .unwrap_or_else(|| ToolResult::Text(message.text.clone())),
            is_error: message.is_error,
            structured_content: None,
            outcome: message.outcome,
            references: message.references.clone(),
        })]);
    }
    if message.parts.is_empty() && message.images.is_empty() && message.tool_calls.is_empty() {
        return AiMessageContent::Text(message.text.clone());
    }
    let mut parts = Vec::new();
    if message.parts.is_empty() {
        if !message.text.is_empty() {
            parts.push(AiContentPart::Text(AiTextPart {
                text: message.text.clone(),
            }));
        }
        parts.extend(message.images.iter().map(image_part));
    } else {
        parts.extend(message.parts.iter().map(|part| match part {
            Part::Text(text) => AiContentPart::Text(AiTextPart { text: text.clone() }),
            Part::Image(image) => image_part(image),
            // A part the transcript adds later reads as nothing.
            _ => AiContentPart::Text(AiTextPart::new("")),
        }));
    }
    parts.extend(message.tool_calls.iter().map(|call| {
        AiContentPart::ToolCall(AiToolCallPart {
            id: call.id.clone(),
            name: call.name.clone(),
            arguments: call.arguments.clone(),
            metadata: Metadata::new(),
        })
    }));
    AiMessageContent::Parts(parts)
}

/// `image` as a message's part, its type given.
fn image_part(image: &Image) -> AiContentPart {
    AiContentPart::Image(AiImagePart {
        url: image.url().to_owned(),
        mime_type: Some(image.mime_type().to_owned()),
    })
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use roomkit::model::{Metadata, ToolCall};

    use super::*;

    /// The tool each of `messages`' results names.
    fn result_names(messages: &[Message]) -> Vec<String> {
        ai_messages_with(messages, &HashMap::new(), &HashMap::new())
            .iter()
            .flat_map(|message| match &message.content {
                AiMessageContent::Parts(parts) => parts.as_slice(),
                AiMessageContent::Text(_) => &[],
            })
            .filter_map(|part| match part {
                AiContentPart::ToolResult(result) => Some(result.name.clone()),
                AiContentPart::Text(_)
                | AiContentPart::Image(_)
                | AiContentPart::Thinking(_)
                | AiContentPart::ToolCall(_) => None,
            })
            .collect()
    }

    fn calling(names: &[&str]) -> Message {
        let calls = names
            .iter()
            .map(|name| ToolCall::new("c1", *name, Metadata::new()))
            .collect();
        Message::assistant_calls("", calls)
    }

    // Python: ToolOutcome.as_part(tc.id, tc.name): a result carries its own
    // call's tool, in a round under one id, and in a round after one that left
    // a call under the id with no result.
    #[test]
    fn a_result_names_its_own_call_s_tool() {
        let result = || Message::tool_result("c1", "fine");
        assert_eq!(
            result_names(&[calling(&["lookup", "other"]), result(), result()]),
            ["lookup", "other"]
        );
        assert_eq!(
            result_names(&[calling(&["lookup"]), calling(&["other"]), result()]),
            ["other"]
        );
    }
}
