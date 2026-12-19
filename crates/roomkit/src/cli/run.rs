//! Sequential line input and routing. The kit routes each message using the
//! channel registered for the terminal, as in Python's classic loop.

use std::collections::BTreeMap;
use std::sync::Arc;

use futures_util::future::BoxFuture;

use super::{CliChannel, input::Reader};
use crate::model::{ChannelId, EventContent, InboundMessage, RoomId, TextContent, Visibility};
use crate::{ChannelError, ConversationStore, ProcessInboundOptions, RoomKit};

type Factory<T> = Arc<dyn Fn(&str) -> Option<T> + Send + Sync>;
type Command = Arc<dyn Fn(String) -> BoxFuture<'static, Result<(), ChannelError>> + Send + Sync>;

/// Per-run options for [`CliChannel::run`].
#[derive(Clone)]
pub struct CliRunOptions {
    /// Participant named by the terminal, `user` by default.
    pub sender_id: String,
    /// Text printed before the first prompt.
    pub welcome: Option<String>,
    /// Converts a trimmed line to content. Returning none consumes it locally.
    pub content_factory: Option<Factory<EventContent>>,
    /// Exact first words and their asynchronous handlers. Each gets the trimmed remainder.
    pub commands: Option<BTreeMap<String, Command>>,
    /// Channels addressed by a submitted line, after content conversion.
    pub addressed_to: Option<Factory<Vec<ChannelId>>>,
    /// Visibility keyword or comma-separated channel ids for both question and answer.
    /// Return `"cli,bot"` for the Python sequence `["cli", "bot"]`.
    /// An invalid scope rejects the line before any command or content callback.
    pub visibility: Option<Factory<String>>,
    /// Optional status bar segment. The classic loop has no status bar.
    pub status_extra: Option<Arc<dyn Fn() -> Option<String> + Send + Sync>>,
}

impl std::fmt::Debug for CliRunOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CliRunOptions")
            .field("has_commands", &self.commands.is_some())
            .field("has_visibility", &self.visibility.is_some())
            .finish_non_exhaustive()
    }
}

impl Default for CliRunOptions {
    fn default() -> Self {
        Self {
            sender_id: "user".into(),
            welcome: None,
            content_factory: None,
            commands: None,
            addressed_to: None,
            visibility: None,
            status_extra: None,
        }
    }
}

impl CliChannel {
    /// Reads lines from stdin until EOF, `q`, `quit` or `exit`.
    /// Register this channel and attach it to the room before calling this method.
    /// Each line targets the requested room, including when the terminal
    /// is attached to more than one room.
    ///
    /// # Errors
    ///
    /// Reports terminal I/O and inbound processing errors. A failed command
    /// leaves the prompt available for the next line.
    pub async fn run<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        room_id: &RoomId,
        options: CliRunOptions,
    ) -> Result<(), ChannelError> {
        self.run_with_reader(kit, room_id, &options, Reader::stdin()?)
            .await
    }

    pub(super) async fn run_with_reader<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        room_id: &RoomId,
        options: &CliRunOptions,
        input: &Reader,
    ) -> Result<(), ChannelError> {
        self.read_lines(input, options, |message| submit(kit, room_id, message))
            .await
    }

    /// Submit one line from a custom terminal, using the same command, content,
    /// visibility and room routing rules as [`run`](Self::run). Returns false for
    /// a quit command. Await each call in input order.
    ///
    /// # Errors
    /// Reports terminal I/O and inbound processing errors.
    pub async fn submit_line<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        room_id: &RoomId,
        options: &CliRunOptions,
        line: &str,
    ) -> Result<bool, ChannelError> {
        self.dispatch_line(options, line, |message| submit(kit, room_id, message))
            .await
    }

    async fn dispatch_line<Fut>(
        &self,
        options: &CliRunOptions,
        line: &str,
        send: impl FnOnce(InboundMessage) -> Fut,
    ) -> Result<bool, ChannelError>
    where
        Fut: Future<Output = Result<(), ChannelError>>,
    {
        let line = line.trim();
        if matches!(line.to_ascii_lowercase().as_str(), "quit" | "exit" | "q") {
            return Ok(false);
        }
        if !line.is_empty()
            && let Some(message) = self.message(options, line).await?
        {
            send(message).await?;
        }
        Ok(true)
    }

    pub(super) async fn read_lines<F, Fut>(
        &self,
        input: &Reader,
        options: &CliRunOptions,
        mut submit: F,
    ) -> Result<(), ChannelError>
    where
        F: FnMut(InboundMessage) -> Fut,
        Fut: Future<Output = Result<(), ChannelError>>,
    {
        if let Some(welcome) = &options.welcome
            && !welcome.is_empty()
        {
            (self.output)(&format!("{welcome}\n"))?;
        }
        let prompt = self.colorize(&self.options.user_color, &self.options.prompt);
        loop {
            // An outstanding stdin read can finish as soon as the prompt is visible.
            let pending = input.request()?;
            (self.output)(&prompt)?;
            let Some(line) = pending.await?? else {
                (self.output)("\n")?;
                return Ok(());
            };
            if !self.dispatch_line(options, &line, &mut submit).await? {
                return Ok(());
            }
        }
    }

    pub(super) async fn message(
        &self,
        options: &CliRunOptions,
        line: &str,
    ) -> Result<Option<InboundMessage>, ChannelError> {
        let scope = options
            .visibility
            .as_ref()
            .and_then(|factory| factory(line))
            .filter(|value| !value.is_empty());
        let (name, argument) = line.split_once(' ').unwrap_or((line, ""));
        let command = options
            .commands
            .as_ref()
            .and_then(|commands| commands.get(name));
        let scope = match scope.as_deref().map(str::parse::<Visibility>).transpose() {
            Ok(scope) => scope,
            Err(error) => {
                tracing::warn!("Invalid terminal visibility, line discarded");
                let message = if command.is_some() {
                    "invalid visibility".to_owned()
                } else {
                    super::terminal_text(error.to_string())
                };
                (self.output)(&format!("\n(not sent: {message})\n\n"))?;
                return Ok(None);
            }
        };
        if let Some(command) = command {
            if let Err(error) = command(argument.trim().to_owned()).await {
                tracing::warn!(command = ?name, error_type = ?crate::classed::class_of(&error), "Terminal command failed");
            }
            return Ok(None);
        }
        let content = match &options.content_factory {
            Some(factory) => {
                let Some(content) = factory(line) else {
                    return Ok(None);
                };
                content
            }
            None => TextContent::new(line).into(),
        };
        let mut message =
            InboundMessage::new(self.options.channel_id.clone(), &options.sender_id, content);
        message.addressed_to = options
            .addressed_to
            .as_ref()
            .and_then(|factory| factory(line));
        if let Some(scope) = scope {
            message.visibility = scope.clone();
            message.response_visibility = Some(scope);
        }
        Ok(Some(message))
    }
}

async fn submit<S: ConversationStore>(
    kit: &RoomKit<S>,
    room_id: &RoomId,
    message: InboundMessage,
) -> Result<(), ChannelError> {
    kit.process_inbound(
        message,
        ProcessInboundOptions {
            room_id: Some(room_id.clone()),
            ..ProcessInboundOptions::default()
        },
    )
    .await?;
    Ok(())
}
