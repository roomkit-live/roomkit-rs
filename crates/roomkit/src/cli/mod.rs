//! The classic interactive terminal (RFC Appendix A.14).

mod display;
mod input;
mod render;
mod run;

#[cfg(test)]
mod tests;

use std::future::ready;
use std::io::{self, IsTerminal, Write};
use std::sync::Arc;

use crate::model::{
    ChannelBinding, ChannelCapabilities, ChannelId, ChannelMediaType, ChannelOutput, ChannelType,
    InboundMessage, RoomContext, RoomEvent,
};
use crate::{Channel, ChannelError, ChannelTraces, DeliveryStream};

pub use display::{CliRenderer, CliStreamRenderer};
pub use run::CliRunOptions;

type Label = dyn Fn(&str) -> String + Send + Sync;
type Output = dyn Fn(&str) -> io::Result<()> + Send + Sync;

/// Settings for [`CliChannel`]. The classic terminal supports plain text and ANSI colours.
#[derive(Clone)]
pub struct CliChannelOptions {
    /// Channel registered with the kit. Defaults to `cli`.
    pub channel_id: ChannelId,
    /// Prompt printed before reading a line.
    pub prompt: String,
    /// ANSI prefix for the prompt.
    pub user_color: String,
    /// ANSI prefix for speaker names.
    pub agent_color: String,
    /// ANSI prefix for the thinking indicator.
    pub thinking_color: String,
    /// Override automatic detection of a terminal on standard output.
    pub use_color: Option<bool>,
    /// Display label for an agent given its channel id.
    pub agent_label: Option<Arc<Label>>,
    /// Display transient reasoning deltas when the model supplies them.
    pub show_thinking: bool,
    /// Request Markdown rendering. Unsupported in the classic terminal.
    pub markdown: bool,
    /// Request a pinned prompt. Unsupported in the classic terminal.
    pub console: bool,
}

impl std::fmt::Debug for CliChannelOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CliChannelOptions")
            .field("channel_id", &self.channel_id)
            .field("use_color", &self.use_color)
            .field("show_thinking", &self.show_thinking)
            .finish_non_exhaustive()
    }
}

impl Default for CliChannelOptions {
    #[expect(
        clippy::expect_used,
        reason = "the literal cli is a nonempty channel id"
    )]
    fn default() -> Self {
        Self {
            channel_id: ChannelId::new("cli").expect("cli is a valid channel id"),
            prompt: "You: ".into(),
            user_color: "\x1b[33m".into(),
            agent_color: "\x1b[36m".into(),
            thinking_color: "\x1b[2;3m".into(),
            use_color: None,
            agent_label: None,
            show_thinking: false,
            markdown: false,
            console: false,
        }
    }
}

/// A terminal that submits participant messages and renders replies as they arrive.
/// Incoming text is displayed without terminal controls except tabs and
/// line feeds. Filtering does not change the room event.
/// Register a clone and call [`run`](Self::run) on the original.
#[derive(Clone)]
pub struct CliChannel {
    options: CliChannelOptions,
    color: bool,
    traces: ChannelTraces,
    output: Arc<Output>,
    renderer: Option<Arc<dyn CliRenderer>>,
}

impl std::fmt::Debug for CliChannel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CliChannel")
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl CliChannel {
    /// Creates the classic terminal attached to standard output.
    ///
    /// # Errors
    ///
    /// Markdown and a pinned prompt require [a renderer](Self::with_renderer).
    pub fn new(options: CliChannelOptions) -> Result<Self, ChannelError> {
        if options.console || options.markdown {
            return Err("CLI console and Markdown require an advanced terminal renderer".into());
        }
        Ok(Self::terminal(options, None))
    }

    /// Routes messages and streamed replies to the supplied terminal renderer
    /// (RFC Appendix A.14). The renderer owns presentation, including Markdown.
    /// For a custom input loop, pass each line to [`submit_line`](Self::submit_line).
    #[must_use]
    pub fn with_renderer(options: CliChannelOptions, renderer: Arc<dyn CliRenderer>) -> Self {
        Self::terminal(options, Some(renderer))
    }

    fn terminal(options: CliChannelOptions, renderer: Option<Arc<dyn CliRenderer>>) -> Self {
        let output: Arc<Output> = if let Some(display) = renderer.clone() {
            Arc::new(move |text| display.write(text))
        } else {
            Arc::new(|text| {
                let mut out = io::stdout().lock();
                out.write_all(text.as_bytes())?;
                out.flush()
            })
        };
        Self {
            color: options
                .use_color
                .unwrap_or_else(|| io::stdout().is_terminal()),
            options,
            traces: ChannelTraces::default(),
            output,
            renderer,
        }
    }

    fn print(
        &self,
        event: &RoomEvent,
        context: &RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        if event.source.channel_id != self.options.channel_id {
            let body = Self::extract_text(event);
            if body.is_empty() {
                return Ok(ChannelOutput::empty());
            }
            let label = terminal_text(self.speaker(event, context));
            let text = terminal_text(body);
            if text.is_empty() {
                return Ok(ChannelOutput::empty());
            }
            if let Some(display) = &self.renderer {
                display.message(&label, &text)?;
            } else {
                let prefix = self.colorize(&self.options.agent_color, &format!("{label}:"));
                (self.output)(&format!("\n{prefix} {text}\n\n"))?;
            }
        }
        Ok(ChannelOutput::empty())
    }

    fn colorize(&self, color: &str, text: &str) -> String {
        if self.color {
            format!("{color}{text}\x1b[0m")
        } else {
            text.to_owned()
        }
    }
}

// Strip C0, DEL and C1 from external data before adding the host's ANSI styles.
fn terminal_text(mut text: String) -> String {
    text.retain(|c| !c.is_control() || matches!(c, '\t' | '\n'));
    text
}

impl Channel for CliChannel {
    fn channel_traces(&self) -> Option<&ChannelTraces> {
        Some(&self.traces)
    }

    fn channel_id(&self) -> ChannelId {
        self.options.channel_id.clone()
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::CLI
    }

    fn sender_is_participant(&self) -> bool {
        true
    }

    fn capabilities(&self) -> ChannelCapabilities {
        ChannelCapabilities {
            media_types: [ChannelMediaType::Text].into(),
            ..ChannelCapabilities::default()
        }
    }

    fn supports_streaming_delivery(&self) -> bool {
        true
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        let mut event = crate::default_inbound_event(self, &message, &context);
        event.source.external_id = None;
        ready(Ok(event))
    }

    fn deliver(
        &self,
        event: RoomEvent,
        _binding: ChannelBinding,
        context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        ready(self.print(&event, &context))
    }

    async fn deliver_stream(
        &self,
        mut text_stream: DeliveryStream,
        event: RoomEvent,
        _binding: ChannelBinding,
        context: RoomContext,
    ) -> Result<ChannelOutput, ChannelError> {
        if event.source.channel_id == self.options.channel_id {
            return Ok(ChannelOutput::empty());
        }
        let label = terminal_text(self.speaker(&event, &context));
        let mut renderer: Box<dyn CliStreamRenderer + '_> = match &self.renderer {
            Some(display) => display.stream(&label)?,
            None => Box::new(render::Renderer::new(self, &label)),
        };
        while let Some(item) = text_stream.next().await {
            render::push(renderer.as_mut(), item?, self.options.show_thinking)?;
        }
        renderer.finish()?;
        Ok(ChannelOutput::empty())
    }
}
