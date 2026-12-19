//! Per-delivery state. Never hold a stdout lock while waiting for a delta.

use super::{CliChannel, CliStreamRenderer, terminal_text};
use crate::StreamItem;
use roomkit_core::model::{EventContent, EventType, RoomContext, RoomEvent, ToolCallStatus};
use roomkit_core::rules::{
    discussion::config::DiscussionConfig, person_name, speaking_person, transcript::identifier,
};
use std::io;

impl CliChannel {
    pub(super) fn speaker(&self, event: &RoomEvent, context: &RoomContext) -> String {
        let channel = event.source.channel_id.as_str();
        if let Some(participant) = speaking_person(event, &context.participants) {
            let name = participant
                .display_name
                .as_deref()
                .map(person_name)
                .filter(|name| !name.is_empty())
                .unwrap_or_else(|| identifier(participant.id.as_str(), "participant"));
            return format!("{name} · {channel}");
        }
        if let Some(label) = &self.options.agent_label {
            return label(channel);
        }
        if let Some(config) = DiscussionConfig::stored(&context.room.metadata)
            && let Some(handles) = config.handles
            && let Some(handle) = handles.get(&event.source.channel_id)
        {
            return identifier(handle, "agent");
        }
        title(channel.strip_prefix("agent-").unwrap_or(channel))
    }
}

fn title(id: &str) -> String {
    let mut start = true;
    let mut label = String::new();
    for c in id.chars() {
        if matches!(c, '-' | '_') {
            label.push(' ');
        } else if start {
            label.extend(c.to_uppercase());
        } else {
            label.extend(c.to_lowercase());
        }
        start = !c.is_alphabetic();
    }
    label
}

pub(super) struct Renderer<'a> {
    channel: &'a CliChannel,
    prefix: String,
    thinking: bool,
    answering: bool,
    tool: bool,
}

impl<'a> Renderer<'a> {
    pub(super) fn new(channel: &'a CliChannel, label: &str) -> Self {
        let text = terminal_text(format!("{label}: "));
        let prefix = channel.colorize(&channel.options.agent_color, &text);
        Self {
            channel,
            prefix,
            thinking: false,
            answering: false,
            tool: false,
        }
    }
    fn end_thought(&mut self) -> io::Result<()> {
        if std::mem::take(&mut self.thinking) {
            (self.channel.output)("\n")?;
        }
        Ok(())
    }
}

pub(super) fn push(
    display: &mut dyn CliStreamRenderer,
    item: StreamItem,
    show_thinking: bool,
) -> io::Result<()> {
    match item {
        StreamItem::Thinking(delta) if show_thinking => display.thinking(&terminal_text(delta)),
        StreamItem::Text(delta) => display.text(&terminal_text(delta)),
        StreamItem::Row(row) if matches!(row.content, EventContent::ToolCall(_)) => {
            display.activity(&terminal_text(activity(&row)))
        }
        StreamItem::Thinking(_)
        | StreamItem::Row(_)
        | StreamItem::LoopEnd(_)
        | StreamItem::Usage(_) => Ok(()),
    }
}

impl CliStreamRenderer for Renderer<'_> {
    fn activity(&mut self, line: &str) -> io::Result<()> {
        self.end_thought()?;
        self.tool = true;
        (self.channel.output)(line)
    }

    fn thinking(&mut self, delta: &str) -> io::Result<()> {
        if self.thinking {
            return (self.channel.output)(delta);
        }
        let first = delta.trim_start();
        if !first.is_empty() {
            self.thinking = true;
            let icon = self
                .channel
                .colorize(&self.channel.options.thinking_color, "💭 ");
            (self.channel.output)(&format!("\n{icon}{first}"))?;
        }
        Ok(())
    }

    fn text(&mut self, delta: &str) -> io::Result<()> {
        self.end_thought()?;
        if self.answering {
            return (self.channel.output)(delta);
        }
        let first = delta.trim_start();
        if !first.is_empty() {
            self.answering = true;
            (self.channel.output)(&format!("\n{}{first}", self.prefix))?;
        }
        Ok(())
    }

    fn finish(mut self: Box<Self>) -> io::Result<()> {
        self.end_thought()?;
        if !self.answering && !self.tool {
            (self.channel.output)(&format!("\n{}", self.prefix))?;
        }
        (self.channel.output)("\n\n")
    }
}

fn activity(row: &RoomEvent) -> String {
    let EventContent::ToolCall(tool) = &row.content else {
        return String::new();
    };
    let name = &tool.tool_name;
    if row.r#type == EventType::ToolCallStart {
        if tool.arguments.is_empty() {
            return format!("\n🔧 {name}\n");
        }

        let args = serde_json::Value::Object(tool.arguments.clone());
        let mut rendered = String::new();
        crate::tasks::json::json(
            &mut rendered,
            &crate::tasks::json::sorted_keys(&args),
            false,
        );
        if let Some((end, _)) = rendered.char_indices().nth(239)
            && rendered.chars().nth(240).is_some()
        {
            rendered.truncate(end);
            rendered.push('…');
        }
        format!("\n🔧 {name} {rendered}\n")
    } else if row.r#type == EventType::ToolCallEnd {
        let symbol = if tool.status == ToolCallStatus::Failed {
            '✗'
        } else {
            '✓'
        };
        let duration = tool
            .duration_ms
            .filter(|ms| *ms > 0)
            .map(|ms| format!(" ({ms} ms)"))
            .unwrap_or_default();
        format!("\n{symbol} {name}{duration}\n")
    } else {
        String::new()
    }
}
