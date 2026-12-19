//! A renderer sees terminal text, never the room's raw control characters.
use super::*;

#[derive(Default)]
struct Display(Mutex<Vec<String>>);

impl CliRenderer for Display {
    fn write(&self, text: &str) -> io::Result<()> {
        self.0.lock().unwrap().push(text.into());
        Ok(())
    }

    fn message(&self, label: &str, text: &str) -> io::Result<()> {
        self.write(&format!("{label}: {text}"))
    }

    fn stream(&self, label: &str) -> io::Result<Box<dyn CliStreamRenderer + '_>> {
        self.write(label)?;
        Ok(Box::new(Line(self)))
    }
}

struct Line<'a>(&'a Display);
impl CliStreamRenderer for Line<'_> {
    fn text(&mut self, text: &str) -> io::Result<()> {
        self.0.write(text)
    }
    fn thinking(&mut self, text: &str) -> io::Result<()> {
        self.0.write(text)
    }
    fn activity(&mut self, text: &str) -> io::Result<()> {
        self.0.write(text)
    }
    fn finish(self: Box<Self>) -> io::Result<()> {
        self.0.write("done")
    }
}

#[tokio::test]
async fn a_renderer_sees_only_the_filtered_message_and_once_per_delta() {
    let display = Arc::new(Display::default());
    let cli = CliChannel::with_renderer(
        CliChannelOptions {
            console: true,
            markdown: true,
            agent_label: Some(Arc::new(|_| "A\x1bgent".into())),
            ..CliChannelOptions::default()
        },
        Arc::<Display>::clone(&display),
    );
    for id in ["cli", "ai"] {
        let row = event(id, "Hi\x07!");
        cli.deliver(row.clone(), binding(&cli), context())
            .await
            .unwrap();
        let mut tool = event(id, "");
        tool.r#type = EventType::ToolCallStart;
        tool.content = EventContent::ToolCall(ToolCallContent::new("lo\x08ok", "id"));
        let stream = DeliveryStream::scripted(
            vec![
                Ok(StreamItem::Thinking("hidden".into())),
                Ok(StreamItem::Row(Box::new(tool))),
                Ok(StreamItem::Text("Hi\x1b".into())),
                Ok(StreamItem::Text("!".into())),
                Ok(StreamItem::Row(Box::new(row.clone()))),
            ],
            false,
        );
        cli.clone()
            .deliver_stream(stream, row, binding(&cli), context())
            .await
            .unwrap();
    }
    assert_eq!(
        *display.0.lock().unwrap(),
        ["Agent: Hi!", "Agent", "\n🔧 look\n", "Hi", "!", "done"]
    );
}

#[tokio::test]
async fn a_broken_delivery_drops_its_renderer_without_finishing() {
    let display = Arc::new(Display::default());
    let cli = CliChannel::with_renderer(
        CliChannelOptions::default(),
        Arc::<Display>::clone(&display),
    );
    let stream = DeliveryStream::scripted(
        vec![Ok(StreamItem::Text("hi".into())), Err("failed".into())],
        false,
    );
    assert!(
        cli.deliver_stream(stream, event("ai", ""), binding(&cli), context())
            .await
            .is_err()
    );
    assert_eq!(*display.0.lock().unwrap(), ["Ai", "hi"]);
}
