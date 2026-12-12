//! Observe sentences as synthesis starts and hold audio until its scripted release.
use super::*;

#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Script {
    word_ms: Option<u16>,
    supports_streaming_input: Option<bool>,
    #[serde(default)]
    context_level: roomkit::voice::TtsContextLevel,
    #[serde(default)]
    gates: Vec<Option<String>>,
}

pub(super) struct Tts {
    run: std::sync::Weak<Run>,
    pub(super) calls: Mutex<Vec<String>>,
    script: Script,
    pub(super) contexts: Mutex<Vec<Value>>,
    pub(super) released: Mutex<Vec<String>>,
}

impl Tts {
    pub(super) fn from_spec(run: &Arc<Run>, spec: Option<&Value>) -> Result<Self, ChannelError> {
        Ok(Self {
            run: Arc::downgrade(run),
            calls: Mutex::default(),
            contexts: Mutex::default(),
            released: Mutex::default(),
            script: spec
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default(),
        })
    }
}
impl roomkit::voice::TtsProvider for Tts {
    fn context_level(&self) -> roomkit::voice::TtsContextLevel {
        self.script.context_level
    }
    fn release_context(&self, id: &str) {
        lock(&self.released).push(id.to_owned());
    }
    fn synthesize<'a>(
        &'a self,
        _: &'a str,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, roomkit::model::AudioContent> {
        Box::pin(async { Err("fixture expects streaming synthesis".into()) })
    }
    fn synthesize_stream<'a>(
        &'a self,
        text: &'a str,
        _: Option<&'a str>,
        context: Option<&'a roomkit::voice::TtsContext>,
    ) -> futures_util::stream::BoxStream<'a, Result<AudioChunk, ChannelError>> {
        self.remember(context);
        self.sentence(text)
    }

    fn supports_streaming_input(&self) -> bool {
        self.script.supports_streaming_input.unwrap_or(true)
    }

    fn synthesize_stream_input<'a>(
        &'a self,
        text: futures_util::stream::BoxStream<'a, Result<String, ChannelError>>,
        _: Option<&'a str>,
        context: Option<&'a roomkit::voice::TtsContext>,
    ) -> futures_util::stream::BoxStream<'a, Result<AudioChunk, ChannelError>> {
        use futures_util::StreamExt;
        self.remember(context);
        text.flat_map(move |part| match part {
            Ok(sentence) => self.sentence(sentence.trim()),
            Err(error) => futures_util::stream::once(async move { Err(error) }).boxed(),
        })
        .boxed()
    }
}

impl Tts {
    fn remember(&self, context: Option<&roomkit::voice::TtsContext>) {
        lock(&self.contexts).push(context.map_or(Value::Null,|c|json!({
                "context_id":c.context_id,"next_turn_id":c.next_turn_id,
                "turns":c.turns.iter().map(|t| json!({
                    "turn_id":t.turn_id,"role":t.role,"participant_id":t.participant_id,"text":t.text,
                    "played_ms":t.played_ms,"interrupted":t.interrupted,
                    "audio":t.audio.as_ref().map(|a| STANDARD.encode(&a.data))
                })).collect::<Vec<_>>()
            })));
    }

    fn sentence(
        &self,
        text: &str,
    ) -> futures_util::stream::BoxStream<'_, Result<AudioChunk, ChannelError>> {
        use futures_util::StreamExt;
        let text = text.to_owned();
        let mut words = text
            .split_whitespace()
            .map(str::to_owned)
            .collect::<Vec<_>>()
            .into_iter()
            .peekable();
        let chunks = std::iter::from_fn(move || {
            let word = words.next()?;
            let data = if let Some(ms) = self.script.word_ms {
                1_i16.to_le_bytes().repeat(16 * usize::from(ms))
            } else {
                let mut data = format!("mock-audio-{word}").into_bytes();
                if !data.len().is_multiple_of(2) {
                    data.push(0);
                }
                data
            };
            Some(Ok(AudioChunk {
                is_final: words.peek().is_none(),
                ..AudioChunk::new(data.into())
            }))
        });
        futures_util::stream::once(async move {
            let index = {
                let mut calls = lock(&self.calls);
                calls.push(text);
                calls.len() - 1
            };
            if let Some(Some(name)) = self.script.gates.get(index)
                && let Some(run) = self.run.upgrade()
            {
                run.gates.hold(name).await;
            }
            futures_util::stream::iter(chunks)
        })
        .flatten()
        .boxed()
    }
}
