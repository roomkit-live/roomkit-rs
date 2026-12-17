//! Observe sentences as synthesis starts and hold audio until its scripted release.
use super::*;

#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Script {
    word_ms: Option<u16>,
    format: Option<String>,
    fails: Option<String>,
    #[serde(default)]
    max_dialogue_speakers: usize,
    #[serde(default)]
    voices: Vec<roomkit::voice::VoiceInfo>,
    supports_streaming_input: Option<bool>,
    #[serde(default)]
    supports_sentence_synthesis: bool,
    inline_clip: Option<String>,
    #[serde(default)]
    context_level: roomkit::voice::TtsContextLevel,
    #[serde(default)]
    gates: Vec<Option<String>>,
}

pub(crate) struct Tts {
    run: std::sync::Weak<Run>,
    pub(crate) calls: Mutex<Vec<String>>,
    pub(super) voices: Mutex<Vec<Option<String>>>,
    script: Script,
    pub(crate) contexts: Mutex<Vec<Value>>,
    pub(super) released: Mutex<Vec<String>>,
}

struct Clip(Arc<Tts>, String);
impl roomkit::voice::TtsProvider for Clip {
    fn supports_sentence_synthesis(&self) -> bool {
        self.0.script.supports_sentence_synthesis
    }
    fn synthesize<'a>(
        &'a self,
        text: &'a str,
        voice: Option<&'a str>,
    ) -> VoiceFuture<'a, roomkit::model::AudioContent> {
        Box::pin(async move {
            lock(&self.0.calls).push(text.to_owned());
            lock(&self.0.voices).push(voice.map(str::to_owned));
            self.0.remember(None);
            Ok(roomkit::model::AudioContent::new(self.1.clone())?)
        })
    }
}

impl Tts {
    pub(super) fn provider(self: &Arc<Self>) -> Arc<dyn roomkit::voice::TtsProvider> {
        match &self.script.inline_clip {
            Some(url) => Arc::new(Clip(Arc::clone(self), url.clone())),
            None => Arc::<Self>::clone(self),
        }
    }
    pub(crate) fn from_spec(run: &Arc<Run>, spec: Option<&Value>) -> Result<Self, ChannelError> {
        Ok(Self {
            run: Arc::downgrade(run),
            calls: Mutex::default(),
            voices: Mutex::default(),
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
    fn max_dialogue_speakers(&self) -> usize {
        self.script.max_dialogue_speakers
    }
    fn list_voices<'a>(
        &'a self,
        language: Option<&'a str>,
        gender: Option<&'a str>,
        query: Option<&'a str>,
    ) -> VoiceFuture<'a, Vec<roomkit::voice::VoiceInfo>> {
        Box::pin(async move {
            Ok(roomkit::voice::filter_voices(
                self.script.voices.clone(),
                language,
                gender,
                query,
            ))
        })
    }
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
        voice: Option<&'a str>,
        context: Option<&'a roomkit::voice::TtsContext>,
    ) -> futures_util::stream::BoxStream<'a, Result<AudioChunk, ChannelError>> {
        self.remember(context);
        self.sentence(text, voice)
    }

    fn supports_sentence_synthesis(&self) -> bool {
        self.script.supports_sentence_synthesis
    }
    fn supports_streaming_input(&self) -> bool {
        self.script.supports_streaming_input.unwrap_or(true)
    }

    fn synthesize_stream_input<'a>(
        &'a self,
        text: futures_util::stream::BoxStream<'a, Result<String, ChannelError>>,
        voice: Option<&'a str>,
        context: Option<&'a roomkit::voice::TtsContext>,
    ) -> futures_util::stream::BoxStream<'a, Result<AudioChunk, ChannelError>> {
        use futures_util::StreamExt;
        self.remember(context);
        text.flat_map(move |part| match part {
            Ok(sentence) => self.sentence(sentence.trim(), voice),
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
        voice: Option<&str>,
    ) -> futures_util::stream::BoxStream<'_, Result<AudioChunk, ChannelError>> {
        use futures_util::StreamExt;
        let text = text.to_owned();
        let voice = voice.map(str::to_owned);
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
                format: self
                    .script
                    .format
                    .clone()
                    .unwrap_or_else(|| "pcm_s16le".into()),
                ..AudioChunk::new(data.into())
            }))
        });
        futures_util::stream::once(async move {
            let index = {
                let mut calls = lock(&self.calls);
                calls.push(text);
                lock(&self.voices).push(voice);
                calls.len() - 1
            };
            if let Some(Some(name)) = self.script.gates.get(index)
                && let Some(run) = self.run.upgrade()
            {
                run.gates.hold(name).await;
            }
            if let Some(message) = &self.script.fails {
                let err = roomkit::ClassedError::new(
                    "ScriptedSynthesisError",
                    std::io::Error::other(message.clone()),
                );
                return futures_util::stream::once(async move {
                    Err::<AudioChunk, ChannelError>(Box::new(err))
                })
                .boxed();
            }
            futures_util::stream::iter(chunks).boxed()
        })
        .flatten()
        .boxed()
    }
}

impl Fixture {
    pub(super) async fn synthesis(
        &self,
        run: &Run,
        name: &str,
        spec: &Value,
    ) -> Result<Value, ChannelError> {
        use roomkit::{
            Channel, ConversationStore,
            model::{ChannelType, EventSource, RoomContext, RoomEvent, TextContent},
            voice::{DialogueTurn, TtsProvider},
        };
        match name {
            "voice.list_voices" => {
                let voices = self
                    .tts
                    .list_voices(
                        spec["language"].as_str(),
                        spec["gender"].as_str(),
                        spec["query"].as_str(),
                    )
                    .await?;
                Ok(json!({"voices":voices}))
            }
            "voice.synthesize_dialogue" => {
                let turns = field::<Vec<Value>>(spec, "turns")?
                    .into_iter()
                    .map(|t| {
                        Ok(DialogueTurn::new(
                            field::<String>(&t, "speaker")?,
                            field::<String>(&t, "text")?,
                        ))
                    })
                    .collect::<Result<Vec<_>, ChannelError>>()?;
                let voices = field(spec, "voices")?;
                if let Some(mode) = spec["stream"].as_str() {
                    use futures_util::{StreamExt, TryStreamExt};
                    let output = match mode {
                        "input" => self.tts.synthesize_dialogue_stream_input(
                            futures_util::stream::iter(turns.into_iter().map(Ok)).boxed(),
                            &voices,
                        ),
                        "output" => self.tts.synthesize_dialogue_stream(&turns, &voices),
                        _ => return Err("unknown dialogue stream mode".into()),
                    };
                    let count = output
                        .try_fold(0usize, |n, _| async move { Ok(n + 1) })
                        .await?;
                    return Ok(json!({"chunks":count}));
                }
                let audio = self.tts.synthesize_dialogue(&turns, &voices).await?;
                Ok(json!(audio))
            }
            _ => {
                let id = &self.binding.room_id;
                let room = run
                    .kit()
                    .store()
                    .get_room(id)
                    .await?
                    .ok_or("missing voice room")?;
                let mut context = RoomContext::new(room);
                context.bindings.push(self.binding.clone());
                let event = RoomEvent::new(
                    id.clone(),
                    EventSource::new(ChannelId::new("assistant")?, ChannelType::AI),
                    TextContent::new(""),
                );
                self.channel
                    .deliver_stream(
                        field::<Vec<String>>(spec, "chunks")?.into(),
                        event,
                        self.binding.clone(),
                        context,
                    )
                    .await?;
                Ok(Value::Null)
            }
        }
    }
}
