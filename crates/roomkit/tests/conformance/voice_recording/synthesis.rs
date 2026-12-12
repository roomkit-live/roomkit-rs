//! Observe sentences as synthesis starts and hold audio until its scripted release.
use super::*;

#[derive(serde::Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Script {
    word_ms: Option<u16>,
    #[serde(default)]
    gates: Vec<Option<String>>,
}

pub(super) struct Tts {
    run: std::sync::Weak<Run>,
    pub(super) calls: Mutex<Vec<String>>,
    script: Script,
}

impl Tts {
    pub(super) fn from_spec(run: &Arc<Run>, spec: Option<&Value>) -> Result<Self, ChannelError> {
        Ok(Self {
            run: Arc::downgrade(run),
            calls: Mutex::default(),
            script: spec
                .cloned()
                .map(serde_json::from_value)
                .transpose()?
                .unwrap_or_default(),
        })
    }
}
impl roomkit::voice::TtsProvider for Tts {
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
        _: Option<&'a roomkit::voice::TtsContext>,
    ) -> futures_util::stream::BoxStream<'a, Result<AudioChunk, ChannelError>> {
        use futures_util::StreamExt;
        let mut words = text.split_whitespace().peekable();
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
                calls.push(text.to_owned());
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
