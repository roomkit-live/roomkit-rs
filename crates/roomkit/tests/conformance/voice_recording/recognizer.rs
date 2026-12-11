//! Scripted streaming results and observable batch inputs at the public STT boundary.
use super::{ChannelError, Run, STANDARD, Value, VoiceFuture, json, lock};
use base64::Engine;
use futures_util::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use roomkit::voice::{AudioChunk, SttAudio, SttProvider, TranscriptionResult};
use serde::Deserialize;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, Weak},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    streams: VecDeque<Script>,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Script {
    results: VecDeque<Words>,
    gate: Option<String>,
    at_end: Vec<Words>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Words {
    gate: Option<String>,
    text: String,
    #[serde(rename = "final")]
    is_final: Option<bool>,
}

impl Words {
    fn into_result(self) -> TranscriptionResult {
        TranscriptionResult {
            is_final: self.is_final.unwrap_or(true),
            ..TranscriptionResult::new(self.text)
        }
    }
}

pub(super) struct Scripted {
    run: Weak<Run>,
    scripts: Mutex<VecDeque<Script>>,
    batches: Mutex<Vec<Value>>,
}

impl Scripted {
    pub(super) fn from_spec(run: &Arc<Run>, spec: &Value) -> Result<Arc<Self>, ChannelError> {
        let config: Config = serde_json::from_value(spec.clone())?;
        Ok(Arc::new(Self {
            run: Arc::downgrade(run),
            scripts: Mutex::new(config.streams),
            batches: Mutex::default(),
        }))
    }

    fn next(&self) -> Script {
        lock(&self.scripts).pop_front().unwrap_or_default()
    }

    async fn hold(&self, gate: Option<&str>) -> Result<(), ChannelError> {
        if let Some(name) = gate {
            let run = self.run.upgrade().ok_or("scenario ended")?;
            run.gates.hold(name).await;
        }
        Ok(())
    }

    pub(super) fn batch_inputs(&self) -> Value {
        json!(*lock(&self.batches))
    }
}

impl SttProvider for Scripted {
    fn supports_streaming(&self) -> bool {
        true
    }

    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            let SttAudio::Frame(frame) = audio else {
                return Err("batch requires a captured frame".into());
            };
            lock(&self.batches).push(json!({"data":STANDARD.encode(&frame.data), "sample_rate":frame.sample_rate,"channels":frame.channels,"sample_width":frame.sample_width}));
            let script = self.next();
            self.hold(script.gate.as_deref()).await?;
            let result = script
                .results
                .into_iter()
                .chain(script.at_end)
                .find(|words| words.is_final.unwrap_or(true));
            Ok(result.map_or_else(|| TranscriptionResult::new(""), Words::into_result))
        })
    }

    fn transcribe_stream<'a>(
        &'a self,
        audio: BoxStream<'a, Result<AudioChunk, ChannelError>>,
        _: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        let Script {
            mut results,
            gate,
            at_end,
        } = self.next();
        audio
            .try_filter_map(move |chunk| {
                let words = if chunk.data.iter().any(|b| *b != 0) {
                    results.pop_front()
                } else {
                    None
                };
                async move {
                    let Some(words) = words else { return Ok(None) };
                    self.hold(words.gate.as_deref()).await?;
                    Ok(Some(words.into_result()))
                }
            })
            // A stream gate delays finalization even when it yields no words.
            .chain(stream::once(async move {
                self.hold(gate.as_deref()).await?;
                Ok::<_, ChannelError>(stream::iter(at_end.into_iter().map(|w| Ok(w.into_result()))))
            }).try_flatten())
            .boxed()
    }
}
