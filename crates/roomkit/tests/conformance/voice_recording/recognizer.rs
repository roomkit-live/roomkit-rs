//! Scripted streaming results and observable batch inputs at the public STT boundary.
use super::{ChannelError, STANDARD, Value, VoiceFuture, json, lock};
use base64::Engine;
use futures_util::{
    StreamExt,
    stream::{self, BoxStream},
};
use roomkit::voice::{AudioChunk, SttAudio, SttProvider, TranscriptionResult};
use serde::Deserialize;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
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
    at_end: Vec<Words>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Words {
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
    scripts: Mutex<VecDeque<Script>>,
    batches: Mutex<Vec<Value>>,
}

impl Scripted {
    pub(super) fn from_spec(spec: &Value) -> Result<Arc<Self>, ChannelError> {
        let config: Config = serde_json::from_value(spec.clone())?;
        Ok(Arc::new(Self {
            scripts: Mutex::new(config.streams),
            batches: Mutex::default(),
        }))
    }

    fn next(&self) -> Script {
        lock(&self.scripts).pop_front().unwrap_or_default()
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
            let result = script.results.into_iter().chain(script.at_end).next();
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
            at_end,
        } = self.next();
        audio
            .filter_map(move |chunk| {
                let words = match chunk {
                    Ok(chunk) if chunk.data.iter().any(|b| *b != 0) => {
                        results.pop_front().map(|w| Ok(w.into_result()))
                    }
                    Ok(_) => None,
                    Err(error) => Some(Err(error)),
                };
                std::future::ready(words)
            })
            .chain(stream::iter(
                at_end.into_iter().map(|w| Ok(w.into_result())),
            ))
            .boxed()
    }
}
