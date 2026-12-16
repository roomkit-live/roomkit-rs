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

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent STT capabilities in the shared scenario format"
)]
struct Config {
    supports_streaming: Option<bool>,
    #[serde(default)]
    supports_batch_previews: bool,
    #[serde(default)]
    supports_diarization: bool,
    #[serde(default)]
    keeps_stream_across_turns: bool,
    #[serde(default)]
    supports_segmented_diarization: bool,
    #[serde(default)]
    supports_speech_end: bool,
    #[serde(default)]
    supports_language_override: bool,
    #[serde(default)]
    streams: VecDeque<Script>,
}

#[derive(Clone, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Script {
    then: Option<End>,
    results: VecDeque<Words>,
    gate: Option<String>,
    at_end: Vec<Words>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Words {
    #[serde(default)]
    segments: Vec<Segment>,
    #[serde(default)]
    speech_start: bool,
    #[serde(default)]
    speech_end: bool,
    language: Option<String>,
    gate: Option<String>,
    text: String,
    #[serde(rename = "final")]
    is_final: Option<bool>,
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "snake_case")]
enum End {
    End,
    Fail,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct Segment {
    speaker: Option<String>,
    text: String,
    start_ms: Option<i64>,
    end_ms: Option<i64>,
}

impl Words {
    fn into_result(self) -> TranscriptionResult {
        TranscriptionResult {
            is_final: self.is_final.unwrap_or(true),
            is_speech_start: self.speech_start,
            is_speech_end: self.speech_end,
            language: self.language,
            segments: self
                .segments
                .into_iter()
                .map(|s| roomkit::voice::SpeakerSegment {
                    speaker: s.speaker,
                    text: s.text,
                    start_ms: s.start_ms,
                    end_ms: s.end_ms,
                })
                .collect(),
            ..TranscriptionResult::new(self.text)
        }
    }
}

#[expect(
    clippy::struct_excessive_bools,
    reason = "independent STT capabilities in the shared scenario format"
)]
pub(crate) struct Scripted {
    run: Weak<Run>,
    scripts: Mutex<VecDeque<Script>>,
    streaming: bool,
    previews: bool,
    diarization: bool,
    segmented: bool,
    speech_end: bool,
    language: bool,
    continuous: bool,
    pub(super) can_hold: bool,
    pub(super) frames: tokio::sync::watch::Sender<u64>,
    batches: Arc<Mutex<Vec<Value>>>,
    pub(crate) closed: std::sync::atomic::AtomicBool,
    pub(crate) streams: Arc<Mutex<Vec<Value>>>,
}

impl Scripted {
    pub(crate) fn from_spec(run: &Arc<Run>, spec: &Value) -> Result<Arc<Self>, ChannelError> {
        let config: Config = serde_json::from_value(spec.clone())?;
        Ok(Arc::new(Self {
            run: Arc::downgrade(run),
            can_hold: config
                .streams
                .iter()
                .any(|s| s.gate.is_some() || s.results.iter().any(|r| r.gate.is_some())),
            scripts: Mutex::new(config.streams),
            streaming: config.supports_streaming.unwrap_or(true),
            previews: config.supports_batch_previews,
            diarization: config.supports_diarization,
            segmented: config.supports_segmented_diarization,
            speech_end: config.supports_speech_end,
            language: config.supports_language_override,
            continuous: config.keeps_stream_across_turns,
            frames: tokio::sync::watch::Sender::default(),
            closed: std::sync::atomic::AtomicBool::new(false),
            batches: Arc::default(),
            streams: Arc::default(),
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
    fn close(&self) -> VoiceFuture<'_> {
        self.closed
            .store(true, std::sync::atomic::Ordering::Release);
        Box::pin(async { Ok(()) })
    }
    fn supports_language_override(&self) -> bool {
        self.language
    }
    fn supports_speech_end(&self) -> bool {
        self.speech_end
    }
    fn supports_segmented_diarization(&self) -> bool {
        self.segmented
    }
    fn open_diarization_session(&self) -> Result<Arc<dyn SttProvider>, ChannelError> {
        Ok(Arc::new(Self {
            run: Weak::clone(&self.run),
            scripts: Mutex::new(lock(&self.scripts).clone()),
            streaming: self.streaming,
            previews: self.previews,
            diarization: true,
            segmented: true,
            continuous: self.continuous,
            can_hold: self.can_hold,
            speech_end: self.speech_end,
            language: self.language,
            frames: self.frames.clone(),
            closed: std::sync::atomic::AtomicBool::new(false),
            batches: Arc::clone(&self.batches),
            streams: Arc::clone(&self.streams),
        }))
    }
    fn supports_diarization(&self) -> bool {
        self.diarization
    }
    fn keeps_stream_across_turns(&self) -> bool {
        self.continuous
    }
    fn supports_streaming(&self) -> bool {
        self.streaming
    }

    fn supports_batch_previews(&self) -> bool {
        self.previews
    }

    fn transcribe<'a>(
        &'a self,
        audio: SttAudio,
        language: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async move {
            let (data, rate, channels, width) = match audio {
                SttAudio::Frame(f) => (f.data, f.sample_rate, f.channels, f.sample_width),
                SttAudio::Chunk(c) => (c.data, c.sample_rate, c.channels, 2),
                SttAudio::Content(_) => return Err("batch requires PCM".into()),
            };
            let duration = f64::from(u32::try_from(data.len()).unwrap_or(u32::MAX)) * 1000.0
                / (f64::from(rate) * f64::from(channels) * f64::from(width));
            let mut record =
                json!({"language":language,"sample_rate":rate,"sound_ms":0.0,"silence_ms":0.0});
            record[if data.iter().any(|b| *b != 0) {
                "sound_ms"
            } else {
                "silence_ms"
            }] = json!(duration);
            lock(&self.streams).push(record);
            lock(&self.batches).push(json!({"data":STANDARD.encode(&data), "sample_rate":rate,"channels":channels,"sample_width":width}));
            let script = self.next();
            self.hold(script.gate.as_deref()).await?;
            if matches!(script.then, Some(End::Fail)) {
                return Err("scripted recognizer failure".into());
            }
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
        language: Option<&'a str>,
    ) -> BoxStream<'a, Result<TranscriptionResult, ChannelError>> {
        let index = {
            let mut streams = lock(&self.streams);
            streams.push(json!({"language":language,"sound_ms":0.0,"silence_ms":0.0}));
            streams.len() - 1
        };
        let Script {
            mut results,
            gate,
            at_end,
            then,
        } = self.next();
        let limit = if then.is_some() {
            results.len()
        } else {
            usize::MAX
        };
        audio
            .try_filter_map(move |chunk| {
                let sound=chunk.data.iter().any(|b| *b!=0);
                if !chunk.data.is_empty(){
                    self.frames.send_modify(|n|*n+=1);
                    let mut rows=lock(&self.streams);
                    let row=&mut rows[index];
                    row["sample_rate"]=json!(chunk.sample_rate);
                    let key=if sound {"sound_ms"} else {"silence_ms"};
                    let bytes = f64::from(u32::try_from(chunk.data.len()).unwrap_or(u32::MAX));
                    let duration = bytes * 500.0 / (f64::from(chunk.sample_rate) * f64::from(chunk.channels));
                    row[key] = json!(row[key].as_f64().unwrap_or_default() + duration);
                }
                let words = if sound {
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
            .take(limit)
            // A stream gate delays finalization even when it yields no words.
            .chain(stream::once(async move {
                self.hold(gate.as_deref()).await?;
                if matches!(then,Some(End::Fail)) { return Err("scripted recognizer failure".into()); }
                Ok::<_, ChannelError>(stream::iter(at_end.into_iter().map(|w| Ok(w.into_result()))))
            }).try_flatten())
            .boxed()
    }
}
