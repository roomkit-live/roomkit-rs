//! Scripted stages log only the calls made by the public voice pipeline.
use super::*;
use roomkit::voice::pipeline::{VadConfig, VadEvent, VadEventType, VadProvider};
use roomkit::voice::{
    AudioFrame, AudioPostProcessor, AudioRecorder, RecordingConfig, RecordingHandle,
    RecordingResult,
};
use std::collections::VecDeque;
use tokio::sync::watch;

#[derive(Debug, Default)]
pub(super) struct Recorder {
    pub(super) rows: Mutex<Vec<Value>>,
    pub(super) with_artifact: bool,
}

impl Recorder {
    fn log(&self, call: &str, stream: &str, frame: Option<&AudioFrame>) {
        self.log_stage("recorder", call, stream, frame);
    }
    pub(super) fn log_stage(
        &self,
        stage: &str,
        call: &str,
        stream: &str,
        frame: Option<&AudioFrame>,
    ) {
        let mut row = json!({"stage":stage,"call":call,"stream":stream});
        if let Some(f) = frame {
            row["frame"] = json!({"data":STANDARD.encode(&f.data),"sample_rate":f.sample_rate,
                "channels":f.channels,"sample_width":f.sample_width,"timestamp_ms":f.timestamp_ms,"metadata":f.metadata});
        }
        lock(&self.rows).push(row);
    }
}

impl AudioRecorder for Recorder {
    fn name(&self) -> &'static str {
        "recorder"
    }
    fn start(
        &self,
        s: &VoiceSession,
        _: &RecordingConfig,
    ) -> Result<RecordingHandle, ChannelError> {
        self.log("start", &s.id, None);
        let mut handle = RecordingHandle::new(uuid::Uuid::new_v4().to_string(), s.id.clone());
        if self.with_artifact {
            handle.path = format!("{}.wav", handle.id);
        }
        Ok(handle)
    }
    fn tap_inbound(&self, h: &RecordingHandle, f: &AudioFrame) -> Result<(), ChannelError> {
        self.log("tap_inbound", &h.session_id, Some(f));
        Ok(())
    }
    fn tap_outbound(&self, h: &RecordingHandle, f: &AudioFrame) -> Result<(), ChannelError> {
        self.log("tap_outbound", &h.session_id, Some(f));
        Ok(())
    }
    fn reset(&self) {
        lock(&self.rows).push(json!({"stage":"recorder","call":"reset"}));
    }
    fn stop(&self, h: &RecordingHandle) -> Result<RecordingResult, ChannelError> {
        self.log("stop", &h.session_id, None);
        let mut result = RecordingResult::new(h.id.clone());
        if self.with_artifact {
            result.urls.push(h.path.clone());
        }
        Ok(result)
    }
}

#[derive(Debug)]
pub(super) struct Post {
    pub(super) recorder: Arc<Recorder>,
    pub(super) name: String,
    pub(super) output: Option<bytes::Bytes>,
    pub(super) width: Option<u16>,
}
impl AudioPostProcessor for Post {
    fn name(&self) -> &str {
        &self.name
    }
    fn reset(&self, stream: &str) {
        self.recorder.log_stage(&self.name, "reset", stream, None);
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
        self.recorder
            .log_stage(&self.name, "process", stream, Some(frame));
        let mut frame = frame.clone();
        if let Some(data) = &self.output {
            frame.data = data.clone();
        }
        frame.sample_width = self.width.unwrap_or(frame.sample_width);
        Ok(frame)
    }
}

pub(super) fn vad_config(value: &Value) -> Result<VadConfig, ChannelError> {
    Ok(VadConfig {
        silence_threshold_ms: optional(value, "silence_threshold_ms")?,
        speech_pad_ms: optional(value, "speech_pad_ms")?,
        min_speech_duration_ms: optional(value, "min_speech_duration_ms")?,
        ..Default::default()
    })
}

#[derive(Debug)]
pub(super) struct Vad {
    detector: capture::detectors::Detector<VadEvent>,
    pub(super) resets: watch::Sender<HashMap<String, usize>>,
    recorder: Arc<Recorder>,
}
impl VadProvider for Vad {
    fn name(&self) -> &'static str {
        "vad"
    }
    fn configure(&self, config: &VadConfig) -> Result<(), ChannelError> {
        lock(&self.recorder.rows).push(json!({
            "stage": "vad",
            "call": "configure",
            "config": {
                "silence_threshold_ms": config.silence_threshold_ms,
                "speech_pad_ms": config.speech_pad_ms,
                "min_speech_duration_ms": config.min_speech_duration_ms,
                "extra": config.extra,
            }
        }));
        Ok(())
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<Option<VadEvent>, ChannelError> {
        self.recorder
            .log_stage("vad", "process", stream, Some(frame));
        let mut event = self.detector.process(frame, stream)?;
        if let Some(boundary) = &mut event
            && matches!(
                boundary.r#type,
                VadEventType::SpeechStart | VadEventType::SpeechEnd
            )
        {
            boundary.audio_bytes = Some([1, 2].repeat(160).into());
        }
        Ok(event)
    }
    fn reset(&self, stream: &str) {
        self.detector.reset(stream);
        self.recorder.log_stage("vad", "reset", stream, None);
        self.resets
            .send_modify(|counts| *counts.entry(stream.to_owned()).or_default() += 1);
    }
}
impl Vad {
    pub(super) fn from_steps(
        value: Option<&Value>,
        recorder: Arc<Recorder>,
    ) -> Result<Self, ChannelError> {
        let steps = value
            .map(|v| v.as_array().ok_or("vad must be an array"))
            .transpose()?;
        Ok(Self {
            detector: capture::detectors::Detector::from_steps(steps.map_or(&[], Vec::as_slice))?,
            resets: watch::Sender::default(),
            recorder,
        })
    }
}

type BargeIn = Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>;

pub(super) struct Transport {
    pub(super) barge_in: Mutex<Option<BargeIn>>,
    pub(super) played: echo::Played,
    pub(super) run: std::sync::Weak<Run>,
    pub(super) gate: Option<String>,
    pub(super) gates: Mutex<VecDeque<Option<String>>>,
    pub(super) cancel_gate: Option<String>,
    pub(super) cancelled: Mutex<HashMap<String, usize>>,
    pub(super) chunks: Mutex<HashMap<String, Vec<Value>>>,
    pub(super) playing: watch::Sender<Option<String>>,
}
impl roomkit::voice::VoiceBackend for Transport {
    fn name(&self) -> &'static str {
        "playback"
    }
    fn capabilities(&self) -> roomkit::voice::VoiceCapability {
        roomkit::voice::VoiceCapability::BARGE_IN | roomkit::voice::VoiceCapability::INTERRUPTION
    }
    fn on_barge_in(&self, callback: BargeIn) -> Option<Box<dyn FnOnce() + Send>> {
        *lock(&self.barge_in) = Some(callback);
        None
    }
    fn feeds_aec_reference(&self) -> bool {
        self.played.feeds_own_reference
    }
    fn supports_playback_callback(&self) -> bool {
        self.played.enabled
    }
    fn on_audio_played(
        &self,
        callback: roomkit::voice::AudioPlayedCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        *lock(&self.played.callback) = Some(callback);
        None
    }
    fn send_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio: roomkit::voice::VoiceAudio<'a>,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            let mut blocks = Vec::new();
            if let roomkit::voice::VoiceAudio::Stream(mut chunks) = audio {
                while let Some(chunk) = chunks.try_next().await? {
                    if self.played.enabled && !chunk.data.is_empty() {
                        blocks.push(echo::Played::block(&chunk)?);
                    }
                    lock(&self.chunks)
                        .entry(session.id.clone())
                        .or_default()
                        .push(json!({
                            "data": STANDARD.encode(chunk.data), "sample_rate": chunk.sample_rate,
                            "channels": chunk.channels, "format": chunk.format
                        }));
                }
            }
            self.played.render(&session.id, &mut blocks);
            let gate = self
                .gate
                .clone()
                .or_else(|| lock(&self.gates).pop_front().flatten());
            if let Some(gate) = gate {
                let run = self.run.upgrade().ok_or("scenario ended")?;
                self.playing.send_replace(Some(session.id.clone()));
                run.gates.hold(&gate).await;
                self.playing.send_replace(None);
            }
            Ok(())
        })
    }
    fn is_playing(&self, session: &VoiceSession) -> bool {
        self.playing.borrow().as_deref() == Some(&session.id)
    }
    fn interrupt(&self, session: &VoiceSession) {
        *lock(&self.cancelled).entry(session.id.clone()).or_default() += 1;
        self.playing.send_replace(None);
        if let (Some(run), Some(gate)) = (self.run.upgrade(), &self.cancel_gate) {
            run.gates.reach(gate);
        }
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

pub(super) struct Tts {
    word_ms: Option<u16>,
}

impl Tts {
    pub(super) fn from_spec(spec: Option<&Value>) -> Result<Self, ChannelError> {
        let mut params: HashMap<String, u16> = spec
            .map(|v| serde_json::from_value(v.clone()))
            .transpose()?
            .unwrap_or_default();
        let word_ms = params.remove("word_ms");
        if !params.is_empty() {
            return Err("unsupported scripted TTS options".into());
        }
        Ok(Self { word_ms })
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
            let data = if let Some(ms) = self.word_ms {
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
        futures_util::stream::iter(chunks).boxed()
    }
}
pub(super) struct Stt(pub(super) Mutex<VecDeque<String>>);
impl roomkit::voice::SttProvider for Stt {
    fn transcribe<'a>(
        &'a self,
        _: roomkit::voice::SttAudio,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a, roomkit::voice::TranscriptionResult> {
        Box::pin(async {
            Ok(roomkit::voice::TranscriptionResult::new(
                lock(&self.0).pop_front().unwrap_or_default(),
            ))
        })
    }
}
