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
    pub(super) judgments: watch::Sender<usize>,
}

impl Recorder {
    pub(super) fn selected(&self, spec: &Value) -> Result<Vec<Value>, ChannelError> {
        let stages: Option<Vec<String>> = optional(spec, "stages")?;
        let calls: Option<Vec<String>> = optional(spec, "calls")?;
        let rows: Vec<_> = lock(&self.rows)
            .iter()
            .filter(|v| {
                stages
                    .as_ref()
                    .is_none_or(|names| names.iter().any(|name| v["stage"] == *name))
                    && calls
                        .as_ref()
                        .is_none_or(|names| names.iter().any(|name| v["call"] == *name))
            })
            .cloned()
            .collect();
        Ok(rows)
    }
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
    fn close(&self) {
        self.log_stage("recorder", "close", "", None);
    }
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
    fn close(&self) {
        self.recorder.log_stage(&self.name, "close", "", None);
    }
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
    fn close(&self) {
        self.recorder.log_stage("vad", "close", "", None);
    }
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
    pub(crate) trace: Mutex<Option<crate::protocol_trace::Emitter>>,
    pub(super) video: std::sync::OnceLock<av::Video>,
    pub(super) connection: transport::Connection,
    pub(super) ids: Mutex<HashMap<String, String>>,
    pub(super) rates: HashMap<String, roomkit::model::Metadata>,
    pub(super) fails: Vec<String>,
    pub(super) capabilities: roomkit::voice::VoiceCapability,
    pub(super) digits: Mutex<HashMap<String, Vec<Value>>>,
    pub(super) barge_in: Mutex<Option<BargeIn>>,
    pub(super) played: echo::Played,
    pub(super) run: std::sync::Weak<Run>,
    pub(super) gate: Option<String>,
    pub(super) gates: Mutex<VecDeque<Option<String>>>,
    pub(super) cancel_gate: Option<String>,
    pub(super) cancelled: Mutex<HashMap<String, usize>>,
    pub(super) chunks: Mutex<HashMap<String, Vec<Value>>>,
    pub(super) audio: Mutex<HashMap<String, Vec<String>>>,
    pub(super) playing: watch::Sender<Option<String>>,
}
impl roomkit::voice::VoiceBackend for Transport {
    fn set_trace_emitter(&self, emitter: Option<crate::protocol_trace::Emitter>) {
        *lock(&self.trace) = emitter;
    }
    fn name(&self) -> &'static str {
        "playback"
    }
    fn capabilities(&self) -> roomkit::voice::VoiceCapability {
        self.capabilities
    }
    fn send_dtmf(
        &self,
        session: &VoiceSession,
        digit: char,
        options: roomkit::SendDtmfOptions,
    ) -> Result<(), ChannelError> {
        lock(&self.digits)
            .entry(session.id.clone())
            .or_default()
            .push(json!({"digit":digit, "duration_ms":options.duration_ms}));
        Ok(())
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
    fn connect<'a>(
        &'a self,
        room: &'a RoomId,
        pid: &'a ParticipantId,
        channel: &'a ChannelId,
        _: Option<roomkit::model::Metadata>,
    ) -> VoiceFuture<'a, Arc<VoiceSession>> {
        Box::pin(async move {
            let session = self.originate(room, pid, channel);
            self.start_video(&session)?;
            Ok(session)
        })
    }
    fn on_session_ready(
        &self,
        callback: Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        *lock(&self.connection.ready) = Some(callback);
        Some(Box::new(|| {}))
    }
    fn start_listening<'a>(&'a self, s: &'a VoiceSession) -> VoiceFuture<'a> {
        self.log("start_listening", s);
        Box::pin(async { Ok(()) })
    }
    fn get_session(&self, id: &str) -> Option<Arc<VoiceSession>> {
        lock(&self.played.sessions).get(id)?.upgrade()
    }
    fn on_audio_received(
        &self,
        c: roomkit::voice::AudioReceivedCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        lock(&self.connection.audio).push(c);
        None
    }
    fn on_client_disconnected(
        &self,
        c: roomkit::voice::TransportDisconnectCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        *lock(&self.connection.end) = Some(c);
        None
    }
    fn on_dtmf_received(
        &self,
        c: Arc<dyn Fn(Arc<VoiceSession>, roomkit::voice::DtmfEvent) + Send + Sync>,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        *lock(&self.connection.digits) = Some(c);
        None
    }
    fn send_transcription<'a>(
        &'a self,
        s: &'a VoiceSession,
        _: &'a str,
        _: Option<&'a str>,
    ) -> VoiceFuture<'a> {
        self.log("send_transcription", s);
        Box::pin(async { Ok(()) })
    }
    fn send_audio_sync(
        self: Arc<Self>,
        s: Arc<VoiceSession>,
        chunk: AudioChunk,
    ) -> Result<(), ChannelError> {
        self.log("send_audio_sync", &s);
        lock(&self.audio)
            .entry(s.id.clone())
            .or_default()
            .push(STANDARD.encode(&chunk.data));
        lock(&self.chunks).entry(s.id.clone()).or_default().push(json!({"data":STANDARD.encode(&chunk.data),"channels":chunk.channels,"sample_rate":chunk.sample_rate,"format":chunk.format}));
        Ok(())
    }
    fn close(&self) -> VoiceFuture<'_> {
        lock(&self.connection.calls).push(json!({"call":"close"}));
        Box::pin(async { Ok(()) })
    }
    fn send_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio: roomkit::voice::VoiceAudio<'a>,
    ) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.log("send_audio", session);
            let who = session.participant_id.as_str();
            if self.fails.iter().any(|id| id == who) {
                return Err(format!("the playback to {who} fails").into());
            }
            let mut blocks = Vec::new();
            let mut sent = Vec::new();
            if let roomkit::voice::VoiceAudio::Stream(mut chunks) = audio {
                while let Some(chunk) = chunks.try_next().await? {
                    if self.played.enabled && !chunk.data.is_empty() {
                        blocks.push(echo::Played::block(&chunk)?);
                    }
                    sent.extend_from_slice(&chunk.data);
                    lock(&self.chunks)
                        .entry(session.id.clone())
                        .or_default()
                        .push(json!({
                            "data": STANDARD.encode(chunk.data), "sample_rate": chunk.sample_rate,
                            "channels": chunk.channels, "format": chunk.format
                        }));
                }
            }
            lock(&self.audio)
                .entry(session.id.clone())
                .or_default()
                .push(STANDARD.encode(sent));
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
    fn cancel_audio<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a, bool> {
        Box::pin(async move {
            self.log("cancel_audio", session);
            self.interrupt(session);
            Ok(true)
        })
    }
    fn interrupt(&self, session: &VoiceSession) {
        *lock(&self.cancelled).entry(session.id.clone()).or_default() += 1;
        self.playing.send_replace(None);
        if let (Some(run), Some(gate)) = (self.run.upgrade(), &self.cancel_gate) {
            run.gates.reach(gate);
        }
    }
    fn disconnect<'a>(&'a self, s: &'a VoiceSession) -> VoiceFuture<'a> {
        self.end_video(s);
        self.log("disconnect", s);
        lock(&self.played.sessions).remove(&s.id);
        s.set_state(roomkit::voice::VoiceSessionState::Ended).ok();
        Box::pin(async { Ok(()) })
    }
}

pub(super) struct Stt(
    pub(super) Mutex<VecDeque<String>>,
    pub(super) Option<Vec<String>>,
);
impl roomkit::voice::SttProvider for Stt {
    fn supports_streaming(&self) -> bool {
        self.1.is_some()
    }
    fn transcribe_stream<'a>(
        &'a self,
        mut audio: futures_util::stream::BoxStream<'a, Result<AudioChunk, ChannelError>>,
        _: Option<&'a str>,
    ) -> futures_util::stream::BoxStream<
        'a,
        Result<roomkit::voice::TranscriptionResult, ChannelError>,
    > {
        use futures_util::{StreamExt, stream};
        use roomkit::voice::TranscriptionResult;
        stream::once(async move {
            let heard = audio.try_next().await?.is_some();
            let partials = stream::iter(self.1.iter().flatten().filter(move |_| heard).map(|w| {
                Ok(TranscriptionResult {
                    is_final: false,
                    ..TranscriptionResult::new(w.clone())
                })
            }));
            let done = stream::once(async move {
                while audio.try_next().await?.is_some() {}
                Ok(TranscriptionResult::new(
                    lock(&self.0).pop_front().unwrap_or_default(),
                ))
            });
            Ok::<_, ChannelError>(partials.chain(done))
        })
        .try_flatten()
        .boxed()
    }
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
