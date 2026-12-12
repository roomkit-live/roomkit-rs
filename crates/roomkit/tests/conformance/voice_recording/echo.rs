//! The scripted canceller and the speaker report what the SDK actually passed them.
use super::{Arc, ChannelError, HashMap, Mutex, Value, VoiceSession, lock, stages::Recorder};
use roomkit::voice::{AecProvider, AudioChunk, AudioFrame, AudioFrameOptions, AudioPlayedCallback};
use tokio::sync::watch;

#[derive(Debug)]
pub(super) struct Echo {
    recorder: Arc<Recorder>,
    pub(super) active: watch::Sender<std::collections::HashSet<String>>,
    output: Option<bytes::Bytes>,
}
impl Echo {
    pub(super) fn from_spec(
        spec: &Value,
        recorder: &Arc<Recorder>,
    ) -> Result<Option<Arc<Self>>, ChannelError> {
        let Some(aec) = spec.get("aec") else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            recorder: Arc::clone(recorder),
            active: watch::channel(std::collections::HashSet::new()).0,
            output: super::channel_stages::output(aec)?,
        })))
    }
}
impl AecProvider for Echo {
    fn close(&self) {
        self.recorder.log_stage("aec", "close", "", None);
    }
    fn name(&self) -> &'static str {
        "aec"
    }
    fn supports_stream_activity(&self) -> bool {
        true
    }
    fn set_stream_active(&self, stream: &str, active: bool) {
        lock(&self.recorder.rows).push(serde_json::json!({
            "stage": "aec", "call": "set_stream_active", "stream": stream, "active": active
        }));
        self.active.send_modify(|playing| {
            if active {
                playing.insert(stream.to_owned());
            } else {
                playing.remove(stream);
            }
        });
    }
    fn reset(&self, stream: &str) {
        self.recorder.log_stage("aec", "reset", stream, None);
    }
    fn process(&self, mut frame: AudioFrame, stream: &str) -> AudioFrame {
        self.recorder
            .log_stage("aec", "process", stream, Some(&frame));
        if let Some(data) = &self.output {
            frame.data = data.clone();
        }
        frame
    }
    fn feed_reference(&self, frame: &AudioFrame, stream: &str) {
        self.recorder
            .log_stage("aec", "feed_reference", stream, Some(frame));
    }
}

#[derive(Default)]
pub(super) struct Played {
    pub(super) enabled: bool,
    pub(super) continuous: bool,
    pub(super) feeds_own_reference: bool,
    pub(super) sessions: Mutex<HashMap<String, std::sync::Weak<VoiceSession>>>,
    pub(super) callback: Mutex<Option<AudioPlayedCallback>>,
}

impl Played {
    pub(super) fn block(chunk: &AudioChunk) -> Result<AudioFrame, ChannelError> {
        Ok(AudioFrame::new(
            chunk.data.clone(),
            AudioFrameOptions {
                sample_rate: chunk.sample_rate,
                channels: chunk.channels,
                ..Default::default()
            },
        )?)
    }

    pub(super) fn render(&self, id: &str, blocks: &mut [AudioFrame]) {
        let callback = lock(&self.callback).clone();
        let session = lock(&self.sessions)
            .get(id)
            .and_then(std::sync::Weak::upgrade);
        if let (Some(callback), Some(session)) = (callback, session) {
            if let Some(last) = blocks.last_mut() {
                last.metadata
                    .insert("playback_ended".into(), Value::Bool(true));
            }
            for frame in blocks {
                if self.continuous {
                    frame
                        .metadata
                        .insert("reference_continues".into(), true.into());
                }
                callback(Arc::clone(&session), frame);
            }
        }
    }
}
