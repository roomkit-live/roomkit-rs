//! The scripted canceller and the speaker report what the SDK actually passed them.
use super::{Arc, ChannelError, HashMap, Mutex, Value, VoiceSession, lock, stages::Recorder};
use roomkit::voice::{AecProvider, AudioChunk, AudioFrame, AudioFrameOptions, AudioPlayedCallback};
use tokio::sync::watch;

#[derive(Debug)]
pub(super) struct Echo {
    recorder: Arc<Recorder>,
    observed: watch::Sender<HashMap<String, usize>>,
}
impl Echo {
    pub(super) fn new(recorder: Arc<Recorder>) -> Self {
        Self {
            recorder,
            observed: watch::channel(HashMap::new()).0,
        }
    }
    pub(super) fn observed(&self) -> watch::Receiver<HashMap<String, usize>> {
        self.observed.subscribe()
    }
}
impl AecProvider for Echo {
    fn name(&self) -> &'static str {
        "aec"
    }
    fn process(&self, frame: AudioFrame, stream: &str) -> AudioFrame {
        self.recorder
            .log_stage("aec", "process", stream, Some(&frame));
        self.observed
            .send_modify(|counts| *counts.entry(stream.to_owned()).or_default() += 1);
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
                callback(Arc::clone(&session), frame);
            }
        }
    }
}
