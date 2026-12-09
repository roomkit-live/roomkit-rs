//! Observe the frames delivered to the channel's configured capture providers.
use super::{
    ChannelError, STANDARD, Value, capture::detectors::Detector, optional, stages::Recorder,
};
use base64::Engine;
use roomkit::voice::pipeline::{TurnContext, TurnDecision, TurnDetector};
use roomkit::voice::{
    AudioFrame,
    pipeline::{AgcProvider, DenoiserProvider, DiarizationProvider, DiarizationResult},
};
use std::sync::{Arc, Mutex};

pub(super) fn output(spec: &Value) -> Result<Option<bytes::Bytes>, ChannelError> {
    Ok(optional::<String>(spec, "output")?
        .map(|data| STANDARD.decode(data))
        .transpose()?
        .map(Into::into))
}

#[derive(Debug)]
pub(super) struct Filter {
    stage: &'static str,
    recorder: Arc<Recorder>,
    output: Option<bytes::Bytes>,
}

impl Filter {
    pub(super) fn from_spec(
        spec: &Value,
        stage: &'static str,
        recorder: &Arc<Recorder>,
    ) -> Result<Option<Arc<Self>>, ChannelError> {
        spec.get(stage)
            .map(|config| {
                Ok(Arc::new(Self {
                    stage,
                    recorder: Arc::clone(recorder),
                    output: output(config)?,
                }))
            })
            .transpose()
    }

    fn apply(&self, frame: &AudioFrame, stream: &str) -> AudioFrame {
        self.recorder
            .log_stage(self.stage, "process", stream, Some(frame));
        let mut result = frame.clone();
        if let Some(data) = &self.output {
            result.data = data.clone();
        }
        result
    }
}

impl AgcProvider for Filter {
    fn name(&self) -> &'static str {
        self.stage
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
        Ok(self.apply(frame, stream))
    }
    fn reset(&self, stream: &str) {
        self.recorder.log_stage(self.stage, "reset", stream, None);
    }
}

impl DenoiserProvider for Filter {
    fn name(&self) -> &'static str {
        self.stage
    }
    fn process(&self, frame: &AudioFrame, stream: &str) -> Result<AudioFrame, ChannelError> {
        Ok(self.apply(frame, stream))
    }
    fn reset(&self, stream: &str) {
        self.recorder.log_stage(self.stage, "reset", stream, None);
    }
}

#[derive(Debug)]
pub(super) struct Speakers {
    recorder: Arc<Recorder>,
    detector: Detector<DiarizationResult>,
}

impl Speakers {
    pub(super) fn from_spec(
        spec: &Value,
        recorder: &Arc<Recorder>,
    ) -> Result<Option<Arc<dyn DiarizationProvider>>, ChannelError> {
        let Some(steps) = optional::<Vec<Value>>(spec, "speakers")? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            recorder: Arc::clone(recorder),
            detector: Detector::from_speakers(&steps)?,
        })))
    }
}

impl DiarizationProvider for Speakers {
    fn name(&self) -> &'static str {
        "diarization"
    }
    fn process(
        &self,
        frame: &AudioFrame,
        stream: &str,
    ) -> Result<Option<DiarizationResult>, ChannelError> {
        self.recorder
            .log_stage("diarization", "process", stream, Some(frame));
        self.detector.process(frame, stream)
    }
    fn reset(&self, stream: &str) {
        self.detector.reset(stream);
    }
}

#[derive(Debug)]
pub(super) struct Turns {
    recorder: Arc<Recorder>,
    decisions: Vec<bool>,
    index: Mutex<usize>,
}

impl Turns {
    pub(super) fn from_spec(
        spec: &Value,
        recorder: &Arc<Recorder>,
    ) -> Result<Option<Arc<dyn TurnDetector>>, ChannelError> {
        Ok(
            optional::<Vec<bool>>(spec, "turns")?.map(|decisions| -> Arc<dyn TurnDetector> {
                Arc::new(Self {
                    recorder: Arc::clone(recorder),
                    decisions,
                    index: Mutex::default(),
                })
            }),
        )
    }
}

impl TurnDetector for Turns {
    fn name(&self) -> &'static str {
        "scripted turn detector"
    }

    fn evaluate(&self, _: &TurnContext) -> Result<TurnDecision, ChannelError> {
        let mut index = super::lock(&self.index);
        let complete = self.decisions.get(*index).copied().unwrap_or(true);
        *index += 1;
        Ok(TurnDecision::new(complete))
    }

    fn reset(&self) {
        *super::lock(&self.index) = 0;
        super::lock(&self.recorder.rows)
            .push(serde_json::json!({"stage":"turn_detector","call":"reset"}));
    }
}
