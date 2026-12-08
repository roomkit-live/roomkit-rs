//! Reuse a standalone pipeline and inspect its shared resampler at the reset boundary.
use super::{
    Arc, ChannelError, Mutex, Value, VoiceSession, VoiceSessionOptions, field, json, lock,
};
use roomkit::voice::{
    AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineOptions, ResamplerProvider,
    pipeline::{AudioPipelineConfig, AudioPipelineContract},
};
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Debug, Default)]
struct Converter {
    keys: Mutex<Vec<Option<String>>>,
    closed: AtomicBool,
}

impl ResamplerProvider for Converter {
    fn name(&self) -> &'static str {
        "trace"
    }

    fn resample(
        &self,
        frame: &AudioFrame,
        _: u32,
        _: u16,
        _: u16,
        _: &str,
    ) -> Result<AudioFrame, ChannelError> {
        Ok(frame.clone())
    }

    fn reset(&self, stream: Option<&str>) {
        lock(&self.keys).push(stream.map(str::to_owned));
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

fn trace_reset(pipeline: &AudioPipeline, converter: &Converter) -> (usize, Vec<String>) {
    lock(&converter.keys).clear();
    pipeline.reset();
    let keys = lock(&converter.keys);
    let mut streams: Vec<_> = keys.iter().flatten().cloned().collect();
    streams.sort();
    (keys.len() - streams.len(), streams)
}

pub(super) fn run(spec: &Value) -> Result<Value, ChannelError> {
    let converter = Arc::new(Converter::default());
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            contract: Some(AudioPipelineContract::default()),
            resampler: Some(Arc::<Converter>::clone(&converter)),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )?;
    let notified = Arc::new(Mutex::new(Vec::new()));
    let heard = Arc::clone(&notified);
    pipeline.on_processed_frame(move |session, _| lock(&heard).push(session.id.clone()));
    let frame = AudioFrame::new(vec![0, 0].into(), AudioFrameOptions::default())?;
    let sessions: Vec<_> = field::<Vec<String>>(spec, "streams")?
        .into_iter()
        .map(|key| {
            Ok::<_, ChannelError>(VoiceSession::new(
                key.clone(),
                "room".parse()?,
                key.parse()?,
                "voice".parse()?,
                VoiceSessionOptions::default(),
            ))
        })
        .collect::<Result<_, _>>()?;
    for session in &sessions {
        pipeline.process_inbound(session, &frame)?;
    }
    let (whole, released) = trace_reset(&pipeline, &converter);
    let (idle_whole, idle_released) = trace_reset(&pipeline, &converter);
    lock(&converter.keys).clear();
    for session in &sessions {
        pipeline.process_inbound(session, &frame)?;
    }
    Ok(json!({"whole_resets": whole, "released": released,
        "closed_by_reset": converter.closed.load(Ordering::Acquire),
        "idle_whole_resets":idle_whole,"idle_released":idle_released,
        "readmitted":*lock(&converter.keys), "notified":*lock(&notified)}))
}
