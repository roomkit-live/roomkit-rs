//! Per-stream observations shared by the synchronous and channel capture paths.
use super::{AudioPipelineConfig, VadEvent, VadEventType};
use crate::{
    model::Metadata,
    telemetry::{
        Attr, EndSpanOptions, RecordMetricOptions, SpanKind, StartSpanOptions, TelemetryProvider,
    },
    voice::VoiceCapability,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Default)]
struct Segment {
    id: String,
    frames: u64,
    timings: BTreeMap<&'static str, Duration>,
}

#[derive(Default)]
struct Counts {
    frames: u64,
    bytes: u64,
    segment: Option<Segment>,
}

struct Stream {
    provider: Arc<dyn TelemetryProvider>,
    key: String,
    stages: String,
    counts: Mutex<Counts>,
}

impl Stream {
    fn counts(&self) -> MutexGuard<'_, Counts> {
        self.counts.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn end(&self) {
        let segment = self.counts().segment.take();
        if let Some(segment) = segment {
            let mut attributes = Metadata::new();
            attributes.insert(Attr::PIPELINE_FRAMES.into(), segment.frames.into());
            for (name, elapsed) in segment.timings {
                let ms = (elapsed.as_secs_f64() * 100_000.0).round() / 100.0;
                attributes.insert(format!("pipeline.{name}_ms"), ms.into());
            }
            self.provider.end_span(
                &segment.id,
                EndSpanOptions {
                    attributes,
                    ..EndSpanOptions::default()
                },
            );
        }
    }

    fn start(&self, parent: Option<&str>) {
        self.end();
        let id = self.provider.start_span(
            SpanKind::PipelineSpeechSegment,
            "pipeline.speech_segment",
            StartSpanOptions {
                session_id: Some(self.key.clone()),
                parent_id: parent.map(str::to_owned),
                attributes: Metadata::from_iter([(
                    Attr::PIPELINE_STAGES.into(),
                    self.stages.clone().into(),
                )]),
                ..StartSpanOptions::default()
            },
        );
        self.counts().segment = Some(Segment {
            id,
            ..Segment::default()
        });
    }
}

/// No allocations, clock reads or locks on an unobserved pipeline.
#[derive(Clone, Default)]
pub(in crate::voice) struct Metrics(Option<Arc<Stream>>);

impl Metrics {
    pub(super) fn new(
        config: Option<&AudioPipelineConfig>,
        capabilities: VoiceCapability,
        key: &str,
    ) -> Self {
        Self(config.and_then(|config| {
            Some(Arc::new(Stream {
                provider: config.telemetry.clone()?,
                key: key.to_owned(),
                stages: stage_names(config, capabilities),
                counts: Mutex::default(),
            }))
        }))
    }

    pub(in crate::voice) fn enabled(&self) -> bool {
        self.0.is_some()
    }

    pub(in crate::voice) fn timed<T>(&self, name: &'static str, stage: impl FnOnce() -> T) -> T {
        let Some(stream) = &self.0 else {
            return stage();
        };
        if stream.counts().segment.is_none() {
            return stage();
        }
        let start = Instant::now();
        let result = stage();
        let elapsed = start.elapsed();
        if let Some(segment) = &mut stream.counts().segment {
            *segment.timings.entry(name).or_default() += elapsed;
        }
        result
    }

    pub(in crate::voice) fn boundary(&self, event: Option<&VadEvent>, parent: Option<&str>) {
        let Some(stream) = &self.0 else { return };
        match event.map(|e| &e.r#type) {
            Some(VadEventType::SpeechStart) => stream.start(parent),
            Some(VadEventType::SpeechEnd) => stream.end(),
            _ => {}
        }
    }

    pub(super) fn cancel(&self) {
        let Some(stream) = &self.0 else { return };
        let segment = stream.counts().segment.take();
        if let Some(segment) = segment {
            stream.provider.end_span(
                &segment.id,
                EndSpanOptions {
                    status: "cancelled".into(),
                    ..EndSpanOptions::default()
                },
            );
        }
    }

    pub(super) fn release(&self) {
        if let Some(stream) = &self.0 {
            stream.end();
        }
    }

    // Counts are cumulative per stream. Increment before the VAD event so
    // the closing frame counts and the frame that opens a segment does not.
    pub(super) fn frame(&self, size: usize) {
        let Some(stream) = &self.0 else { return };
        let (frames, bytes) = {
            let mut counts = stream.counts();
            if let Some(segment) = &mut counts.segment {
                segment.frames += 1;
            }
            counts.frames += 1;
            counts.bytes += size as u64;
            if !counts.frames.is_multiple_of(500) {
                return;
            }
            (counts.frames, counts.bytes)
        };
        for (name, value, unit) in [
            ("roomkit.pipeline.frame_count", frames, ""),
            ("roomkit.pipeline.bytes_processed", bytes, "bytes"),
        ] {
            #[expect(
                clippy::cast_precision_loss,
                reason = "telemetry represents all counters as f64"
            )]
            stream.provider.record_metric(
                name,
                value as f64,
                RecordMetricOptions {
                    unit: unit.into(),
                    attributes: Metadata::from_iter([(
                        "session_id".into(),
                        stream.key.clone().into(),
                    )]),
                },
            );
        }
    }
}

fn stage_names(config: &AudioPipelineConfig, caps: VoiceCapability) -> String {
    let native = |flag| caps & flag == flag;
    [
        ("resampler", config.contract.is_some()),
        ("dtmf", config.dtmf.is_some()),
        (
            "aec",
            config.aec.is_some() && !native(VoiceCapability::NATIVE_AEC),
        ),
        (
            "agc",
            config.agc.is_some() && !native(VoiceCapability::NATIVE_AGC),
        ),
        ("denoiser", config.denoiser.is_some()),
        ("vad", config.vad.is_some()),
        ("diarization", config.diarization.is_some()),
    ]
    .into_iter()
    .filter_map(|(name, enabled)| enabled.then_some(name))
    .collect::<Vec<_>>()
    .join(",")
}
