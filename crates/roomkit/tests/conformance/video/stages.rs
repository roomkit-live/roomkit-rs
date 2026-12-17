use super::{Arc, Engine, STANDARD, Value, field, json, lock, optional};
use roomkit::{
    ChannelError, ClassedError,
    model::Metadata,
    video::{
        FilterContext, FilterEvent, VideoDetectionEvent, VideoFilterProvider, VideoFrame,
        VideoFuture, VideoPipelineConfig, VideoRecorder, VideoRecordingConfig,
        VideoRecordingHandle, VideoRecordingResult, VideoSession, VideoTransformProvider,
        VisionProvider, VisionResult,
    },
};
use std::{
    collections::{BTreeMap, HashSet},
    sync::Mutex,
};

pub(super) struct Stage {
    name: String,
    data: Option<bytes::Bytes>,
    handed: Mutex<Vec<Value>>,
}
impl Stage {
    fn new(spec: &Value) -> Result<Arc<Self>, String> {
        let data = optional::<String>(spec, "data")?
            .map(|s| STANDARD.decode(s).map(bytes::Bytes::from))
            .transpose()
            .map_err(|e| e.to_string())?;
        Ok(Arc::new(Self {
            name: field(spec, "name")?,
            data,
            handed: Mutex::default(),
        }))
    }
    fn replace(&self, frame: &VideoFrame) -> VideoFrame {
        let mut copy = frame.clone();
        if let Some(data) = &self.data {
            copy.data = data.clone();
        }
        copy
    }
}
impl VideoTransformProvider for Stage {
    fn name(&self) -> &str {
        &self.name
    }
    fn transform(&self, frame: &VideoFrame) -> Result<VideoFrame, ChannelError> {
        lock(&self.handed).push(json!(STANDARD.encode(&frame.data)));
        Ok(self.replace(frame))
    }
}
impl VideoFilterProvider for Stage {
    fn name(&self) -> &str {
        &self.name
    }
    fn filter(
        &self,
        frame: &VideoFrame,
        ctx: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError> {
        let mut labels: Vec<_> = ctx.labels_detected.iter().collect();
        labels.sort();
        lock(&self.handed).push(json!({"sequence":frame.sequence,"data":STANDARD.encode(&frame.data),"vision":ctx.last_vision_result.as_ref().map(|r|&r.description),"labels":labels}));
        Ok(self.replace(frame))
    }
}
struct Detections(Vec<VideoDetectionEvent>);
impl VideoFilterProvider for Detections {
    fn name(&self) -> &'static str {
        "detections"
    }
    fn filter(
        &self,
        frame: &VideoFrame,
        ctx: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError> {
        for event in self.0.iter().filter(|e| e.frame_sequence == frame.sequence) {
            ctx.events.push(FilterEvent {
                kind: event.kind.clone(),
                data: Some(event.clone()),
            });
        }
        Ok(frame.clone())
    }
}
struct Objects {
    frames: BTreeMap<String, Vec<Metadata>>,
    previous: Mutex<BTreeMap<String, HashSet<String>>>,
}

impl VideoFilterProvider for Objects {
    fn name(&self) -> &'static str {
        "objects"
    }
    fn filter(
        &self,
        frame: &VideoFrame,
        ctx: &mut FilterContext,
    ) -> Result<VideoFrame, ChannelError> {
        if let Some(hits) = self.frames.get(&frame.sequence.to_string()) {
            let mut sessions = lock(&self.previous);
            let previous = sessions.entry(ctx.session_id.clone()).or_default();
            ctx.report_objects(frame.sequence, hits, previous)?;
            previous.clone_from(&ctx.labels_detected);
        }
        Ok(frame.clone())
    }
    fn reset_session(&self, id: &str) {
        lock(&self.previous).remove(id);
    }
    fn reset(&self) {
        lock(&self.previous).clear();
    }
}

struct Recorder {
    refuses: Vec<String>,
    frames: Mutex<BTreeMap<String, Vec<String>>>,
}
impl VideoRecorder for Recorder {
    fn name(&self) -> &'static str {
        "scripted"
    }
    fn start(
        &self,
        s: &VideoSession,
        _: &VideoRecordingConfig,
    ) -> Result<VideoRecordingHandle, ChannelError> {
        let name = s.participant_id.to_string();
        if self.refuses.contains(&name) {
            return Err(ClassedError::new(
                "ScriptedProviderError",
                std::io::Error::other("recording refused"),
            )
            .into());
        }
        lock(&self.frames).entry(name.clone()).or_default();
        Ok(VideoRecordingHandle::new(name, s.id.clone()))
    }
    fn stop(&self, h: &VideoRecordingHandle) -> Result<VideoRecordingResult, ChannelError> {
        Ok(VideoRecordingResult::new(h.id.clone()))
    }
    fn tap_frame(&self, h: &VideoRecordingHandle, f: &VideoFrame) -> Result<(), ChannelError> {
        lock(&self.frames)
            .get_mut(&h.id)
            .ok_or("unknown recording")?
            .push(STANDARD.encode(&f.data));
        Ok(())
    }
}
pub(super) struct Analysis {
    descriptions: Vec<String>,
    labels: Vec<Vec<String>>,
    calls: Mutex<Vec<String>>,
}
impl VisionProvider for Analysis {
    fn analyze_frame<'a>(
        &'a self,
        frame: &'a VideoFrame,
        _: Option<&'a str>,
        _: Option<&'a Metadata>,
    ) -> VideoFuture<'a, VisionResult> {
        Box::pin(async move {
            let mut calls = lock(&self.calls);
            let index = calls.len();
            calls.push(STANDARD.encode(&frame.data));
            let mut result =
                VisionResult::new(self.descriptions[index % self.descriptions.len()].clone());
            result
                .labels
                .clone_from(&self.labels[index % self.labels.len()]);
            Ok(result)
        })
    }
}
pub(super) struct Stages {
    transforms: Vec<Arc<Stage>>,
    filters: Vec<Arc<Stage>>,
    recorder: Option<Arc<Recorder>>,
    pub(super) vision: Option<Arc<Analysis>>,
}
impl Stages {
    pub(super) fn new(spec: &Value) -> Result<Self, String> {
        let stages = |key: &str| {
            spec[key]
                .as_array()
                .into_iter()
                .flatten()
                .map(Stage::new)
                .collect::<Result<Vec<_>, String>>()
        };
        let recorder = if let Some(value) = spec.get("recorder") {
            Some(Arc::new(Recorder {
                refuses: optional(value, "refuses")?.unwrap_or_default(),
                frames: Mutex::default(),
            }))
        } else {
            None
        };
        let vision = if let Some(descriptions) = optional::<Vec<String>>(spec, "vision")? {
            let labels = optional::<Vec<Vec<String>>>(spec, "vision_labels")?
                .unwrap_or_else(|| vec![vec!["person".into()], vec!["room".into()]]);
            if labels.is_empty() || descriptions.is_empty() {
                return Err("empty analysis script".into());
            }
            Some(Arc::new(Analysis {
                descriptions,
                labels,
                calls: Mutex::default(),
            }))
        } else {
            None
        };
        Ok(Self {
            transforms: stages("transforms")?,
            filters: stages("filters")?,
            vision,
            recorder,
        })
    }
    pub(super) fn config(&self, spec: &Value) -> Result<VideoPipelineConfig, String> {
        let mut config = VideoPipelineConfig::default();
        if let Some(list) = spec["detections"].as_array() {
            let mut events = vec![];
            for d in list {
                let mut event = VideoDetectionEvent::new(field(d, "kind")?);
                event.frame_sequence = field(d, "frame_sequence")?;
                event.labels = optional(d, "labels")?.unwrap_or_default();
                event.confidence = optional(d, "confidence")?.unwrap_or_default();
                event.metadata = optional(d, "metadata")?.unwrap_or_default();
                events.push(event);
            }
            config.filters.push(Arc::new(Detections(events)));
        }
        if let Some(frames) = optional(spec, "object_frames")? {
            config.filters.push(Arc::new(Objects {
                frames,
                previous: Mutex::default(),
            }));
        }
        for t in &self.transforms {
            config.transforms.push(Arc::<Stage>::clone(t));
        }
        for f in &self.filters {
            config.filters.push(Arc::<Stage>::clone(f));
        }
        if let Some(r) = &self.recorder {
            config.recorder = Some(Arc::<Recorder>::clone(r));
            config.recording_config = Some(VideoRecordingConfig::default());
        }
        Ok(config)
    }
    pub(super) fn read(&self) -> Value {
        let mut result = json!({"transforms":{},"filters":{},"analysed":[],"recorded":{},"forwarded":{},"keyframe_requests":{}});
        for (key, list) in [("transforms", &self.transforms), ("filters", &self.filters)] {
            for s in list {
                result[key][&s.name] = json!(*lock(&s.handed));
            }
        }
        if let Some(r) = &self.recorder {
            result["recorded"] = json!(*lock(&r.frames));
        }
        if let Some(v) = &self.vision {
            result["analysed"] = json!(*lock(&v.calls));
        }
        result
    }
}
