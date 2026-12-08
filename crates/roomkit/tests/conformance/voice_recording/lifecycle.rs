//! Observe the public pipeline's echo provider while independent sources start and stop.
use super::{Arc, ChannelError, Mutex, Value, field, json, lock};
use roomkit::voice::{
    AecProvider, AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineOptions,
    VoiceCapability, pipeline::AudioPipelineConfig,
};

#[derive(Debug)]
struct Echo {
    local: bool,
    changes: Mutex<Vec<Value>>,
    frames: Mutex<Vec<Value>>,
}

impl AecProvider for Echo {
    fn name(&self) -> &'static str {
        "echo"
    }
    fn supports_stream_activity(&self) -> bool {
        self.local
    }
    fn set_stream_active(&self, key: &str, active: bool) {
        lock(&self.changes).push(json!({"stream":key, "active":active}));
    }
    fn set_active(&self, active: bool) {
        lock(&self.changes).push(json!({"stream":null, "active":active}));
    }
    fn process(&self, frame: AudioFrame, key: &str) -> AudioFrame {
        lock(&self.frames).push(json!({"stream":key,"call":"capture"}));
        frame
    }
    fn feed_reference(&self, _: &AudioFrame, key: &str) {
        lock(&self.frames).push(json!({"stream":key,"call":"reference"}));
    }
    fn reset(&self, key: &str) {
        lock(&self.frames).push(json!({"stream":key,"call":"reset"}));
    }
}

pub(super) fn run(spec: &Value) -> Result<Value, ChannelError> {
    let provider: String = field(spec, "provider")?;
    let echo = Arc::new(Echo {
        local: provider != "global",
        changes: Mutex::default(),
        frames: Mutex::default(),
    });
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            aec: Some(Arc::<Echo>::clone(&echo)),
            ..Default::default()
        },
        AudioPipelineOptions {
            backend_capabilities: if provider == "native" {
                VoiceCapability::NATIVE_AEC
            } else {
                VoiceCapability::NONE
            },
            ..Default::default()
        },
    )?;
    let frame = AudioFrame::new(vec![0, 0].into(), AudioFrameOptions::default())?;
    for (index, action) in field::<Vec<Value>>(spec, "actions")?.iter().enumerate() {
        let before = lock(&echo.changes).len();
        let key: String = field(action, "stream")?;
        let event: String = field(action, "event")?;
        match event.as_str() {
            "start" | "stop" => {
                pipeline.set_aec_active(&key, event == "start", action["source"].as_str());
            }
            "release" => pipeline.release_stream(&key),
            "reference" => pipeline.feed_aec_reference(&frame, &key),
            "input" => {
                pipeline.process_inbound_stream(&key, &frame)?;
            }
            other => return Err(format!("unknown echo lifecycle event {other}").into()),
        }
        for change in &mut lock(&echo.changes)[before..] {
            change["action"] = (index + 1).into();
        }
    }
    let trace = if spec["include_frames"] == true {
        &echo.frames
    } else {
        &echo.changes
    };
    let observed = lock(trace).clone();
    pipeline.close();
    Ok(json!({"observed":observed}))
}
