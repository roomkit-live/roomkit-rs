//! Drive session observers and the lane return path through the same capture stages.
pub(super) mod detectors;
mod speech;
use super::{ChannelError, STANDARD, VoiceSession, VoiceSessionOptions, field, lock, optional};
use base64::Engine;
use roomkit::{
    model::{ChannelId, ParticipantId, RoomId},
    voice::{
        AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineOptions,
        pipeline::{AudioPipelineConfig, DenoiserProvider},
    },
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};

#[derive(Debug)]
struct Denoiser(Option<bytes::Bytes>);

impl DenoiserProvider for Denoiser {
    fn name(&self) -> &'static str {
        "denoiser"
    }

    fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        let mut frame = frame.clone();
        if let Some(output) = &self.0 {
            frame.data = output.clone();
        }
        Ok(frame)
    }
}

fn frame_record(frame: &AudioFrame) -> Value {
    json!({"data":STANDARD.encode(&frame.data), "timestamp_ms":frame.timestamp_ms,
        "sample_rate":frame.sample_rate, "channels":frame.channels,
        "sample_width":frame.sample_width, "metadata":frame.metadata})
}

pub(super) async fn process(spec: &Value) -> Result<Value, ChannelError> {
    use std::{thread, time::Duration};
    use tokio::{runtime::Handle, sync::mpsc, time::timeout};
    let pipeline = Arc::new(configure(spec)?);
    let inputs: Vec<Value> = field(spec, "inputs")?;
    let worker = optional::<bool>(spec, "worker")?.unwrap_or(false);
    let speech = spec
        .get("vad")
        .or_else(|| spec.get("speakers"))
        .map(|_| speech::observe(&pipeline, worker));
    let home = Handle::current().id();
    let capture = Arc::new(Mutex::new(None));
    let source = Arc::clone(&capture);
    let (tx, mut rx) = mpsc::unbounded_channel();
    if let Some(id) = optional::<String>(spec, "reopen_on_first_callback")? {
        reopen_once(&pipeline, id, tx.clone());
    }
    let (finished, worker_finished) = std::sync::mpsc::channel();
    let completion = Mutex::new(Some(worker_finished));
    pipeline.on_processed_frame(move |session, frame| {
        let mut row = json!({"session":session.id,"frame":frame_record(frame)});
        if worker {
            if let Some(done) = lock(&completion).take() {
                row["worker_finished_while_callback_waited"] =
                    json!(done.recv_timeout(Duration::from_secs(3)).is_ok());
            }
            row["on_session_runtime"] = json!(Handle::try_current().is_ok_and(|h| h.id() == home));
            row["on_capture_thread"] = json!(Some(thread::current().id()) == *lock(&source));
        }
        drop(tx.send(row));
    });
    let expected = inputs
        .iter()
        .filter(|item| item.get("session").is_some())
        .count();
    let p = Arc::clone(&pipeline);
    let submit = move || {
        *lock(&capture) = Some(thread::current().id());
        let result = submit_frames(&p, inputs, worker);
        let _ = finished.send(());
        result
    };
    let returned = if worker {
        tokio::task::spawn_blocking(submit).await??
    } else {
        submit()?
    };
    let mut callbacks = Vec::new();
    if worker {
        for _ in 0..expected {
            callbacks.push(
                timeout(Duration::from_secs(3), rx.recv())
                    .await?
                    .ok_or("capture closed early")?,
            );
        }
    }
    while let Ok(row) = rx.try_recv() {
        callbacks.push(row);
    }
    pipeline.close();
    let mut result = json!({"callbacks":callbacks,"returned":returned});
    if let Some(rows) = speech {
        result["speech"] = json!(*lock(&rows));
    }
    Ok(result)
}

fn configure(spec: &Value) -> Result<AudioPipeline, ChannelError> {
    let mut config = AudioPipelineConfig::default();
    if let Some(denoiser) = spec.get("denoiser") {
        let output = optional::<String>(denoiser, "output")?
            .map(|value| STANDARD.decode(value))
            .transpose()?
            .map(Into::into);
        config.denoiser = Some(Arc::new(Denoiser(output)));
    }
    if let Some(steps) = spec.get("vad") {
        config.vad = Some(Arc::new(detectors::Detector::from_steps(
            steps.as_array().ok_or("vad must be an array")?,
        )?));
    }
    if let Some(steps) = spec.get("speakers") {
        config.diarization = Some(Arc::new(detectors::Detector::from_speakers(
            steps.as_array().ok_or("speakers must be an array")?,
        )?));
    }
    AudioPipeline::new(config, AudioPipelineOptions::default())
}

fn reopen_once(
    pipeline: &Arc<AudioPipeline>,
    id: String,
    errors: tokio::sync::mpsc::UnboundedSender<Value>,
) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let weak = Arc::downgrade(pipeline);
    let reopened = AtomicBool::new(false);
    pipeline.on_processed_frame(move |session, _| {
        if session.id == id
            && !reopened.swap(true, Ordering::SeqCst)
            && let Some(p) = weak.upgrade()
        {
            p.on_session_ended(session);
            if let Err(error) = p.on_session_active(session) {
                drop(errors.send(json!({"reopen_error":error.to_string()})));
            }
        }
    });
}

fn submit_frames(
    pipeline: &AudioPipeline,
    inputs: Vec<Value>,
    worker: bool,
) -> Result<Vec<Value>, ChannelError> {
    let mut returned = Vec::new();
    for item in inputs {
        let frame = AudioFrame::new(
            STANDARD.decode(field::<String>(&item, "data")?)?.into(),
            AudioFrameOptions {
                timestamp_ms: optional(&item, "timestamp_ms")?,
                ..Default::default()
            },
        )?;
        if let Some(id) = optional::<String>(&item, "session")? {
            let session = VoiceSession::new(
                id.clone(),
                RoomId::new("room")?,
                ParticipantId::new(id)?,
                ChannelId::new("voice")?,
                VoiceSessionOptions::default(),
            );
            if worker {
                pipeline.process_inbound_from_worker(&Arc::new(session), &frame)?;
            } else {
                pipeline.process_inbound(&session, &frame)?;
            }
        } else {
            let lane: String = field(&item, "stream")?;
            let result = pipeline.process_inbound_stream(&lane, &frame)?;
            returned.push(json!({
                "stream":lane,
                "frame":frame_record(&result.frame),
                "vad_event":result.vad_event.as_ref().map(speech::event_record),
            }));
        }
    }
    Ok(returned)
}
