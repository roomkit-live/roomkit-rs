//! Observe an application-owned recording through the public pipeline.
use super::{ChannelError, Mutex, Recorder, Value, field, json, lock, optional};
use roomkit::voice::{
    AudioFrame, AudioFrameOptions, AudioPipeline, AudioPipelineOptions, VoiceSession,
    VoiceSessionOptions, pipeline::AudioPipelineConfig,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::Notify;

#[derive(Default)]
struct Trace {
    events: Vec<&'static str>,
    recordings: Vec<(String, Vec<String>)>,
    original: Vec<bool>,
}

pub(super) async fn run(spec: &Value) -> Result<Value, ChannelError> {
    let session = Arc::new(VoiceSession::new(
        "caller".into(),
        "room".parse()?,
        "alice".parse()?,
        "voice".parse()?,
        VoiceSessionOptions::default(),
    ));
    let recorder = Arc::new(Recorder {
        with_artifact: true,
        ..Default::default()
    });
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            recorder: Some(Arc::<Recorder>::clone(&recorder)),
            recording_config: Some(roomkit::voice::RecordingConfig::default()),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )?;
    let held = optional::<bool>(spec, "hold_start")?.unwrap_or(false);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let reported = Arc::new(Notify::new());
    let trace = Arc::new(Mutex::new(Trace::default()));
    observe(
        &pipeline,
        &session,
        &trace,
        held.then_some((&entered, &release)),
        &reported,
    );
    let frame = AudioFrame::new(vec![5, 0].into(), AudioFrameOptions::default())?;
    let calls = |name: &str| {
        lock(&recorder.rows)
            .iter()
            .filter(|row| row["call"] == name)
            .count()
    };
    let mut finalized_before_release = false;
    for action in field::<Vec<String>>(spec, "actions")? {
        match action.as_str() {
            "activate" => {
                pipeline.on_session_active(&session)?;
                if held {
                    tokio::time::timeout(Duration::from_secs(2), entered.notified()).await?;
                }
            }
            "audio" => {
                pipeline.process_inbound(&session, &frame)?;
                pipeline.process_outbound(&session, &frame)?;
            }
            "end" => pipeline.on_session_ended(&session),
            "reset" => pipeline.reset(),
            "close" => pipeline.close(),
            "accept" => {
                finalized_before_release = calls("stop") == 1;
                release.notify_one();
            }
            _ => return Err(format!("unknown recording action {action:?}").into()),
        }
    }
    tokio::time::timeout(Duration::from_secs(2), reported.notified()).await?;
    let trace = lock(&trace);
    Ok(
        json!({"notices":trace.events,"original_session":trace.original.iter().all(|s| *s),
        "matching_handle":trace.recordings.len()==2 && trace.recordings[0]==trace.recordings[1],
        "inbound_frames":calls("tap_inbound"),"outbound_frames":calls("tap_outbound"),
        "finalized_before_release":finalized_before_release}),
    )
}

fn observe(
    pipeline: &AudioPipeline,
    session: &Arc<VoiceSession>,
    trace: &Arc<Mutex<Trace>>,
    hold: Option<(&Arc<Notify>, &Arc<Notify>)>,
    reported: &Arc<Notify>,
) {
    let start = Arc::clone(trace);
    let original = Arc::clone(session);
    let gates = hold.map(|(entered, release)| (Arc::clone(entered), Arc::clone(release)));
    pipeline.on_recording_started(move |s, handle| {
        let start = Arc::clone(&start);
        let same = Arc::ptr_eq(&original, &s);
        let observe = move || {
            let mut trace = lock(&start);
            trace.events.push("started");
            trace.recordings.push((handle.id, vec![handle.path]));
            trace.original.push(same);
        };
        if let Some((waiting, gate)) = &gates {
            let gate = Arc::clone(gate);
            let waiting = Arc::clone(waiting);
            return Some(Box::pin(async move {
                waiting.notify_one();
                gate.notified().await;
                observe();
                Ok(())
            }));
        }
        observe();
        None
    });
    let stop = Arc::clone(trace);
    let original = Arc::clone(session);
    let done = Arc::clone(reported);
    pipeline.on_recording_stopped(move |s, result| {
        let mut trace = lock(&stop);
        trace.events.push("stopped");
        trace.recordings.push((result.id, result.urls));
        trace.original.push(Arc::ptr_eq(&original, &s));
        done.notify_one();
        None
    });
}
