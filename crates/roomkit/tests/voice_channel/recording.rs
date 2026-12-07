//! Public session recording, including playback cancelled after handoff.
use super::*;
use roomkit::voice::{
    AudioFrame, AudioPostProcessor,
    pipeline::{
        AudioPipelineConfig, AudioRecorder, RecordingConfig, RecordingHandle, RecordingMode,
        RecordingResult,
    },
};

#[derive(Debug, Default)]
struct Trace {
    calls: Mutex<Vec<String>>,
    outbound: Mutex<Vec<AudioFrame>>,
}
impl AudioRecorder for Trace {
    fn name(&self) -> &'static str {
        "trace"
    }
    fn start(
        &self,
        session: &VoiceSession,
        _: &RecordingConfig,
    ) -> Result<RecordingHandle, ChannelError> {
        self.calls.lock().unwrap().push("start".into());
        Ok(RecordingHandle::new("rec-1".into(), session.id.clone()))
    }
    fn tap_inbound(&self, _: &RecordingHandle, _: &AudioFrame) -> Result<(), ChannelError> {
        self.calls.lock().unwrap().push("tap_inbound".into());
        Ok(())
    }
    fn tap_outbound(&self, _: &RecordingHandle, frame: &AudioFrame) -> Result<(), ChannelError> {
        self.calls.lock().unwrap().push("tap_outbound".into());
        self.outbound.lock().unwrap().push(frame.clone());
        Ok(())
    }
    fn stop(&self, handle: &RecordingHandle) -> Result<RecordingResult, ChannelError> {
        self.calls.lock().unwrap().push("stop".into());
        Ok(RecordingResult::new(handle.id.clone()))
    }
}
#[derive(Debug)]
struct Post(Vec<u8>);
impl AudioPostProcessor for Post {
    fn name(&self) -> &'static str {
        "post"
    }
    fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        let mut out = frame.clone();
        out.data = self.0.clone().into();
        out.metadata.insert("origin".into(), "post".into());
        Ok(out)
    }
}
fn config(trace: &Arc<Trace>, mode: RecordingMode) -> AudioPipelineConfig {
    AudioPipelineConfig {
        recorder: Some(Arc::<Trace>::clone(trace)),
        recording_config: Some(RecordingConfig {
            mode,
            ..Default::default()
        }),
        ..Default::default()
    }
}
#[tokio::test]
async fn the_recorder_retains_postprocessor_metadata_on_interrupt() -> Result<(), ChannelError> {
    let trace = Arc::new(Trace::default());
    let mut pipeline = config(&trace, RecordingMode::Both);
    pipeline.postprocessors.push(Arc::new(Post(vec![1, 2])));
    let call = open_with_pipeline(vec![partial("wait")], true, Some(pipeline)).await?;
    let say = call.voice.say(&call.session, "Hello.", None);
    tokio::pin!(say);
    tokio::select! {
        result = &mut say => panic!("playback returned before the gate: {result:?}"),
        () = call.speaker.started.notified() => {}
    }
    call.input
        .feed_audio(AudioChunk::new(vec![0, 0].into()))
        .await?;
    tokio::time::timeout(Duration::from_secs(2), say).await??;
    {
        let frames = trace.outbound.lock().unwrap();
        assert_eq!(frames.len(), 1);
        assert_eq!(frames[0].metadata["origin"], "post");
        assert_eq!(frames[0].data.as_ref(), [1, 2]);
    }
    call.kit.close().await?;
    assert_eq!(
        *trace.calls.lock().unwrap(),
        ["start", "tap_outbound", "tap_inbound", "stop"]
    );
    Ok(())
}
