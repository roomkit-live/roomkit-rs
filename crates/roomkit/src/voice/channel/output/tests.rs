//! Outbound stream isolation, cancellation and end markers.
use super::*;
use crate::voice::AudioFrame;
use std::sync::Mutex;

#[derive(Debug, Default)]
struct Broken(Mutex<Vec<String>>);
impl AudioPostProcessor for Broken {
    fn name(&self) -> &'static str {
        "broken"
    }
    fn process(&self, _: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        Err("fault".into())
    }
    fn reset(&self, key: &str) {
        super::super::lock(&self.0).push(key.into());
    }
    fn close(&self) {
        super::super::lock(&self.0).push("closed".into());
    }
}
#[tokio::test]
async fn the_empty_final_marker_keeps_the_processed_format() {
    #[derive(Debug)]
    struct DoubleRate;
    impl AudioPostProcessor for DoubleRate {
        fn name(&self) -> &'static str {
            "rate"
        }
        fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
            Ok(AudioFrame {
                sample_rate: frame.sample_rate * 2,
                ..frame.clone()
            })
        }
    }
    let chain = Output::new(&[Arc::new(DoubleRate)]).unwrap();
    let source = chain.open("listener").unwrap();
    let data = AudioChunk::new(vec![1, 0].into());
    let end = AudioChunk {
        is_final: true,
        ..AudioChunk::new(bytes::Bytes::new())
    };
    let chunks = processed(
        Some(&source),
        None,
        None,
        stream::iter([Ok(data), Ok(end)]).boxed(),
    )
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].sample_rate, 32000);
    assert_eq!(chunks[1].sample_rate, 32000);
    assert!(chunks[1].is_final && chunks[1].data.is_empty());
}
#[derive(Debug, Default)]
struct Count(std::sync::atomic::AtomicUsize);
impl AudioPostProcessor for Count {
    fn name(&self) -> &'static str {
        "count"
    }
    fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(frame.clone())
    }
}

#[test]
fn a_cancelled_playback_does_not_process_its_queued_pcm() {
    use futures_util::FutureExt;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .build()
        .unwrap();
    runtime.block_on(async {
        let (release, gate) = std::sync::mpsc::channel();
        let (started, ready) = tokio::sync::oneshot::channel();
        let held = tokio::task::spawn_blocking(move || {
            started.send(()).unwrap();
            gate.recv().unwrap();
        });
        ready.await.unwrap();
        let calls = Arc::new(Count::default());
        let chain = Output::new(&[Arc::<Count>::clone(&calls)]).unwrap();
        let lease = chain.open("speaker").unwrap();
        let blocks =
            || stream::iter([Ok(AudioChunk::new(bytes::Bytes::from_static(&[1, 0])))]).boxed();
        let dir = std::env::temp_dir().join(format!("roomkit-cut-wav-{}", uuid::Uuid::new_v4()));
        let taps = crate::voice::pipeline::PipelineDebugTaps {
            output_dir: dir.to_str().unwrap().into(),
            stages: vec!["outbound_raw".into(), "outbound_final".into()],
            ..Default::default()
        }
        .channel_session("caller", false, false)
        .unwrap();
        let mut old = processed(Some(&lease), None, Some(&taps), blocks());
        assert!(old.next().now_or_never().is_none());
        drop(old);
        release.send(()).unwrap();
        held.await.unwrap();
        let mut fresh = processed(Some(&lease), None, Some(&taps), blocks());
        assert!(fresh.try_next().await.unwrap().is_some());
        assert_eq!(calls.0.load(Ordering::SeqCst), 1);
        drop(fresh);
        drop(taps);
        for stage in ["06_outbound_raw", "07_outbound_final"] {
            let file = std::fs::read(dir.join(format!("caller_{stage}.wav"))).unwrap();
            assert_eq!(&file[44..], &[1, 0]);
        }
        std::fs::remove_dir_all(dir).unwrap();
    });
}
#[test]
fn an_ended_generation_cannot_recreate_stream_state() {
    let broken = Arc::new(Broken::default());
    let chain = Output::new(&[Arc::<Broken>::clone(&broken)]).unwrap();
    let a = chain.open("a").unwrap();
    let b = chain.open("b").unwrap();
    let chunk = AudioChunk::new(vec![2, 1].into());
    assert_eq!(
        chunk,
        a.process(chunk.clone(), &AtomicBool::default(), None, None)
            .unwrap()
            .0
    );
    a.finish();
    let fresh = chain.open("a").unwrap();
    assert!(
        a.process(chunk.clone(), &AtomicBool::default(), None, None)
            .is_err()
    );
    assert_eq!(
        chunk,
        fresh
            .process(chunk.clone(), &AtomicBool::default(), None, None)
            .unwrap()
            .0
    );
    assert_eq!(
        chunk,
        b.process(chunk.clone(), &AtomicBool::default(), None, None)
            .unwrap()
            .0
    );
    b.finish();
    chain.close_streams();
    assert!(
        fresh
            .process(chunk, &AtomicBool::default(), None, None)
            .is_err()
    );
    assert!(chain.open("b").is_err());
    drop((a, b, fresh));
    assert_eq!(
        *super::super::lock(&broken.0),
        ["a", "b", "a", "a", "b", "a", "closed"]
    );
}

#[test]
fn direct_utterances_share_only_their_own_session_state() {
    use crate::model::{ChannelId, ParticipantId, RoomId};
    use crate::voice::VoiceSessionOptions;
    let session = || {
        VoiceSession::new(
            "listener".into(),
            RoomId::new("room").unwrap(),
            ParticipantId::new("speaker").unwrap(),
            ChannelId::new("phone").unwrap(),
            VoiceSessionOptions::default(),
        )
    };
    let first = session();
    let other = session();
    let stage = Arc::new(Broken::default());
    let chain = Output::new(&[Arc::<Broken>::clone(&stage)]).unwrap();
    drop(chain.for_session(&first).unwrap());
    let live = chain.for_session(&first).unwrap();
    assert!(chain.for_session(&other).is_err());
    assert_eq!(*super::super::lock(&stage.0), ["listener"]);
    first.set_state(VoiceSessionState::Ended).unwrap();
    let next = chain.for_session(&other).unwrap();
    assert!(
        live.process(
            AudioChunk::new(vec![0, 0].into()),
            &AtomicBool::default(),
            None,
            None
        )
        .is_err()
    );
    assert_eq!(
        *super::super::lock(&stage.0),
        ["listener", "listener", "listener"]
    );
    next.finish();
}

#[derive(Default, Debug)]
struct ReferenceLog(Mutex<Vec<String>>);

impl crate::voice::AecProvider for ReferenceLog {
    fn name(&self) -> &'static str {
        "logged"
    }
    fn process(&self, frame: AudioFrame, _stream: &str) -> AudioFrame {
        frame
    }
    fn feed_reference(&self, _frame: &AudioFrame, stream: &str) {
        self.0.lock().unwrap().push(format!("reference {stream}"));
    }
    fn supports_stream_activity(&self) -> bool {
        true
    }
    fn set_stream_active(&self, stream: &str, active: bool) {
        self.0
            .lock()
            .unwrap()
            .push(format!("active {stream} {active}"));
    }
    fn reset(&self, stream: &str) {
        self.0.lock().unwrap().push(format!("reset {stream}"));
    }
}

#[tokio::test]
async fn ending_a_stream_or_closing_a_channel_leaves_the_executor_free() {
    use std::time::Duration;
    #[derive(Debug)]
    struct Gate {
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Mutex<std::sync::mpsc::Receiver<()>>,
    }
    impl AudioPostProcessor for Gate {
        fn name(&self) -> &'static str {
            "gate"
        }
        fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
            super::super::lock(&self.entered)
                .take()
                .unwrap()
                .send(())
                .unwrap();
            super::super::lock(&self.release)
                .recv_timeout(Duration::from_secs(2))
                .expect("the executor must be able to release the DSP");
            Ok(frame.clone())
        }
    }
    for close_channel in [false, true] {
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, gate) = std::sync::mpsc::channel();
        let log = Arc::new(ReferenceLog::default());
        let config = AudioPipelineConfig {
            aec: Some(Arc::<ReferenceLog>::clone(&log)),
            postprocessors: vec![Arc::new(Gate {
                entered: Mutex::new(Some(entered)),
                release: Mutex::new(gate),
            })],
            ..Default::default()
        };
        let echo = EchoRouting::configured(&config, crate::voice::VoiceCapability::NONE, false);
        let chain = Output::with_echo(&config, echo).unwrap();
        let stream = chain.open("listener").unwrap();
        let active = Arc::clone(&stream);
        let processing = tokio::task::spawn_blocking(move || {
            active.process(
                AudioChunk::new(vec![1, 0].into()),
                &AtomicBool::default(),
                None,
                None,
            )
        });
        started.await.unwrap();
        let frame = AudioFrame::new(
            vec![7, 0].into(),
            crate::voice::AudioFrameOptions::default(),
        )
        .unwrap();
        stream.feed_reference(&frame, true);
        assert_eq!(
            log.0.lock().unwrap().as_slice(),
            &["reset listener", "reference listener"]
        );
        let unlock = tokio::spawn(async move { release.send(()).unwrap() });
        if close_channel {
            chain.close().await;
        } else {
            stream.finish();
        }
        unlock.await.unwrap();
        let result = processing.await.unwrap();
        if !close_channel {
            assert!(result.is_err());
            assert!(chain.open("listener").is_ok());
        }
    }
}

#[tokio::test]
async fn intermediate_32_bit_audio_reaches_the_pcm16_transport() {
    use crate::voice::pipeline::{AudioPipelineContract, SincResamplerProvider};
    #[derive(Debug)]
    struct FullScale;
    impl AudioPostProcessor for FullScale {
        fn name(&self) -> &'static str {
            "full_scale"
        }
        fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
            Ok(AudioFrame {
                data: i32::MAX.to_le_bytes().to_vec().into(),
                sample_width: 4,
                ..frame.clone()
            })
        }
    }
    for (configured, expected) in [(true, i16::MAX), (false, 0)] {
        let chain = Output::configured(&AudioPipelineConfig {
            contract: configured.then(AudioPipelineContract::default),
            resampler: configured.then(|| -> Arc<dyn ResamplerProvider> {
                Arc::new(SincResamplerProvider::default())
            }),
            postprocessors: vec![Arc::new(FullScale)],
            ..Default::default()
        })
        .unwrap();
        let lease = chain.open("speaker").unwrap();
        let chunks = stream::iter([Ok(AudioChunk::new(vec![0, 0].into()))]).boxed();
        let output = processed(Some(&lease), None, None, chunks)
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(output[0].format, "pcm_s16le");
        assert_eq!(output[0].data.as_ref(), expected.to_le_bytes());
    }
}

#[tokio::test]
async fn an_interrupted_reply_cannot_leak_filter_history_into_the_next_reply() {
    use crate::voice::pipeline::{AudioPipelineContract, SincResamplerProvider};
    let chain = Output::configured(&AudioPipelineConfig {
        contract: Some(AudioPipelineContract {
            transport_outbound_format: AudioFormat {
                sample_rate: 8_000,
                ..Default::default()
            },
            ..Default::default()
        }),
        resampler: Some(Arc::new(SincResamplerProvider::default())),
        ..Default::default()
    })
    .unwrap();
    let lease = chain.open("phone").unwrap();
    let block = |value: i16| AudioChunk::new(value.to_le_bytes().repeat(320).into());
    let loud = stream::iter([Ok(block(i16::MAX)), Ok(block(i16::MAX))]).boxed();
    let mut old = processed(Some(&lease), None, None, loud);
    assert!(
        old.try_next()
            .await
            .unwrap()
            .unwrap()
            .data
            .iter()
            .any(|&byte| byte != 0)
    );
    let silent = stream::iter([Ok(block(0)), Ok(block(0))]).boxed();
    let mut next = processed(Some(&lease), None, None, silent);
    let opening = next.try_next().await.unwrap().unwrap();
    drop(old);
    let rest = next.try_next().await.unwrap().unwrap();
    for chunk in [opening, rest] {
        assert_eq!(chunk.sample_rate, 8_000);
        assert_eq!(chunk.data.len(), 320);
        assert!(chunk.data.iter().all(|&byte| byte == 0));
    }
}

#[tokio::test]
async fn a_conversion_rejected_by_the_transport_does_not_feed_the_echo_reference() {
    use crate::voice::pipeline::AudioPipelineContract;
    #[derive(Debug)]
    struct WrongWidth;
    impl ResamplerProvider for WrongWidth {
        fn name(&self) -> &'static str {
            "wrong-width"
        }
        fn resample(
            &self,
            frame: &AudioFrame,
            _: u32,
            _: u16,
            _: u16,
            _: &str,
        ) -> Result<AudioFrame, ChannelError> {
            Ok(AudioFrame {
                data: vec![0; 4].into(),
                sample_width: 4,
                ..frame.clone()
            })
        }
    }
    let log = Arc::new(ReferenceLog::default());
    let config = AudioPipelineConfig {
        aec: Some(Arc::<ReferenceLog>::clone(&log)),
        resampler: Some(Arc::new(WrongWidth)),
        contract: Some(AudioPipelineContract::default()),
        ..Default::default()
    };
    let echo = EchoRouting::configured(&config, crate::voice::VoiceCapability::NONE, false);
    let chain = Output::with_echo(&config, echo).unwrap();
    let lease = chain.open("speaker").unwrap();
    let chunks = stream::iter([Ok(AudioChunk::new(vec![10, 0].into()))]).boxed();
    assert!(
        processed(Some(&lease), None, None, chunks)
            .try_next()
            .await
            .is_err()
    );
    assert_eq!(log.0.lock().unwrap().as_slice(), &["reset speaker"]);
}

#[tokio::test(start_paused = true)]
async fn playback_edges_preserve_the_filter_and_ignore_an_older_reply_tail() {
    let log = Arc::new(ReferenceLog::default());
    let config = AudioPipelineConfig {
        aec: Some(Arc::<ReferenceLog>::clone(&log)),
        ..Default::default()
    };
    let echo = EchoRouting::configured(&config, crate::voice::VoiceCapability::NONE, false);
    let chain = Output::with_echo(&config, echo).unwrap();
    let stream = chain.open("listener").unwrap();
    let first = stream.begin_playback().unwrap();
    let mut frame = AudioFrame::new(
        vec![0, 0].into(),
        crate::voice::AudioFrameOptions::default(),
    )
    .unwrap();
    frame.metadata.insert("playback_ended".into(), true.into());
    drop(first);
    tokio::task::yield_now().await;
    let second = stream.begin_playback().unwrap();
    stream.on_played(&frame); // The first reply drained after the second began.
    tokio::time::advance(std::time::Duration::from_millis(501)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        log.0.lock().unwrap().as_slice(),
        [
            "reset listener",
            "active listener true",
            "reference listener"
        ]
    );
    frame.metadata.insert("capture_paused".into(), true.into());
    stream.on_played(&frame);
    assert_eq!(
        log.0.lock().unwrap().last().unwrap(),
        "active listener false"
    );
    drop(second);
    let third = stream.begin_playback().unwrap();
    drop(third);
    tokio::task::yield_now().await;
    tokio::time::advance(std::time::Duration::from_millis(501)).await;
    tokio::task::yield_now().await;
    assert_eq!(
        log.0.lock().unwrap().as_slice(),
        [
            "reset listener",
            "active listener true",
            "reference listener",
            "active listener false",
            "active listener true",
            "active listener false",
        ]
    );
}
