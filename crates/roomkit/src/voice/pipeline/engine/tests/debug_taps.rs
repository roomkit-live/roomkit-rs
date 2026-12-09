use super::*;
use crate::voice::pipeline::PipelineDebugTaps;
use std::{fs, sync::Mutex};

#[test]
fn external_and_automatic_frames_share_writers_until_teardown() -> Result<(), ChannelError> {
    let root = std::env::temp_dir().join(format!("roomkit-taps-{}", uuid::Uuid::new_v4()));
    let pipeline = AudioPipeline::new(
        AudioPipelineConfig {
            debug_taps: Some(PipelineDebugTaps {
                output_dir: root.to_string_lossy().into_owned(),
                stages: vec!["raw".into(), "transport_raw".into()],
                ..Default::default()
            }),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )?;
    for action in ["ended", "release", "reset", "close"] {
        let session = session(action);
        pipeline.on_session_active(&session)?;
        pipeline.debug_tap(action, "raw", &frame(1));
        pipeline.process_inbound_stream(action, &frame(2))?;
        pipeline.on_session_ending(&session);
        let stereo = AudioFrame::new(
            vec![12, 34].into(),
            AudioFrameOptions {
                sample_rate: 48000,
                channels: 2,
                sample_width: 1,
                ..Default::default()
            },
        )?;
        pipeline.debug_tap(action, "transport_raw", &stereo);
        match action {
            "ended" => pipeline.on_session_ended(&session),
            "release" => pipeline.release_stream(action),
            "reset" => pipeline.reset(),
            _ => pipeline.close(),
        }
        pipeline.debug_tap(action, "raw", &frame(3));
        pipeline.debug_tap(action, "transport_raw", &stereo);
        let raw = fs::read(root.join(format!("{action}_01_raw.wav")))?;
        assert_eq!(
            raw[44..],
            [frame(1).data.as_ref(), frame(2).data.as_ref()].concat()
        );
        let mic = fs::read(root.join(format!("{action}_00_transport_raw.wav")))?;
        assert_eq!(mic[22..28], [2, 0, 128, 187, 0, 0]);
        assert_eq!(mic[34..36], [8, 0]);
        assert_eq!(mic[44..], [140, 162]);
    }
    fs::remove_dir_all(root)?;
    Ok(())
}

#[derive(Debug)]
struct EndEachFrame;

impl VadProvider for EndEachFrame {
    fn name(&self) -> &'static str {
        "complete frame"
    }

    fn process(&self, frame: &AudioFrame, _: &str) -> Result<Option<VadEvent>, ChannelError> {
        let mut end = VadEvent::new(VadEventType::SpeechEnd);
        end.audio_bytes = Some(if frame.data.iter().all(|sample| *sample == 0) {
            bytes::Bytes::new()
        } else {
            frame.data.clone()
        });
        Ok(Some(end))
    }
}

fn segment_pipeline(dir: &std::path::Path) -> Result<AudioPipeline, ChannelError> {
    AudioPipeline::new(
        AudioPipelineConfig {
            vad: Some(Arc::new(EndEachFrame)),
            debug_taps: Some(PipelineDebugTaps {
                output_dir: dir.to_string_lossy().into_owned(),
                stages: vec!["post_vad_speech".into()],
                ..Default::default()
            }),
            ..Default::default()
        },
        AudioPipelineOptions::default(),
    )
}

// Python: tests/test_pipeline_debug_taps.py::TestDebugTapSession::test_an_occupied_segment_is_preserved_and_later_speech_is_captured
#[test]
fn a_segment_collision_preserves_the_take_and_the_next_segment() -> Result<(), ChannelError> {
    let root = std::env::temp_dir().join(format!("roomkit-taps-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&root)?;
    let occupied = root.join("call_05_post_vad_speech_001.wav");
    fs::write(&occupied, b"previous take")?;
    let pipeline = segment_pipeline(&root)?;
    let caller = session("call");
    pipeline.on_session_active(&caller)?;
    let stereo = AudioFrame::new(
        vec![12, 34].into(),
        AudioFrameOptions {
            sample_rate: 48000,
            channels: 2,
            sample_width: 1,
            ..Default::default()
        },
    )?;
    pipeline.process_inbound(&caller, &stereo)?;
    pipeline.process_inbound(&caller, &frame(0))?;
    pipeline.process_inbound(&caller, &stereo)?;
    pipeline.on_session_ended(&caller);
    assert_eq!(fs::read(occupied)?, b"previous take");
    assert!(!root.join("call_05_post_vad_speech_002.wav").exists());
    let wav = fs::read(root.join("call_05_post_vad_speech_003.wav"))?;
    assert_eq!(wav[22..28], [2, 0, 128, 187, 0, 0]);
    assert_eq!(wav[34..36], [8, 0]);
    assert_eq!(wav[44..], [140, 162]);
    fs::remove_dir_all(root)?;
    Ok(())
}

#[test]
fn a_segment_is_saved_between_the_vad_and_speech_end_callbacks() -> Result<(), ChannelError> {
    let root = std::env::temp_dir().join(format!("roomkit-taps-{}", uuid::Uuid::new_v4()));
    let pipeline = Arc::new(segment_pipeline(&root)?);
    let seen = Arc::new(Mutex::new(Vec::new()));
    let file = root.join("call_05_post_vad_speech_001.wav");
    let observed = Arc::clone(&seen);
    let at_vad = file.clone();
    let weak = Arc::downgrade(&pipeline);
    pipeline.on_vad_event(move |caller, _| {
        observed.lock().unwrap().push(at_vad.exists());
        if caller.id == "close" {
            weak.upgrade().unwrap().on_session_ended(caller);
        }
    });
    let observed = Arc::clone(&seen);
    pipeline.on_speech_end(move |_, _| observed.lock().unwrap().push(file.exists()));
    for id in ["call", "close"] {
        let caller = session(id);
        pipeline.on_session_active(&caller)?;
        pipeline.process_inbound(&caller, &frame(1))?;
    }
    assert_eq!(*seen.lock().unwrap(), [false, true, true]);
    assert!(!root.join("close_05_post_vad_speech_001.wav").exists());
    pipeline.close();
    fs::remove_dir_all(root)?;
    Ok(())
}
