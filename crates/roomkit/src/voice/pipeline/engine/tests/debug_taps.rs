use super::*;
use crate::voice::pipeline::PipelineDebugTaps;
use std::fs;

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
        assert_eq!(mic[44..], [12, 34]);
    }
    fs::remove_dir_all(root)?;
    Ok(())
}
