//! Read a paired microphone capture through the public voice channel.
use super::*;
use roomkit::voice::pipeline::{AgcProvider, PipelineDebugTaps};
use std::{fs, path::Path};

#[derive(Debug)]
struct AddOne;
impl AgcProvider for AddOne {
    fn name(&self) -> &'static str {
        "add_one"
    }
    fn process(&self, frame: &AudioFrame, _: &str) -> Result<AudioFrame, ChannelError> {
        let mut out = frame.clone();
        out.data = frame
            .data
            .as_chunks::<2>()
            .0
            .iter()
            .flat_map(|s| i16::from_le_bytes(*s).saturating_add(1).to_le_bytes())
            .collect::<Vec<_>>()
            .into();
        Ok(out)
    }
}

#[tokio::test]
async fn one_capture_records_the_input_gain_and_denoising_stages() -> Result<(), ChannelError> {
    let dir = std::env::temp_dir().join(format!("roomkit-mic-wav-{}", std::process::id()));
    fs::create_dir(&dir)?;
    let result = capture(&dir).await;
    fs::remove_dir_all(dir)?;
    result
}

async fn capture(dir: &Path) -> Result<(), ChannelError> {
    let debug_taps = PipelineDebugTaps {
        output_dir: dir.to_str().unwrap().into(),
        stages: vec!["raw".into(), "post_agc".into(), "post_denoiser".into()],
        ..Default::default()
    };
    let raw = dir.join("one_01_raw.wav");
    let gained = dir.join("one_03_post_agc.wav");
    let filtered = dir.join("one_04_post_denoiser.wav");
    let input = [0i16, 1, 2].map(|s| s.to_le_bytes().to_vec()).to_vec();
    let config = AudioPipelineConfig {
        debug_taps: Some(debug_taps.clone()),
        agc: Some(Arc::new(AddOne)),
        denoiser: Some(Arc::new(Filter::default())),
        ..Default::default()
    };
    let stt = Arc::new(Recorder {
        streaming: true,
        ..Default::default()
    });
    replay_input(Arc::<Recorder>::clone(&stt), Some(config), input.clone()).await?;
    let raw_bytes = fs::read(raw)?;
    let after_gain = fs::read(gained)?;
    let after = fs::read(filtered)?;
    assert_eq!(raw_bytes.get(..44), after.get(..44));
    assert_eq!(raw_bytes.get(..12), Some(b"RIFF\x2a\0\0\0WAVE".as_slice()));
    assert_eq!(
        raw_bytes.get(22..28),
        Some(b"\x01\0\x80\x3e\0\0".as_slice())
    );
    assert_eq!(
        raw_bytes.get(34..44),
        Some(b"\x10\0data\x06\0\0\0".as_slice())
    );
    assert_eq!(raw_bytes.get(44..), Some(input.concat().as_slice()));
    let gain_pcm = [1i16, 2, 3].map(i16::to_le_bytes).concat();
    assert_eq!(after_gain.get(44..), Some(gain_pcm.as_slice()));
    assert_eq!(after_gain.get(..44), raw_bytes.get(..44));
    let expected = [600i16, 2, 3].map(i16::to_le_bytes).concat();
    assert_eq!(after.get(44..), Some(expected.as_slice()));
    assert_eq!(*stt.streams.lock().unwrap(), [expected]);
    assert_eq!(fs::read_dir(dir)?.count(), 3);
    // Closing the first session released the handles. Diagnostic failures on
    // an occupied path must preserve the old recording and keep STT running.
    let again = Arc::new(Recorder {
        streaming: true,
        ..Default::default()
    });
    let config = AudioPipelineConfig {
        debug_taps: Some(debug_taps),
        ..Default::default()
    };
    let replacement = vec![vec![7, 0]];
    replay_input(
        Arc::<Recorder>::clone(&again),
        Some(config),
        replacement.clone(),
    )
    .await?;
    assert_eq!(*again.streams.lock().unwrap(), replacement);
    assert_eq!(fs::read(dir.join("one_01_raw.wav"))?, raw_bytes);
    Ok(())
}

#[test]
fn refuses_parent_paths_before_capture() -> Result<(), ChannelError> {
    let taps = PipelineDebugTaps {
        output_dir: "out/../elsewhere".into(),
        ..Default::default()
    };
    let channel = VoiceChannel::<roomkit::InMemoryStore>::new(
        ChannelId::new("phone")?,
        VoiceChannelOptions {
            pipeline: Some(AudioPipelineConfig {
                debug_taps: Some(taps),
                ..Default::default()
            }),
            ..Default::default()
        },
    );
    assert!(channel.is_err_and(|e| e.to_string().contains("must not contain '..'")));
    Ok(())
}
