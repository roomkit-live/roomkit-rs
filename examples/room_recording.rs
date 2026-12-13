//! Record two tracks in memory (RFC §12.11).
//! Run with --pcm to read one mono 16 kHz s16le track from stdin and
//! send its recording to stdout as a WAV, for example to a local transcriber.
#[path = "room_recording/memory.rs"]
mod memory;

use roomkit::{
    AddRoomRecordingTrackOptions, ChannelError, CreateRoomOptions, StopRoomRecordingOptions,
    recorder::{FeedOptions, MediaRecordingConfig, RecordingTrack, RoomRecorderBinding},
};
use std::{process::ExitCode, sync::Arc};

#[tokio::main]
async fn main() -> Result<ExitCode, ChannelError> {
    let pcm = std::env::args_os().nth(1).is_some_and(|arg| arg == "--pcm");
    let inputs = if pcm {
        vec![("microphone", memory::read_pcm()?)]
    } else {
        vec![
            ("alice", 500_i16.to_le_bytes().repeat(320)),
            ("bob", (-300_i16).to_le_bytes().repeat(160)),
        ]
    };

    let kit = shared::kit();
    let recorder = Arc::new(memory::Recorder::default());
    let room = kit
        .create_room(CreateRoomOptions {
            recorders: vec![RoomRecorderBinding::new(
                Arc::<memory::Recorder>::clone(&recorder),
                MediaRecordingConfig::default(),
            )],
            ..Default::default()
        })
        .await?;

    // A transport can publish tracks directly. Voice channels handle this on join.
    for (participant, samples) in &inputs {
        let track = RecordingTrack {
            id: format!("audio:{participant}"),
            kind: "audio".into(),
            channel_id: "phone".into(),
            participant_id: Some((*participant).into()),
            sample_rate: Some(16_000),
            channels: Some(1),
            codec: "pcm_s16le".into(),
            ..Default::default()
        };
        let feed = kit
            .add_room_recording_track(&room.id, track, AddRoomRecordingTrackOptions::default())
            .await?
            .ok_or("no recorder")?;
        for block in samples.chunks(640) {
            feed.feed(block, FeedOptions::default())?;
        }
        feed.close();
    }
    let results = kit
        .stop_room_recording(&room.id, StopRoomRecordingOptions::default())
        .await?;
    kit.close().await?;
    let [result] = results.as_slice() else {
        return Err("expected one result".into());
    };
    if pcm {
        memory::send_wav(&recorder.bytes("audio:microphone")?)?;
        return Ok(ExitCode::SUCCESS);
    }
    let mut checks = shared::Checks::default();
    checks.expect("both participants have a track", result.tracks.len() == 2);
    for (participant, samples) in inputs {
        checks.expect(
            &format!("{participant}'s track contains only their samples"),
            recorder.bytes(&format!("audio:{participant}"))? == samples,
        );
    }
    Ok(checks.finish())
}
