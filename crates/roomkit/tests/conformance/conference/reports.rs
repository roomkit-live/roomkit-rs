//! Script the service side of conference media and occupancy.
use super::{
    Arc, Called, Fixture, Run, Scripted, Tts, Unreadable, Value, field, finish, json, kit_error,
    lock, optional,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use roomkit::{
    ChannelError, ConferenceTrack, TrackKind,
    voice::{AudioFrame, AudioFrameOptions},
};

pub(super) async fn change(
    run: &Arc<Run>,
    fixture: &Fixture,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let ch = &fixture.channel;
    let result = match (name, spec["kind"].as_str()) {
        ("conference.plug", Some("vision")) => {
            ch.plug_vision(Arc::new(roomkit_ai::vision::MockVisionProvider::default()))
                .await
        }
        ("conference.unplug", Some("vision")) => {
            ch.unplug_vision().await;
            Ok(())
        }
        ("conference.plug", Some("realtime")) => {
            let model = crate::realtime_session::meeting::Model::new(run, spec)?;
            let result = ch
                .plug_realtime(
                    model.config(),
                    roomkit::conference::PlugRealtimeOptions::default(),
                )
                .await;
            if result.is_ok() {
                *lock(&fixture.model) = Some(model);
            }
            result
        }
        ("conference.unplug", Some("realtime")) => {
            ch.unplug_realtime().await;
            Ok(())
        }
        ("conference.plug", Some("recording")) => {
            let recorder = if spec["recorder"].is_null() {
                None
            } else {
                crate::room_recording::bindings(run, spec)?
                    .pop()
                    .map(|r| r.recorder)
            };
            ch.plug_recording(roomkit::ConferenceRecordingConfig::default(), recorder)
                .await
        }
        ("conference.unplug", Some("recording")) => {
            ch.unplug_recording().await;
            Ok(())
        }
        ("conference.plug", Some("stt")) => {
            ch.plug_stt(
                Scripted::from_spec(run, &json!({})).map_err(|e| e.to_string())?,
                roomkit::conference::PlugSttOptions::default(),
            )
            .await
        }
        ("conference.plug", Some("tts")) => {
            ch.plug_tts(Arc::new(
                Tts::from_spec(run, None).map_err(|e| e.to_string())?,
            ))
            .await
        }
        ("conference.unplug", Some("stt")) => {
            ch.unplug_stt().await;
            Ok(())
        }
        ("conference.unplug", Some("tts")) => {
            ch.unplug_tts().await;
            Ok(())
        }
        _ => return Err("unrecognized media kind".into()),
    };
    Ok(finish(run, name, result, |()| Value::Null))
}

pub(super) async fn notify(
    run: &Run,
    fixture: &Fixture,
    name: &str,
    spec: &Value,
) -> Result<Called, Unreadable> {
    let service = &fixture.backend;
    let room = &fixture.room;
    let result = match name {
        "conference.active_speaker" => {
            service.active_speaker_changed.get().unwrap()(
                room.clone(),
                field(spec, "participant_id")?,
            )
            .await
        }
        "conference.connection_quality" => {
            service.connection_quality.get().unwrap()(
                room.clone(),
                field(spec, "participant_id")?,
                field(spec, "quality")?,
            )
            .await
        }
        "conference.publish" | "conference.echo" => {
            let track = if name == "conference.echo" {
                let bot = lock(&service.bots)
                    .iter()
                    .find(|(b, _)| &b.room_id == room)
                    .unwrap()
                    .0
                    .clone();
                let id = roomkit::model::ParticipantId::new(&bot.identity).unwrap();
                service
                    .report(room, roomkit::ConferenceParticipant::new(id.clone()), true)
                    .await
                    .map_err(|e| e.to_string())?;
                ConferenceTrack::new(field(spec, "track_id")?, room.clone(), id, TrackKind::Audio)
            } else {
                ConferenceTrack::new(
                    field(spec, "track_id")?,
                    room.clone(),
                    field(spec, "participant_id")?,
                    field(spec, "kind")?,
                )
            };
            lock(&service.tracks).insert(track.id.clone(), track.clone());
            service.track_published.get().unwrap()(room.clone(), track).await
        }
        "conference.unpublish" | "conference.mute" | "conference.unmute" => {
            let id = field::<String>(spec, "track_id")?;
            let (callback, track) = {
                let mut tracks = lock(&service.tracks);
                if name == "conference.unpublish" {
                    (&service.track_unpublished, tracks.remove(&id).unwrap())
                } else {
                    let t = tracks.get_mut(&id).unwrap();
                    t.muted = name == "conference.mute";
                    (
                        if t.muted {
                            &service.track_muted
                        } else {
                            &service.track_unmuted
                        },
                        t.clone(),
                    )
                }
            };
            callback.get().unwrap()(room.clone(), track).await
        }
        "conference.frame" => frame(run, fixture, spec).await,
        "conference.feed" => feed(fixture, spec).await,
        "conference.settle" => {
            let names: Option<Vec<String>> = optional(spec, "track_ids")?;
            roomkit::testing::drain_conference_recordings(&fixture.channel, names.as_deref()).await;
            for (id, lane) in fixture.channel.active_lanes() {
                if names.as_ref().is_none_or(|v| v.contains(&id)) {
                    lane.drain().await;
                }
            }
            if spec["mix"] == true {
                roomkit::testing::drain_conference_mix(&fixture.channel).await;
            }
            Ok(())
        }
        "conference.bot_lost" => {
            let bot = {
                let mut bots = lock(&service.bots);
                let i = bots.iter().position(|(b, _)| &b.room_id == room).unwrap();
                bots.remove(i).0
            };
            service.bot_session_ended.get().unwrap()(bot, "connection lost".into()).await
        }
        _ => return Err(format!("unknown conference call {name}")),
    };
    Ok(finish(run, name, result.map_err(kit_error), |()| {
        Value::Null
    }))
}

async fn frame(run: &Run, fixture: &Fixture, spec: &Value) -> Result<(), ChannelError> {
    use roomkit::video::{VideoFrame, VideoFrameOptions};
    let service = &fixture.backend;
    let id = field::<String>(spec, "track_id")?;
    let track = lock(&service.tracks)
        .get(&id)
        .ok_or("unknown track")?
        .clone();
    let frame = VideoFrame::new(
        vec![0; 3].into(),
        VideoFrameOptions {
            codec: "raw_rgb24".into(),
            width: 1,
            height: 1,
            ..Default::default()
        },
    )?;
    let count = || {
        run.drain_events();
        lock(&run.observed)
            .media_events
            .iter()
            .filter(|e| e["event"] == "video_vision_result" && e["data"]["track_id"] == id)
            .count()
    };
    let before = count();
    service.track_video.get().unwrap()(track, frame).await?;
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while count() == before {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

async fn feed(fixture: &Fixture, spec: &Value) -> Result<(), ChannelError> {
    let service = &fixture.backend;
    let id = field::<String>(spec, "track_id")?;
    let track = lock(&service.tracks)
        .get(&id)
        .ok_or("unknown track")?
        .clone();
    let frames = field::<Vec<String>>(spec, "frames")?;
    for _ in 0..optional::<usize>(spec, "repeat")?.unwrap_or(1) {
        for data in &frames {
            let frame = AudioFrame::new(
                STANDARD.decode(data)?.into(),
                AudioFrameOptions {
                    sample_rate: optional(spec, "sample_rate")?.unwrap_or(16000),
                    channels: optional(spec, "channels")?.unwrap_or(1),
                    ..Default::default()
                },
            )?;
            service.track_audio.get().unwrap()(track.clone(), frame).await?;
            if let Some(pause) = optional(spec, "pause_ms")? {
                tokio::time::sleep(std::time::Duration::from_millis(pause)).await;
            }
        }
    }
    Ok(())
}
pub(super) fn policy(v: &Value) -> Result<roomkit::ConferenceInterruptionConfig, Unreadable> {
    use roomkit::{ConferenceInterruptionScope as Scope, voice::InterruptionStrategy as Strategy};
    Ok(roomkit::ConferenceInterruptionConfig {
        scope: match v["scope"].as_str().unwrap_or("any") {
            "any" => Scope::Any,
            "none" => Scope::None,
            "allowlist" => Scope::Allowlist,
            _ => return Err("unknown scope".into()),
        },
        strategy: match v["strategy"].as_str().unwrap_or("immediate") {
            "immediate" => Strategy::Immediate,
            "confirmed" => Strategy::Confirmed,
            "semantic" => Strategy::Semantic,
            "disabled" => Strategy::Disabled,
            _ => return Err("unknown strategy".into()),
        },
        allowlist: optional(v, "allowlist")?.unwrap_or_default(),
    })
}
impl crate::ai_hooks::Scripted for roomkit::ConferenceBargeIn {
    const MEMBER: &'static str = "conference";
    fn record(&self) -> Value {
        json!({"room_id":self.room_id,"track_id":self.track_id,"participant_id":self.participant_id,"interrupted_text":self.interrupted_text})
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
