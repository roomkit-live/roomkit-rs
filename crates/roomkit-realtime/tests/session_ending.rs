//! `SessionEnding` and `hang_up`: a channel ends a session by itself (RFC §12.2).
//! The same cases as Python's `tests/voice/test_session_ending.py`, on tokio's
//! paused clock.
#![expect(clippy::unwrap_used, reason = "a failed fixture should fail the test")]

use bytes::Bytes;
use roomkit::model::{ChannelId, ParticipantId, RoomId};
use roomkit::voice::{SessionEndReason, SessionEnding, VoiceSession, VoiceSessionState};
use roomkit::{CreateRoomOptions, RoomKit, RoomKitOptions};
use roomkit_ai::{ToolHandler, ToolResult};
use roomkit_realtime::{
    HangUpOptions, MockRealtimeProvider, MockRealtimeProviderOptions, MockRealtimeTransport,
    RealtimeVoiceChannel, RealtimeVoiceChannelOptions, SimulateTranscriptionOptions,
    StartSessionOptions, TranscriptionRole,
};
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;

/// A session, with the reasons its ends were announced with.
struct Call {
    channel: RealtimeVoiceChannel,
    provider: Arc<MockRealtimeProvider>,
    session: Arc<VoiceSession>,
    release: watch::Sender<bool>,
    ended: Arc<Mutex<Vec<Option<Value>>>>,
    _kit: RoomKit,
}

fn ending(silence: u64) -> SessionEnding {
    SessionEnding {
        silence_seconds: Some(Duration::from_secs(silence)),
        ..SessionEnding::default()
    }
}

fn room() -> RoomId {
    RoomId::new("room").unwrap()
}

fn voice(seconds: usize) -> Bytes {
    Bytes::from([0, 16].repeat(24_000 * seconds))
}

async fn passes(seconds: f64) {
    tokio::time::sleep(Duration::from_secs_f64(seconds)).await;
}

impl Call {
    async fn open(session_ending: Option<SessionEnding>) -> Self {
        Self::with(session_ending, false).await
    }

    async fn full_duplex(session_ending: Option<SessionEnding>) -> Self {
        Self::with(session_ending, true).await
    }

    async fn with(session_ending: Option<SessionEnding>, full_duplex: bool) -> Self {
        let provider = Arc::new(MockRealtimeProvider::new(MockRealtimeProviderOptions {
            full_duplex,
            ..Default::default()
        }));
        let release = watch::Sender::new(false);
        let gate = release.clone();
        let channel = RealtimeVoiceChannel::new(
            ChannelId::new("voice").unwrap(),
            Arc::<MockRealtimeProvider>::clone(&provider),
            Arc::new(MockRealtimeTransport::new()),
            RealtimeVoiceChannelOptions {
                tools: Some(vec![json!({"name":"look","parameters":{"type":"object"}})]),
                tool_handler: Some(ToolHandler::new(move |_, _| {
                    let mut gate = gate.subscribe();
                    async move {
                        drop(gate.wait_for(|open| *open).await);
                        Ok(ToolResult::Text("done".into()))
                    }
                })),
                tool_timeout_seconds: None,
                session_ending,
                ..Default::default()
            },
        )
        .unwrap();
        let kit = RoomKit::new(RoomKitOptions::default());
        kit.register_channel(channel.clone()).unwrap();
        kit.create_room(CreateRoomOptions {
            room_id: Some(room()),
            ..Default::default()
        })
        .await
        .unwrap();
        let ended = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&ended);
        kit.on("voice_session_ended", move |event| {
            record
                .lock()
                .unwrap()
                .push(event.data.get("reason").cloned());
            std::future::ready(())
        })
        .unwrap();
        let session = channel
            .start_session(
                room(),
                ParticipantId::new("caller").unwrap(),
                Arc::new(()),
                StartSessionOptions::default(),
            )
            .await
            .unwrap();
        Self {
            channel,
            provider,
            session,
            release,
            ended,
            _kit: kit,
        }
    }

    fn is_open(&self) -> bool {
        !self.channel.get_room_sessions(&room()).is_empty()
    }

    /// The session ended once, for this reason.
    async fn ended_for(&self, reason: Option<SessionEndReason>) {
        passes(0.01).await;
        assert!(!self.is_open());
        assert_eq!(self.session.state(), VoiceSessionState::Ended);
        assert_eq!(self.session.end_reason(), reason);
        assert_eq!(
            *self.ended.lock().unwrap(),
            [reason.map(|reason| json!(reason))]
        );
    }

    async fn says(&self, role: TranscriptionRole, text: &str) {
        let options = SimulateTranscriptionOptions {
            role,
            is_final: false,
        };
        self.provider
            .simulate_transcription(&self.session, text, options)
            .await
            .unwrap();
    }

    async fn answers(&self, seconds: usize) {
        let provider = &self.provider;
        provider
            .simulate_response_start(&self.session)
            .await
            .unwrap();
        for _ in 0..seconds {
            provider
                .simulate_audio(&self.session, voice(1))
                .await
                .unwrap();
        }
        provider.simulate_response_end(&self.session).await.unwrap();
    }

    async fn calls_a_tool(&self) {
        self.provider
            .simulate_tool_call(&self.session, "call-1", "look", None)
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn a_session_ends_once_nobody_has_spoken_for_the_delay() {
    let call = Call::open(Some(ending(15))).await;
    passes(14.9).await;
    assert!(call.is_open());
    passes(0.1).await;
    call.ended_for(Some(SessionEndReason::Silence)).await;
}

#[tokio::test(start_paused = true)]
async fn a_channel_given_nothing_ends_no_session() {
    for nothing in [None, Some(SessionEnding::default())] {
        let call = Call::open(nothing).await;
        passes(3600.0).await;
        assert!(call.is_open());
        call.channel.end_session(&call.session).await;
        call.ended_for(None).await;
    }
}

#[tokio::test(start_paused = true)]
async fn each_side_s_words_restart_the_delay() {
    let call = Call::open(Some(ending(15))).await;
    for role in [
        TranscriptionRole::User,
        TranscriptionRole::Assistant,
        TranscriptionRole::User,
    ] {
        passes(10.0).await;
        call.says(role, "encore").await;
    }
    passes(14.0).await;
    assert!(call.is_open());
    passes(1.0).await;
    call.ended_for(Some(SessionEndReason::Silence)).await;
}

#[tokio::test(start_paused = true)]
async fn silence_is_counted_from_the_end_of_the_voice_played() {
    let call = Call::open(Some(ending(15))).await;
    call.answers(20).await;
    passes(34.0).await;
    assert!(call.is_open());
    passes(1.0).await;
    call.ended_for(Some(SessionEndReason::Silence)).await;
}

#[tokio::test(start_paused = true)]
async fn a_voice_cut_by_the_caller_is_not_waited_for() {
    let call = Call::open(Some(ending(15))).await;
    call.answers(60).await;
    passes(2.0).await;
    call.provider
        .simulate_speech_start(&call.session)
        .await
        .unwrap();
    call.provider
        .simulate_speech_end(&call.session)
        .await
        .unwrap();
    passes(15.0).await;
    call.ended_for(Some(SessionEndReason::Silence)).await;
}

#[tokio::test(start_paused = true)]
async fn the_silence_a_full_duplex_model_sends_holds_nothing() {
    let call = Call::full_duplex(Some(ending(15))).await;
    for _ in 0..15 {
        call.provider
            .simulate_audio(&call.session, Bytes::from(vec![0; 48_000]))
            .await
            .unwrap();
        passes(1.0).await;
    }
    call.ended_for(Some(SessionEndReason::Silence)).await;
}

#[tokio::test(start_paused = true)]
async fn a_tool_at_work_holds_the_session_and_its_end_restarts_the_delay() {
    let call = Call::open(Some(SessionEnding {
        unanswered_seconds: Some(Duration::from_secs(20)),
        ..ending(15)
    }))
    .await;
    call.calls_a_tool().await;
    passes(103.5).await;
    assert!(call.is_open());
    call.release.send_replace(true);
    passes(14.9).await;
    assert!(call.is_open());
    // The model does not comment on the result: that is no work.
    passes(0.2).await;
    call.ended_for(Some(SessionEndReason::Silence)).await;
}

#[tokio::test(start_paused = true)]
async fn a_caller_who_speaks_at_length_is_not_cut_by_silence() {
    let call = Call::open(Some(ending(15))).await;
    call.provider
        .simulate_speech_start(&call.session)
        .await
        .unwrap();
    passes(100.0).await;
    assert!(call.is_open());
    call.provider
        .simulate_speech_end(&call.session)
        .await
        .unwrap();
    passes(15.0).await;
    call.ended_for(Some(SessionEndReason::Silence)).await;
}

#[tokio::test(start_paused = true)]
async fn speech_the_assistant_does_not_answer_holds_a_session_for_its_own_delay() {
    let call = Call::full_duplex(Some(SessionEnding {
        unanswered_seconds: Some(Duration::from_secs(30)),
        ..ending(15)
    }))
    .await;
    for _ in 0..29 {
        call.says(TranscriptionRole::User, "la la la").await; // a song
        passes(1.0).await;
    }
    assert!(call.is_open());
    passes(1.0).await;
    call.ended_for(Some(SessionEndReason::Unanswered)).await;
}

#[tokio::test(start_paused = true)]
async fn a_paused_session_is_silent_without_ending() {
    let call = Call::open(Some(ending(15))).await;
    call.session.set_state(VoiceSessionState::Paused).unwrap();
    passes(603.5).await;
    call.session.set_state(VoiceSessionState::Active).unwrap();
    passes(15.0).await;
    assert!(call.is_open());
    passes(1.0).await;
    call.ended_for(Some(SessionEndReason::Silence)).await;
}

#[tokio::test(start_paused = true)]
async fn a_session_ends_at_its_longest_duration_whatever_happens() {
    let call = Call::open(Some(SessionEnding {
        max_duration_seconds: Some(Duration::from_secs(60)),
        ..ending(15)
    }))
    .await;
    for _ in 0..59 {
        call.says(TranscriptionRole::Assistant, "encore").await;
        passes(1.0).await;
    }
    assert!(call.is_open());
    call.provider
        .simulate_speech_start(&call.session)
        .await
        .unwrap();
    passes(1.0).await;
    call.ended_for(Some(SessionEndReason::MaxDuration)).await;
}

#[tokio::test(start_paused = true)]
async fn a_delay_no_clock_can_reach_never_ends_a_session() {
    let call = Call::open(Some(SessionEnding {
        silence_seconds: Some(Duration::MAX),
        ..SessionEnding::default()
    }))
    .await;
    passes(3600.0).await;
    assert!(call.is_open());
}

#[tokio::test(start_paused = true)]
async fn hanging_up_lets_the_goodbye_finish() {
    let call = Call::open(None).await;
    call.channel
        .hang_up(&call.session, HangUpOptions::default())
        .await;
    // A model may call its tool twice.
    call.channel
        .hang_up(&call.session, HangUpOptions::default())
        .await;
    passes(0.5).await;
    call.answers(2).await;
    passes(1.9).await;
    assert!(call.is_open());
    passes(0.2).await;
    call.ended_for(Some(SessionEndReason::HangUp)).await;
}

#[tokio::test(start_paused = true)]
async fn a_silence_does_not_cut_the_goodbye() {
    let call = Call::open(Some(SessionEnding {
        max_duration_seconds: Some(Duration::from_secs(2)),
        ..ending(1)
    }))
    .await;
    call.calls_a_tool().await;
    call.channel
        .hang_up(&call.session, HangUpOptions::default())
        .await;
    call.release.send_replace(true);
    passes(2.5).await; // the model is slow to answer its tool's result
    assert!(call.is_open());
    call.answers(1).await;
    passes(1.1).await;
    call.ended_for(Some(SessionEndReason::HangUp)).await;
}

#[tokio::test(start_paused = true)]
async fn hanging_up_waits_for_no_goodbye_already_said() {
    let call = Call::open(None).await;
    call.channel
        .hang_up(&call.session, HangUpOptions::default())
        .await;
    passes(0.9).await;
    assert!(call.is_open());
    passes(0.2).await;
    call.ended_for(Some(SessionEndReason::HangUp)).await;
}

#[tokio::test(start_paused = true)]
async fn hanging_up_never_outlasts_its_bound() {
    let call = Call::open(None).await;
    call.answers(60).await;
    let within = Duration::from_secs(3);
    call.channel
        .hang_up(&call.session, HangUpOptions { within })
        .await;
    passes(2.9).await;
    assert!(call.is_open());
    passes(0.1).await;
    call.ended_for(Some(SessionEndReason::HangUp)).await;
}

#[tokio::test(start_paused = true)]
async fn a_caller_who_speaks_over_the_goodbye_ends_it() {
    let call = Call::full_duplex(None).await;
    call.provider
        .simulate_audio(&call.session, voice(4))
        .await
        .unwrap();
    call.channel
        .hang_up(&call.session, HangUpOptions::default())
        .await;
    // The words that asked for the end, transcribed late.
    call.says(TranscriptionRole::User, "au revoir").await;
    passes(2.0).await;
    assert!(call.is_open());
    call.says(TranscriptionRole::User, "salut").await;
    passes(0.1).await;
    call.ended_for(Some(SessionEndReason::HangUp)).await;
}

#[tokio::test(start_paused = true)]
async fn a_session_ended_by_someone_else_is_left_alone() {
    let call = Call::open(Some(ending(15))).await;
    call.channel
        .hang_up(&call.session, HangUpOptions::default())
        .await;
    call.channel.end_session(&call.session).await;
    passes(60.0).await;
    call.ended_for(None).await;
    call.channel
        .hang_up(&call.session, HangUpOptions::default())
        .await;
    call.ended_for(None).await;
}

#[test]
fn a_delay_is_positive() {
    let zero = Some(Duration::ZERO);
    for (name, session_ending) in [
        (
            "silence_seconds",
            SessionEnding {
                silence_seconds: zero,
                ..SessionEnding::default()
            },
        ),
        (
            "unanswered_seconds",
            SessionEnding {
                unanswered_seconds: zero,
                ..SessionEnding::default()
            },
        ),
        (
            "max_duration_seconds",
            SessionEnding {
                max_duration_seconds: zero,
                ..SessionEnding::default()
            },
        ),
    ] {
        let refused = RealtimeVoiceChannel::new(
            ChannelId::new("voice").unwrap(),
            Arc::new(MockRealtimeProvider::default()),
            Arc::new(MockRealtimeTransport::new()),
            RealtimeVoiceChannelOptions {
                session_ending: Some(session_ending),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(refused.to_string().contains(name));
    }
}
