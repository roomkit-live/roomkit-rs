//! Classic voice playback and delivery strategies (RFC §12.2 and §22.2).
use super::*;
use futures_util::FutureExt;
use roomkit::{
    AttachChannelOptions, Channel, CreateRoomOptions, DeliverOptions, DeliveryStrategy,
    GetTimelineOptions, Queued, QueuedOptions, RoomKitOptions, WaitForIdle, WaitForIdleOptions,
    model::{
        ChannelBinding, ChannelType, DeliveryOutcomeStatus, EventSource, Room, RoomContext,
        RoomEvent, TextContent,
    },
    voice::{VoiceAudio, VoiceBackend},
};
use std::{future::Future, pin::Pin};
use tokio::sync::{Notify, Semaphore};
use tokio::time::Instant;

const PROMPT: &str = "One moment please.";
const REMINDER: &str = "Your order shipped.";
const BUFFER: Duration = Duration::from_millis(25);
const LIMIT: Duration = Duration::from_millis(100);

// The clock is paused. A delivery that never reaches the speaker fails the test.
fn with_deadline<F: Future>(future: F) -> tokio::time::Timeout<Pin<Box<F>>> {
    tokio::time::timeout(Duration::from_secs(1), Box::pin(future))
}

struct Speaker {
    // All text is synthesized and submitted before the playback gate opens.
    started: Semaphore,
    drain: Semaphore,
    finished: Notify,
    heard: Mutex<Vec<String>>,
}
impl Default for Speaker {
    fn default() -> Self {
        Self {
            started: Semaphore::new(0),
            drain: Semaphore::new(0),
            finished: Notify::new(),
            heard: Mutex::default(),
        }
    }
}
impl VoiceBackend for Speaker {
    fn name(&self) -> &'static str {
        "speaker"
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, audio: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async move {
            let VoiceAudio::Stream(mut stream) = audio else {
                return Err("expected audio stream".into());
            };
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.try_next().await? {
                bytes.extend_from_slice(&chunk.data);
            }
            let text = String::from_utf8(bytes)?;
            if text == PROMPT {
                self.started.add_permits(1);
                self.drain.acquire().await?.forget();
            }
            self.heard.lock().unwrap().push(text);
            self.finished.notify_one();
            Ok(())
        })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

struct Call {
    kit: RoomKit,
    voice: VoiceChannel,
    room: Room,
    binding: ChannelBinding,
    speaker: Arc<Speaker>,
    session: Arc<VoiceSession>,
}
impl Call {
    async fn open() -> Result<Self, ChannelError> {
        let kit = RoomKit::new(RoomKitOptions::default());
        let speaker = Arc::new(Speaker::default());
        let voice = VoiceChannel::new(
            ChannelId::new("phone")?,
            VoiceChannelOptions {
                backend: Some(Arc::<Speaker>::clone(&speaker)),
                tts: Some(Arc::new(Speech)),
                ..Default::default()
            },
        )?;
        kit.register_channel(framework_aware(voice.clone()))?;
        let room = kit.create_room(CreateRoomOptions::default()).await?;
        let binding = kit
            .attach_channel(
                &room.id,
                &voice.channel_id(),
                AttachChannelOptions::default(),
            )
            .await?;
        let session = Arc::new(VoiceSession::new(
            "caller".into(),
            room.id.clone(),
            ParticipantId::new("alice")?,
            voice.channel_id(),
            VoiceSessionOptions::default(),
        ));
        voice.bind_session(Arc::clone(&session), &room.id, binding.clone())?;
        Ok(Self {
            kit,
            voice,
            room,
            binding,
            speaker,
            session,
        })
    }
    async fn assistant(&self, reply: &str) -> Result<ChannelId, ChannelError> {
        let ai = ChannelId::new("assistant")?;
        self.kit.register_channel(AiChannel::new(
            ai.clone(),
            MockAiProvider::new(MockAiProviderOptions {
                responses: vec![reply.into()],
                streaming: true,
                ..Default::default()
            }),
            AiChannelOptions::default(),
        )?)?;
        self.kit
            .attach_channel(&self.room.id, &ai, AttachChannelOptions::default())
            .await?;
        Ok(ai)
    }
    async fn play(&self) -> Result<(), ChannelError> {
        let source = EventSource::new(ChannelId::new("assistant")?, ChannelType::AI);
        let event = RoomEvent::new(self.room.id.clone(), source, TextContent::new(PROMPT));
        self.voice
            .deliver(
                event,
                self.binding.clone(),
                RoomContext::new(self.room.clone()),
            )
            .await?;
        Ok(())
    }
    async fn submit(
        &self,
        room: &RoomId,
        text: &str,
        strategy: Arc<dyn DeliveryStrategy<roomkit::InMemoryStore>>,
        targets: Vec<ChannelId>,
    ) -> Result<(), ChannelError> {
        let outcome = self
            .kit
            .deliver(
                room,
                text,
                DeliverOptions {
                    channel_id: Some(self.voice.channel_id()),
                    strategy: Some(strategy),
                    addressed_to: Some(targets),
                    ..Default::default()
                },
            )
            .await?;
        assert_eq!(outcome.status, DeliveryOutcomeStatus::Sent);
        Ok(())
    }
}

// voice/a-delivery-waiting-for-idle-waits-for-the-room-s-playback-to-finish
#[tokio::test(start_paused = true)]
async fn the_reminder_is_spoken_after_its_rooms_playback_and_buffer() -> Result<(), ChannelError> {
    let call = Call::open().await?;
    let ai = call.assistant(REMINDER).await?;
    let other = call.kit.create_room(CreateRoomOptions::default()).await?.id;
    call.kit
        .attach_channel(
            &other,
            &call.voice.channel_id(),
            AttachChannelOptions::default(),
        )
        .await?;
    let strategy: Arc<dyn DeliveryStrategy<roomkit::InMemoryStore>> =
        Arc::new(WaitForIdle::new(WaitForIdleOptions {
            buffer: BUFFER,
            playback_timeout: LIMIT,
        }));
    let deliveries = async {
        call.speaker.started.acquire().await?.forget();
        let started = Instant::now();
        let held = call.submit(&call.room.id, REMINDER, Arc::clone(&strategy), vec![ai]);
        tokio::pin!(held);
        assert!(held.as_mut().now_or_never().is_none());
        call.submit(&other, REMINDER, strategy, vec![]).await?;
        assert_eq!(started.elapsed(), BUFFER);
        assert!(held.as_mut().now_or_never().is_none());
        call.speaker.drain.add_permits(1);
        held.await?;
        assert_eq!(started.elapsed(), BUFFER * 2);
        Ok::<_, ChannelError>(())
    };
    with_deadline(async { tokio::try_join!(call.play(), deliveries) }).await??;
    assert_eq!(*call.speaker.heard.lock().unwrap(), [PROMPT, REMINDER]);
    call.kit.close().await?;
    Ok(())
}

// Python: tests/delivery/test_targeted.py::test_a_queued_batch_is_delivered_once_its_idle_wait_times_out.
#[tokio::test(start_paused = true)]
async fn queued_publishes_the_batch_once_after_timeout_and_buffer() -> Result<(), ChannelError> {
    let call = Call::open().await?;
    let strategy: Arc<dyn DeliveryStrategy<roomkit::InMemoryStore>> =
        Arc::new(Queued::new(QueuedOptions {
            buffer: BUFFER,
            playback_timeout: LIMIT,
            separator: " | ".into(),
        }));
    let deliveries = async {
        call.speaker.started.acquire().await?.forget();
        let started = Instant::now();
        let first = call.submit(&call.room.id, "one", Arc::clone(&strategy), vec![]);
        tokio::pin!(first);
        assert!(first.as_mut().now_or_never().is_none());
        tokio::try_join!(first, call.submit(&call.room.id, "two", strategy, vec![]))?;
        assert_eq!(started.elapsed(), LIMIT + BUFFER);
        assert!(call.speaker.heard.lock().unwrap().is_empty());
        let timeline = call
            .kit
            .get_timeline(&call.room.id, GetTimelineOptions::default())
            .await?;
        let texts: Vec<_> = timeline
            .iter()
            .filter_map(|e| {
                if let EventContent::Text(t) = &e.content {
                    Some(t.body.as_str())
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(texts, ["one | two"]);
        call.speaker.drain.add_permits(1);
        Ok::<_, ChannelError>(())
    };
    with_deadline(async { tokio::try_join!(call.play(), deliveries) }).await??;
    call.kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn playback_wait_tracks_all_present_listeners_and_wakes_on_cancellation()
-> Result<(), ChannelError> {
    let call = Call::open().await?;
    let bob = Arc::new(VoiceSession::new(
        "second".into(),
        call.room.id.clone(),
        ParticipantId::new("bob")?,
        call.voice.channel_id(),
        VoiceSessionOptions::default(),
    ));
    call.voice
        .bind_session(bob, &call.room.id, call.binding.clone())?;
    let mut play = Box::pin(call.play());
    tokio::select! {
        got = with_deadline(call.speaker.started.acquire_many(2)) => got??.forget(),
        ended = &mut play => panic!("playback returned before either speaker drained: {ended:?}"),
    }
    let began = Instant::now();
    let wait = call
        .voice
        .wait_playback_done(&call.room.id, roomkit::WaitPlaybackDoneOptions::default());
    tokio::pin!(wait);
    assert!(wait.as_mut().now_or_never().is_none());
    call.speaker.drain.add_permits(1);
    tokio::select! {
        finished = with_deadline(call.speaker.finished.notified()) => finished?,
        ended = &mut play => panic!("both speakers returned with one drain permit: {ended:?}"),
    }
    assert!(wait.as_mut().now_or_never().is_none());
    drop(play);
    wait.await;
    assert_eq!(began.elapsed(), Duration::ZERO);
    call.kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn wait_for_idle_publishes_at_timeout_during_a_streamed_reply() -> Result<(), ChannelError> {
    let case: Value = serde_json::from_str(include_str!(
        "../../../../conformance/scenarios/voice/a-delivery-waiting-for-idle-goes-in-at-its-playback-timeout-while-the-playback-still-plays.json"
    ))?;
    let steps = &case["steps"];
    let delivery = &steps[3];
    let reminder = delivery["content"].as_str().unwrap();
    let timeout = Duration::from_millis(delivery["playback_timeout_ms"].as_u64().unwrap());
    let buffer = Duration::from_millis(delivery["buffer_ms"].as_u64().unwrap());
    let call = Call::open().await?;
    let ai = call.assistant(steps[1]["text"].as_str().unwrap()).await?;
    let speaking = call.submit(
        &call.room.id,
        "Start",
        Arc::new(roomkit::Immediate),
        vec![ai],
    );
    let deliver = async {
        call.speaker.started.acquire().await?.forget();
        let started = Instant::now();
        let strategy = WaitForIdle::new(WaitForIdleOptions {
            buffer,
            playback_timeout: timeout,
        });
        call.submit(&call.room.id, reminder, Arc::new(strategy), vec![])
            .await?;
        assert_eq!(started.elapsed(), timeout + buffer);
        assert!(call.speaker.heard.lock().unwrap().is_empty());
        let timeline = call
            .kit
            .get_timeline(&call.room.id, GetTimelineOptions::default())
            .await?;
        let expected = case["expect"]["timeline"]["r1"][0]["content"]["body"]
            .as_str()
            .unwrap();
        assert_eq!(
            timeline
                .iter()
                .filter(|e| matches!(&e.content, EventContent::Text(t) if t.body == expected))
                .count(),
            1
        );
        call.speaker.drain.add_permits(1);
        Ok::<_, ChannelError>(())
    };
    with_deadline(async { tokio::try_join!(speaking, deliver) }).await??;
    assert_eq!(*call.speaker.heard.lock().unwrap(), [PROMPT]);
    call.kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_direct_utterance_interrupts_playback_before_the_waiting_reply()
-> Result<(), ChannelError> {
    let call = Call::open().await?;
    let ai = call.assistant(REMINDER).await?;
    let reply = call.submit(
        &call.room.id,
        "Question",
        Arc::new(roomkit::Immediate),
        vec![ai],
    );
    let sequence = async {
        call.speaker.started.acquire().await?.forget();
        tokio::pin!(reply);
        assert!(reply.as_mut().now_or_never().is_none());
        call.voice.say(&call.session, "Hello", None).await?;
        reply.await
    };
    with_deadline(async {
        tokio::try_join!(call.voice.say(&call.session, PROMPT, None), sequence)
    })
    .await??;
    assert_eq!(*call.speaker.heard.lock().unwrap(), ["Hello", REMINDER]);
    call.kit.close().await?;
    Ok(())
}
