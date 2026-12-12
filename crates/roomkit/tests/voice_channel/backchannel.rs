//! Acknowledgements during real channel playback never become caller turns.
use super::*;
use roomkit::voice::{
    BackchannelEvent, InterruptionConfig, InterruptionStrategy,
    pipeline::{AudioPipelineConfig, PhraseBackchannelDetector},
};

fn configured() -> AudioPipelineConfig {
    AudioPipelineConfig {
        interruption: Some(InterruptionConfig {
            strategy: InterruptionStrategy::Semantic,
            ..Default::default()
        }),
        backchannel_detector: Some(Arc::new(PhraseBackchannelDetector::default())),
        ..Default::default()
    }
}

async fn feed(call: &Call) -> Result<(), ChannelError> {
    call.input
        .feed_audio(AudioChunk::new(vec![1].into()))
        .await?;
    tokio::time::sleep(Duration::from_millis(5)).await;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn acknowledgements_leave_playback_running_and_a_follow_up_keeps_its_prefix()
-> Result<(), ChannelError> {
    // Shared scenarios voice/a-backchannel-leaves-the-reply-playing and
    // voice/an-acknowledged-stretch-is-cut-only-by-words-that-are-no-backchannel.
    let call = open_with_pipeline(
        vec![
            word("Tell me a story"),
            partial("O"),
            word("Okay"),
            TranscriptionResult::new("Okay"),
            partial("but why"),
            word("but why?"),
        ],
        true,
        Some(configured()),
    )
    .await?;
    let reports = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&reports);
    call.kit.hook(
        roomkit::HookTrigger::OnBackchannel,
        move |e: BackchannelEvent, _: roomkit::model::RoomContext| {
            record.lock().unwrap().push(e.text);
            async {}
        },
        roomkit::HookOptions {
            execution: roomkit::HookExecution::Async,
            ..Default::default()
        },
    )?;
    feed(&call).await?;
    call.speaker.started.notified().await;
    for _ in 0..3 {
        feed(&call).await?;
        assert!(call.speaker.is_playing(&call.session));
        assert_eq!(call.model.calls().len(), 1);
    }
    assert_eq!(*reports.lock().unwrap(), ["Okay", "Okay"]);
    feed(&call).await?;
    assert!(!call.speaker.is_playing(&call.session));
    feed(&call).await?;
    call.speaker.started.notified().await;
    call.speaker.resume.notify_one();
    call.input.finish_input();
    call.input.wait().await?;
    let timeline = call
        .kit
        .get_timeline(&call.room, roomkit::GetTimelineOptions::default())
        .await?;
    let heard: Vec<_> = timeline
        .iter()
        .filter(|e| e.source.channel_id == call.id)
        .filter_map(|e| {
            if let EventContent::Text(t) = &e.content {
                Some(t.body.as_str())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(heard, ["Tell me a story", "Okay but why?"]);
    call.kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn an_idle_ack_is_a_turn_and_stop_interrupts_direct_speech() -> Result<(), ChannelError> {
    let call =
        open_with_pipeline(vec![word("okay"), word("wait")], true, Some(configured())).await?;
    let greet = call.voice.say(&call.session, "Welcome", None);
    let input = async {
        call.speaker.started.notified().await;
        feed(&call).await?;
        assert!(call.speaker.is_playing(&call.session));
        assert_eq!(call.model.calls().len(), 0);
        feed(&call).await?;
        call.speaker.started.notified().await;
        assert_eq!(call.model.calls().len(), 1);
        call.speaker.resume.notify_one();
        call.input.finish_input();
        call.input.wait().await
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::try_join!(greet, input)
    })
    .await??;
    call.kit.close().await?;
    // The same acknowledgement, spoken in an idle room, is a normal user message.
    let idle = open_with_pipeline(vec![word("okay")], true, Some(configured())).await?;
    feed(&idle).await?;
    idle.speaker.started.notified().await;
    idle.speaker.resume.notify_one();
    idle.input.finish_input();
    idle.input.wait().await?;
    assert_eq!(idle.model.calls().len(), 1);
    idle.kit.close().await?;
    Ok(())
}

// Python: tests/test_interruption_semantic_wait.py::test_energy_without_words_waits_for_the_cap
#[tokio::test(start_paused = true)]
async fn loud_pcm_without_a_recognizer_onset_waits_for_the_words() -> Result<(), ChannelError> {
    let mut config = configured();
    config.interruption = Some(InterruptionConfig {
        strategy: InterruptionStrategy::Semantic,
        echo_guard_ms: 0,
        min_speech_ms: 80,
        transcript_wait_ms: 200,
        ..Default::default()
    });
    let call = open_with_pipeline(vec![partial(""); 10], true, Some(config)).await?;
    let greeting = call.voice.say(&call.session, "Welcome", None);
    let caller = async {
        call.speaker.started.notified().await;
        let loud = AudioChunk::new(vec![2; 640].into());
        for _ in 0..9 {
            call.input.feed_audio(loud.clone()).await?;
        }
        roomkit::testing::settle_voice_input(&call.input).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(call.speaker.is_playing(&call.session));
        call.input.feed_audio(loud).await?;
        roomkit::testing::settle_voice_input(&call.input).await;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(!call.speaker.is_playing(&call.session));
        call.input.finish_input();
        call.input.wait().await
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(greeting, caller)
    })
    .await??;
    call.kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_stalled_continuous_microphone_leaves_playback_running() -> Result<(), ChannelError> {
    let onset = TranscriptionResult {
        is_speech_start: true,
        ..partial("")
    };
    let call = open_with_pipeline(vec![onset, partial("")], true, Some(configured())).await?;
    let greeting = call.voice.say(&call.session, "Welcome", None);
    let caller = async {
        call.speaker.started.notified().await;
        feed(&call).await?;
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert!(call.speaker.is_playing(&call.session));
        // One second of PCM during the same utterance now confirms the interruption.
        call.input
            .feed_audio(AudioChunk {
                format: "pcm".into(),
                ..AudioChunk::new(vec![1; 32_000].into())
            })
            .await?;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(!call.speaker.is_playing(&call.session));
        call.input.finish_input();
        call.input.wait().await
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(greeting, caller)
    })
    .await??;
    call.kit.close().await?;
    Ok(())
}

#[tokio::test]
async fn direct_speech_owns_its_cut_while_an_older_answer_is_pending() -> Result<(), ChannelError> {
    use roomkit::voice::{BargeInEvent, TtsCancelledEvent};
    use roomkit::{
        HookExecution, HookOptions, HookTrigger,
        model::{HookResult, hook::AllowOptions},
    };
    let call = open(vec![word("First question"), word("Stop please")], true).await?;
    let thinking = Arc::new(Notify::new());
    let finish_model = Arc::new(Notify::new());
    let entered = Arc::clone(&thinking);
    let resume = Arc::clone(&finish_model);
    let first = AtomicBool::new(true);
    call.kit.hook(
        HookTrigger::BeforeAiGeneration,
        move |_: roomkit_ai::AiGenerationEvent, _| {
            let wait = first.swap(false, Ordering::SeqCst);
            let entered = Arc::clone(&entered);
            let resume = Arc::clone(&resume);
            async move {
                if wait {
                    entered.notify_one();
                    resume.notified().await;
                }
                Ok(HookResult::allow(AllowOptions::default()))
            }
        },
        HookOptions::default(),
    )?;
    let notified = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered = Arc::clone(&notified);
    let resume = Arc::clone(&release);
    let options = HookOptions {
        execution: HookExecution::Async,
        ..Default::default()
    };
    call.kit.hook(
        HookTrigger::OnBargeIn,
        move |event: BargeInEvent, _| {
            let entered = Arc::clone(&entered);
            let resume = Arc::clone(&resume);
            async move {
                assert_eq!(event.interrupted_text, "A direct message");
                entered.notify_one();
                resume.notified().await;
            }
        },
        options.clone(),
    )?;
    let cancelled = Arc::new(Notify::new());
    let seen = Arc::clone(&cancelled);
    call.kit.hook(
        HookTrigger::OnTtsCancelled,
        move |event: TtsCancelledEvent, _| {
            assert_eq!(event.text, "A direct message");
            seen.notify_one();
            async {}
        },
        options,
    )?;
    tokio::time::timeout(Duration::from_secs(5), async {
        feed(&call).await?;
        thinking.notified().await;
        let speak = call.voice.say(&call.session, "A direct message", None);
        let caller = async {
            call.speaker.started.notified().await;
            feed(&call).await?;
            notified.notified().await;
            assert!(call.speaker.is_playing(&call.session));
            release.notify_one();
            cancelled.notified().await;
            finish_model.notify_one();
            Ok::<_, ChannelError>(())
        };
        tokio::try_join!(speak, caller)?;
        loop {
            let timeline = call
                .kit
                .get_timeline(&call.room, roomkit::GetTimelineOptions::default())
                .await?;
            let note = timeline
                .iter()
                .position(|e| e.metadata.get("interrupted") == Some(&json!(true)));
            if let Some(user) = timeline
                .iter()
                .position(|e| matches!(&e.content, EventContent::Text(t) if t.body=="Stop please"))
            {
                assert!(note.is_some_and(|n| n < user));
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok::<_, ChannelError>(())
    })
    .await??;
    call.kit.close().await?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn sustained_speech_can_cut_as_the_protected_playback_interval_ends()
-> Result<(), ChannelError> {
    let pipeline = AudioPipelineConfig {
        interruption: Some(InterruptionConfig {
            strategy: InterruptionStrategy::Confirmed,
            min_speech_ms: 100,
            allow_during_first_ms: 300,
            ..Default::default()
        }),
        ..Default::default()
    };
    let start = TranscriptionResult {
        is_speech_start: true,
        ..partial("")
    };
    let call =
        open_with_pipeline(vec![start, partial(""), partial("")], true, Some(pipeline)).await?;
    let clock = |ms| *call.speaker.position.lock().unwrap() = Some(Duration::from_millis(ms));
    clock(0);
    let greeting = call.voice.say(&call.session, "Welcome", None);
    let caller = async {
        call.speaker.started.notified().await;
        feed(&call).await?;
        let pcm = AudioChunk::new(vec![1; 3_200].into());
        clock(100);
        call.input.feed_audio(pcm.clone()).await?;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(call.speaker.is_playing(&call.session));
        clock(300);
        call.input.feed_audio(pcm).await?;
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(!call.speaker.is_playing(&call.session));
        Ok(())
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::try_join!(greeting, caller)
    })
    .await??;
    call.kit.close().await?;
    Ok(())
}
