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
