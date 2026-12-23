//! Images routed by name in a one-pass team (RFC §19.7.3), and the inline
//! delegation that carries them (RFC §23.3 step 4), driven through the
//! public API the way an integrator does. Python:
//! `tests/orchestration/test_supervisor_media.py`.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use std::sync::{Arc, Mutex};

use pretty_assertions::assert_eq;
use roomkit::model::{
    ChannelId, ChannelType, CompositeContent, EventContent, EventType, InboundMessage,
    MediaContent, RoomEvent, RoomId, TaskStatus, TextContent,
};
use roomkit::orchestration::strategies::supervisor::WorkerStrategy;
use roomkit::orchestration::{StrategyAgent, SupervisorOptions};
use roomkit::testing::{RecordingTransport, RecordingTransportOptions};
use roomkit::{
    AttachChannelOptions, AttachedMedia, CreateRoomOptions, DelegateOptions, GetTimelineOptions,
    HookOptions, HookTrigger, MediaResolver, ProcessInboundOptions, RoomKit, RoomKitError,
    RoomKitOptions, Supervisor,
};
use roomkit_ai::{
    Agent, AgentOptions, AiContentPart, AiContext, AiMessageContent, MockAiProvider,
    MockAiProviderOptions,
};

const PNG: &str = "data:image/png;base64,AQIDBA==";

fn id(name: &str) -> ChannelId {
    ChannelId::new(name).unwrap()
}

fn room(name: &str) -> RoomId {
    RoomId::new(name).unwrap()
}

fn photo() -> MediaContent {
    MediaContent::new(PNG, "image/png").unwrap()
}

/// A model that sees images and answers `response`.
fn model(response: &str) -> MockAiProvider {
    MockAiProvider::new(MockAiProviderOptions {
        responses: vec![response.to_owned()],
        vision: true,
        ..MockAiProviderOptions::default()
    })
}

fn agent(name: &str, provider: &MockAiProvider) -> Agent<MockAiProvider> {
    Agent::new(id(name), provider.clone(), AgentOptions::default()).unwrap()
}

fn transport(name: &str) -> RecordingTransport {
    RecordingTransport::new(
        id(name),
        ChannelType::SMS,
        RecordingTransportOptions::default(),
    )
}

/// The URLs of the images `context` hands its model.
fn images(context: &AiContext) -> Vec<String> {
    let parts = context
        .messages
        .iter()
        .filter_map(|message| match &message.content {
            AiMessageContent::Parts(parts) => Some(parts),
            AiMessageContent::Text(_) => None,
        });
    parts
        .flatten()
        .filter_map(|part| match part {
            AiContentPart::Image(image) => Some(image.url.clone()),
            AiContentPart::Text(_)
            | AiContentPart::Thinking(_)
            | AiContentPart::ToolCall(_)
            | AiContentPart::ToolResult(_) => None,
        })
        .collect()
}

/// What the only call of `model` was handed, as text.
fn asked(model: &MockAiProvider) -> String {
    let calls = model.calls();
    assert_eq!(calls.len(), 1);
    format!("{:?}", calls.first().unwrap().messages)
}

/// The images the only call of `model` was handed.
fn seen(model: &MockAiProvider) -> Vec<String> {
    images(model.calls().first().unwrap())
}

/// A one-pass parallel team's options, `media_workers` its media workers.
fn one_pass(media_workers: &[&str]) -> SupervisorOptions {
    SupervisorOptions {
        auto_delegate: true,
        strategy: Some(WorkerStrategy::Parallel),
        refine_task: false,
        media_workers: media_workers.iter().map(|name| id(name)).collect(),
        ..SupervisorOptions::default()
    }
}

/// A kit over `options` whose room `r` runs `team` and binds `chat`.
async fn kit_with_team(options: RoomKitOptions, team: Supervisor) -> RoomKit {
    let kit = RoomKit::new(options);
    kit.register_channel(transport("chat")).unwrap();
    let options = CreateRoomOptions {
        room_id: Some(room("r")),
        orchestration: Some(Some(Arc::new(team))),
        ..CreateRoomOptions::default()
    };
    kit.create_room(options).await.unwrap();
    kit.attach_channel(&room("r"), &id("chat"), AttachChannelOptions::default())
        .await
        .unwrap();
    kit
}

async fn say(kit: &RoomKit, content: EventContent) {
    let message = InboundMessage::new(id("chat"), "u", content);
    let options = ProcessInboundOptions::default();
    let result = kit.process_inbound(message, options).await.unwrap();
    assert!(!result.blocked && result.error.is_none(), "{result:?}");
}

/// The events of `room_id`, and the contents of its messages, in order.
async fn timeline(kit: &RoomKit, room_id: &RoomId) -> (Vec<RoomEvent>, Vec<EventContent>) {
    let events = kit
        .get_timeline(room_id, GetTimelineOptions::default())
        .await
        .unwrap();
    let messages = events
        .iter()
        .filter(|event| event.r#type == EventType::Message)
        .map(|event| event.content.clone())
        .collect();
    (events, messages)
}

/// One message, `words` with a photo or the photo alone, to a team that
/// names `vision` when `route` is set.
async fn a_photo(words: &str, route: bool) {
    let (lead, vision, other) = (
        model("combined"),
        model("seen-by-vision"),
        model("intent-only"),
    );
    let team = Supervisor::new(
        StrategyAgent::channel(agent("lead", &lead)),
        vec![
            StrategyAgent::channel(agent("vision", &vision)),
            StrategyAgent::channel(agent("intent", &other)),
        ],
        one_pass(if route { &["vision"] } else { &[] }),
    )
    .unwrap();
    let kit = kit_with_team(RoomKitOptions::default(), team).await;
    let content = if words.is_empty() {
        EventContent::from(photo())
    } else {
        let parts = vec![TextContent::new(words).into(), photo().into()];
        CompositeContent::new(parts).unwrap().into()
    };
    say(&kit, content.clone()).await;

    let handed = asked(&lead);
    assert_eq!(seen(&lead), [PNG]);
    assert_eq!(vision.calls().len(), usize::from(route));
    assert_eq!(other.calls().len(), usize::from(route && !words.is_empty()));
    let (_, messages) = timeline(&kit, &room("r")).await;
    assert_eq!(messages, [content, TextContent::new("combined").into()]);
    if route {
        assert_eq!(seen(&vision), [PNG]);
        assert!(handed.contains("seen-by-vision"), "{handed}");
        if !words.is_empty() {
            let read = asked(&other);
            assert!(read.contains(words) && !read.contains(PNG), "{read}");
            assert!(handed.contains("intent-only"), "{handed}");
        }
    }
    kit.close().await.unwrap();
}

// Python: test_only_the_named_worker_sees_pixels
#[tokio::test]
async fn only_the_named_worker_sees_a_photo_sent_with_words() {
    a_photo("What is visible?", true).await;
}

// Python: test_only_the_named_worker_sees_pixels
#[tokio::test]
async fn a_photo_without_words_asks_the_named_worker_alone() {
    a_photo("", true).await;
}

// Python: test_only_the_named_worker_sees_pixels
#[tokio::test]
async fn a_team_that_names_no_media_worker_leaves_a_photo_to_its_supervisor() {
    a_photo("What is visible?", false).await;
    a_photo("", false).await;
}

// Python: test_application_attachment_stays_out_of_the_text_record
#[tokio::test]
async fn an_application_s_attachment_stays_out_of_the_text_record() {
    let (lead, vision) = (model("answer"), model("selected a PDF"));
    let team = Supervisor::new(
        StrategyAgent::channel(agent("lead", &lead)),
        vec![StrategyAgent::channel(agent("vision", &vision))],
        one_pass(&["vision"]),
    )
    .unwrap();
    let options = RoomKitOptions {
        attached_media: Some(AttachedMedia::new(|event| {
            Ok(if event.source.channel_id.as_str() == "chat" {
                vec![photo()]
            } else {
                Vec::new()
            })
        })),
        ..RoomKitOptions::default()
    };
    let kit = kit_with_team(options, team).await;
    let content = EventContent::from(TextContent::new("What did I select?"));
    say(&kit, content.clone()).await;

    assert_eq!(
        (seen(&vision), seen(&lead)),
        (vec![PNG.to_owned()], vec![PNG.to_owned()])
    );
    assert!(asked(&lead).contains("selected a PDF"));
    let (events, messages) = timeline(&kit, &room("r")).await;
    assert_eq!(messages, [content, TextContent::new("answer").into()]);
    assert!(!format!("{events:?}").contains(PNG));
    kit.close().await.unwrap();
}

/// A kit whose room `p` delegates to `worker`, over `model`.
async fn kit_with_worker(options: RoomKitOptions, model: &MockAiProvider) -> RoomKit {
    let kit = RoomKit::new(options);
    kit.register_channel(agent("worker", model)).unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room("p")),
        ..CreateRoomOptions::default()
    })
    .await
    .unwrap();
    kit
}

// Python: test_private_images_resolve_in_parent_and_stay_out_of_the_task_log
#[tokio::test]
async fn private_images_resolve_in_the_parent_and_stay_out_of_the_task_log() {
    let resolved = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::clone(&resolved);
    let options = RoomKitOptions {
        media_resolver: Some(MediaResolver::new(move |media, room_id| {
            calls.lock().unwrap().push((media.url, room_id.to_string()));
            async { Ok(Some(vec![1, 2, 3, 4])) }
        })),
        ..RoomKitOptions::default()
    };
    let worker = model("done");
    let kit = kit_with_worker(options, &worker).await;
    let options = DelegateOptions {
        wait: true,
        images: vec![MediaContent::new("photo://local/id", "image/png").unwrap()],
        ..DelegateOptions::default()
    };
    let task = kit
        .delegate(&room("p"), &id("worker"), "Describe", options)
        .await
        .unwrap();

    assert_eq!(
        *resolved.lock().unwrap(),
        [("photo://local/id".to_owned(), "p".to_owned())]
    );
    assert_eq!(seen(&worker), [PNG]);
    let (events, messages) = timeline(&kit, &task.child_room_id).await;
    let kept: Vec<EventContent> = vec![
        TextContent::new("Describe").into(),
        TextContent::new("done").into(),
    ];
    assert_eq!(messages, kept);
    let child = kit
        .get_room(&task.child_room_id, roomkit::GetRoomOptions::default())
        .await
        .unwrap();
    let records = format!("{events:?}{:?}", child.metadata);
    assert!(
        !records.contains(PNG) && !records.contains("photo://"),
        "{records}"
    );
    kit.close().await.unwrap();
}

// Python: core/mixins/_child_execution.py `_broadcast_and_collect`, its
// "Image delegation needs a private child room"
#[tokio::test]
async fn images_fail_the_task_of_a_child_room_that_binds_another_channel() {
    let worker = model("done");
    let kit = Arc::new(kit_with_worker(RoomKitOptions::default(), &worker).await);
    kit.register_channel(transport("chat")).unwrap();
    let held = Arc::clone(&kit);
    let joins = move |event: RoomEvent, _context| {
        let kit = Arc::clone(&held);
        async move {
            kit.attach_channel(&event.room_id, &id("chat"), AttachChannelOptions::default())
                .await
                .unwrap();
        }
    };
    kit.hook(HookTrigger::OnRoomCreated, joins, HookOptions::default())
        .unwrap();
    let options = DelegateOptions {
        wait: true,
        images: vec![photo()],
        ..DelegateOptions::default()
    };
    let task = kit
        .delegate(&room("p"), &id("worker"), "Describe", options)
        .await
        .unwrap();

    let result = task.result().unwrap();
    assert_eq!(result.status, TaskStatus::Failed);
    let error = result.error.unwrap_or_default();
    assert!(error.contains("private child room"), "{error}");
    assert_eq!(worker.calls().len(), 0);
}

// Python: test_refuse_unsupported_image_delivery_before_start
#[tokio::test]
async fn images_no_delegation_can_keep_private_are_refused_before_the_start() {
    let kit = RoomKit::new(RoomKitOptions::default());
    let inline = || DelegateOptions {
        wait: true,
        images: vec![photo()],
        ..DelegateOptions::default()
    };
    let refused = [
        DelegateOptions {
            wait: false,
            ..inline()
        },
        DelegateOptions {
            share_channels: Some(vec![id("chat")]),
            ..inline()
        },
        DelegateOptions {
            require_structured_result: true,
            ..inline()
        },
    ];
    for options in refused {
        let error = kit
            .delegate(&room("r"), &id("worker"), "test", options)
            .await
            .unwrap_err();
        assert!(
            matches!(&error, RoomKitError::Value(said) if said.contains("private inline")),
            "{error:?}"
        );
    }
}

// Python: test_invalid_team
#[test]
fn a_team_that_cannot_keep_images_to_the_workers_it_names_is_refused() {
    let named = || one_pass(&["vision"]);
    let refused = [
        one_pass(&["missing"]),
        SupervisorOptions {
            refine_task: true,
            ..named()
        },
        SupervisorOptions {
            strategy: Some(WorkerStrategy::Sequential),
            ..named()
        },
        SupervisorOptions {
            share_channels: Some(vec![id("chat")]),
            ..named()
        },
        SupervisorOptions {
            async_delivery: true,
            ..named()
        },
    ];
    for options in refused {
        let workers = vec![StrategyAgent::id(id("vision"))];
        let error = Supervisor::new(StrategyAgent::id(id("boss")), workers, options)
            .err()
            .unwrap();
        assert!(
            matches!(&error, RoomKitError::Value(said) if said.contains("media_workers")),
            "{error:?}"
        );
    }
}
