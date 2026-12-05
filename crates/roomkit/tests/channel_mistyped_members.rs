//! A channel's parse or answer holding a channel data member of another
//! type than it takes, set past its model's check: refused where the
//! channel hands it over, in Python's class and words, naming the member and
//! never its value (RFC §5.4). Python: `tests/test_channel_mistyped_members.py`
//! and `tests/test_turns_failures.py::
//! test_an_answer_holding_a_member_of_another_type_fails_the_turn_naming_it`.

#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use pretty_assertions::assert_eq;
use roomkit::model::hook::AllowOptions;
use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelId, ChannelOutput, ChannelType, EventContent,
    EventDirection, EventSource, HookResult, InboundMessage, RoomContext, RoomEvent, RoomId,
    TextContent,
};
use roomkit::store::ListEventsOptions;
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ConversationStore, CreateRoomOptions, HookOptions,
    HookTrigger, ProcessInboundOptions, RoomKit, RoomKitError, RoomKitOptions,
    default_inbound_event,
};
use serde_json::{Value, json};

const SECRET: &str = "s3cr3t-value";
const REFUSAL: &str =
    "channel data's key \"thread_id\" is its member's, which takes a text or null, not an object";

fn id(name: &str) -> ChannelId {
    ChannelId::new(name).unwrap()
}

fn room_id() -> RoomId {
    RoomId::new("r1").unwrap()
}

/// `event` with its `thread_id` holding an object, past the model's check.
fn mistyped(mut event: RoomEvent) -> RoomEvent {
    let value: Value = json!({ "token": SECRET });
    event
        .channel_data
        .extra_data
        .insert("thread_id".to_owned(), value);
    event
}

/// Where a channel hands over what holds the mistyped member.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Door {
    None,
    Parse,
    OnEvent,
    Deliver,
}

#[derive(Clone)]
struct Mistyping {
    id: &'static str,
    category: ChannelCategory,
    door: Door,
    delivered: Arc<Mutex<Vec<String>>>,
}

impl Mistyping {
    fn new(id: &'static str, category: ChannelCategory, door: Door) -> Self {
        Self {
            id,
            category,
            door,
            delivered: Arc::default(),
        }
    }

    fn reply(&self, event: &RoomEvent) -> RoomEvent {
        let source = EventSource {
            direction: EventDirection::Outbound,
            ..EventSource::new(self.channel_id(), self.channel_type())
        };
        mistyped(RoomEvent::new(
            event.room_id.clone(),
            source,
            TextContent::new("reply"),
        ))
    }

    fn answering(&self, event: &RoomEvent) -> ChannelOutput {
        ChannelOutput {
            responded: true,
            response_events: vec![self.reply(event)],
            ..ChannelOutput::empty()
        }
    }
}

impl Channel for Mistyping {
    fn channel_id(&self) -> ChannelId {
        id(self.id)
    }

    fn channel_type(&self) -> ChannelType {
        if self.category == ChannelCategory::Intelligence {
            ChannelType::AI
        } else {
            ChannelType::SMS
        }
    }

    fn category(&self) -> ChannelCategory {
        self.category
    }

    fn recipient_key(&self) -> Option<String> {
        None
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        let event = default_inbound_event(self, &message, &context);
        ready(Ok(if self.door == Door::Parse {
            mistyped(event)
        } else {
            event
        }))
    }

    fn on_event(
        &self,
        event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        let answers = self.door == Door::OnEvent && event.source.channel_id != self.channel_id();
        ready(Ok(if answers {
            self.answering(&event)
        } else {
            ChannelOutput::empty()
        }))
    }

    fn deliver(
        &self,
        event: RoomEvent,
        _binding: ChannelBinding,
        _context: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        if let EventContent::Text(text) = &event.content {
            self.delivered.lock().unwrap().push(text.body.clone());
        }
        ready(Ok(if self.door == Door::Deliver {
            self.answering(&event)
        } else {
            ChannelOutput::empty()
        }))
    }
}

/// A kit of `channels` in room `r1`, and the channels whose events its
/// `BEFORE_BROADCAST` hook saw.
async fn room(channels: &[Mistyping]) -> (RoomKit, Arc<Mutex<Vec<String>>>) {
    let kit = RoomKit::new(RoomKitOptions::default());
    for channel in channels {
        kit.register_channel(channel.clone()).unwrap();
    }
    kit.create_room(CreateRoomOptions {
        room_id: Some(room_id()),
        ..Default::default()
    })
    .await
    .unwrap();
    for channel in channels {
        kit.attach_channel(
            &room_id(),
            &channel.channel_id(),
            AttachChannelOptions::default(),
        )
        .await
        .unwrap();
    }
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let noted = Arc::clone(&seen);
    kit.hook(
        HookTrigger::BeforeBroadcast,
        move |event: RoomEvent, _| {
            noted
                .lock()
                .unwrap()
                .push(event.source.channel_id.to_string());
            async { HookResult::allow(AllowOptions::default()) }
        },
        HookOptions::default(),
    )
    .unwrap();
    (kit, seen)
}

async fn process(kit: &RoomKit) -> Result<roomkit::InboundResult, RoomKitError> {
    let message = InboundMessage::new(id("sms1"), "u1", TextContent::new("hi"));
    let options = ProcessInboundOptions {
        room_id: Some(room_id()),
        ..Default::default()
    };
    kit.process_inbound(message, options).await
}

/// The room's messages, by channel and text.
async fn messages(kit: &RoomKit) -> Vec<(String, String)> {
    let events = kit
        .store()
        .list_events(&room_id(), ListEventsOptions::default())
        .await
        .unwrap();
    events
        .iter()
        .filter(|event| event.source.channel_id.as_str() != "system")
        .filter_map(|event| {
            if let EventContent::Text(text) = &event.content {
                Some((event.source.channel_id.to_string(), text.body.clone()))
            } else {
                None
            }
        })
        .collect()
}

/// Python: `test_a_parsed_event_holding_a_mistyped_member_is_refused_before_any_hook`:
/// the event a channel's parse built is refused at once, as Python's
/// `ValueError`, in its words: no resolver or hook reads it, nothing is
/// stored or delivered.
#[tokio::test]
async fn a_parsed_event_holding_a_mistyped_member_is_refused_before_any_hook() {
    let peer = Mistyping::new("ws1", ChannelCategory::Transport, Door::None);
    let channels = [
        Mistyping::new("sms1", ChannelCategory::Transport, Door::Parse),
        peer.clone(),
    ];
    let (kit, seen) = room(&channels).await;

    let refused = process(&kit).await.map(drop);

    let stored = messages(&kit).await;
    kit.close().await.unwrap();
    assert_eq!(
        (
            refused,
            seen.lock().unwrap().clone(),
            stored,
            peer.delivered.lock().unwrap().clone()
        ),
        (
            Err(RoomKitError::Value(REFUSAL.to_owned())),
            vec![],
            vec![],
            vec![]
        )
    );
}

/// Python: `test_an_answer_holding_a_mistyped_member_fails_its_channel_s_delivery`:
/// a channel's answer from its `on_event` or its `deliver` holding such a
/// member fails that channel's delivery as Python's `ValueError`, in its
/// words: the reaction is dropped before the event reaches the channel; a
/// delivery's answer once it reached it.
#[tokio::test]
async fn an_answer_holding_a_mistyped_member_fails_its_channel_s_delivery() {
    for (door, delivered) in [(Door::OnEvent, vec![]), (Door::Deliver, vec!["hi"])] {
        let peer = Mistyping::new("ws1", ChannelCategory::Transport, door);
        let channels = [
            Mistyping::new("sms1", ChannelCategory::Transport, Door::None),
            peer.clone(),
        ];
        let (kit, _) = room(&channels).await;

        let result = process(&kit).await.unwrap();

        let stored = messages(&kit).await;
        kit.close().await.unwrap();
        let failed = result.delivery_results[&id("ws1")].error.clone().unwrap();
        assert_eq!(
            (
                (failed.code.as_str(), failed.message.as_str()),
                stored,
                peer.delivered.lock().unwrap().clone()
            ),
            (
                ("ValueError", REFUSAL),
                vec![("sms1".to_owned(), "hi".to_owned())],
                delivered
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
            )
        );
    }
}

/// Python: `test_an_answer_holding_a_member_of_another_type_fails_the_turn_naming_it`:
/// an agent's answer holding such a member cannot cross the turn backend:
/// its turn fails as Python's `TypeError`, in its words.
#[tokio::test]
async fn an_agent_s_answer_holding_a_mistyped_member_fails_its_turn_naming_it() {
    let channels = [
        Mistyping::new("sms1", ChannelCategory::Transport, Door::None),
        Mistyping::new("ai1", ChannelCategory::Intelligence, Door::OnEvent),
    ];
    let (kit, _) = room(&channels).await;

    let result = process(&kit).await.unwrap();

    let stored = messages(&kit).await;
    kit.close().await.unwrap();
    let failed = result.delivery_results[&id("ai1")].error.clone().unwrap();
    assert_eq!(
        (failed.code, failed.message, stored),
        (
            "TypeError".to_owned(),
            format!("The turn's output cannot cross the turn backend: {REFUSAL}"),
            vec![("sms1".to_owned(), "hi".to_owned())]
        )
    );
}

/// Python: `test_a_delivery_s_refused_answer_never_opens_its_channel_s_breaker`:
/// the channel delivered each event before its answer was refused, so its
/// circuit breaker counts the deliveries: the next ones go on failing with
/// the refusal, never with `circuit_breaker_open`.
#[tokio::test]
async fn a_delivery_s_refused_answer_never_opens_its_channel_s_breaker() {
    let channels = [
        Mistyping::new("sms1", ChannelCategory::Transport, Door::None),
        Mistyping::new("ws1", ChannelCategory::Transport, Door::Deliver),
    ];
    let (kit, _) = room(&channels).await;

    let mut failures = Vec::new();
    for _ in 0..7 {
        let result = process(&kit).await.unwrap();
        let error = result.delivery_results[&id("ws1")].error.clone().unwrap();
        failures.push((error.code, error.message));
    }

    kit.close().await.unwrap();
    assert_eq!(
        failures,
        vec![("ValueError".to_owned(), REFUSAL.to_owned()); 7]
    );
}
