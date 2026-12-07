//! Python: `tests/test_tool_result_images.py`, what a scenario cannot say.

use pretty_assertions::assert_eq;
use roomkit::model::{Metadata, RoomId};
use roomkit_core::rules::transcript::turn_notes;

use super::*;
use crate::tools::ToolResultPart;

const PNG: &str = "data:image/png;base64,iVBORw0KGgo=";

fn room() -> RoomId {
    RoomId::new("r1").unwrap()
}

fn images(url: &str) -> ToolResult {
    ToolResult::Parts(vec![ToolResultPart::Image(AiImagePart::new(url))])
}

fn replayed(memory: &ToolUsageMemory) -> Vec<String> {
    memory
        .media(&room())
        .replayed
        .into_iter()
        .filter_map(|part| match part {
            AiContentPart::Image(image) => Some(image.url),
            AiContentPart::Text(_)
            | AiContentPart::Thinking(_)
            | AiContentPart::ToolCall(_)
            | AiContentPart::ToolResult(_) => None,
        })
        .collect()
}

// Python: test_only_an_inline_image_every_provider_takes_is_replayed, the
// image past any vendor's size; the others are a scenario's
// (tools/only-an-inline-tool-image-of-a-vision-type-is-replayed).
#[test]
fn an_image_past_two_million_characters_is_not_replayed() {
    let head = "data:image/png;base64,";
    let memory = ToolUsageMemory::default();
    let at_bound = format!("{head}{}", "A".repeat(2_000_000 - head.len()));
    memory.record(&room(), "draw", &Metadata::new(), &images(&at_bound), None);
    assert_eq!(replayed(&memory).len(), 1);
    let past = format!("{head}{}", "A".repeat(2_000_000));
    memory.forget_images(&room(), None);
    memory.record(&room(), "draw", &Metadata::new(), &images(&past), None);
    assert_eq!(replayed(&memory), Vec::<String>::new());
}

// Python: test_a_text_result_and_a_seeded_one_bring_no_image. A result read
// back from the store is never recorded: the channel records live calls.
#[test]
fn a_text_result_brings_no_image() {
    let memory = ToolUsageMemory::default();
    memory.record(
        &room(),
        "lookup",
        &Metadata::new(),
        &ToolResult::from("{\"status\": \"shipped\"}"),
        None,
    );
    assert_eq!(memory.media(&room()).replayed, Vec::new());
}

// Python: test_only_a_request_that_replays_images_can_have_them_forgotten.
#[test]
fn only_a_request_that_replays_images_carries_them() {
    let asked = vec![AiMessage::new(AiRole::User, "set my lights to its colours")];
    let mut media = TurnMedia::replaying(vec![
        AiContentPart::Text(AiTextPart::new(TURN_IMAGES_HEADER)),
        AiContentPart::Image(AiImagePart::new(PNG)),
    ]);
    media.place(&asked);
    assert!(carries_turn_images(
        &media.with_turn_images(asked.clone(), asked.len()),
        media.replayed()
    ));
    assert!(!carries_turn_images(&asked, media.replayed()));
}

// Python: test_a_note_a_hook_adds_joins_the_notes_before_the_images, its
// first half: a text input's notes become a part of their own before the
// images, its words the first part.
#[test]
fn a_text_input_s_notes_are_a_part_of_their_own_before_the_images() {
    let notes = turn_notes(&["a".to_owned()]).unwrap();
    let input = AiMessage::new(AiRole::User, format!("set my lights\n\n{notes}"));
    let header = AiContentPart::Text(AiTextPart::new(TURN_IMAGES_HEADER));
    let mut media = TurnMedia::replaying(vec![header.clone()]);
    media.place(std::slice::from_ref(&input));
    let applied = media.with_turn_images(vec![input], 1);
    let AiMessageContent::Parts(parts) = &applied[0].content else {
        panic!("parts");
    };
    let expected = vec![
        AiContentPart::Text(AiTextPart::new("set my lights")),
        AiContentPart::Text(AiTextPart::new(notes)),
        header,
    ];
    assert_eq!(parts, &expected);
}

// Python: _turn_notes.with_turn_images, a conversation that does not end
// on a user message: the images go as a user message of their own.
#[test]
fn images_after_an_assistant_s_message_are_a_user_message_of_their_own() {
    let shown = vec![AiMessage::new(AiRole::Assistant, "done")];
    let image = AiContentPart::Image(AiImagePart::new(PNG));
    let mut media = TurnMedia::replaying(vec![image.clone()]);
    media.place(&shown);
    let applied = media.with_turn_images(shown, 1);
    assert_eq!(applied.len(), 2);
    assert_eq!(applied[1], AiMessage::new(AiRole::User, vec![image]));
}

// Python: tests/test_channels/test_tool_usage_memory.py::TestToolUsageMemory::test_record_revealed_feeds_reveal
#[test]
fn record_revealed_feeds_reveal() {
    let memory = ToolUsageMemory::default();
    memory.record_revealed(&room(), &["spotify_play".to_owned()]);
    assert_eq!(memory.tool_names(&room()), ["spotify_play"]);
}

// Python: tests/test_channels/test_tool_usage_memory.py::TestToolUsageMemory::test_record_revealed_filters_infra_and_shares_the_reveal_cap
#[test]
fn record_revealed_shares_the_reveal_cap() {
    let memory = ToolUsageMemory::default();
    let result = ToolResult::Text("ok".to_owned());
    memory.record(&room(), "tool_used", &Metadata::new(), &result, None);
    let burst: Vec<String> = (0..12).map(|at| format!("tool_{at}")).collect();
    memory.record_revealed(&room(), &burst);
    // The burst ages the older used tool out of their shared recency window.
    assert_eq!(memory.tool_names(&room()), burst);
    memory.record(&room(), "tool_0", &Metadata::new(), &result, None);
    assert_eq!(
        memory.tool_names(&room()).last().map(String::as_str),
        Some("tool_0")
    );
}

// Python: tests/test_channels/test_tool_usage_memory.py::TestToolUsageMemory::test_live_entries_preempt_hydration
#[test]
fn live_entries_preempt_hydration() {
    let memory = ToolUsageMemory::default();
    let result = ToolResult::Text("ok".to_owned());
    memory.record(&room(), "live", &Metadata::new(), &result, None);
    memory.hydrate(&room(), ["stale"].into_iter());
    assert_eq!(memory.tool_names(&room()), ["live"]);
}

// Python: tests/test_channels/test_tool_usage_memory.py::TestToolUsageInContext::test_build_context_hydrates_from_loader_once
#[test]
fn a_room_is_hydrated_once_even_from_nothing() {
    let memory = ToolUsageMemory::default();
    memory.hydrate(&room(), std::iter::empty());
    memory.hydrate(&room(), ["late"].into_iter());
    assert_eq!(memory.tool_names(&room()), Vec::<String>::new());
    memory.forget(&room());
    memory.hydrate(&room(), ["read_again"].into_iter());
    assert_eq!(memory.tool_names(&room()), ["read_again"]);
}

// Python: tests/test_channels/test_tool_usage_memory.py::TestToolUsageMemory::test_seeding_keeps_what_a_result_opened_but_the_pinned_tools
#[test]
fn hydration_keeps_what_a_result_opened_but_the_pinned_tools() {
    use roomkit::model::{ChannelId, ChannelType, EventSource, Timestamp, ToolCallContent};
    let mut call = ToolCallContent::new("lookup", "c0");
    call.references = ["found", "pin"].map(str::to_owned).into();
    let row = RoomEvent::at(
        EventId::new("end").unwrap(),
        room(),
        EventType::ToolCallEnd,
        EventSource::new(ChannelId::new("agent").unwrap(), ChannelType::AI),
        EventContent::ToolCall(call),
        Timestamp::UNIX_EPOCH,
    );
    let pinned = HashSet::from(["lookup", "pin"].map(str::to_owned));
    let kept: Vec<&str> = used_tools(std::iter::once(&row), &pinned).collect();
    assert_eq!(kept, ["lookup", "found"]);
}

// Python: channels/_tool_usage.py's needs_hydration(), which moves no room, and
// _MAX_ROOMS: only a record makes a room the latest
#[test]
fn a_room_that_talks_without_a_call_ages_out() {
    let memory = ToolUsageMemory::default();
    let result = ToolResult::Text("ok".to_owned());
    memory.record(&room(), "used", &Metadata::new(), &result, None);
    for at in 0..MAX_ROOMS - 1 {
        let other = RoomId::new(format!("other-{at}")).unwrap();
        memory.record(&other, "used", &Metadata::new(), &result, None);
    }
    memory.hydrate(&room(), std::iter::empty());
    let last = RoomId::new("last").unwrap();
    memory.record(&last, "used", &Metadata::new(), &result, None);
    assert_eq!(memory.tool_names(&room()), Vec::<String>::new());
    assert_eq!(memory.tool_names(&last), ["used"]);
}

// The bound of channels/_tool_usage.py's _MAX_ROOMS across the rooms a shared
// channel serves, a room with no stored rows counted too. Python's seed() leaves it
// to the next record, holding 150 rooms here until then.
#[test]
fn hydrating_rooms_from_nothing_stays_under_the_rooms_bound() {
    let memory = ToolUsageMemory::default();
    for at in 0..MAX_ROOMS + 50 {
        let room = RoomId::new(format!("room-{at}")).unwrap();
        memory.hydrate(&room, std::iter::empty());
    }
    let kept = memory.by_room.lock().unwrap().len();
    assert_eq!(kept, MAX_ROOMS);
}

// The journal bounds binary content independently of the live replay limit.
#[test]
fn a_large_live_capture_is_restored_only_to_its_own_unambiguous_result() {
    use roomkit::model::{
        ChannelId, ChannelType, EventId, EventSource, Timestamp, ToolCallContent,
    };

    let memory = ToolUsageMemory::default();
    let image = images(&format!("data:image/png;base64,{}", "A".repeat(600_000)));
    memory.record(
        &room(),
        "capture",
        &Metadata::new(),
        &image,
        Some(("trigger", "call")),
    );
    let mut call = ToolCallContent::new("capture", "call");
    call.result = image.clone().into_row_value();
    assert_eq!(call.result[0]["type"], "text");
    let mut row = RoomEvent::at(
        EventId::new("end").unwrap(),
        room(),
        EventType::ToolCallEnd,
        EventSource::new(ChannelId::new("agent").unwrap(), ChannelType::AI),
        EventContent::ToolCall(call),
        Timestamp::UNIX_EPOCH,
    );
    row.index = 8;
    row.responds_to = Some(EventId::new("trigger").unwrap());
    let mut media = memory.media(&room());
    media.restore(std::slice::from_ref(&row), &[(1, 8)], false);
    assert_eq!(media.results().get(&1), Some(&image));
    assert_eq!(media.replayed(), []);

    let mut other = row.clone();
    other.index = 11;
    let mut ambiguous = memory.media(&room());
    ambiguous.restore(&[row, other], &[(1, 8), (4, 11)], false);
    assert!(ambiguous.results().is_empty());
    assert_ne!(ambiguous.replayed(), []);
}

#[test]
fn stored_captures_survive_rotation_and_restart_only_in_the_selected_history() {
    use roomkit::model::{
        ChannelId, ChannelType, EventId, EventSource, Timestamp, ToolCallContent,
    };
    let live = ToolUsageMemory::default();
    let mut rows = Vec::new();
    let mut positions = Vec::new();
    for index in 1..=4u64 {
        let trigger = format!("turn-{index}");
        let url = format!("{PNG}{index}");
        let result = ToolResult::Parts(vec![
            ToolResultPart::Text(AiTextPart::new(format!("capture {index}"))),
            ToolResultPart::Image(AiImagePart::new(url)),
        ]);
        live.record(
            &room(),
            "capture",
            &Metadata::new(),
            &result,
            Some((&trigger, "same-id")),
        );
        let mut call = ToolCallContent::new("capture", "same-id");
        call.result = result.into_row_value();
        let mut row = RoomEvent::at(
            EventId::new(format!("end-{index}")).unwrap(),
            room(),
            EventType::ToolCallEnd,
            EventSource::new(ChannelId::new("agent").unwrap(), ChannelType::AI),
            EventContent::ToolCall(call),
            Timestamp::UNIX_EPOCH,
        );
        row.index = index;
        row.responds_to = Some(EventId::new(trigger).unwrap());
        rows.push(row);
        positions.push((2 * usize::try_from(index).unwrap(), index));
    }
    let mut limited = live.media(&room());
    limited.restore(&rows, &positions, false);
    assert_eq!(limited.results().len(), 2);
    let mut full = live.media(&room());
    full.restore(&rows, &positions, true);
    assert_eq!(full.results().len(), 4);
    assert_eq!(full.replayed(), []);
    let cold = ToolUsageMemory::default();
    let mut reopened = cold.media(&room());
    reopened.restore(&rows, &positions, true);
    assert_eq!(reopened.results(), full.results());
    let mut compacted = cold.media(&room());
    compacted.restore(&rows, &positions[2..], true);
    assert_eq!(compacted.results().len(), 2);
    cold.forget_images(&room(), Some(3));
    let mut after_refusal = cold.media(&room());
    after_refusal.restore(&rows, &positions, true);
    assert_eq!(after_refusal.results().len(), 1);
    assert_eq!(after_refusal.results()[&8], full.results()[&8]);
}
