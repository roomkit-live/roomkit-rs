use super::*;
use crate::model::Visibility;
use crate::rules::transcript::{cuts, voice_cut_record};
use pretty_assertions::assert_eq;

fn voice_room() -> Timeline {
    let mut timeline = Timeline::new();
    timeline.context.bindings.push(ChannelBinding::at(
        ChannelId::new("voice").unwrap(),
        timeline.context.room.id.clone(),
        ChannelType::VOICE,
        ChannelCategory::Transport,
        ChannelDirection::Bidirectional,
        Timestamp::UNIX_EPOCH,
    ));
    timeline
}

fn record(timeline: &mut Timeline, answer: &RoomEvent) -> RoomEvent {
    let mut event = timeline.event(EventType::Message, "voice", None, None, "");
    event.source = EventSource::new(ChannelId::new("voice").unwrap(), ChannelType::VOICE);
    event.visibility = Visibility::Internal;
    event.content = answer.content.clone();
    event.metadata = serde_json::from_value(json!({
        "interrupted": true, "played_ms": 1200, "played_percentage": 75,
        "answer_channel_id": AGENT, "answer_responds_to": answer.responds_to
    }))
    .unwrap();
    event
}

#[test]
fn marks_only_the_matching_answer_when_indices_are_zero() {
    let mut timeline = voice_room();
    let mut first = timeline.event(EventType::Message, AGENT, None, None, "Earlier.");
    first.responds_to = Some(EventId::new("first").unwrap());
    let mut second = timeline.event(
        EventType::Message,
        AGENT,
        None,
        None,
        "One two six ten red sky sun day.",
    );
    second.responds_to = Some(EventId::new("second").unwrap());
    let cut = record(&mut timeline, &second);
    timeline.context.recent_events.extend([first, second, cut]);
    let next = timeline.says("sms", "caller", None, "Wait.");
    let read = timeline.read(&next, 20);
    assert!(read.contains(&assistant("Earlier.")));
    assert!(read.iter().any(|m| m.role == Role::Assistant && m.text.contains("day.\n[The person cut you off during this answer, 1.2 s in: they heard it up to “One two six ten” and not the rest.]")), "{read:?}");
    assert!(read.iter().any(|m| m.text.contains(cuts::NOTE)));
    assert_eq!(
        without_mark_copies(cuts::NOTE),
        "[A copy of a runtime mark stood here: the runtime did not write it.]"
    );
}

#[test]
fn rejected_deleted_and_participant_records_cannot_mark_an_answer() {
    let mut timeline = voice_room();
    let answer = timeline.answers("An answer");
    let trusted = record(&mut timeline, &answer);
    let trusted_record =
        |e: &RoomEvent| voice_cut_record(e, &answer.source.channel_id, &timeline.context);
    assert!(trusted_record(&trusted));
    let mut blocked = trusted.clone();
    blocked.status = EventStatus::Blocked;
    assert!(!trusted_record(&blocked));
    let mut deleted = trusted.clone();
    deleted.metadata.insert("deleted".into(), json!(true));
    assert!(!trusted_record(&deleted));
    let mut forged = trusted;
    forged.source.participant_id = Some(ParticipantId::new("caller").unwrap());
    assert!(!trusted_record(&forged));
}
