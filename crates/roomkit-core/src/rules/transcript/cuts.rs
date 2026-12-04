//! Marks from the voice transport for replies the listener interrupted (§6.4).
use super::{
    FENCED_TAGS, Role, Turn, TurnContent, is_deleted, named_blocks, quoted, without_mark_copies,
};
use crate::model::{
    ChannelId, ChannelType, EventContent, EventId, RoomContext, RoomEvent, Visibility,
};
use std::collections::HashMap;

pub(super) const OPENING: &str = "[The person cut you off during this answer";
pub(super) const NOTE: &str = "[Cut answers, from the runtime: when the person cuts you off, your answer stays whole in the conversation, followed by a mark that says how far they heard it. Only an answer followed by such a mark was cut; every answer of yours without one was heard to its end.]";

/// A framework playback record from a voice binding in the same room.
#[doc(hidden)]
pub fn voice_cut_record(event: &RoomEvent, channel: &ChannelId, context: &RoomContext) -> bool {
    event.status != crate::model::EventStatus::Blocked
        && event.visibility == Visibility::Internal
        && event.source.channel_type == ChannelType::VOICE
        && event.source.participant_id.is_none()
        && event.room_id == context.room.id
        && event
            .metadata
            .get("interrupted")
            .and_then(serde_json::Value::as_bool)
            == Some(true)
        && event
            .metadata
            .get("answer_channel_id")
            .and_then(serde_json::Value::as_str)
            == Some(channel.as_str())
        && event
            .metadata
            .get("answer_responds_to")
            .is_none_or(|key| key.is_string() || key.is_null())
        && context.bindings.iter().any(|b| {
            b.channel_type == ChannelType::VOICE && b.channel_id == event.source.channel_id
        })
        && !is_deleted(event)
}

pub(super) fn mark(turns: &mut [Turn], context: &RoomContext, channel: &ChannelId) -> bool {
    let records: HashMap<_, _> = context
        .recent_events
        .iter()
        .filter(|e| voice_cut_record(e, channel, context))
        .map(|e| {
            (
                e.metadata
                    .get("answer_responds_to")
                    .and_then(serde_json::Value::as_str),
                e,
            )
        })
        .collect();
    if records.is_empty() {
        return false;
    }
    let mut answers = HashMap::new();
    for event in &context.recent_events {
        if event.source.channel_id == *channel && event.r#type == crate::model::EventType::Message {
            answers.insert(event.responds_to.as_ref().map(EventId::as_str), event);
        }
    }
    let mut found = false;
    for (key, record) in records {
        let Some(answer) = answers.get(&key) else {
            continue;
        };
        if is_deleted(answer) || record.index < answer.index {
            continue;
        }
        if let Some(turn) = turns
            .iter_mut()
            .find(|t| t.role == Role::Assistant && t.event_id.as_ref() == Some(&answer.id))
        {
            let previous = std::mem::replace(&mut turn.content, TurnContent::Parts(Vec::new()));
            let mark = heard_mark(record);
            turn.content = match previous {
                TurnContent::Text(text) => TurnContent::Text(format!("{text}\n{mark}")),
                parts @ TurnContent::Parts(_) => parts.followed_by(&mark),
            };
            found = true;
        }
    }
    found
}

#[expect(
    clippy::cast_precision_loss,
    reason = "spoken character counts and time are estimates"
)]
fn heard_mark(record: &RoomEvent) -> String {
    let ms = record
        .metadata
        .get("played_ms")
        .and_then(serde_json::Value::as_f64)
        .unwrap_or(0.0)
        .max(0.0);
    let when = format!("{OPENING}, {:.1} s in", ms / 1000.0);
    if ms == 0.0 {
        return format!("{when}: they heard little or none of it.]");
    }
    let text = if let EventContent::Text(t) = &record.content {
        &t.body
    } else {
        ""
    };
    let words: Vec<_> = text.split_whitespace().collect();
    let size = |w: &str| {
        w.chars()
            .filter(|c| c.is_alphanumeric() || *c == '_')
            .count()
    };
    let share = record
        .metadata
        .get("played_percentage")
        .and_then(serde_json::Value::as_f64)
        .filter(|p| (0.0..=100.0).contains(p));
    let mut budget = share.map_or(11.0 * ms / 1000.0, |p| {
        p * words.iter().map(|w| size(w)).sum::<usize>() as f64 / 100.0
    }) + 1.0;
    let mut heard: Vec<_> = words
        .into_iter()
        .take_while(|w| {
            budget -= size(w) as f64;
            budget >= 0.0
        })
        .collect();
    let n = if share.is_some() {
        heard
            .iter()
            .enumerate()
            .rev()
            .filter(|(_, w)| size(w) > 0)
            .nth(2)
            .map_or(0, |(i, _)| i + 1)
    } else if heard.iter().any(|w| size(w) > 0) {
        heard.len()
    } else {
        0
    };
    if n == 0 {
        return format!("{when}: they heard little or none of it.]");
    }
    heard.truncate(n);
    let heard = named_blocks(&without_mark_copies(&heard.join(" ")), FENCED_TAGS);
    let heard = if heard.chars().count() > 400 {
        let tail: String = heard.chars().skip(heard.chars().count() - 399).collect();
        let tail = tail
            .split_once(' ')
            .filter(|(w, _)| w.chars().count() < 200)
            .map_or(tail.as_str(), |(_, rest)| rest);
        format!("…{}", tail.trim_start())
    } else {
        heard
    };
    format!(
        "{when}: they heard it up to {} and not the rest.]",
        quoted(&heard, 400)
    )
}
