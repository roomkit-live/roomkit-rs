//! Native edits and deletes on a channel that changes a platform's message
//! by the id the platform gave it (RFC §5.13, §6.6, §10.3), Python's
//! `roomkit.core._native_changes`.
//!
//! Such a channel's delivery of a message leaves the platform's ids recorded
//! on the message's event, a success included. A change of the message is
//! then handed to the channel natively, those ids set on it, when the change
//! can be made there: an edit of a text sent as one message to a new text, a
//! delete of whatever was sent. Any other change reaches the channel as its
//! text form, as it reaches a channel that supports no change.

use std::collections::BTreeMap;

use serde_json::Value;

use crate::model::{
    ChannelBinding, ChannelCapabilities, ChannelId, DeleteContent, DeliveryResult, EditContent,
    EventContent, Metadata, RoomEvent,
};

/// The metadata key of a provider's result naming every platform message a
/// send left, in order, its first the result's `provider_message_id`
/// (RFC §5.13).
const SENT_MESSAGE_IDS: &str = "sent_message_ids";

/// Whether `binding`'s channel changes a platform's message by the id the
/// platform gave it, rather than by the event's own id.
#[must_use]
pub(crate) fn changes_by_provider_ids(binding: &ChannelBinding) -> bool {
    binding.capabilities.changes_by_provider_message_id
}

/// Whether `content` is an edit or a delete.
#[must_use]
pub(crate) fn is_change(content: &EventContent) -> bool {
    matches!(content, EventContent::Edit(_) | EventContent::Delete(_))
}

/// The ids the platform gave the messages a delivery left sent, read off its
/// outcome in the serialized form: every id its provider's result names in
/// `metadata.sent_message_ids`, else its `provider_message_id`; none for a
/// delivery that left nothing, nor for an outcome, or a provider result, a
/// store holds as anything but an object (RFC §5.13).
#[must_use]
pub(crate) fn delivered_ids(outcome: Option<&Value>) -> Vec<String> {
    let Some(outcome) = outcome.filter(|outcome| outcome.is_object()) else {
        return Vec::new();
    };
    let provider_result = outcome
        .get("provider_result")
        .filter(|result| !result.is_null());
    if provider_result.is_some_and(|result| !result.is_object()) {
        return Vec::new();
    }
    let sent = provider_result
        .and_then(|result| result.get("metadata"))
        .and_then(|metadata| metadata.get(SENT_MESSAGE_IDS))
        .and_then(Value::as_array);
    if let Some(sent) = sent {
        let ids: Vec<String> = sent
            .iter()
            .filter_map(Value::as_str)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .collect();
        if !ids.is_empty() && ids.len() == sent.len() {
            return ids;
        }
    }
    outcome
        .get("provider_message_id")
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty())
        .map(|id| vec![id.to_owned()])
        .unwrap_or_default()
}

/// The outcomes of `event`'s delivery set its event keeps, a success
/// included, in the serialized form: those of the `targets` whose channel
/// changes a message by the platform's id, and whose delivery left an id
/// there. Nothing for a change, which no change targets.
#[must_use]
pub(crate) fn ids_to_record<'a>(
    event: &RoomEvent,
    results: &BTreeMap<ChannelId, DeliveryResult>,
    targets: impl IntoIterator<Item = &'a ChannelBinding>,
) -> Metadata {
    if is_change(&event.content) {
        return Metadata::new();
    }
    let by_id: Vec<&ChannelId> = targets
        .into_iter()
        .filter(|binding| changes_by_provider_ids(binding))
        .map(|binding| &binding.channel_id)
        .collect();
    results
        .iter()
        .filter(|(channel_id, _)| by_id.contains(channel_id))
        .filter_map(|(channel_id, result)| {
            let outcome = serde_json::to_value(result).ok()?;
            (!delivered_ids(Some(&outcome)).is_empty()).then(|| (channel_id.to_string(), outcome))
        })
        .collect()
}

/// `content` as `binding`'s channel is handed it natively, the ids its
/// delivery of the target left set on it; `None` when the channel takes its
/// text form instead (RFC §6.6).
///
/// `target_read` is the target as the change's commit read it, before the
/// change; `recorded` its delivery outcomes as stored when the change is
/// delivered. An edit is native for a text the channel sent as one message
/// and a text new content; a delete for every message it sent, a delivery
/// that failed part way through included.
#[must_use]
pub(crate) fn native_change(
    content: &EventContent,
    target_read: Option<&RoomEvent>,
    recorded: &Metadata,
    binding: &ChannelBinding,
) -> Option<EventContent> {
    let outcome = recorded.get(binding.channel_id.as_str());
    let ids = delivered_ids(outcome);
    if ids.is_empty() {
        return None;
    }
    match content {
        EventContent::Delete(delete) => Some(EventContent::Delete(DeleteContent {
            target_provider_message_ids: Some(ids),
            ..delete.clone()
        })),
        EventContent::Edit(edit) => {
            let sent_whole =
                outcome.and_then(|outcome| outcome.get("status")) == Some(&Value::from("sent"));
            let texts = target_read
                .is_some_and(|target| matches!(target.content, EventContent::Text(_)))
                && matches!(*edit.new_content, EventContent::Text(_));
            (sent_whole && ids.len() == 1 && texts).then(|| {
                EventContent::Edit(EditContent {
                    target_provider_message_ids: Some(ids),
                    ..edit.clone()
                })
            })
        }
        EventContent::Text(_)
        | EventContent::Rich(_)
        | EventContent::Media(_)
        | EventContent::Location(_)
        | EventContent::Audio(_)
        | EventContent::Video(_)
        | EventContent::Composite(_)
        | EventContent::System(_)
        | EventContent::Template(_)
        | EventContent::ToolCall(_) => None,
    }
}

/// `event` as a pass takes it: a change names no platform id as it arrives,
/// which the framework alone sets, on the change it hands a target that
/// changes by them (RFC §6.6). Python's `without_target_ids`.
#[must_use]
pub(crate) fn without_target_ids(mut event: RoomEvent) -> RoomEvent {
    match &mut event.content {
        EventContent::Edit(edit) => edit.target_provider_message_ids = None,
        EventContent::Delete(delete) => delete.target_provider_message_ids = None,
        EventContent::Text(_)
        | EventContent::Rich(_)
        | EventContent::Media(_)
        | EventContent::Location(_)
        | EventContent::Audio(_)
        | EventContent::Video(_)
        | EventContent::Composite(_)
        | EventContent::System(_)
        | EventContent::Template(_)
        | EventContent::ToolCall(_) => {}
    }
    event
}

/// Whether `capabilities` declare `change` natively.
#[must_use]
pub(crate) fn declares(change: &EventContent, capabilities: &ChannelCapabilities) -> bool {
    match change {
        EventContent::Edit(_) => capabilities.supports_edit,
        EventContent::Delete(_) => capabilities.supports_delete,
        EventContent::Text(_)
        | EventContent::Rich(_)
        | EventContent::Media(_)
        | EventContent::Location(_)
        | EventContent::Audio(_)
        | EventContent::Video(_)
        | EventContent::Composite(_)
        | EventContent::System(_)
        | EventContent::Template(_)
        | EventContent::ToolCall(_) => false,
    }
}

/// `capabilities` as those of a channel that supports no change: a change
/// reaches it as its text form (RFC §6.6).
#[must_use]
pub(crate) fn without_changes(capabilities: &ChannelCapabilities) -> ChannelCapabilities {
    ChannelCapabilities {
        supports_edit: false,
        supports_delete: false,
        ..capabilities.clone()
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::model::{
        ChannelCategory, ChannelDirection, ChannelType, DeliveryResultStatus, EventId, EventSource,
        EventType, MediaContent, RoomId, TextContent, Timestamp,
    };

    fn binding(by_ids: bool) -> ChannelBinding {
        let mut binding = ChannelBinding::at(
            ChannelId::new("phone").unwrap(),
            RoomId::new("room-1").unwrap(),
            ChannelType::WEBSOCKET,
            ChannelCategory::Transport,
            ChannelDirection::Bidirectional,
            Timestamp::UNIX_EPOCH,
        );
        binding.capabilities.supports_edit = true;
        binding.capabilities.supports_delete = true;
        binding.capabilities.changes_by_provider_message_id = by_ids;
        binding
    }

    fn target(content: impl Into<EventContent>) -> RoomEvent {
        RoomEvent::at(
            EventId::new("evt-1").unwrap(),
            RoomId::new("room-1").unwrap(),
            EventType::Message,
            EventSource::new(ChannelId::new("console").unwrap(), ChannelType::WEBSOCKET),
            content,
            Timestamp::UNIX_EPOCH,
        )
    }

    fn sent(status: &str, id: Option<&str>, sent_ids: Option<Value>) -> Metadata {
        let mut metadata = serde_json::Map::new();
        if let Some(sent_ids) = sent_ids {
            metadata.insert(SENT_MESSAGE_IDS.to_owned(), sent_ids);
        }
        let outcome = json!({
            "channel_id": "phone",
            "status": status,
            "provider_message_id": id,
            "provider_result": {"success": status == "sent", "provider_message_id": id,
                                "metadata": metadata},
        });
        Metadata::from_iter([("phone".to_owned(), outcome)])
    }

    fn edit(new_content: impl Into<EventContent>) -> EventContent {
        EventContent::Edit(EditContent::new(
            EventId::new("evt-1").unwrap(),
            new_content,
        ))
    }

    fn delete() -> EventContent {
        EventContent::Delete(DeleteContent::new(EventId::new("evt-1").unwrap()))
    }

    fn ids_of(change: Option<EventContent>) -> Option<Vec<String>> {
        match change? {
            EventContent::Edit(edit) => edit.target_provider_message_ids,
            EventContent::Delete(delete) => delete.target_provider_message_ids,
            other @ (EventContent::Text(_)
            | EventContent::Rich(_)
            | EventContent::Media(_)
            | EventContent::Location(_)
            | EventContent::Audio(_)
            | EventContent::Video(_)
            | EventContent::Composite(_)
            | EventContent::System(_)
            | EventContent::Template(_)
            | EventContent::ToolCall(_)) => {
                panic!("not a change: {other:?}")
            }
        }
    }

    /// RFC §6.6, Python's `test_a_change_is_native_only_with_the_ids_it_needs`:
    /// an edit is native for a text sent as one message, edited to a text; a
    /// delete for every message the send left on the platform.
    #[test]
    fn a_change_is_native_only_with_the_ids_it_needs() {
        let one = sent("sent", Some("m1"), Some(json!(["m1"])));
        let split = sent("sent", Some("m1"), Some(json!(["m1", "m2"])));
        let partly = sent("failed", Some("m1"), Some(json!(["m1"])));
        let no_id = sent("sent", None, None);
        let never = sent("failed", None, None);
        let text = || TextContent::new("Hi");
        let file = || MediaContent::new("https://example.com/a.jpg", "image/jpeg").unwrap();
        let cases: [(&str, &Metadata, EventContent, Option<Vec<&str>>); 10] = [
            ("edit of one message", &one, edit(text()), Some(vec!["m1"])),
            ("delete of one message", &one, delete(), Some(vec!["m1"])),
            (
                "delete of a split message",
                &split,
                delete(),
                Some(vec!["m1", "m2"]),
            ),
            (
                "delete of a partly sent message",
                &partly,
                delete(),
                Some(vec!["m1"]),
            ),
            ("edit of a split message", &split, edit(text()), None),
            ("edit of a partly sent message", &partly, edit(text()), None),
            ("edit to a file", &one, edit(file()), None),
            (
                "edit of a message sent without an id",
                &no_id,
                edit(text()),
                None,
            ),
            (
                "delete of a message sent without an id",
                &no_id,
                delete(),
                None,
            ),
            ("delete of a message never sent", &never, delete(), None),
        ];
        let read = target(TextContent::new("Hello"));
        for (case, recorded, change, expected) in cases {
            let native = native_change(&change, Some(&read), recorded, &binding(true));
            let expected = expected.map(|ids| ids.into_iter().map(str::to_owned).collect());
            assert_eq!(ids_of(native), expected, "{case}");
        }
    }

    /// An edit of a target that was not a text, as its commit read it, is
    /// its text form; a delete of it is native.
    #[test]
    fn an_edit_of_a_target_that_was_no_text_is_its_text_form() {
        let one = sent("sent", Some("m1"), None);
        let file = MediaContent::new("https://example.com/a.jpg", "image/jpeg").unwrap();
        let read = target(file);
        let edited = native_change(
            &edit(TextContent::new("Hi")),
            Some(&read),
            &one,
            &binding(true),
        );
        assert_eq!(edited, None);
        let deleted = native_change(&delete(), Some(&read), &one, &binding(true));
        assert_eq!(ids_of(deleted), Some(vec!["m1".to_owned()]));
    }

    /// RFC §5.13: `sent_message_ids` names the ids when it holds a non-empty
    /// list of non-empty strings, else the outcome's `provider_message_id`.
    #[test]
    fn the_ids_a_delivery_left_are_read_off_its_outcome() {
        let ids = |sent_ids: Option<Value>, id: Option<&str>| {
            let recorded = sent("sent", id, sent_ids);
            delivered_ids(recorded.get("phone"))
        };
        assert_eq!(ids(Some(json!(["m1", "m2"])), Some("m1")), ["m1", "m2"]);
        assert_eq!(ids(None, Some("m1")), ["m1"]);
        assert_eq!(ids(Some(json!([])), Some("m1")), ["m1"]);
        assert_eq!(ids(Some(json!(["m1", 2])), Some("m1")), ["m1"]);
        assert_eq!(ids(Some(json!(["m1", ""])), Some("m1")), ["m1"]);
        assert_eq!(ids(Some(json!("m1")), Some("m1")), ["m1"]);
        assert_eq!(ids(None, Some("")), Vec::<String>::new());
        assert_eq!(ids(None, None), Vec::<String>::new());
        assert_eq!(delivered_ids(None), Vec::<String>::new());
        // An outcome, or a provider result, a store holds as anything but an
        // object names none, whatever else it holds.
        let odd = |outcome: Value| delivered_ids(Some(&outcome));
        assert_eq!(odd(json!("sent")), Vec::<String>::new());
        let beside =
            json!({"status": "sent", "provider_message_id": "p-7", "provider_result": "x"});
        assert_eq!(odd(beside), Vec::<String>::new());
        let null = json!({"status": "sent", "provider_message_id": "p-7", "provider_result": null});
        assert_eq!(odd(null), ["p-7"]);
    }

    /// Only the outcomes of the targets that change by the platform's id,
    /// with an id, are kept; a change keeps none.
    #[test]
    fn a_set_keeps_the_ids_of_its_targets_that_change_by_them() {
        let phone = binding(true);
        let mut kiosk = binding(false);
        kiosk.channel_id = ChannelId::new("kiosk").unwrap();
        let outcome = |channel: &str, id: Option<&str>| {
            let mut result =
                DeliveryResult::new(ChannelId::new(channel).unwrap(), DeliveryResultStatus::Sent);
            result.provider_message_id = id.map(str::to_owned);
            (ChannelId::new(channel).unwrap(), result)
        };
        let results =
            BTreeMap::from([outcome("phone", Some("p-1")), outcome("kiosk", Some("k-1"))]);
        let message = target(TextContent::new("Hello"));
        let kept = ids_to_record(&message, &results, [&phone, &kiosk]);
        assert_eq!(kept.keys().collect::<Vec<_>>(), ["phone"]);
        assert_eq!(kept["phone"]["provider_message_id"], json!("p-1"));

        let unsent = BTreeMap::from([outcome("phone", None)]);
        assert!(ids_to_record(&message, &unsent, [&phone]).is_empty());
        let mut change = message.clone();
        change.content = delete();
        assert!(ids_to_record(&change, &results, [&phone, &kiosk]).is_empty());
    }
}
