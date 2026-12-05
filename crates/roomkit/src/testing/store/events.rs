//! A room's timeline: commits, reads, updates and hard deletes (RFC §8.1,
//! §10.3, §13.4, §14.1, §14.3).

use crate::model::{
    ChannelId, CompositeContent, DeleteContent, EditContent, EventContent, EventStatus, EventType,
    MediaContent, Room, RoomEvent, RoomId, TextContent, Timestamp, ToolCallContent,
};
use crate::store::{DeleteEventOptions, GetConversationOptions, ListEventsOptions};
use crate::{ConversationStore, EventFilter, StoreError};
use serde_json::json;

use super::{
    Held, Open, channel, commit, edit_of, event, event_id, event_stored, ids, reply, room_id,
    with_events, with_room,
};

/// `evt_0` as an edit to its text `text` leaves it.
fn edited(text: &str) -> RoomEvent {
    RoomEvent {
        content: TextContent::new(text).into(),
        ..event(0)
    }
}

/// A delete that takes the replies, or not.
fn cascading(cascade_replies: bool) -> DeleteEventOptions {
    DeleteEventOptions { cascade_replies }
}

/// `room_1` holding `evt_0` and its reply `evt_1`.
async fn with_thread<T: Held>(open: Open<'_, T>) -> T {
    with_events(open, vec![event(0), reply(1, 0)]).await
}

/// An event is read back as it was committed, every field.
async fn an_event_is_read_as_it_was_committed<T: Held>(open: Open<'_, T>) {
    let mut committed = event(0);
    committed.status = EventStatus::Delivered;
    committed.addressed_to = Some(vec![channel("ai")]);
    committed.correlation_id = Some("crm_77".to_owned());
    committed.created_at = Timestamp::from_unix_millis(1_792_677_780_250).unwrap();
    committed
        .metadata
        .insert("tags".to_owned(), json!(["a", 1, null]));
    committed.channel_data.thread_id = Some("1189".to_owned());
    committed
        .channel_data
        .extra_data
        .insert("segments".to_owned(), json!(2));
    let store = with_events(open, vec![committed.clone()]).await;
    assert_eq!(
        store.get_event(&event_id("evt_0")).await,
        Ok(Some(committed))
    );
}

/// A channel data member set as a key of `extra_data`, the old map's
/// `insert("thread_id", …)`, reads back as that member: a store that writes
/// the event as JSON reads back what it wrote, as Python's model holds it
/// (RMK-2424).
async fn a_member_set_among_channel_data_s_keys_reads_back<T: Held>(open: Open<'_, T>) {
    let mut committed = event(0);
    committed
        .channel_data
        .extra_data
        .insert("thread_id".to_owned(), json!("1189"));
    let store = with_events(open, vec![committed]).await;
    let read = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_string(&read.channel_data).unwrap(),
        r#"{"provider":null,"external_id":null,"thread_id":"1189","extra":{}}"#
    );
}

// Python: tests/test_store_memory.py::TestEventOwnership::test_mutating_a_written_event_does_not_reach_the_log
// Python: tests/test_store_memory.py::TestEventOwnership::test_reads_may_share_the_stored_snapshot
async fn a_written_event_is_independent_of_caller_owned_values<T: Held>(open: Open<'_, T>) {
    let mut original = event(0);
    original
        .metadata
        .insert("nested".to_owned(), json!({"a": 1}));
    let expected = original.clone();
    let store = with_events(open, vec![original.clone()]).await;
    original
        .metadata
        .insert("nested".to_owned(), json!({"a": 2}));
    original.content = TextContent::new("changed before reading").into();
    let mut read = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
    assert_eq!(read, expected);
    read.metadata.insert("nested".to_owned(), json!({"a": 3}));
    read.content = TextContent::new("changed after reading").into();
    let again = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
    assert_eq!(again.id, read.id);
    assert_eq!(again, expected);
}

/// RFC §8.1, §14.3: the store gives the index, the room's count of the
/// indices it gave out, as Python's `commit_event` does: an event planned
/// at an index the room holds, a stale one, lands at the next.
async fn commit_event_assigns_the_index<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![event(0)]).await;
    let mut stale = event(0);
    stale.id = event_id("evt_stale");
    let committed = commit(&store, stale, None).await.map(|event| event.index);
    let room = store.get_room(&room_id()).await.unwrap().unwrap();
    let stored = store.get_event(&event_id("evt_stale")).await.unwrap();
    assert_eq!(
        (
            committed,
            stored.map(|event| event.index),
            room.event_count,
            room.latest_index
        ),
        (Ok(1), Some(1), 2, Some(1))
    );
}

/// A media its model refuses, built by struct literal past the check
/// `MediaContent::new` runs (RFC §6.4).
fn javascript_media() -> EventContent {
    MediaContent {
        url: "javascript:alert(1)".to_owned(),
        ..MediaContent::new("https://example.com/a.png", "image/png").unwrap()
    }
    .into()
}

/// The refusal of `javascript_media`, Python's `ValueError`.
fn javascript_refused() -> StoreError {
    StoreError::Value(
        "URL must be a link (http://, https://), a data: URI, or a reference <scheme>://... (two \
         letters of scheme at least, no part of it between '+' a scheme a reader fetches, opens or \
         runs, such as file, ftp, http, smb, sftp, ws or javascript, no '..' segment, backslash or \
         control character, even percent-encoded, and no rest starting with '~', a drive letter or \
         an encoded slash): \"javascript:alert(1)\""
            .to_owned(),
    )
}

/// A media whose link's scheme a struct literal wrote in capitals, past
/// the lower case `MediaContent::new` writes.
fn shouting_media(url: &str) -> EventContent {
    MediaContent {
        url: url.to_owned(),
        ..MediaContent::new("https://example.com/a.png", "image/png").unwrap()
    }
    .into()
}

/// The URL of the media `event` holds.
fn media_url(event: &RoomEvent) -> Option<&str> {
    if let EventContent::Media(media) = &event.content {
        Some(&media.url)
    } else {
        None
    }
}

/// A link's scheme a struct literal holds in capitals is written in lower
/// case by every write, a commit, a commit's update of its target and an
/// update, as Python's model writes it when built and reads it back (probe
/// `tasks/probes/step5-lot2-review-A/model_bounds_written.py`: a stored
/// `HTTPS://Example.com/a.png` reads `https://Example.com/a.png`).
async fn a_link_s_scheme_is_written_in_lower_case<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![event(0)]).await;
    let mut media = event(1);
    media.content = shouting_media("HTTPS://Example.com/a.png");
    commit(&store, media, None).await.unwrap();
    let target = RoomEvent {
        content: shouting_media("Http://Example.com/b.png"),
        ..event(0)
    };
    commit(&store, edit_of(2, 0), Some(target)).await.unwrap();
    let updated = RoomEvent {
        content: shouting_media("DATA:image/png;base64,AAAA"),
        ..event(1)
    };
    store.update_event(updated).await.unwrap();
    let events = store
        .list_events(&room_id(), ListEventsOptions::default())
        .await
        .unwrap();
    assert_eq!(
        events.iter().map(media_url).collect::<Vec<_>>(),
        [
            Some("http://Example.com/b.png"),
            Some("data:image/png;base64,AAAA"),
            None
        ]
    );
}

/// A content its model refuses, which a struct literal can hold, is
/// refused by every write that would store it, nothing written: a commit,
/// of the content itself, a composite holding it among its parts or an edit
/// to it; a commit's update of its target; an update. Stored, it would
/// fail every later read of the timeline.
async fn a_content_its_model_refuses_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![event(0)]).await;
    let with_content = |content: EventContent| RoomEvent {
        content,
        ..event(1)
    };
    let media = with_content(javascript_media());
    let composite = with_content(
        CompositeContent::new(vec![TextContent::new("see").into(), javascript_media()])
            .unwrap()
            .into(),
    );
    let edit_to_it = with_content(EditContent::new(event_id("evt_0"), javascript_media()).into());
    let edit = edit_of(1, 0);
    let target = RoomEvent {
        content: javascript_media(),
        ..event(0)
    };
    let updated = target.clone();
    let refused = [
        commit(&store, media, None).await.map(drop),
        commit(&store, composite, None).await.map(drop),
        commit(&store, edit_to_it, None).await.map(drop),
        commit(&store, edit, Some(target)).await.map(drop),
        store.update_event(updated).await.map(drop),
    ];
    assert_eq!(
        (
            refused,
            store
                .list_events(&room_id(), ListEventsOptions::default())
                .await
        ),
        (
            [
                Err(javascript_refused()),
                Err(javascript_refused()),
                Err(javascript_refused()),
                Err(javascript_refused()),
                Err(javascript_refused())
            ],
            Ok(vec![event(0)])
        )
    );
}

/// `event` whose channel data holds `value` under the member `name`'s key,
/// as `extra_data.insert` sets it.
fn with_member_key(mut event: RoomEvent, name: &str, value: serde_json::Value) -> RoomEvent {
    event.channel_data.extra_data.insert(name.to_owned(), value);
    event
}

/// The refusal of a channel data member's key holding a value of the JSON
/// type `got`, which the member does not take.
fn member_refused(name: &str, takes: &str, got: &str) -> StoreError {
    StoreError::Value(format!(
        "channel data's key {name:?} is its member's, which takes {takes}, not {got}"
    ))
}

/// A key of a channel data's `extra_data` named as a member, holding a
/// value that member does not take, is refused by every write that would
/// store it, nothing written and no index taken: an add, an add at the next
/// index, a commit, a commit's update of its target, an update, and a
/// change's target written alone (`write_change_target`). The refusal names
/// the value's JSON type, never the value. Python's `ChannelData` refuses
/// such a value when it is built; stored, the event would fail every later
/// write of it as JSON (RMK-2471).
async fn a_channel_data_member_its_model_refuses_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![event(0)]).await;
    let auto = with_member_key(event(1), "thread_id", json!({"id": 5}));
    let target = with_member_key(event(0), "provider", json!([]));
    let refused = [
        store
            .add_event(with_member_key(event(1), "thread_id", json!(5)))
            .await
            .map(drop),
        store.add_event_auto_index(&room_id(), auto).await.map(drop),
        commit(&store, with_member_key(event(1), "extra", json!("x")), None)
            .await
            .map(drop),
        commit(&store, edit_of(1, 0), Some(target)).await.map(drop),
        store
            .update_event(with_member_key(event(0), "external_id", json!(true)))
            .await
            .map(drop),
        store
            .write_change_target(&room_id(), with_member_key(event(0), "extra", json!(null)))
            .await,
    ];
    assert_eq!(
        (
            refused,
            store
                .list_events(&room_id(), ListEventsOptions::default())
                .await
        ),
        (
            [
                Err(member_refused("thread_id", "a text or null", "a number")),
                Err(member_refused("thread_id", "a text or null", "an object")),
                Err(member_refused("extra", "an object", "a text")),
                Err(member_refused("provider", "a text or null", "an array")),
                Err(member_refused("external_id", "a text or null", "a boolean")),
                Err(member_refused("extra", "an object", "null")),
            ],
            Ok(vec![event(0)])
        )
    );
    // No refusal took an index: the room's next is still the one after 0.
    let next = store.add_event_auto_index(&room_id(), event(1)).await;
    assert_eq!(next.map(|added| added.index), Ok(1));
}

/// The refusal of a write holding U+0000 in the event's member `member`.
fn nul_refused(member: &str) -> StoreError {
    StoreError::Value(format!(
        "an event's {member} holds the character U+0000, which a store cannot keep"
    ))
}

/// `text` with U+0000 after it.
fn nul(text: &str) -> String {
    format!("{text}\0")
}

/// Python: `tests/test_store_binding_contract.py::test_a_text_a_store_cannot_keep_is_never_written`
/// (RMK-2543, HITL ba05cb9d): an event holding U+0000 in one of its texts
/// (a text's body, metadata's values and keys, a tool call's arguments,
/// the source's channel id and raw payload, channel data's `extra` and its
/// own keys, the idempotency key) is refused by every write that would
/// store it, nothing written and no index taken. Postgres keeps no U+0000,
/// in a text column or a JSON document; the in-memory store and SQLite kept
/// it. The refusal names the event's member, never the value.
async fn a_text_holding_u_0000_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![event(0)]).await;
    let with_body = |base: RoomEvent| RoomEvent {
        content: TextContent::new(nul("a")).into(),
        ..base
    };
    let mut metadata_value = event(1);
    metadata_value
        .metadata
        .insert("note".to_owned(), json!(nul("x")));
    let mut metadata_key = event(1);
    metadata_key.metadata.insert(nul("k"), json!(1));
    let keyed = RoomEvent {
        idempotency_key: Some(nul("k")),
        ..event(1)
    };
    let mut call = ToolCallContent::new("lookup", "call_1");
    call.arguments.insert("q".to_owned(), json!([nul("")]));
    let tool_call = RoomEvent {
        content: call.into(),
        ..event(1)
    };
    let mut channel_id = event(1);
    channel_id.source.channel_id = ChannelId::new(nul("sms")).unwrap();
    let mut extra = event(0);
    extra
        .channel_data
        .extra
        .insert("e".to_owned(), json!(nul("")));
    let mut own_key = event(0);
    own_key
        .channel_data
        .extra_data
        .insert("note".to_owned(), json!(nul("")));
    let mut raw_payload = event(0);
    raw_payload
        .source
        .raw_payload
        .insert("x".to_owned(), json!(nul("")));
    let refused = [
        store
            .add_event(RoomEvent {
                index: 7,
                ..with_body(event(1))
            })
            .await
            .map(drop),
        store
            .add_event_auto_index(&room_id(), metadata_value)
            .await
            .map(drop),
        commit(&store, metadata_key, None).await.map(drop),
        commit(&store, keyed, None).await.map(drop),
        commit(&store, tool_call, None).await.map(drop),
        commit(&store, channel_id, None).await.map(drop),
        commit(&store, edit_of(1, 0), Some(with_body(event(0))))
            .await
            .map(drop),
        store.update_event(extra).await.map(drop),
        store.update_event(own_key).await.map(drop),
        store.write_change_target(&room_id(), raw_payload).await,
    ];
    assert_eq!(
        (
            refused,
            store
                .list_events(&room_id(), ListEventsOptions::default())
                .await
        ),
        (
            [
                Err(nul_refused("content")),
                Err(nul_refused("metadata")),
                Err(nul_refused("metadata")),
                Err(nul_refused("idempotency_key")),
                Err(nul_refused("content")),
                Err(nul_refused("source")),
                Err(nul_refused("content")),
                Err(nul_refused("channel_data")),
                Err(nul_refused("channel_data")),
                Err(nul_refused("source")),
            ],
            Ok(vec![event(0)])
        )
    );
    // No refusal took an index: the room's next is still the one after 0.
    let next = store.add_event_auto_index(&room_id(), event(1)).await;
    assert_eq!(next.map(|added| added.index), Ok(1));
}

/// Python: `tests/test_store_binding_contract.py::test_a_delivery_record_holding_a_text_a_store_cannot_keep_is_never_written`
/// (RMK-2543): delivery results holding U+0000 in a text or a key are
/// refused by `record_delivery_results` as an event holding one is, nothing
/// written: the event keeps the results it had.
async fn a_delivery_record_holding_u_0000_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![event(0)]).await;
    let kept = serde_json::Map::from_iter([("sms".to_owned(), json!({"ok": true}))]);
    store
        .record_delivery_results(&room_id(), &event_id("evt_0"), kept.clone())
        .await
        .unwrap();
    let in_a_value = serde_json::Map::from_iter([(
        "sms".to_owned(),
        json!({"status": "failed", "error": nul("down")}),
    )]);
    let in_a_key = serde_json::Map::from_iter([(nul("sms"), json!({}))]);
    let refused = [
        store
            .record_delivery_results(&room_id(), &event_id("evt_0"), in_a_value)
            .await,
        store
            .record_delivery_results(&room_id(), &event_id("evt_0"), in_a_key)
            .await,
    ];
    let stored = store.get_event(&event_id("evt_0")).await;
    assert_eq!(
        (refused, stored.map(|e| e.map(|e| e.delivery_results))),
        (
            [
                Err(nul_refused("delivery_results")),
                Err(nul_refused("delivery_results")),
            ],
            Ok(Some(kept))
        )
    );
}

async fn a_commit_to_a_missing_room_is_refused<T: Held>(open: Open<'_, T>) {
    let store = open().await;
    assert_eq!(
        commit(&store, event(0), None).await,
        Err(StoreError::RoomNotFound(room_id()))
    );
}

/// RFC §14.3: an event added, at its index or the room's next, into a
/// room the store lacks is refused, nothing written, as a commit is
/// (decided 2026-10-31, RMK-1058: Python's stores keep it as an orphan and
/// align).
async fn an_event_added_to_a_missing_room_is_refused<T: Held>(open: Open<'_, T>) {
    let store = open().await;
    let refused = (
        store.add_event(event(0)).await,
        store.add_event_auto_index(&room_id(), event(1)).await,
    );
    let written = (
        store.get_event(&event(0).id).await,
        store.get_event(&event(1).id).await,
    );
    assert_eq!(
        (refused, written),
        (
            (
                Err(StoreError::RoomNotFound(room_id())),
                Err(StoreError::RoomNotFound(room_id()))
            ),
            (Ok(None), Ok(None))
        )
    );
}

/// Python's `get_conversation`: the room's latest messages, a refused one
/// included, a change left out, in index order.
async fn a_conversation_holds_the_latest_messages_only<T: Held>(open: Open<'_, T>) {
    let store = with_events(
        open,
        vec![
            event(0),
            event(1),
            event_stored(2, EventStatus::Blocked),
            edit_of(3, 0),
        ],
    )
    .await;
    let latest = GetConversationOptions {
        limit: 2,
        after_index: None,
    };
    let conversation = store.get_conversation(&room_id(), latest).await.unwrap();
    assert_eq!(
        conversation
            .iter()
            .map(|event| event.index)
            .collect::<Vec<_>>(),
        [1, 2]
    );
}

/// Python's `get_conversation` below its limit, and from a cursor: every
/// message of a room shorter than the limit; the first `limit` after the
/// cursor, never the newest.
// Python: tests/test_store_activity.py::TestConversationRecency::test_get_conversation_returns_everything_below_the_limit
// Python: tests/test_store_activity.py::TestConversationRecency::test_get_conversation_with_cursor_reads_forward
async fn a_conversation_below_its_limit_or_after_a_cursor_reads_forward<T: Held>(
    open: Open<'_, T>,
) {
    let short = with_events(open, (0..3).map(event).collect()).await;
    let long = with_events(open, (0..10).map(event).collect()).await;
    let indexes =
        |events: Vec<RoomEvent>| events.iter().map(|event| event.index).collect::<Vec<_>>();
    let below = GetConversationOptions {
        limit: 50,
        after_index: None,
    };
    let after = GetConversationOptions {
        limit: 3,
        after_index: Some(5),
    };
    assert_eq!(
        (
            indexes(short.get_conversation(&room_id(), below).await.unwrap()),
            indexes(long.get_conversation(&room_id(), after).await.unwrap()),
        ),
        (vec![0, 1, 2], vec![6, 7, 8])
    );
}

/// RFC §14.1 `get_event_by_idempotency_key`, §13.4, §22.1: a key is
/// looked up from its channel, or within the whole room for none.
async fn a_key_is_found_from_its_channel_or_within_the_room<T: Held>(open: Open<'_, T>) {
    let mut keyed = event(0);
    keyed.idempotency_key = Some("key_1".to_owned());
    let store = with_events(open, vec![keyed]).await;
    let (sms, ws) = (channel("sms"), channel("ws"));
    let mut found = Vec::new();
    for channel in [Some(&sms), Some(&ws), None] {
        let event = store
            .get_event_by_idempotency_key(&room_id(), "key_1", channel)
            .await
            .unwrap();
        found.push(event.map(|event| event.id.to_string()));
    }
    assert_eq!(
        found,
        vec![Some("evt_0".to_owned()), None, Some("evt_0".to_owned())]
    );
}

/// `evt_k{index}` from `channel`, carrying `key`.
fn keyed(index: u64, channel: &str, key: &str) -> RoomEvent {
    let mut keyed = event(index);
    keyed.id = event_id(&format!("evt_k{index}"));
    keyed.source.channel_id = ChannelId::new(channel).unwrap();
    keyed.idempotency_key = Some(key.to_owned());
    keyed
}

/// RFC §14.3, §13.4: a key its channel holds in the room refuses
/// another event with nothing written, the stored one kept; another
/// channel's key is its own, and a blank key is no key.
async fn a_key_its_channel_holds_refuses_another_event<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    commit(&store, keyed(2, "sms", "SM1"), None).await.unwrap();
    let again = commit(&store, keyed(3, "sms", "SM1"), Some(edited("hello"))).await;
    let (room, target) = (
        store.get_room(&room_id()).await.unwrap().unwrap(),
        store.get_event(&event_id("evt_0")).await,
    );
    let others = [
        commit(&store, keyed(3, "ws", "SM1"), None).await.map(drop),
        commit(&store, keyed(4, "sms", " "), None).await.map(drop),
        commit(&store, keyed(5, "sms", " "), None).await.map(drop),
    ];
    assert_eq!(
        (
            again,
            room.event_count,
            target.unwrap().unwrap().content,
            others,
        ),
        (
            Err(StoreError::IdempotencyKeyTaken {
                room_id: room_id(),
                channel_id: channel("sms"),
                key: "SM1".to_owned(),
            }),
            3,
            TextContent::new("hi").into(),
            [Ok(()), Ok(()), Ok(())],
        )
    );
}

/// Python: `tests/test_store_binding_contract.py::test_a_key_its_channel_holds_refuses_another_event`,
/// its inserts: an event added, at its index or the room's next, whose key
/// its channel holds in the room is refused, nothing written, the stored
/// one kept and the room's counters unmoved; one added at the index the
/// key's holder holds too is refused for its key (RMK-2560).
async fn an_added_event_whose_key_its_channel_holds_is_refused<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    let holder = commit(&store, keyed(2, "sms", "SM1"), None).await.unwrap();
    let before = store.get_room(&room_id()).await.unwrap().unwrap();
    let at_its_index = RoomEvent {
        index: holder.index,
        ..keyed(9, "sms", "SM1")
    };
    let refused = (
        store.add_event(keyed(7, "sms", "SM1")).await,
        store
            .add_event_auto_index(&room_id(), keyed(8, "sms", "SM1"))
            .await,
        store.add_event(at_its_index).await,
    );
    let after = store.get_room(&room_id()).await.unwrap().unwrap();
    let written = (
        store.get_event(&event_id("evt_k7")).await,
        store.get_event(&event_id("evt_k8")).await,
        store.get_event(&event_id("evt_k9")).await,
    );
    let holder = store
        .get_event_by_idempotency_key(&room_id(), "SM1", Some(&channel("sms")))
        .await
        .unwrap()
        .map(|event| event.id);
    let taken = || StoreError::IdempotencyKeyTaken {
        room_id: room_id(),
        channel_id: channel("sms"),
        key: "SM1".to_owned(),
    };
    assert_eq!(
        (refused, written, holder, after.event_count),
        (
            (Err(taken()), Err(taken()), Err(taken())),
            (Ok(None), Ok(None), Ok(None)),
            Some(event_id("evt_k2")),
            before.event_count
        )
    );
}

/// Python: `tests/test_store_binding_contract.py::test_an_event_at_a_held_index_is_refused`:
/// RFC §8.1, an index is unique in its room. An event added at an index
/// another event holds is refused, nothing written, the stored one kept
/// and the room's counters unmoved; an index no event holds is taken.
async fn an_added_event_at_a_held_index_is_refused<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![event(0), event(1)]).await;
    let before = store.get_room(&room_id()).await.unwrap().unwrap();
    let at_held = RoomEvent {
        id: event_id("evt_again"),
        content: TextContent::new("again").into(),
        ..event(0)
    };
    let refused = store.add_event(at_held).await;
    let written = store.get_event(&event_id("evt_again")).await;
    let kept = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
    let after = store.get_room(&room_id()).await.unwrap().unwrap();
    let free = store.add_event(event(5)).await.map(|added| added.index);
    assert_eq!(
        (refused, written, kept.content, after.event_count, free),
        (
            Err(StoreError::EventIndexTaken {
                room_id: room_id(),
                index: 0,
            }),
            Ok(None),
            TextContent::new("hi").into(),
            before.event_count,
            Ok(5),
        )
    );
}

/// Python: `tests/test_store_memory.py::TestEventOperations::test_event_count`:
/// an added event is counted, though the room's counters do not move.
async fn an_added_event_is_counted<T: Held>(open: Open<'_, T>) {
    let store = with_room(open).await;
    let every_row = crate::store::GetEventCountOptions::default();
    let before = store.get_event_count(&room_id(), every_row.clone()).await;
    store.add_event(event(0)).await.unwrap();
    let after = store.get_event_count(&room_id(), every_row).await;
    let room = store.get_room(&room_id()).await.unwrap().unwrap();
    assert_eq!((before, after, room.event_count), (Ok(0), Ok(1), 0));
}

/// RFC §13.4: a blank key is no key: an event committed with one is
/// stored with none, and a lookup of one finds nothing.
async fn a_blank_key_is_stored_as_no_key_and_finds_nothing<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    commit(&store, keyed(2, "sms", "   "), None).await.unwrap();
    let stored = store.get_event(&event_id("evt_k2")).await.unwrap().unwrap();
    let found = store
        .get_event_by_idempotency_key(&room_id(), "   ", None)
        .await
        .unwrap();
    assert_eq!((stored.idempotency_key, found), (None, None));
}

/// RFC §14.3: once stored, an event's `delivery_results` is written
/// by the record of its deliveries alone: an update and the commit
/// of an edit's target keep what the store holds.
async fn an_update_and_a_change_s_commit_keep_the_delivery_results<T: Held>(open: Open<'_, T>) {
    let mut delivered = event(0);
    delivered
        .delivery_results
        .insert("sms".to_owned(), "failed".into());
    let store = with_events(open, vec![delivered]).await;
    store.update_event(edited("hi again")).await.unwrap();
    commit(&store, event(1), Some(edited("hello")))
        .await
        .unwrap();
    let stored = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
    assert_eq!(
        (stored.content, stored.delivery_results.get("sms").cloned()),
        (TextContent::new("hello").into(), Some("failed".into()))
    );
}

/// RFC §10.1 step 12: the target and the edit are one write.
async fn a_commit_updates_its_target_in_the_same_write<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    commit(&store, event(2), Some(edited("hello")))
        .await
        .unwrap();
    let target = store.get_event(&event_id("evt_0")).await.unwrap().unwrap();
    assert_eq!(target.content, TextContent::new("hello").into());
}

async fn a_commit_whose_target_is_gone_writes_nothing<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    store
        .delete_event(&room_id(), &event_id("evt_0"), cascading(false))
        .await
        .unwrap();
    let committed = commit(&store, event(2), Some(edited("hello"))).await;
    let room = store.get_room(&room_id()).await.unwrap().unwrap();
    assert_eq!(
        (
            committed,
            room.event_count,
            store
                .get_event_count(&room_id(), crate::store::GetEventCountOptions::default())
                .await
        ),
        (Err(StoreError::EventNotFound(event_id("evt_0"))), 2, Ok(1))
    );
}

/// A commit's target is an event of its room.
async fn a_commit_whose_target_is_another_room_s_is_refused<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    let other = RoomId::new("room_2").unwrap();
    store.create_room(Room::new(other.clone())).await.unwrap();
    let mut elsewhere = event(0);
    elsewhere.id = event_id("evt_elsewhere");
    elsewhere.room_id = other;
    let committed = commit(&store, elsewhere, Some(edited("hello"))).await;
    assert_eq!(committed, Err(StoreError::EventNotFound(event_id("evt_0"))));
}

/// Gap G-064: a hard-deleted index is never given again.
async fn a_hard_deleted_index_is_never_given_again<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    store
        .delete_event(&room_id(), &event_id("evt_1"), cascading(true))
        .await
        .unwrap();
    let again = commit(&store, event(1), None).await;
    assert_eq!(again.map(|event| event.index), Ok(2));
}

/// Gap G-064: the counters stay, the timeline shrinks.
async fn a_hard_delete_leaves_the_counters_and_lowers_the_count<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    store
        .delete_event(&room_id(), &event_id("evt_0"), cascading(true))
        .await
        .unwrap();
    let room = store.get_room(&room_id()).await.unwrap().unwrap();
    assert_eq!(
        (
            room.event_count,
            room.latest_index,
            store
                .get_event_count(&room_id(), crate::store::GetEventCountOptions::default())
                .await
        ),
        (2, Some(1), Ok(0))
    );
}

/// RFC §14.1: a count follows the rule of the page it stands for.
async fn a_filtered_count_leaves_refused_events_out_as_a_timeline_read_does<T: Held>(
    open: Open<'_, T>,
) {
    let store = with_thread(open).await;
    commit(&store, event_stored(2, EventStatus::Blocked), None)
        .await
        .unwrap();
    let with_blocked = EventFilter {
        include_blocked: true,
        ..EventFilter::default()
    };
    let counts = (
        store
            .get_event_count(&room_id(), crate::store::GetEventCountOptions::default())
            .await,
        store
            .get_event_count(
                &room_id(),
                crate::store::GetEventCountOptions {
                    event_filter: Some(EventFilter::default()),
                },
            )
            .await,
        store
            .get_event_count(
                &room_id(),
                crate::store::GetEventCountOptions {
                    event_filter: Some(with_blocked),
                },
            )
            .await,
        store
            .list_events(&room_id(), received())
            .await
            .map(|events| events.len()),
    );
    assert_eq!(counts, (Ok(3), Ok(2), Ok(3), Ok(2)));
}

async fn an_update_writes_what_it_names_and_returns_the_event<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    let updated = store.update_event(edited("hello")).await.unwrap();
    assert_eq!(
        (updated.content, updated.index),
        (TextContent::new("hello").into(), 0)
    );
}

async fn an_update_of_a_missing_event_is_refused<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    let updated = store
        .update_event(RoomEvent {
            id: event_id("evt_9"),
            ..event(0)
        })
        .await;
    assert_eq!(updated, Err(StoreError::EventNotFound(event_id("evt_9"))));
}

async fn a_delete_in_another_room_removes_nothing<T: Held>(open: Open<'_, T>) {
    let store = with_thread(open).await;
    let other = RoomId::new("room_2").unwrap();
    store.create_room(Room::new(other.clone())).await.unwrap();
    let removed = store
        .delete_event(&other, &event_id("evt_0"), cascading(true))
        .await
        .unwrap();
    assert_eq!(
        (
            removed.len(),
            store
                .get_event_count(&room_id(), crate::store::GetEventCountOptions::default())
                .await
        ),
        (0, Ok(2))
    );
}

/// `evt_0`, its replies `evt_1` and `evt_3`, `evt_2` apart, and `evt_4`, a
/// reply to `evt_3`.
fn timeline() -> Vec<RoomEvent> {
    vec![event(0), reply(1, 0), event(2), reply(3, 0), reply(4, 3)]
}

/// The ids `delete_event` of `target` removes and those it leaves.
async fn deleting<T: Held>(
    open: Open<'_, T>,
    events: Vec<RoomEvent>,
    target: &str,
    cascade_replies: bool,
) -> (Vec<String>, Vec<String>) {
    let store = with_events(open, events).await;
    let removed = store
        .delete_event(&room_id(), &event_id(target), cascading(cascade_replies))
        .await
        .unwrap();
    let left = store.list_events(&room_id(), every_row()).await.unwrap();
    (ids(&removed), ids(&left))
}

fn owned(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

/// RFC §10.3: the replies one level deep, the pipeline rooting every
/// thread parent (§10.1 step 8): a reply to a reply stays.
async fn a_delete_takes_its_replies_one_level_deep<T: Held>(open: Open<'_, T>) {
    assert_eq!(
        deleting(open, timeline(), "evt_0", true).await,
        (
            owned(&["evt_0", "evt_1", "evt_3"]),
            owned(&["evt_2", "evt_4"])
        )
    );
}

/// RFC §10.3, §14.1: the target, then its replies by index, then the
/// changes by index, whatever their places in the timeline.
async fn a_delete_returns_the_target_then_the_replies_then_the_changes<T: Held>(open: Open<'_, T>) {
    let events = vec![event(0), edit_of(1, 0), reply(2, 0)];
    assert_eq!(
        deleting(open, events, "evt_0", true).await.0,
        owned(&["evt_0", "evt_2", "evt_1"])
    );
}

/// RFC §10.3: an event both a reply and a change is removed once, among
/// the replies, or among the changes when replies are not taken.
async fn a_reply_that_is_a_change_is_counted_once<T: Held>(open: Open<'_, T>) {
    let events = || {
        let mut edit_in_thread = edit_of(1, 0);
        edit_in_thread.parent_event_id = Some(event_id("evt_0"));
        vec![event(0), edit_in_thread, reply(2, 0)]
    };
    assert_eq!(
        (
            deleting(open, events(), "evt_0", true).await.0,
            deleting(open, events(), "evt_0", false).await.0
        ),
        (
            owned(&["evt_0", "evt_1", "evt_2"]),
            owned(&["evt_0", "evt_1"])
        )
    );
}

async fn a_delete_without_cascade_takes_the_target_only<T: Held>(open: Open<'_, T>) {
    let (removed, left) = deleting(open, timeline(), "evt_0", false).await;
    assert_eq!((removed, left.len()), (owned(&["evt_0"]), 4));
}

async fn a_delete_of_a_reply_keeps_its_root<T: Held>(open: Open<'_, T>) {
    assert_eq!(
        deleting(open, timeline(), "evt_3", true).await.0,
        owned(&["evt_3", "evt_4"])
    );
}

/// Gap G-063: an edit holds its target's content, and goes with it.
async fn a_delete_takes_the_edits_of_what_it_removes<T: Held>(open: Open<'_, T>) {
    let mut events = timeline();
    events.extend([edit_of(5, 0), edit_of(6, 2), edit_of(7, 1)]);
    assert_eq!(
        deleting(open, events, "evt_0", true).await,
        (
            owned(&["evt_0", "evt_1", "evt_3", "evt_5", "evt_7"]),
            owned(&["evt_2", "evt_4", "evt_6"])
        )
    );
}

/// RFC §10.3: the changes of the target and of its replies go, not a
/// change of a change: an edit of the target's edit stays.
async fn a_delete_leaves_a_change_of_a_change<T: Held>(open: Open<'_, T>) {
    let events = vec![event(0), edit_of(1, 0), edit_of(2, 1)];
    assert_eq!(
        deleting(open, events, "evt_0", true).await,
        (owned(&["evt_0", "evt_1"]), owned(&["evt_2"]))
    );
}

async fn a_delete_without_cascade_still_takes_the_target_s_edits<T: Held>(open: Open<'_, T>) {
    let mut events = timeline();
    events.push(edit_of(5, 0));
    assert_eq!(
        deleting(open, events, "evt_0", false).await.0,
        owned(&["evt_0", "evt_5"])
    );
}

async fn a_delete_of_a_missing_event_removes_nothing<T: Held>(open: Open<'_, T>) {
    let (removed, left) = deleting(open, timeline(), "evt_9", true).await;
    assert_eq!((removed.len(), left.len()), (0, 5));
}

/// RFC §14.1 `get_event`: an event is found whichever room holds it.
async fn an_event_is_found_whichever_room_holds_it<T: Held>(open: Open<'_, T>) {
    let store = with_room(open).await;
    let other = RoomId::new("room_2").unwrap();
    store.create_room(Room::new(other.clone())).await.unwrap();
    let mut elsewhere = event(0);
    elsewhere.room_id = other.clone();
    commit(&store, elsewhere.clone(), None).await.unwrap();
    assert_eq!(
        store.get_event(&event_id("evt_0")).await,
        Ok(Some(elsewhere))
    );
}

/// RFC §10.3: an edit holds a version of the text its target said, so a
/// delete's commit marks the target's edits deleted with it, as the Python
/// implementation's stores do, whose histories withhold an edit by its own
/// mark; an edit of another event keeps its own.
async fn a_delete_s_commit_marks_its_target_s_edits_deleted<T: Held>(open: Open<'_, T>) {
    let store = with_events(open, vec![event(0), edit_of(1, 0), event(2), edit_of(3, 2)]).await;
    let mut delete = event(4);
    delete.r#type = EventType::Delete;
    delete.content = EventContent::Delete(DeleteContent::new(event_id("evt_0")));
    let deleted = RoomEvent {
        metadata: [("deleted".to_owned(), json!(true))].into_iter().collect(),
        ..event(0)
    };
    commit(&store, delete, Some(deleted)).await.unwrap();
    let marks: Vec<Option<serde_json::Value>> = store
        .list_events(&room_id(), every_row())
        .await
        .unwrap()
        .into_iter()
        .take(4)
        .map(|event| event.metadata.get("deleted").cloned())
        .collect();
    assert_eq!(marks, [Some(json!(true)), Some(json!(true)), None, None]);
}

/// Every row of a room's timeline, the refused ones included, its limit the
/// largest a SQL store takes: one past its database's 64-bit integer is
/// refused, as Python's SQL stores refuse it (RMK-2578).
fn every_row() -> ListEventsOptions {
    ListEventsOptions {
        limit: i64::MAX.unsigned_abs(),
        event_filter: Some(EventFilter {
            include_blocked: true,
            ..EventFilter::default()
        }),
        ..ListEventsOptions::default()
    }
}

/// Every event of a room's timeline the room received, its limit
/// [`every_row`]'s.
fn received() -> ListEventsOptions {
    ListEventsOptions {
        limit: i64::MAX.unsigned_abs(),
        ..ListEventsOptions::default()
    }
}

/// This module's checks, in order.
pub(super) async fn check<T: Held>(open: Open<'_, T>) {
    an_event_is_read_as_it_was_committed(open).await;
    a_member_set_among_channel_data_s_keys_reads_back(open).await;
    a_written_event_is_independent_of_caller_owned_values(open).await;
    commit_event_assigns_the_index(open).await;
    a_link_s_scheme_is_written_in_lower_case(open).await;
    a_content_its_model_refuses_is_never_written(open).await;
    a_channel_data_member_its_model_refuses_is_never_written(open).await;
    a_text_holding_u_0000_is_never_written(open).await;
    a_delivery_record_holding_u_0000_is_never_written(open).await;
    a_commit_to_a_missing_room_is_refused(open).await;
    an_event_added_to_a_missing_room_is_refused(open).await;
    a_conversation_holds_the_latest_messages_only(open).await;
    a_conversation_below_its_limit_or_after_a_cursor_reads_forward(open).await;
    a_key_is_found_from_its_channel_or_within_the_room(open).await;
    a_key_its_channel_holds_refuses_another_event(open).await;
    an_added_event_whose_key_its_channel_holds_is_refused(open).await;
    an_added_event_at_a_held_index_is_refused(open).await;
    an_added_event_is_counted(open).await;
    a_blank_key_is_stored_as_no_key_and_finds_nothing(open).await;
    an_update_and_a_change_s_commit_keep_the_delivery_results(open).await;
    a_commit_updates_its_target_in_the_same_write(open).await;
    a_commit_whose_target_is_gone_writes_nothing(open).await;
    a_commit_whose_target_is_another_room_s_is_refused(open).await;
    a_hard_deleted_index_is_never_given_again(open).await;
    a_hard_delete_leaves_the_counters_and_lowers_the_count(open).await;
    a_filtered_count_leaves_refused_events_out_as_a_timeline_read_does(open).await;
    an_update_writes_what_it_names_and_returns_the_event(open).await;
    an_update_of_a_missing_event_is_refused(open).await;
    a_delete_in_another_room_removes_nothing(open).await;
    a_delete_takes_its_replies_one_level_deep(open).await;
    a_delete_returns_the_target_then_the_replies_then_the_changes(open).await;
    a_reply_that_is_a_change_is_counted_once(open).await;
    a_delete_without_cascade_takes_the_target_only(open).await;
    a_delete_of_a_reply_keeps_its_root(open).await;
    a_delete_takes_the_edits_of_what_it_removes(open).await;
    a_delete_leaves_a_change_of_a_change(open).await;
    a_delete_without_cascade_still_takes_the_target_s_edits(open).await;
    a_delete_of_a_missing_event_removes_nothing(open).await;
    an_event_is_found_whichever_room_holds_it(open).await;
    a_delete_s_commit_marks_its_target_s_edits_deleted(open).await;
}
