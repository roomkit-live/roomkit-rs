//! A record holding a text no store keeps (RFC §14.3, RMK-2564).

use crate::model::{ChannelType, Identity, IdentityId, Observation, Participant, Task};
use crate::store::{LinkAddressOptions, ListTasksOptions, PatchRoomMetadataOptions};
use crate::{ConversationStore, StoreError};
use serde_json::json;

use super::{Held, Open, binding, channel, event_id, participant_id, room_id, with_room};

/// `text` with U+0000 after it.
fn nul(text: &str) -> String {
    format!("{text}\0")
}

/// The refusal of a write whose `place` (`"a participant's display_name"`)
/// holds U+0000.
fn refused(place: &str) -> StoreError {
    StoreError::Value(format!(
        "{place} holds the character U+0000, which a store cannot keep"
    ))
}

/// Python: `tests/test_store_binding_contract.py::test_a_record_holding_a_text_no_store_keeps_is_never_written`
/// (RMK-2564): a record but an event, a room, its metadata and its private
/// state, a participant, a binding, an identity and its address, a task, an
/// observation and a read marker, holding U+0000 in any of its texts is
/// refused by each of its writes, as an event is, naming the record and its
/// member, never the value, nothing written. The in-memory store kept it.
async fn a_record_holding_u_0000_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = with_room(open).await;
    let room = store.get_room(&room_id()).await.unwrap().unwrap();
    store
        .add_participant(Participant::new(
            participant_id("p1"),
            room_id(),
            channel("sms"),
        ))
        .await
        .unwrap();
    store.add_binding(binding("c1")).await.unwrap();
    let held = IdentityId::new("id_held").unwrap();
    store
        .create_identity(Identity::new(held.clone()))
        .await
        .unwrap();
    let task = Task::new("t1".parse().unwrap(), room_id(), "Follow up");
    store.add_task(task.clone()).await.unwrap();
    let before = written(&*store).await;

    let mut metadata = room.clone();
    metadata.metadata.insert("v".to_owned(), json!(nul("")));
    let mut organization = room.clone();
    organization.organization_id = Some(nul("o"));
    let participant = Participant {
        display_name: Some(nul("")),
        ..Participant::new(participant_id("p2"), room_id(), channel("sms"))
    };
    let mut renamed = Participant::new(participant_id("p1"), room_id(), channel("sms"));
    renamed.metadata.insert("v".to_owned(), json!(nul("")));
    let mut bound = binding("c1");
    bound.metadata.insert("v".to_owned(), json!(nul("")));
    let identity = Identity {
        display_name: Some(nul("")),
        ..Identity::new(IdentityId::new("id_new").unwrap())
    };
    let mut retitled = task.clone();
    retitled.title = nul("");
    let observation = Observation::new("o1".parse().unwrap(), room_id(), channel("c1"), nul(""));
    let patch = serde_json::Map::from_iter([("v".to_owned(), json!([nul("")]))]);
    let state = serde_json::Map::from_iter([("v".to_owned(), json!(nul("")))]);
    let link = LinkAddressOptions::default();
    let refusals = [
        store.update_room(metadata).await.map(drop),
        store
            .update_room_if(
                organization,
                room.status,
                room.paused_at,
                room.timers.last_activity_at,
            )
            .await
            .map(drop),
        store
            .patch_room_metadata(&room_id(), patch, PatchRoomMetadataOptions::default())
            .await
            .map(drop),
        store.set_private_state(&room_id(), "k", Some(state)).await,
        store
            .set_private_state(&room_id(), &nul("k"), Some(serde_json::Map::new()))
            .await,
        store.add_participant(participant).await.map(drop),
        store.update_participant(renamed).await.map(drop),
        store.update_binding(bound).await.map(drop),
        store.create_identity(identity).await.map(drop),
        store
            .link_address(&held, &ChannelType::SMS, &nul("+1555"), link)
            .await,
        store.update_task(retitled).await.map(drop),
        store.add_observation(observation).await.map(drop),
        store
            .mark_read(&room_id(), &channel("c1"), &event_id(&nul("e")))
            .await,
    ];
    assert_eq!(
        (refusals, written(&*store).await),
        (
            [
                Err(refused("a room's metadata")),
                Err(refused("a room's organization_id")),
                Err(refused("a room's metadata")),
                Err(refused("a room's private state")),
                Err(refused("a room's private state's key")),
                Err(refused("a participant's display_name")),
                Err(refused("a participant's metadata")),
                Err(refused("a binding's metadata")),
                Err(refused("an identity's display_name")),
                Err(refused("an identity's address")),
                Err(refused("a task's title")),
                Err(refused("an observation's content")),
                Err(refused("a read marker's event_id")),
            ],
            before
        )
    );
}

/// What a refused write could have changed, as the store reads it back.
async fn written<S: ConversationStore + ?Sized>(store: &S) -> serde_json::Value {
    json!({
        "room": store.get_room(&room_id()).await.unwrap(),
        "private state": store.get_private_state(&room_id(), "k").await.unwrap(),
        "participants": store.list_participants(&room_id()).await.unwrap(),
        "bindings": store.list_bindings(&room_id()).await.unwrap(),
        "identity": store.get_identity(&IdentityId::new("id_new").unwrap()).await.unwrap(),
        "tasks": store.list_tasks(&room_id(), ListTasksOptions::default()).await.unwrap(),
        "observations": store.list_observations(&room_id()).await.unwrap(),
        "read markers": store.list_read_markers(&room_id()).await.unwrap(),
    })
}

/// This module's checks, in order.
pub(super) async fn check<T: Held>(open: Open<'_, T>) {
    a_record_holding_u_0000_is_never_written(open).await;
}
