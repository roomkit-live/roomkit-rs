//! A record holding a text no store keeps (RFC §14.3, RMK-2564): Python's
//! `tests/test_store_binding_contract.py::test_a_record_holding_a_text_no_store_keeps_is_never_written`,
//! its doors (`tests/store_refusals.py::unkept_writes`) as rows by record.

use crate::model::{
    ChannelType, DeliveryOutcome, DeliveryOutcomeStatus, Identity, IdentityId, Observation,
    Participant, RoomStatus, Task, Timestamp, Verification, VerificationRequest,
    VoiceDeliveryRecord,
};
use crate::store::{
    GetVerificationOptions, LinkAddressOptions, ListTasksOptions, PatchRoomMetadataOptions,
};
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

/// A map holding U+0000 under `key`.
fn holding(key: &str) -> serde_json::Map<String, serde_json::Value> {
    serde_json::Map::from_iter([(key.to_owned(), json!([nul("")]))])
}

/// A store holding `room_1`, participant `p1`, binding `c1`, identity
/// `id_held` and task `t1`, what the doors reach, as Python's `seed`.
async fn seeded<T: Held>(open: Open<'_, T>) -> T {
    let store = with_room(open).await;
    let p1 = Participant::new(participant_id("p1"), room_id(), channel("sms"));
    store.add_participant(p1).await.unwrap();
    store.add_binding(binding("c1")).await.unwrap();
    let held = Identity::new(IdentityId::new("id_held").unwrap());
    store.create_identity(held).await.unwrap();
    let task = Task::new("t1".parse().unwrap(), room_id(), "Follow up");
    store.add_task(task).await.unwrap();
    store
}

/// A room, its metadata and its private state holding U+0000: each write
/// refused, by its member, a compare that fails and a room the store does
/// not hold included, nothing written.
async fn a_room_holding_u_0000_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = seeded(open).await;
    let room = store.get_room(&room_id()).await.unwrap().unwrap();
    let before = written(&*store).await;
    let mut organization = room.clone();
    organization.organization_id = Some(nul("o"));
    let mut metadata = room.clone();
    metadata.metadata.extend(holding("v"));
    let new_room = crate::model::Room {
        organization_id: Some(nul("o")),
        ..crate::model::Room::new("room_new".parse().unwrap())
    };
    let missing = "room_gone".parse().unwrap();
    let state = Some(holding("v"));
    let (status, paused, last) = (room.status, room.paused_at, room.timers.last_activity_at);
    let refusals = [
        store.create_room(new_room).await.map(drop),
        store.update_room(metadata).await.map(drop),
        store
            .update_room_if(organization.clone(), status, paused, last)
            .await
            .map(drop),
        store
            .update_room_if(organization, RoomStatus::Closed, paused, last)
            .await
            .map(drop),
        store
            .patch_room_metadata(
                &room_id(),
                holding("v"),
                PatchRoomMetadataOptions::default(),
            )
            .await
            .map(drop),
        store
            .patch_room_metadata(&missing, holding("v"), PatchRoomMetadataOptions::default())
            .await
            .map(drop),
        store.set_private_state(&room_id(), "k", state).await,
        store
            .set_private_state(&room_id(), &nul("k"), Some(serde_json::Map::new()))
            .await,
    ];
    assert_eq!(
        (refusals, written(&*store).await),
        (
            [
                Err(refused("a room's organization_id")),
                Err(refused("a room's metadata")),
                Err(refused("a room's organization_id")),
                Err(refused("a room's organization_id")),
                Err(refused("a room's metadata")),
                Err(refused("a room's metadata")),
                Err(refused("a room's private state")),
                Err(refused("a room's private state's key")),
            ],
            before
        )
    );
}

/// A participant, a binding, an identity and its address, a task, an
/// observation and a read marker holding U+0000: each write refused, by
/// its member, nothing written.
async fn a_member_holding_u_0000_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = seeded(open).await;
    let before = written(&*store).await;
    let p2 = Participant {
        display_name: Some(nul("")),
        ..Participant::new(participant_id("p2"), room_id(), channel("sms"))
    };
    let mut p1 = Participant::new(participant_id("p1"), room_id(), channel("sms"));
    p1.metadata.extend(holding("v"));
    let c2 = crate::model::ChannelBinding {
        participant_id: Some(participant_id(&nul("p"))),
        ..binding("c2")
    };
    let mut c1 = binding("c1");
    c1.metadata.extend(holding("v"));
    let identity = Identity {
        display_name: Some(nul("")),
        ..Identity::new(IdentityId::new("id_new").unwrap())
    };
    let held = IdentityId::new("id_held").unwrap();
    let t2 = Task::new("t2".parse().unwrap(), room_id(), nul(""));
    let mut t1 = Task::new("t1".parse().unwrap(), room_id(), "Follow up");
    t1.metadata.extend(holding("v"));
    let observation = Observation::new("o1".parse().unwrap(), room_id(), channel("c1"), nul(""));
    let link = LinkAddressOptions::default();
    let refusals = [
        store.add_participant(p2).await.map(drop),
        store.update_participant(p1).await.map(drop),
        store.add_binding(c2).await.map(drop),
        store.update_binding(c1).await.map(drop),
        store.create_identity(identity).await.map(drop),
        store
            .link_address(&held, &ChannelType::SMS, &nul("+1555"), link)
            .await,
        store.add_task(t2).await.map(drop),
        store.update_task(t1).await.map(drop),
        store.add_observation(observation).await.map(drop),
        store
            .mark_read(&room_id(), &channel("c1"), &event_id(&nul("e")))
            .await,
        store.mark_all_read(&room_id(), &channel(&nul("c"))).await,
    ];
    assert_eq!(
        (refusals, written(&*store).await),
        (
            [
                Err(refused("a participant's display_name")),
                Err(refused("a participant's metadata")),
                Err(refused("a binding's participant_id")),
                Err(refused("a binding's metadata")),
                Err(refused("an identity's display_name")),
                Err(refused("an identity's address")),
                Err(refused("a task's title")),
                Err(refused("a task's metadata")),
                Err(refused("an observation's content")),
                Err(refused("a read marker's event_id")),
                Err(refused("a read marker's channel_id")),
            ],
            before
        )
    );
}

/// A verification and its request holding U+0000, on a store that keeps
/// verifications: each write refused, nothing written.
async fn a_verification_holding_u_0000_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = seeded(open).await;
    let identity_id = IdentityId::new("id_new").unwrap();
    let options = || GetVerificationOptions::default();
    if store
        .get_verification(&identity_id, options())
        .await
        .is_err()
    {
        // The trait leaves verifications to the stores that keep them.
        return;
    }
    let verification = Verification {
        method: Some(nul("")),
        ..Verification::new(identity_id.clone())
    };
    let at = Timestamp::UNIX_EPOCH;
    let request = || {
        let (id, room, sms) = ("vr1", room_id(), channel("sms"));
        let request = VerificationRequest::new(
            id,
            identity_id.clone(),
            room,
            sms,
            "otp",
            "h",
            at,
            at,
            at,
            3,
        );
        VerificationRequest {
            method: nul(""),
            ..request
        }
    };
    let refusals = [
        store.put_verification(verification).await.map(drop),
        store.create_verification_request(request()).await.map(drop),
        store.update_verification_request(request()).await.map(drop),
    ];
    let written = (
        store.get_verification(&identity_id, options()).await,
        store.get_verification_request("vr1").await,
    );
    assert_eq!(
        (refusals, written),
        (
            [
                Err(refused("a verification's method")),
                Err(refused("a verification request's method")),
                Err(refused("a verification request's method")),
            ],
            (Ok(None), Ok(None))
        )
    );
}

/// A voice delivery holding U+0000, its claim or its outcome, on a store
/// that keeps them: each write refused, nothing written.
async fn a_voice_delivery_holding_u_0000_is_never_written<T: Held>(open: Open<'_, T>) {
    let store = seeded(open).await;
    let voice =
        |session: &str| VoiceDeliveryRecord::new(room_id(), channel("voice"), session, "k", "h");
    let key_hash = voice("s").key_hash();
    if store
        .get_voice_delivery(&room_id(), &key_hash)
        .await
        .is_err()
    {
        // The trait leaves voice deliveries to the stores that keep them.
        return;
    }
    let mut outcome = DeliveryOutcome::new(DeliveryOutcomeStatus::Failed);
    outcome.reason = Some(nul(""));
    let completed = VoiceDeliveryRecord {
        outcome: Some(outcome),
        ..voice("s")
    };
    let refusals = [
        store.claim_voice_delivery(voice(&nul("s"))).await.map(drop),
        store.complete_voice_delivery(completed).await.map(drop),
    ];
    assert_eq!(
        (
            refusals,
            store.get_voice_delivery(&room_id(), &key_hash).await
        ),
        (
            [
                Err(refused("a voice delivery's session_id")),
                Err(refused("a voice delivery's outcome")),
            ],
            Ok(None)
        )
    );
}

/// What a refused write could have changed, as the store reads it back.
async fn written<S: ConversationStore + ?Sized>(store: &S) -> serde_json::Value {
    json!({
        "rooms": [
            store.get_room(&room_id()).await.unwrap(),
            store.get_room(&"room_new".parse().unwrap()).await.unwrap(),
            store.get_room(&"room_gone".parse().unwrap()).await.unwrap(),
        ],
        "private state": store.get_private_state(&room_id(), "k").await.unwrap(),
        "participants": store.list_participants(&room_id()).await.unwrap(),
        "bindings": store.list_bindings(&room_id()).await.unwrap(),
        "identity": store.get_identity(&IdentityId::new("id_new").unwrap()).await.unwrap(),
        "held identity": store.get_identity(&IdentityId::new("id_held").unwrap()).await.unwrap(),
        "tasks": store.list_tasks(&room_id(), ListTasksOptions::default()).await.unwrap(),
        "observations": store.list_observations(&room_id()).await.unwrap(),
        "read markers": store.list_read_markers(&room_id()).await.unwrap(),
    })
}

/// This module's checks, in order.
pub(super) async fn check<T: Held>(open: Open<'_, T>) {
    a_room_holding_u_0000_is_never_written(open).await;
    a_member_holding_u_0000_is_never_written(open).await;
    a_verification_holding_u_0000_is_never_written(open).await;
    a_voice_delivery_holding_u_0000_is_never_written(open).await;
}
