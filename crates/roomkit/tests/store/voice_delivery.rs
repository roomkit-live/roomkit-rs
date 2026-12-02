//! Voice reservations use the same room-scoped identity and ownership as the reference store.
use roomkit::model::{
    ChannelId, DeliveryError, DeliveryOutcome, DeliveryOutcomeStatus, Room, RoomId,
};
use roomkit::{ConversationStore, InMemoryStore, VoiceDeliveryRecord};

fn request(room: &str) -> VoiceDeliveryRecord {
    VoiceDeliveryRecord::new(
        RoomId::new(room).unwrap(),
        ChannelId::new("voice").unwrap(),
        "séance",
        "clé 🔑",
        "digest",
    )
}

#[tokio::test]
async fn voice_delivery_claims_require_a_room_and_an_unresolved_attempt() {
    let store = InMemoryStore::new();
    let record = request("room");
    assert_eq!(
        record.key_hash(),
        "841179fab0aae2c6c505b5f3f6e527c232b4526e3097897cbe84a6eaf580ea70"
    );
    assert!(store.claim_voice_delivery(record.clone()).await.is_err());
    store
        .create_room(Room::new(record.room_id.clone()))
        .await
        .unwrap();
    assert!(store.complete_voice_delivery(record.clone()).await.is_err());
    let mut complete = record.clone();
    complete.outcome = Some(DeliveryOutcome::new(DeliveryOutcomeStatus::Sent));
    assert!(store.claim_voice_delivery(complete.clone()).await.is_err());
    assert!(!store.complete_voice_delivery(complete).await.unwrap());
    assert_eq!(
        store.claim_voice_delivery(record.clone()).await.unwrap(),
        record
    );
}

#[tokio::test]
async fn voice_delivery_retries_fence_older_owners_and_require_a_proven_non_send() {
    let store = InMemoryStore::new();
    let mut first = request("one");
    let second = request("one");
    store
        .create_room(Room::new(first.room_id.clone()))
        .await
        .unwrap();
    store.claim_voice_delivery(first.clone()).await.unwrap();
    assert_eq!(
        store.claim_voice_delivery(second.clone()).await.unwrap(),
        first
    );

    let mut failure = DeliveryOutcome::new(DeliveryOutcomeStatus::Failed);
    failure.error = Some(DeliveryError::new("not_sent", "nothing submitted"));
    first.outcome = Some(failure.clone());
    assert!(store.complete_voice_delivery(first.clone()).await.unwrap());
    assert!(store.complete_voice_delivery(first.clone()).await.unwrap());
    let mut different = second.clone();
    different.content_hash = "different".to_owned();
    assert_eq!(store.claim_voice_delivery(different).await.unwrap(), first);
    assert_eq!(
        store.claim_voice_delivery(second.clone()).await.unwrap(),
        second
    );
    assert!(!store.complete_voice_delivery(first).await.unwrap());

    failure.session_ids.push(second.session_id.clone());
    let mut sent = second.clone();
    sent.outcome = Some(failure);
    assert!(!sent.retryable());
    assert!(store.complete_voice_delivery(sent.clone()).await.unwrap());
    assert_eq!(
        store.claim_voice_delivery(request("one")).await.unwrap(),
        sent
    );

    let other = request("two");
    store
        .create_room(Room::new(other.room_id.clone()))
        .await
        .unwrap();
    store.claim_voice_delivery(other.clone()).await.unwrap();
    store.delete_room(&sent.room_id).await.unwrap();
    assert_eq!(
        store
            .get_voice_delivery(&sent.room_id, &sent.key_hash())
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        store
            .get_voice_delivery(&other.room_id, &other.key_hash())
            .await
            .unwrap(),
        Some(other)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_voice_claims_share_one_owner_without_an_application_lock() {
    use std::sync::Arc;
    use tokio::sync::Barrier;
    use tokio::task::JoinSet;

    let store = Arc::new(InMemoryStore::new());
    let room = RoomId::new("room").unwrap();
    store.create_room(Room::new(room.clone())).await.unwrap();
    let gate = Arc::new(Barrier::new(16));
    let mut claims = JoinSet::new();
    for _ in 0..16 {
        let (store, gate) = (Arc::clone(&store), Arc::clone(&gate));
        claims.spawn(async move {
            let attempt = request("room");
            gate.wait().await;
            let owner = store.claim_voice_delivery(attempt.clone()).await.unwrap();
            (attempt.attempt_id, owner.attempt_id)
        });
    }
    let attempts = claims.join_all().await;
    let retained = store
        .get_voice_delivery(&room, &request("room").key_hash())
        .await
        .unwrap()
        .unwrap()
        .attempt_id;
    assert_eq!(
        attempts
            .iter()
            .filter(|(claim, _)| *claim == retained)
            .count(),
        1
    );
    assert!(attempts.iter().all(|(_, observed)| *observed == retained));
}
