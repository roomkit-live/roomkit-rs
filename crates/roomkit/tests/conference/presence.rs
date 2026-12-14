//! Conference membership and its observer notifications.
use super::Meeting;
use roomkit::{
    AttachChannelOptions, Channel, ConferenceParticipant, ConversationStore,
    EnsureParticipantOptions, HookExecution, HookOptions, HookTrigger,
    model::{
        ChannelId, ChannelType, EventContent, ParticipantId, ParticipantStatus, RoomEvent,
        Visibility,
    },
    testing::{RecordingTransport, RecordingTransportOptions},
};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[tokio::test]
async fn a_foreign_member_disconnecting_keeps_their_standing() {
    let m = Meeting::new(false).await;
    let ws = ChannelId::new("ws").unwrap();
    m.kit
        .register_channel(RecordingTransport::new(
            ws.clone(),
            ChannelType::WEBSOCKET,
            RecordingTransportOptions::default(),
        ))
        .unwrap();
    m.kit
        .attach_channel(&m.room, &ws, AttachChannelOptions::default())
        .await
        .unwrap();
    let bob = ParticipantId::new("bob").unwrap();
    m.kit
        .ensure_participant(&m.room, &ws, &bob, EnsureParticipantOptions::default())
        .await
        .unwrap();
    let arrival = ConferenceParticipant::new(bob.clone());
    m.report(&arrival, true).await;
    m.report(&arrival, false).await;
    let record = m.member(&bob).await;
    assert_eq!(record.status, ParticipantStatus::Active);
    assert_eq!(record.connected_via, [ws, m.channel.channel_id()]);
}

#[tokio::test]
async fn provenance_follows_the_latest_observation() {
    let m = Meeting::new(false).await;
    let mut arrival = ConferenceParticipant::new(m.alice.clone());
    arrival.display_name = Some("Replacement".into());
    arrival.asserted_metadata =
        Some(serde_json::from_value(json!({"role":"guest","site":"north"})).unwrap());
    m.report(&arrival, true).await;
    m.report(&arrival, false).await;
    assert_eq!(m.member(&m.alice).await.status, ParticipantStatus::Left);
    assert!(m.mint().await.is_ok());
    arrival.asserted_metadata = None;
    arrival.metadata =
        serde_json::from_value(json!({"role":"host","oversized":"é".repeat(171)})).unwrap();
    m.report(&arrival, true).await;
    let member = m.member(&m.alice).await;
    assert_eq!(member.status, ParticipantStatus::Active);
    assert_eq!(member.display_name.as_deref(), Some("Alice"));
    assert_eq!(
        member.metadata.get("conference"),
        Some(&json!({"asserted":{"site":"north"},"unasserted":{"role":"host"}}))
    );
}

#[tokio::test]
async fn only_human_presence_in_an_attached_room_notifies_observers() {
    let m = Meeting::new(false).await;
    let events = Arc::new(Mutex::new(Vec::new()));
    let (tx, mut hooks) = tokio::sync::mpsc::unbounded_channel();
    for (name, trigger) in [
        (
            "conference_participant_joined",
            HookTrigger::OnConferenceParticipantJoined,
        ),
        (
            "conference_participant_left",
            HookTrigger::OnConferenceParticipantLeft,
        ),
    ] {
        let observed = Arc::clone(&events);
        m.kit
            .on(name, move |event: roomkit::FrameworkEvent| {
                observed.lock().unwrap().push(event);
                async {}
            })
            .unwrap();
        let tx = tx.clone();
        m.kit
            .hook(
                trigger,
                move |event: RoomEvent, _| {
                    tx.send(event).unwrap();
                    std::future::ready(())
                },
                HookOptions {
                    execution: HookExecution::Async,
                    name: name.into(),
                    ..HookOptions::default()
                },
            )
            .unwrap();
    }
    let bot = ConferenceParticipant::new(ParticipantId::new("roomkit").unwrap());
    m.report(&bot, true).await;
    let bob = ConferenceParticipant::new(ParticipantId::new("bob").unwrap());
    for (joined, code) in [
        (true, "conference_participant_joined"),
        (false, "conference_participant_left"),
    ] {
        m.report(&bob, joined).await;
        let event = tokio::time::timeout(std::time::Duration::from_secs(3), hooks.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event.visibility, Visibility::Internal);
        let EventContent::System(content) = event.content else {
            unreachable!("expected a system hook")
        };
        assert_eq!(content.code.as_deref(), Some(code));
    }
    let record = m.member(&bob.participant_id).await;
    assert_eq!(record.external_id.as_deref(), Some("bob"));
    assert_eq!(record.status, ParticipantStatus::Left);
    m.detach().await;
    m.report(&bob, true).await;
    assert_eq!(
        m.member(&bob.participant_id).await.status,
        ParticipantStatus::Left
    );
    assert!(
        m.kit
            .store()
            .get_participant(&m.room, &bot.participant_id)
            .await
            .unwrap()
            .is_none()
    );
    let events = events.lock().unwrap();
    assert_eq!(events.len(), 2);
    assert!(
        events
            .iter()
            .all(|e| e.data.get("participant_id") == Some(&json!("bob")))
    );
}
// Python: tests/conference/test_conference_metadata.py::TestWhatTheRecordKeeps::test_discarding_the_last_claim_drops_its_previous_assertion
#[tokio::test]
async fn test_discarding_the_last_claim_drops_its_previous_assertion() {
    let m = Meeting::new(false).await;
    let mut member = m.member(&m.alice).await;
    member.metadata.insert("case".into(), json!("42"));
    m.kit.store().update_participant(member).await.unwrap();
    let mut arrival = ConferenceParticipant::new(m.alice.clone());
    arrival.asserted_metadata = Some(serde_json::from_value(json!({"role":"guest"})).unwrap());
    m.report(&arrival, true).await;
    assert!(m.member(&m.alice).await.metadata.contains_key("conference"));
    arrival.asserted_metadata = None;
    arrival
        .metadata
        .insert("role".into(), json!("x".repeat(1025)));
    m.report(&arrival, true).await;
    assert_eq!(
        json!(m.member(&m.alice).await.metadata),
        json!({"case":"42"})
    );
}
