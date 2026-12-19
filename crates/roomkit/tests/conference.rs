//! Public conference admission and presence (RFC §12.10).
#![expect(clippy::unwrap_used, reason = "a test fails on a broken fixture")]
#[path = "support/conference.rs"]
mod backend;
#[path = "conference/drain.rs"]
mod drain;
#[path = "conference/identity.rs"]
mod identity;
#[path = "conference/media.rs"]
mod media;
#[path = "conference/mocks.rs"]
mod mocks;
#[path = "conference/model.rs"]
mod model;
#[path = "conference/presence.rs"]
mod presence;
#[path = "conference/teardown.rs"]
mod teardown;
#[path = "conference/vision.rs"]
mod vision;
use backend::Service;
use roomkit::{
    AttachChannelOptions, Channel, ChannelError, ConferenceAccess, ConferenceCapability,
    ConferenceChannel, ConferenceChannelOptions, ConferenceGrants, ConferenceParticipant,
    ConversationStore, CreateRoomOptions, DetachChannelOptions, EnsureParticipantOptions,
    RemoveMemberOptions, RoomKit, RoomKitError, RoomKitOptions,
    conference::MintAccessOptions,
    framework_aware,
    model::{ChannelId, ChannelType, ParticipantId, ParticipantStatus, RoomId},
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

// Python: tests/conference/test_models.py::TestAccess::test_token_never_appears_in_repr
#[test]
fn test_token_never_appears_in_repr() {
    let access = ConferenceAccess::new("wss://example.org".into(), "private-token".into());
    assert!(!format!("{access:?}").contains(&access.token));
}

// Python: tests/conference/test_models.py::TestGrants
#[test]
fn a_bot_asks_only_for_what_it_needs() {
    let bot = ConferenceGrants::for_bot(roomkit::conference::ForBotOptions::default());
    assert!(bot.subscribe && !bot.publish_audio && !bot.publish_video);
    assert!(!bot.publish_screen_share && !bot.publish_screen_share_audio);
    assert_eq!(
        ConferenceGrants::observer(),
        ConferenceGrants {
            hidden: true,
            ..bot
        }
    );
}
struct Meeting {
    kit: RoomKit,
    service: Arc<Service>,
    channel: ConferenceChannel,
    room: RoomId,
    alice: ParticipantId,
}

impl Meeting {
    async fn new(paused: bool) -> Self {
        let mut service = Service::with_capabilities(ConferenceCapability::E2EE, vec![]);
        service.paused = paused;
        Self::with_service(service).await
    }

    async fn with_service(service: Service) -> Self {
        Self::with_options(service, RoomKitOptions::default()).await
    }

    async fn with_options(service: Service, options: RoomKitOptions) -> Self {
        Self::configured(
            service,
            options,
            ConferenceChannelOptions {
                e2ee: true,
                close_room_on_detach: true,
                close_providers: false,
                default_grants: Some(ConferenceGrants::observer()),
                ..ConferenceChannelOptions::default()
            },
        )
        .await
    }
    async fn configured(
        service: Service,
        options: RoomKitOptions,
        config: ConferenceChannelOptions,
    ) -> Self {
        let service = Arc::new(service);
        let kit = RoomKit::new(options);
        let channel = ConferenceChannel::new(
            ChannelId::new("conference").unwrap(),
            Arc::<Service>::clone(&service),
            config,
        )
        .unwrap();
        kit.register_channel(framework_aware(channel.clone()))
            .unwrap();
        let room = RoomId::new("room").unwrap();
        kit.create_room(CreateRoomOptions {
            room_id: Some(room.clone()),
            organization_id: Some("org".into()),
            ..CreateRoomOptions::default()
        })
        .await
        .unwrap();
        kit.attach_channel(
            &room,
            &channel.channel_id(),
            AttachChannelOptions::default(),
        )
        .await
        .unwrap();
        let alice = ParticipantId::new("alice").unwrap();
        kit.ensure_participant(
            &room,
            &channel.channel_id(),
            &alice,
            EnsureParticipantOptions {
                display_name: Some("Alice".into()),
                ..EnsureParticipantOptions::default()
            },
        )
        .await
        .unwrap();
        Self {
            kit,
            service,
            channel,
            room,
            alice,
        }
    }

    async fn mint(&self) -> Result<ConferenceAccess, ChannelError> {
        self.channel
            .mint_access(&self.room, &self.alice, MintAccessOptions::default())
            .await
    }

    async fn ban(&self) {
        self.kit
            .remove_member(
                &self.room,
                &self.alice,
                RemoveMemberOptions {
                    status: ParticipantStatus::Banned,
                    organization_id: None,
                },
            )
            .await
            .unwrap();
    }
    async fn detach(&self) {
        self.kit
            .detach_channel(
                &self.room,
                &self.channel.channel_id(),
                DetachChannelOptions::default(),
            )
            .await
            .unwrap();
    }
    async fn report(&self, arrival: &ConferenceParticipant, joined: bool) {
        self.service
            .report(&self.room, arrival.clone(), joined)
            .await
            .unwrap();
    }
    async fn member(&self, id: &ParticipantId) -> roomkit::model::Participant {
        self.kit
            .store()
            .get_participant(&self.room, id)
            .await
            .unwrap()
            .unwrap()
    }
}

// Python: tests/conference, credential bounds and the admitted participant's display name.
#[tokio::test]
async fn mint_uses_the_roster_and_explicit_attributes_only() {
    let m = Meeting::new(false).await;
    assert!(m.mint().await.is_ok());
    let request = MintAccessOptions {
        grants: Some(ConferenceGrants::default()),
        attributes: Some(BTreeMap::from([("key".into(), "é".repeat(170))])),
        organization_id: Some("org".into()),
    };
    m.channel
        .mint_access(&m.room, &m.alice, request)
        .await
        .unwrap();
    for (id, attributes, organization_id) in [
        ("alice", None, Some("other".to_owned())),
        ("unknown", None, None),
        ("roomkit", None, None),
        (
            "alice",
            Some(BTreeMap::from([("key".into(), "é".repeat(171))])),
            None,
        ),
        (
            "alice",
            Some(BTreeMap::from([("a".repeat(129), String::new())])),
            None,
        ),
        (
            "alice",
            Some((0..33).map(|n| (n.to_string(), String::new())).collect()),
            None,
        ),
    ] {
        let request = MintAccessOptions {
            attributes,
            organization_id,
            grants: None,
        };
        assert!(
            m.channel
                .mint_access(&m.room, &ParticipantId::new(id).unwrap(), request)
                .await
                .is_err()
        );
    }
    let calls = m.service.calls.lock().unwrap();
    let [ensure, first, second] = calls.as_slice() else {
        unreachable!("only two requests reach the service")
    };
    assert_eq!(ensure.get("e2ee"), Some(&json!(true)));
    assert_eq!(first.get("display_name"), Some(&json!("Alice")));
    assert_eq!(
        first.get("grants"),
        Some(&json!(ConferenceGrants::observer()))
    );
    assert_eq!(first.get("attributes"), Some(&json!(null)));
    assert_eq!(
        second.get("attributes"),
        Some(&json!({"key":"é".repeat(170)}))
    );
    assert_eq!(
        second.get("grants"),
        Some(&json!(ConferenceGrants::default()))
    );
}

#[tokio::test]
async fn a_ban_while_the_service_is_issuing_access_withholds_the_credential() {
    let m = Meeting::new(true).await;
    let (result, ()) = tokio::join!(m.mint(), async {
        m.service.requested.notified().await;
        m.ban().await;
        m.service.resume.notify_one();
    });
    for error in [result.unwrap_err(), m.mint().await.unwrap_err()] {
        assert!(matches!(
            error.downcast_ref::<RoomKitError>(),
            Some(RoomKitError::ParticipantNotAdmitted(_))
        ));
    }
    let arrival = ConferenceParticipant::new(m.alice.clone());
    m.report(&arrival, false).await;
    m.report(&arrival, true).await;
    assert_eq!(m.member(&m.alice).await.status, ParticipantStatus::Banned);
    assert_eq!(m.service.calls.lock().unwrap().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn detach_then_reattach_cannot_revive_a_pending_mint() {
    let m = Meeting::new(true).await;
    let (result, ()) = tokio::join!(m.mint(), async {
        m.service.requested.notified().await;
        m.detach().await;
        m.kit
            .attach_channel(
                &m.room,
                &m.channel.channel_id(),
                AttachChannelOptions::default(),
            )
            .await
            .unwrap();
    });
    assert!(matches!(
        result.unwrap_err().downcast_ref::<RoomKitError>(),
        Some(RoomKitError::RoomNotAttached(_))
    ));
    m.channel.close().await.unwrap();
    m.channel.close().await.unwrap();
    let calls = m.service.calls.lock().unwrap();
    let names: Vec<_> = calls
        .iter()
        .filter_map(|v| v.get("call")?.as_str())
        .collect();
    assert_eq!(
        names,
        [
            "ensure_room",
            "mint_access",
            "close_room",
            "ensure_room",
            "close"
        ]
    );
}

#[tokio::test]
async fn only_one_conference_binding_per_room() {
    let m = Meeting::new(false).await;
    let second = ChannelId::new("other").unwrap();
    let backend = Arc::new(Service::default());
    let channel = ConferenceChannel::new(
        second.clone(),
        Arc::<Service>::clone(&backend),
        ConferenceChannelOptions::default(),
    )
    .unwrap();
    m.kit.register_channel(framework_aware(channel)).unwrap();
    let error = m
        .kit
        .attach_channel(&m.room, &second, AttachChannelOptions::default())
        .await
        .unwrap_err();
    assert!(matches!(error, RoomKitError::ConferenceAlreadyAttached(..)));
    assert!(backend.calls.lock().unwrap().is_empty());
    m.detach().await;
    m.kit
        .attach_channel(&m.room, &second, AttachChannelOptions::default())
        .await
        .unwrap();
}

#[tokio::test]
async fn reattaching_keeps_one_audio_only_binding_without_a_media_consumer() {
    let m = Meeting::new(false).await;
    let id = m.channel.channel_id();
    m.kit
        .attach_channel(&m.room, &id, AttachChannelOptions::default())
        .await
        .unwrap();
    let bindings = m
        .kit
        .list_bindings(&m.room, roomkit::ListBindingsOptions::default())
        .await
        .unwrap();
    let [binding] = bindings.as_slice() else {
        unreachable!("same channel should reuse the binding")
    };
    assert_eq!(binding.channel_type, ChannelType::CONFERENCE);
    assert_eq!(
        binding.capabilities.media_types,
        [roomkit::model::ChannelMediaType::Audio].into()
    );
    let info = m.channel.info();
    assert_eq!(info.get("vision_configured"), Some(&json!(false)));
    let room = info
        .get("rooms")
        .and_then(|rooms| rooms.get("room"))
        .unwrap();
    for key in [
        "bot_present",
        "stt_active",
        "recording_active",
        "realtime_active",
    ] {
        assert_eq!(room.get(key), Some(&json!(false)));
    }
    assert_eq!(room.get("leave_failed"), Some(&json!({})));
    assert_eq!(room.get("active_lanes"), Some(&json!(0)));
}
