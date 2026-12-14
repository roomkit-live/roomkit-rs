//! Identity belongs to the record made at arrival, before any transcript.
use super::{Meeting, Service};
use roomkit::{
    Channel, ConferenceCapability, ConferenceParticipant, RoomKitOptions,
    identity::{IdentityFuture, IdentityResolver},
    model::{
        EventType, IdentificationStatus, Identity, IdentityId, IdentityResult, InboundMessage,
        ParticipantId, RoomContext,
    },
};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct Directory(Mutex<Vec<InboundMessage>>);

impl IdentityResolver for Directory {
    fn resolve<'a>(
        &'a self,
        message: &'a InboundMessage,
        _: &'a RoomContext,
    ) -> IdentityFuture<'a> {
        self.0.lock().unwrap().push(message.clone());
        Box::pin(async {
            let mut answer = IdentityResult::new(IdentificationStatus::Identified);
            let mut person = Identity::new(IdentityId::new("user-42").unwrap());
            person.display_name = Some("Bob".into());
            answer.identity = Some(person);
            Ok(answer)
        })
    }
}

// Python: tests/conference/test_conference_identity.py::TestWhoPutTheAddressThere::test_what_was_claimed_reaches_the_resolver_nested
#[tokio::test]
async fn test_what_was_claimed_reaches_the_resolver_nested() {
    let directory = Arc::new(Directory::default());
    let m = Meeting::with_options(
        Service::with_capabilities(ConferenceCapability::E2EE, vec![]),
        RoomKitOptions {
            identity_resolver: Some(Arc::<Directory>::clone(&directory)),
            ..Default::default()
        },
    )
    .await;
    let mut arrival = ConferenceParticipant::new(ParticipantId::new("external").unwrap());
    arrival.metadata =
        serde_json::from_value(json!({"caller_id":"  +123  ", "from":"spoof"})).unwrap();
    arrival.asserted_metadata =
        Some(serde_json::from_value(json!({"caller_id":"  +123  "})).unwrap());
    for joined in [true, false, true] {
        m.report(&arrival, joined).await;
    }
    let person = m.member(&arrival.participant_id).await;
    assert_eq!(
        person.identity_id,
        Some(IdentityId::new("user-42").unwrap())
    );
    assert_eq!(person.display_name.as_deref(), Some("Bob"));
    assert_eq!(person.external_id.as_deref(), Some("external"));
    arrival.participant_id = m.alice.clone();
    m.report(&arrival, true).await;
    let _old = m.kit.unregister_channel(&m.channel.channel_id()).unwrap();
    m.detach().await;
    arrival.participant_id = ParticipantId::new("late").unwrap();
    m.report(&arrival, true).await;
    m.kit.close().await.unwrap();
    let calls = directory.0.lock().unwrap();
    assert_eq!(calls.len(), 1);
    let msg = calls.first().unwrap();
    assert_eq!(msg.sender_id, "+123");
    assert_eq!(msg.event_type, EventType::ParticipantJoined);
    assert_eq!(msg.external_id.as_deref(), Some("external"));
    assert!(!msg.metadata.contains_key("from"));
    assert_eq!(
        msg.metadata.get("conference_unasserted"),
        Some(&json!({"from":"spoof"}))
    );
}
