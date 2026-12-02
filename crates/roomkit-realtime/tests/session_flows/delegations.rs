//! The provider announces hosted and integrator reasoning over the same channel hook.
use super::{peers, room, start};
use roomkit::{
    AttachChannelOptions, Channel, CreateRoomOptions, HookExecution, HookOptions, HookTrigger,
    RoomKit, RoomKitOptions, model::Metadata,
};
use roomkit_realtime::{
    DelegationTarget, RealtimeDelegationEvent, RealtimeVoiceChannelOptions,
    SimulateDelegationOptions,
};
use std::{sync::Arc, time::Duration};
use tokio::sync::mpsc;

// Python: tests/test_realtime_full_duplex.py::TestDelegationHook
#[tokio::test]
async fn a_delegation_reaches_its_live_session_and_preserves_the_target() {
    let (channel, provider, _) = peers(RealtimeVoiceChannelOptions::default());
    let kit = RoomKit::new(RoomKitOptions::default());
    kit.register_channel(channel.clone()).unwrap();
    kit.create_room(CreateRoomOptions {
        room_id: Some(room()),
        ..CreateRoomOptions::default()
    })
    .await
    .unwrap();
    kit.attach_channel(
        &room(),
        &channel.channel_id(),
        AttachChannelOptions::default(),
    )
    .await
    .unwrap();
    let session = start(&channel, Metadata::new()).await;

    // A provider announcement does not require an observer.
    provider
        .simulate_delegation(
            &session,
            "unobserved",
            SimulateDelegationOptions {
                target: DelegationTarget::Hosted,
            },
        )
        .await
        .unwrap();
    let (record, mut events) = mpsc::unbounded_channel();
    kit.hook(
        HookTrigger::OnRealtimeDelegation,
        move |event: RealtimeDelegationEvent, _| {
            record.send(event).unwrap();
            async {}
        },
        HookOptions {
            name: "delegations".into(),
            execution: HookExecution::Async,
            ..HookOptions::default()
        },
    )
    .unwrap();
    for (id, target) in [
        ("delegation-1", DelegationTarget::Hosted),
        ("delegation-2", DelegationTarget::Integrator),
    ] {
        provider
            .simulate_delegation(&session, id, SimulateDelegationOptions { target })
            .await
            .unwrap();
        let event = tokio::time::timeout(Duration::from_secs(2), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(Arc::ptr_eq(&session, &event.session));
        assert_eq!(event.delegation_id, id);
        assert_eq!(event.target, target);
    }
    channel.end_session(&session).await;
    provider
        .simulate_delegation(&session, "late", SimulateDelegationOptions::default())
        .await
        .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(50), events.recv())
            .await
            .is_err()
    );
    kit.close().await.unwrap();
}
