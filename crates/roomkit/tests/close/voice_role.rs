//! A realtime tool policy may read a participant outside a kit turn.
use super::store::StuckStore;
use roomkit::{
    RoomKit, RoomKitOptions,
    voice::{VoiceSession, VoiceSessionOptions},
};

// Python: tests/test_realtime_tool_policy.py and the resource lease in _realtime_tool_gate.py.
#[tokio::test(start_paused = true)]
async fn close_waits_for_the_voice_role_read_already_in_flight() {
    let store = StuckStore::default();
    *store.held_read.lock().unwrap() = Some("get_participant");
    let kit = RoomKit::new(RoomKitOptions::with_store(store));
    let wiring = kit.turn_executor().wiring();
    let session = VoiceSession::new(
        "call".into(),
        "r".parse().unwrap(),
        "p".parse().unwrap(),
        "rt".parse().unwrap(),
        VoiceSessionOptions::default(),
    );
    let reading = tokio::spawn(async move { wiring.voice_participant_role(&session).await });
    kit.store().reading.notified().await;
    let closing = kit.clone();
    let task = tokio::spawn(async move { closing.close().await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(kit.store().closes.lock().unwrap().is_empty());
    kit.store().release_read.notify_one();
    assert_eq!(reading.await.unwrap().unwrap(), None);
    task.await.unwrap().unwrap();
    assert_eq!(kit.store().closes.lock().unwrap().len(), 1);
}
