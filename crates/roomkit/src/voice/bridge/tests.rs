use super::*;
use crate::{
    model::{ChannelId, ParticipantId},
    voice::{VoiceAudio, VoiceFuture, VoiceSessionOptions},
};

struct Transport;
impl VoiceBackend for Transport {
    fn name(&self) -> &'static str {
        "transport"
    }
    fn send_audio<'a>(&'a self, _: &'a VoiceSession, _: VoiceAudio<'a>) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    fn disconnect<'a>(&'a self, _: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn reserved_peers_are_hidden_from_transcript_fanout_until_admitted() -> Result<(), ChannelError> {
    let room = RoomId::new("room")?;
    let session = |id: &str| -> Result<_, ChannelError> {
        Ok(Arc::new(VoiceSession::new(
            id.to_owned(),
            room.clone(),
            ParticipantId::new(id)?,
            ChannelId::new("phone")?,
            VoiceSessionOptions::default(),
        )))
    };
    let bridge = AudioBridge::new(Some(AudioBridgeConfig {
        max_participants: 1,
        ..Default::default()
    }));
    let admitted = Arc::new(AtomicBool::new(false));
    let alice = session("alice")?;
    bridge.reserve(
        Arc::clone(&alice),
        &room,
        Arc::new(Transport),
        Arc::clone(&admitted),
    )?;
    assert!(
        bridge
            .add_session(session("bob")?, &room, Arc::new(Transport))
            .is_err()
    );
    assert_eq!(bridge.get_participant_count(&room), 0);
    assert!(bridge.get_session_backend("alice").is_none());
    assert!(bridge.get_bridged_sessions(&room).is_empty());
    admitted.store(true, Ordering::Release);
    assert_eq!(bridge.get_participant_count(&room), 1);
    assert!(bridge.get_session_backend("alice").is_some());
    let listeners = bridge.get_bridged_sessions(&room);
    assert_eq!(listeners.len(), 1);
    assert!(Arc::ptr_eq(&listeners[0].0, &alice));
    Ok(())
}
