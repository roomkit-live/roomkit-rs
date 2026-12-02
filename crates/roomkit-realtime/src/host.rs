//! Expose the live session operations through the framework's channel boundary.
use crate::{
    RealtimeVoiceChannel, SessionInjectTextOptions, VoiceInjectionResult, WaitIdleOptions,
};
use roomkit::{
    RealtimeModelHost,
    model::RoomId,
    voice::{VoiceFuture, VoiceSession},
};
use std::sync::Arc;

impl RealtimeModelHost for RealtimeVoiceChannel {
    fn get_room_sessions(&self, room_id: &RoomId) -> Vec<Arc<VoiceSession>> {
        self.get_room_sessions(room_id)
    }
    fn inject_text<'a>(
        &'a self,
        session: &'a VoiceSession,
        text: &'a str,
        options: &'a SessionInjectTextOptions,
    ) -> VoiceFuture<'a, Option<VoiceInjectionResult>> {
        Box::pin(self.inject_text(session, text, options))
    }
    fn wait_idle<'a>(
        &'a self,
        room_id: &'a RoomId,
        options: &'a WaitIdleOptions,
    ) -> VoiceFuture<'a> {
        Box::pin(async move { Ok(self.wait_idle(room_id, options).await?) })
    }
}
