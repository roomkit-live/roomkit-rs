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
    fn video_channel(&self) -> Option<&roomkit::VideoChannel> {
        self.0.video.as_ref().map(|video| &video.channel)
    }
    fn join_voice<'a>(
        &'a self,
        room_id: &'a RoomId,
        options: roomkit::voice::JoinOptions,
    ) -> VoiceFuture<'a, Arc<VoiceSession>> {
        Box::pin(async move {
            let participant = match options.participant_id {
                Some(id) => id,
                None => roomkit::model::ParticipantId::new(format!(
                    "participant-{:08x}",
                    uuid::Uuid::new_v4().as_fields().0
                ))?,
            };
            self.start_session(
                room_id.clone(),
                participant,
                crate::SessionConnection::from_join(options.connection)?,
                crate::StartSessionOptions {
                    metadata: options.metadata.unwrap_or_default(),
                    organization_id: options.organization_id,
                },
            )
            .await
        })
    }

    fn leave_voice<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async move {
            self.end_session(session).await;
            Ok(())
        })
    }

    fn reserve_voice_tool(
        &self,
        name: &str,
    ) -> Result<Box<dyn FnOnce() + '_>, roomkit::RoomKitError> {
        let guard = crate::mock::lock(&self.0.pipeline);
        self.0.check_voice_name(name, guard.as_deref())?;
        if crate::mock::lock(&self.0.delegates)
            .iter()
            .any(|d| crate::search::name(&d.definition) == Some(name))
        {
            return Err(self.0.collision(name, "served by the channel"));
        }
        Ok(Box::new(move || drop(guard)))
    }
    fn prepare_pipeline(
        &self,
        wiring: roomkit::voice::orchestration::VoicePipeline,
    ) -> Result<Box<dyn FnOnce() + '_>, roomkit::ChannelError> {
        let mut slot = crate::mock::lock(&self.0.pipeline);
        if slot.is_some() {
            return Err("A conversation pipeline is already installed on this channel".into());
        }
        let pipeline = Arc::new(crate::pipeline::Pipeline::new(&self.0, wiring)?);
        Ok(Box::new(move || *slot = Some(pipeline)))
    }
    fn refresh_room<'a>(&'a self, room: &'a RoomId) -> VoiceFuture<'a> {
        Box::pin(self.refresh_stage(room))
    }
    fn update_prompt<'a>(&'a self, room: &'a RoomId, prompt: &'a str) -> VoiceFuture<'a> {
        Box::pin(async move {
            let config = crate::ReconfigureOptions {
                system_prompt: Some(prompt.into()),
                ..Default::default()
            };
            for session in self.get_room_sessions(room) {
                self.reconfigure_session(&session, &config).await?;
            }
            Ok(())
        })
    }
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
