use super::{
    ActiveSpeakerCallback, AudioChunk, BackendMintAccessOptions, BotSession,
    BotSessionEndedCallback, ChannelError, ConferenceBackend, ConferenceCapability,
    ConferenceGrants, ConferenceParticipant, ConnectionQualityCallback, EnsureRoomOptions,
    MockConferenceBackend, MockUtterance, ParticipantCallback, ParticipantId, RoomId,
    TrackAudioCallback, TrackCallback, TrackVideoCallback, VideoFrame, lock,
};
use crate::conference::ConferenceAccess;
use futures_util::future::BoxFuture;
use serde_json::json;

macro_rules! subscribe {
    ($method:ident,$ty:ty,$field:ident) => {
        fn $method(&self, callback: $ty) {
            lock(&self.callbacks.$field).push(callback);
        }
    };
}
impl ConferenceBackend for MockConferenceBackend {
    fn name(&self) -> &'static str {
        "mock"
    }
    fn capabilities(&self) -> ConferenceCapability {
        self.capabilities
    }
    fn ensure_room<'a>(
        &'a self,
        room_id: &'a RoomId,
        options: EnsureRoomOptions,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(
                "ensure_room",
                json!({"room_id":room_id,"metadata":options.metadata,"e2ee":options.e2ee}),
            )
            .await?;
            if options.e2ee {
                self.require(ConferenceCapability::E2EE, "E2EE")?;
            }
            let mut state = lock(&self.state);
            state.rooms.entry(room_id.clone()).or_insert(options);
            state.participants.entry(room_id.clone()).or_default();
            Ok(())
        })
    }
    fn close_room<'a>(&'a self, room_id: &'a RoomId) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter("close_room", json!({"room_id":room_id})).await?;
            let mut state = lock(&self.state);
            state.rooms.remove(room_id);
            state.participants.remove(room_id);
            state.minted_attributes.remove(room_id);
            Ok(())
        })
    }
    fn mint_access<'a>(
        &'a self,
        room_id: &'a RoomId,
        participant_id: &'a ParticipantId,
        grants: ConferenceGrants,
        options: BackendMintAccessOptions,
    ) -> BoxFuture<'a, Result<ConferenceAccess, ChannelError>> {
        Box::pin(async move {
            self.enter("mint_access",json!({"room_id":room_id,"participant_id":participant_id,"grants":grants,"display_name":options.display_name,"attributes":options.attributes})).await?;
            if let Some(attrs) = options.attributes.filter(|a| !a.is_empty()) {
                lock(&self.state)
                    .minted_attributes
                    .entry(room_id.clone())
                    .or_default()
                    .insert(participant_id.clone(), attrs);
            }
            let mut access = ConferenceAccess::new(
                "wss://mock.conference.invalid".into(),
                format!("mock-token-{participant_id}"),
            );
            access
                .provider_data
                .insert("room_id".into(), json!(room_id));
            Ok(access)
        })
    }
    fn list_participants<'a>(
        &'a self,
        room_id: &'a RoomId,
    ) -> BoxFuture<'a, Result<Vec<ConferenceParticipant>, ChannelError>> {
        Box::pin(async move {
            self.enter("list_participants", json!({"room_id":room_id}))
                .await?;
            Ok(lock(&self.state)
                .participants
                .get(room_id)
                .cloned()
                .unwrap_or_default())
        })
    }
    fn remove_participant<'a>(
        &'a self,
        room_id: &'a RoomId,
        participant_id: &'a ParticipantId,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(
                "remove_participant",
                json!({"room_id":room_id,"participant_id":participant_id}),
            )
            .await?;
            if let Some(roster) = lock(&self.state).participants.get_mut(room_id) {
                roster.retain(|p| &p.participant_id != participant_id);
            }
            Ok(())
        })
    }
    fn mute_track<'a>(
        &'a self,
        room_id: &'a RoomId,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter("mute_track", json!({"room_id":room_id,"track_id":track_id}))
                .await?;
            self.set_mute(Some(room_id), track_id, true).await
        })
    }
    fn unmute_track<'a>(
        &'a self,
        room_id: &'a RoomId,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(
                "unmute_track",
                json!({"room_id":room_id,"track_id":track_id}),
            )
            .await?;
            self.require(ConferenceCapability::REMOTE_UNMUTE, "remote unmute")?;
            self.set_mute(Some(room_id), track_id, false).await
        })
    }
    fn join_as_bot<'a>(
        &'a self,
        room_id: &'a RoomId,
        identity: &'a str,
        grants: ConferenceGrants,
    ) -> BoxFuture<'a, Result<BotSession, ChannelError>> {
        Box::pin(async move {
            self.enter(
                "join_as_bot",
                json!({"room_id":room_id,"identity":identity,"grants":grants}),
            )
            .await?;
            let bot = BotSession::new(
                format!("bot-{:08x}", uuid::Uuid::new_v4().as_fields().0),
                room_id.clone(),
                identity.into(),
            );
            let mut state = lock(&self.state);
            state.bot_grants.insert(bot.id.clone(), grants);
            state.bots.push(bot.clone());
            Ok(bot)
        })
    }
    fn update_bot_grants<'a>(
        &'a self,
        bot: &'a BotSession,
        grants: ConferenceGrants,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter("update_bot_grants", json!({"bot":bot.id,"grants":grants}))
                .await?;
            let mut state = lock(&self.state);
            state.held(bot)?;
            self.require(ConferenceCapability::BOT_GRANT_UPDATE, "bot grant update")?;
            state.bot_grants.insert(bot.id.clone(), grants);
            Ok(())
        })
    }
    fn leave<'a>(&'a self, bot: &'a BotSession) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter("leave", json!({"bot":bot.id})).await?;
            lock(&self.state).remove_bot(bot);
            Ok(())
        })
    }
    fn subscribe_track<'a>(
        &'a self,
        bot: &'a BotSession,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter("subscribe_track", json!({"bot":bot.id,"track_id":track_id}))
                .await?;
            let mut state = lock(&self.state);
            state.held(bot)?;
            state.subscriptions.insert(track_id.into());
            Ok(())
        })
    }
    fn unsubscribe_track<'a>(
        &'a self,
        bot: &'a BotSession,
        track_id: &'a str,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(
                "unsubscribe_track",
                json!({"bot":bot.id,"track_id":track_id}),
            )
            .await?;
            let mut state = lock(&self.state);
            state.held(bot)?;
            state.subscriptions.remove(track_id);
            Ok(())
        })
    }
    fn publish_audio<'a>(
        &'a self,
        bot: &'a BotSession,
        chunk: AudioChunk,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter(
                "publish_audio",
                json!({"bot":bot.id,"is_final":chunk.is_final}),
            )
            .await?;
            let mut state = lock(&self.state);
            state.held(bot)?;
            if !matches!(chunk.format.as_str(), "pcm" | "pcm_s16le") {
                return Err("publish_audio requires signed PCM16".into());
            }
            state.published_audio.push(chunk.clone());
            let index = if let Some(&i) = state.open.get(&bot.id) {
                i
            } else {
                let i = state.utterances.len();
                state.utterances.push(MockUtterance::new(bot.id.clone()));
                state.open.insert(bot.id.clone(), i);
                i
            };
            if chunk.is_final {
                state.open.remove(&bot.id);
            }
            let u = state.utterances.get_mut(index).ok_or("missing utterance")?;
            u.complete = chunk.is_final;
            u.chunks.push(chunk);
            Ok(())
        })
    }
    fn stop_playback<'a>(&'a self, bot: &'a BotSession) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter("stop_playback", json!({"bot":bot.id})).await?;
            lock(&self.state).playback_stops.push(bot.id.clone());
            Ok(())
        })
    }
    fn publish_video<'a>(
        &'a self,
        bot: &'a BotSession,
        frame: VideoFrame,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.enter("publish_video", json!({"bot":bot.id})).await?;
            let mut state = lock(&self.state);
            state.held(bot)?;
            self.require(ConferenceCapability::VIDEO_PUBLISH, "bot video publishing")?;
            if frame.is_encoded() {
                return Err("publish_video expects raw pixels".into());
            }
            state.published_video.push(frame);
            Ok(())
        })
    }
    fn close(&self) -> BoxFuture<'_, Result<(), ChannelError>> {
        Box::pin(self.enter("close", json!({})))
    }
    subscribe!(on_participant_joined, ParticipantCallback, joined);
    subscribe!(on_participant_left, ParticipantCallback, left);
    subscribe!(on_track_published, TrackCallback, published);
    subscribe!(on_track_unpublished, TrackCallback, unpublished);
    subscribe!(on_track_muted, TrackCallback, muted);
    subscribe!(on_track_unmuted, TrackCallback, unmuted);
    subscribe!(on_track_audio, TrackAudioCallback, audio);
    subscribe!(on_track_video, TrackVideoCallback, video);
    subscribe!(on_active_speaker_changed, ActiveSpeakerCallback, speaker);
    subscribe!(on_connection_quality, ConnectionQualityCallback, quality);
    subscribe!(on_bot_session_ended, BotSessionEndedCallback, ended);
}
