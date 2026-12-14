//! Scripted external service for the public API and shared scenarios.
use futures_util::future::BoxFuture;
use roomkit::{
    ChannelError, ConferenceAccess, ConferenceBackend, ConferenceCapability, ConferenceGrants,
    ConferenceParticipant,
    conference::{BackendMintAccessOptions, EnsureRoomOptions, ParticipantCallback},
    model::{ParticipantId, RoomId},
};
use serde_json::{Value, json};
use std::sync::{Mutex, OnceLock};
use tokio::sync::Notify;

#[derive(Default)]
pub(crate) struct Service {
    pub(crate) capabilities: ConferenceCapability,
    pub(crate) address_keys: Vec<String>,
    pub(crate) occupants: Vec<ConferenceParticipant>,
    pub(crate) calls: Mutex<Vec<Value>>,
    pub(crate) paused: bool,
    pub(crate) stop: Option<Notify>,
    pub(crate) room_stop: Option<Notify>,
    pub(crate) fail_close: bool,
    pub(crate) requested: Notify,
    pub(crate) resume: Notify,
    join: OnceLock<ParticipantCallback>,
    leave: OnceLock<ParticipantCallback>,
}

impl Service {
    pub(crate) fn with_capabilities(
        capabilities: ConferenceCapability,
        occupants: Vec<ConferenceParticipant>,
    ) -> Self {
        Self {
            capabilities,
            occupants,
            ..Self::default()
        }
    }

    // The service can still receive an arrival after its consumer shut down.
    // Keep the raw callback available for the seal and lock tests.
    pub(crate) async fn report(
        &self,
        room: &RoomId,
        participant: ConferenceParticipant,
        joined: bool,
    ) -> Result<(), ChannelError> {
        match self.callback(room, participant, joined).await {
            Err(error)
                if matches!(error.downcast_ref(), Some(roomkit::RoomKitError::KitClosed)) =>
            {
                Ok(())
            }
            result => result,
        }
    }

    pub(crate) async fn callback(
        &self,
        room: &RoomId,
        participant: ConferenceParticipant,
        joined: bool,
    ) -> Result<(), ChannelError> {
        let callback = if joined { &self.join } else { &self.leave };
        callback.get().unwrap()(room.clone(), participant).await
    }

    fn record(&self, call: Value) {
        self.calls.lock().unwrap().push(call);
    }
}

impl ConferenceBackend for Service {
    fn name(&self) -> &'static str {
        "test"
    }
    fn address_keys(&self) -> &[String] {
        &self.address_keys
    }
    fn capabilities(&self) -> ConferenceCapability {
        self.capabilities
    }

    fn ensure_room<'a>(
        &'a self,
        room: &'a RoomId,
        options: EnsureRoomOptions,
    ) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.record(json!({"call":"ensure_room","room_id":room,"e2ee":options.e2ee}));
            Ok(())
        })
    }

    fn close_room<'a>(&'a self, room: &'a RoomId) -> BoxFuture<'a, Result<(), ChannelError>> {
        Box::pin(async move {
            self.record(json!({"call":"close_room","room_id":room}));
            if let Some(stop) = &self.room_stop {
                stop.notify_one();
                self.resume.notified().await;
            }
            Ok(())
        })
    }

    fn mint_access<'a>(
        &'a self,
        room: &'a RoomId,
        id: &'a ParticipantId,
        grants: ConferenceGrants,
        options: BackendMintAccessOptions,
    ) -> BoxFuture<'a, Result<ConferenceAccess, ChannelError>> {
        Box::pin(async move {
            self.record(json!({"call":"mint_access","room_id":room,"participant_id":id,"grants":grants,
                                "display_name":options.display_name,"attributes":options.attributes}));
            self.requested.notify_one();
            if self.paused {
                self.resume.notified().await;
            }
            Ok(ConferenceAccess::new(
                "wss://example.org".into(),
                "test-credential".into(),
            ))
        })
    }

    fn list_participants<'a>(
        &'a self,
        room: &'a RoomId,
    ) -> BoxFuture<'a, Result<Vec<ConferenceParticipant>, ChannelError>> {
        Box::pin(async move {
            self.record(json!({"call":"list_participants","room_id":room}));
            Ok(self.occupants.clone())
        })
    }
    fn on_participant_joined(&self, callback: ParticipantCallback) {
        assert!(self.join.set(callback).is_ok());
    }
    fn on_participant_left(&self, callback: ParticipantCallback) {
        assert!(self.leave.set(callback).is_ok());
    }
    fn close(&self) -> BoxFuture<'_, Result<(), ChannelError>> {
        Box::pin(async move {
            self.record(json!({"call":"close"}));
            if let Some(stop) = &self.stop {
                stop.notify_one();
                self.resume.notified().await;
            }
            if self.fail_close {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "private-token",
                )
                .into());
            }
            Ok(())
        })
    }
}
