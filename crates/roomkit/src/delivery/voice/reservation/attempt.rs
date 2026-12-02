//! Keep the reservation lock through recording a cancelled provider attempt.
use super::{
    DeliveryOutcome, HeldLock, RoomKitError, Status, VoiceDeliveryRecord, problem, unknown,
};
use crate::{ConversationStore, RoomKit};
use std::task::{Context, Waker};

pub(super) struct Attempt<S: ConversationStore> {
    kit: RoomKit<S>,
    lease: Option<HeldLock>,
    record: VoiceDeliveryRecord,
    pub(super) started: bool,
}

impl<S: ConversationStore> Attempt<S> {
    pub(super) fn new(kit: RoomKit<S>, lease: HeldLock, record: VoiceDeliveryRecord) -> Self {
        Self {
            kit,
            lease: Some(lease),
            record,
            started: false,
        }
    }

    pub(super) async fn finish(
        mut self,
        outcome: DeliveryOutcome,
    ) -> Result<DeliveryOutcome, RoomKitError> {
        self.record.outcome = Some(outcome.clone());
        let persisted = match self
            .kit
            .store()
            .complete_voice_delivery(self.record.clone())
            .await
        {
            Ok(true) => outcome,
            Ok(false) => unknown("voice_reservation_owner_changed"),
            Err(error) => problem(
                Status::Unknown,
                "voice_outcome_not_persisted",
                &error.to_string(),
                false,
            ),
        };
        if let Some(lease) = self.lease.take() {
            lease.release().await?;
        }
        Ok(persisted)
    }
}

impl<S: ConversationStore> Drop for Attempt<S> {
    fn drop(&mut self) {
        let Some(lease) = self.lease.take() else {
            return;
        };
        let kit = self.kit.clone();
        let mut record = self.record.clone();
        record.outcome.get_or_insert_with(|| {
            if self.started {
                unknown("voice_submission_cancelled")
            } else {
                let reason = "voice_cancelled_before_submission";
                problem(Status::Failed, reason, reason, true)
            }
        });
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        // An in-memory store settles before Drop returns. If storage yields,
        // the cleanup owns the lease until the cancelled attempt is recorded.
        let mut cleanup = Box::pin(async move {
            if let Err(error) = kit.store().complete_voice_delivery(record).await {
                tracing::warn!(%error, "could not persist cancelled voice delivery");
            }
            if let Err(error) = lease.release().await {
                tracing::warn!(%error, "could not release cancelled voice delivery");
            }
        });
        if cleanup
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
        {
            drop(runtime.spawn(cleanup));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CreateRoomOptions, RoomKitOptions, model::ChannelId};

    #[tokio::test]
    async fn a_cancelled_attempt_only_allows_a_retry_before_provider_entry() {
        let kit = RoomKit::new(RoomKitOptions::default());
        let room = kit
            .create_room(CreateRoomOptions::default())
            .await
            .unwrap()
            .id;
        for started in [false, true] {
            let record = VoiceDeliveryRecord::new(
                room.clone(),
                ChannelId::new("host").unwrap(),
                "session",
                started.to_string(),
                "content",
            );
            let slot = super::super::lock_key(&record).unwrap();
            let lease = HeldLock::for_host(&*kit.lock_manager(), &slot)
                .await
                .unwrap();
            kit.store()
                .claim_voice_delivery(record.clone())
                .await
                .unwrap();
            let mut attempt = Attempt::new(kit.clone(), lease, record.clone());
            attempt.started = started;
            drop(attempt);

            let saved = kit
                .store()
                .get_voice_delivery(&room, &record.key_hash())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(saved.retryable(), !started);
            let (status, reason) = if started {
                (Status::Unknown, "voice_submission_cancelled")
            } else {
                (Status::Failed, "voice_cancelled_before_submission")
            };
            let outcome = saved.outcome.unwrap();
            assert_eq!(outcome.status, status);
            assert_eq!(outcome.reason.as_deref(), Some(reason));
        }
    }
}
