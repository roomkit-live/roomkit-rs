//! Single, cancellation-safe shutdown shared by the kit and direct callers.
use super::{ConferenceChannel, binding::DRAIN};
use crate::model::Metadata;
use crate::{ConversationStore, RoomKitError};
use serde_json::json;
use std::{sync::OnceLock, time::Duration};
use tokio::sync::watch;

const SETTLE: Duration = Duration::from_millis(500);
type Outcome = Result<(), &'static str>;
pub(super) type Shutdown = OnceLock<watch::Receiver<Option<Outcome>>>;

impl<S: ConversationStore> ConferenceChannel<S> {
    /// Stop admitting participants and release the service. Concurrent callers
    /// wait for the same shutdown, even if the initiating caller is cancelled.
    ///
    /// # Errors
    /// Every caller receives a conference close error if shutdown fails.
    pub async fn close(&self) -> Result<(), RoomKitError> {
        let mut completion = self
            .0
            .shutdown
            .get_or_init(|| self.start_shutdown())
            .clone();
        let result = completion
            .wait_for(Option::is_some)
            .await
            .ok()
            .and_then(|outcome| *outcome);
        result.unwrap_or(Err("failed")).map_err(|status| {
            let step = "closing the conference backend";
            let issue = Metadata::from_iter([
                ("component".into(), json!("backend")),
                ("operation".into(), json!("close")),
                ("step".into(), json!(step)),
                ("status".into(), json!(status)),
                ("detail".into(), json!("")),
            ]);
            RoomKitError::ConferenceClose {
                message: format!(
                    "Conference channel {} did not close cleanly while {step} [{status}]",
                    self.0.id
                ),
                issues: vec![issue],
            }
        })
    }

    fn start_shutdown(&self) -> watch::Receiver<Option<Outcome>> {
        let rooms = {
            let mut state = self.state();
            state.closed = true;
            std::mem::take(&mut state.rooms)
        };
        let (finished, completion) = watch::channel(None);
        let channel = self.clone();
        tokio::spawn(async move {
            futures_util::future::join_all(rooms.into_values().map(super::Attachment::drain)).await;
            let outcome = channel.release_service().await;
            finished.send_replace(Some(outcome));
        });
        completion
    }

    async fn release_service(&self) -> Outcome {
        // Stop new work before waiting for roster writes and backend calls
        // already in progress. Never close the service under an active writer.
        if tokio::time::timeout(SETTLE, self.0.operations.write())
            .await
            .is_err()
        {
            let channel = self.clone();
            tokio::spawn(async move {
                drop(channel.0.operations.write().await);
                if let Err(status) = channel.close_backend().await {
                    tracing::warn!(status, "deferred conference backend shutdown failed");
                }
            });
            return Err("retained");
        }
        self.close_backend().await
    }

    async fn close_backend(&self) -> Outcome {
        tokio::time::timeout(DRAIN, self.0.backend.close())
            .await
            .map_err(|_| "timed out")?
            .map_err(|_| "failed")
    }
}
