//! Single, cancellation-safe shutdown shared by the kit and direct callers.
use super::{ConferenceChannel, binding::DRAIN};
use crate::model::Metadata;
use crate::{ConversationStore, RoomKitError};
use serde_json::json;
use std::{sync::OnceLock, time::Duration};
use tokio::sync::watch;

const SETTLE: Duration = Duration::from_millis(500);
type Outcome = Result<(), (&'static str, String)>;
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
            .and_then(|outcome| outcome.clone());
        result
            .unwrap_or_else(|| Err(("failed", "shutdown task terminated".into())))
            .map_err(|(status, detail)| {
                let step = "closing the conference backend";
                let issue = Metadata::from_iter([
                    ("component".into(), json!("backend")),
                    ("operation".into(), json!("close")),
                    ("step".into(), json!(step)),
                    ("status".into(), json!(status)),
                    ("detail".into(), json!(detail)),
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
            // At the deadline dropping each lifetime cancels the pending mints.
            // Count only work that outlived the backend's final release barrier.
            let work: Vec<_> = rooms.values().map(|room| room.work.clone()).collect();
            futures_util::future::join_all(rooms.into_values().map(super::Attachment::drain)).await;
            let mut outcome = channel.release_service().await;
            if outcome.is_ok() && work.iter().any(|w| w.receiver_count() > 0) {
                outcome = Err((
                    "timed out",
                    "conference activity exceeded the shutdown deadline".into(),
                ));
            }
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
                if let Err((status, detail)) = channel.close_backend().await {
                    tracing::warn!(
                        status,
                        detail,
                        "deferred conference backend shutdown failed"
                    );
                }
            });
            return Err((
                "retained",
                "waiting for conference operations to finish".into(),
            ));
        }
        self.close_backend().await
    }

    async fn close_backend(&self) -> Outcome {
        tokio::time::timeout(DRAIN, self.0.backend.close())
            .await
            .map_err(|_| {
                (
                    "timed out",
                    format!("backend did not close within {} seconds", DRAIN.as_secs()),
                )
            })?
            .map_err(|error| {
                // An arbitrary provider error may contain a credential or a URL.
                let detail = error.downcast_ref::<std::io::Error>().map_or_else(
                    || "backend refused shutdown".to_owned(),
                    |io| format!("backend I/O failure: {}", io.kind()),
                );
                ("failed", detail)
            })
    }
}
