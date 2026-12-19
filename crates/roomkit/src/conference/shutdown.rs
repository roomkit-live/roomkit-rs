//! Single, cancellation-safe shutdown shared by the kit and direct callers.
use super::{ConferenceChannel, binding::DRAIN};
use crate::model::Metadata;
use crate::{ConversationStore, RoomKitError};
use serde_json::json;
use std::{sync::OnceLock, time::Duration};
use tokio::sync::watch;

const SETTLE: Duration = Duration::from_millis(500);
type Outcome = Vec<Metadata>;
type BackendResult = Result<(), (&'static str, String)>;

fn issue(component: &str, operation: &str, status: &str, detail: &str) -> Metadata {
    Metadata::from_iter([
        ("component".into(), json!(component)),
        ("operation".into(), json!(operation)),
        ("status".into(), json!(status)),
        ("detail".into(), json!(detail)),
        ("step".into(), json!(format!("{operation} {component}"))),
    ])
}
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
        let issues = result.unwrap_or_else(|| {
            vec![issue(
                "channel",
                "close",
                "failed",
                "shutdown task terminated",
            )]
        });
        if issues.is_empty() {
            return Ok(());
        }
        let message = format!(
            "Conference channel {} did not close cleanly ({} issues)",
            self.0.id,
            issues.len()
        );
        Err(RoomKitError::ConferenceClose { message, issues })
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
            let drains = futures_util::future::join_all(
                rooms.into_values().map(|a| channel.close_meeting(a)),
            )
            .await;
            let spent = drains.iter().any(|(ok, _, _)| !*ok) || !channel.state().leaving.is_empty();
            let mut outcome = channel.release_service(spent).await;
            // Wait for roster writes only after releasing the media service.
            // All callbacks share one budget before the kit's final unwind.
            if tokio::time::timeout(DRAIN, channel.0.roster.closed())
                .await
                .is_err()
            {
                tracing::warn!("conference roster work exceeded its close budget");
            }
            if drains.iter().any(|(_, _, ok)| !*ok) {
                outcome.push(issue(
                    "realtime",
                    "disconnect",
                    "failed",
                    "conference model did not disconnect within budget",
                ));
            }
            for (room, sessions) in &channel.state().leaving {
                for (id, status) in sessions {
                    let mut entry = issue(
                        "backend",
                        "leave",
                        status.unwrap_or("retained"),
                        "bot departure not confirmed",
                    );
                    entry.insert("session_id".into(), json!(id));
                    entry.insert("room_id".into(), json!(room));
                    outcome.push(entry);
                }
            }
            if work.iter().any(|w| w.receiver_count() > 0) {
                outcome.push(issue(
                    "channel",
                    "drain",
                    "timed out",
                    "conference activity exceeded the shutdown deadline",
                ));
            }
            let records = channel.state().media.recording.take();
            if let Some(rec) = records {
                let recorded = drains.iter().all(|(_, ok, _)| *ok);
                if !rec.release(&channel).await || !recorded {
                    outcome.push(issue(
                        "recorder",
                        "close",
                        "failed",
                        "conference recording did not finish",
                    ));
                }
            }
            finished.send_replace(Some(outcome));
        });
        completion
    }

    async fn close_meeting(&self, mut a: super::Attachment) -> (bool, bool, bool) {
        a.meeting.video.clear();
        a.meeting.voice.cancel();
        let disconnected = a.meeting.model.stop().await;
        for lane in a.meeting.lanes.values() {
            lane.stop();
        }
        futures_util::future::join_all(a.meeting.lanes.values().map(|lane| lane.finished())).await;
        let bot = a.meeting.bot.clone();
        let unit = a.unit;
        let captures = std::mem::take(&mut a.meeting.captures);
        let (drained, recorded) = tokio::join!(a.drain(), captures.finish(self));
        if let Some(bot) = bot
            && self.depart(&bot).await
        {
            self.ended(unit, &bot).await;
        }
        (drained, recorded, disconnected)
    }
    async fn release_service(&self, spent: bool) -> Outcome {
        // Stop new work before waiting for backend operations
        // already in progress. Never close the service under an active writer.
        if tokio::time::timeout(SETTLE, self.0.operations.write())
            .await
            .is_err()
        {
            let channel = self.clone();
            tokio::spawn(async move {
                drop(channel.0.operations.write().await);
                if !channel.close_backend(false).await.is_empty() {
                    tracing::warn!("deferred conference shutdown failed");
                }
            });
            return vec![issue(
                "backend",
                "close",
                "retained",
                "waiting for conference operations to finish",
            )];
        }
        self.close_backend(spent).await
    }

    async fn close_backend(&self, spent: bool) -> Outcome {
        let mut issues = Vec::new();
        let (pipeline, stt, tts) = {
            let mut state = self.state();
            (
                state.media.pipeline.take(),
                state.media.stt.take(),
                state.media.tts.take(),
            )
        };
        // Unplug removes the live host before it drains. A concurrent close
        // still owns the outcome, including cancellation of the unplug task.
        let retiring = self.state().retiring_model.take();
        if let Some(done) = retiring
            && !matches!(tokio::time::timeout(DRAIN, done).await, Ok(Ok(true)))
        {
            issues.push(issue(
                "realtime",
                "close",
                "failed",
                "conference model unplug did not finish cleanly",
            ));
        }
        let model = self.state().media.model.take();
        if let Some(host) = model
            && !matches!(
                tokio::time::timeout(DRAIN, host.shutdown()).await,
                Ok(Ok(()))
            )
        {
            issues.push(issue(
                "realtime",
                "close",
                "failed",
                "conference model did not close",
            ));
        }
        if let Some(pipeline) = pipeline {
            pipeline.close();
        }
        if self.0.options.close_providers {
            self.close_vision(&mut issues).await;
            if let Some(stt) = stt
                && !matches!(tokio::time::timeout(DRAIN, stt.close()).await, Ok(Ok(())))
            {
                issues.push(issue(
                    "stt",
                    "close",
                    "failed",
                    "provider failed to close within budget",
                ));
            }
            if let Some(tts) = tts
                && !matches!(tokio::time::timeout(DRAIN, tts.close()).await, Ok(Ok(())))
            {
                issues.push(issue(
                    "tts",
                    "close",
                    "failed",
                    "provider failed to close within budget",
                ));
            }
        }
        if let Err((status, detail)) = self.disconnect_service(spent).await {
            issues.push(issue("backend", "close", status, &detail));
        }
        issues
    }
    async fn close_vision(&self, issues: &mut Outcome) {
        let (provider, pipeline, users, stages) = {
            let mut state = self.state();
            let video = &mut state.media.video;
            (
                video.provider.take(),
                std::sync::Arc::clone(&video.pipeline),
                std::mem::take(&mut video.users),
                std::mem::take(&mut video.stages),
            )
        };
        let close = async {
            users.closed().await;
            stages.closed().await;
            let result = pipeline.aclose().await;
            if let Some(vision) = provider {
                vision.close().await?;
            }
            result
        };
        if !matches!(tokio::time::timeout(DRAIN, close).await, Ok(Ok(()))) {
            issues.push(issue(
                "vision",
                "close",
                "failed",
                "video stages or vision provider failed to close within budget",
            ));
        }
    }

    async fn disconnect_service(&self, spent: bool) -> BackendResult {
        let backend = std::sync::Arc::clone(&self.0.backend);
        let mut close = Box::pin(async move { backend.close().await });
        let budget = if spent { SETTLE } else { DRAIN };
        let Ok(result) = tokio::time::timeout(budget, &mut close).await else {
            // An external service may still be draining work it retained after
            // cancellation. Give that same close one last bounded grace period.
            self.background(async move {
                if !matches!(tokio::time::timeout(DRAIN, close).await, Ok(Ok(()))) {
                    tracing::warn!("deferred conference shutdown failed");
                }
            });
            return Err((
                "timed out",
                format!("backend did not close within {} ms", budget.as_millis()),
            ));
        };
        result.map_err(|error| {
            // An arbitrary provider error may contain a credential or a URL.
            let detail = error.downcast_ref::<std::io::Error>().map_or_else(
                || "backend refused shutdown".to_owned(),
                |io| format!("backend I/O failure: {}", io.kind()),
            );
            ("failed", detail)
        })
    }
}
