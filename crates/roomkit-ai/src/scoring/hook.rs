//! `ON_AI_RESPONSE` observers belong to the serving executor (§10.6.6).
use super::{ConversationScorer, Score, lock};
use crate::{AiResponseEvent, stream::join_all, transcript_content::content_text};
use roomkit::{
    ConversationStore, HookExecution, HookTrigger, InMemoryStore, RoomKitError, TurnExecutor,
    current_turn_host,
    model::{Confidence, Metadata, Observation, RoomContext, RoomId},
    turns::HookOptions,
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

/// Configuration of the asynchronous scoring observer.
#[derive(Debug)]
pub struct ScoringHookOptions<S = InMemoryStore> {
    /// Accepted for parity. Only the room owner ever writes the observations.
    pub store: Option<Arc<S>>,
    /// Number of individual ratings retained locally, zero for none.
    pub max_recent: usize,
}

impl<S> Default for ScoringHookOptions<S> {
    fn default() -> Self {
        Self {
            store: None,
            max_recent: 100,
        }
    }
}

/// Scores each response without delaying delivery.
///
/// Without a store, annotate the default type when constructing the hook
/// (`let hook: ScoringHook = ScoringHook::new(scorers, Default::default());`).
/// The target executor may use a different store.
pub struct ScoringHook<S = InMemoryStore> {
    scorers: Arc<[Arc<dyn ConversationScorer>]>,
    options: ScoringHookOptions<S>,
    /// A bounded history in evaluation order, with no response or query text.
    recent_scores: Arc<Mutex<VecDeque<Metadata>>>,
}

impl<S> std::fmt::Debug for ScoringHook<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScoringHook")
            .field("scorers", &self.scorers.len())
            .field("max_recent", &self.options.max_recent)
            .finish_non_exhaustive()
    }
}

impl<S: ConversationStore> ScoringHook<S> {
    /// A snapshot of the retained ratings, oldest first.
    #[must_use]
    pub fn recent_scores(&self) -> VecDeque<Metadata> {
        lock(&self.recent_scores).clone()
    }

    /// Construct an observer. Attach it to the kit or to a standalone executor.
    pub fn new(scorers: Vec<Arc<dyn ConversationScorer>>, options: ScoringHookOptions<S>) -> Self {
        Self {
            scorers: scorers.into(),
            options,
            recent_scores: Arc::default(),
        }
    }

    /// Register on the executor where the model runs.
    ///
    /// # Errors
    /// Returns a registration error if the hook name is already taken.
    pub fn attach<T: ConversationStore>(
        &self,
        target: impl Into<TurnExecutor<T>>,
    ) -> Result<(), RoomKitError> {
        let scorers = Arc::clone(&self.scorers);
        let recent = Arc::clone(&self.recent_scores);
        let limit = self.options.max_recent;
        target.into().hook(
            HookTrigger::OnAiResponse,
            move |event: AiResponseEvent, context: RoomContext| {
                let scorers = Arc::clone(&scorers);
                let recent = Arc::clone(&recent);
                async move {
                    let ratings = evaluate(&scorers, &event, &context).await;
                    if let Some(room) = &event.room_id
                        && persist(&event, room, &ratings).await.is_err()
                    {
                        return;
                    }
                    remember(&mut lock(&recent), limit, &event, &ratings);
                }
            },
            HookOptions {
                name: "scoring_hook".into(),
                execution: HookExecution::Async,
                ..Default::default()
            },
        )?;
        Ok(())
    }

    /// Release every scorer even if another one failed to close.
    pub async fn close(&self) {
        for scorer in &*self.scorers {
            if scorer.close().await.is_err() {
                tracing::debug!(scorer = scorer.name(), "scorer close failed");
            }
        }
    }
}

async fn evaluate(
    scorers: &[Arc<dyn ConversationScorer>],
    event: &AiResponseEvent,
    context: &RoomContext,
) -> Vec<(String, Score)> {
    let query = context
        .recent_events
        .iter()
        .rev()
        .filter(|e| e.source.channel_id != event.channel_id)
        .find_map(|e| content_text(&e.content).filter(|s| !s.is_empty()))
        .unwrap_or_default();
    let room = event.room_id.as_ref().map_or("", RoomId::as_str);
    let calls = scorers
        .iter()
        .map(|s| {
            s.score(
                &event.response_content,
                &query,
                room,
                event.channel_id.as_str(),
                super::ScoreOptions {
                    usage: Some(&event.usage),
                    thinking: &event.thinking,
                },
            )
        })
        .collect();
    let mut ratings = Vec::new();
    for (scorer, result) in scorers.iter().zip(join_all(calls).await) {
        if let Ok(values) = result {
            ratings.extend(values.into_iter().map(|s| (scorer.name().to_owned(), s)));
        } else {
            tracing::warn!(scorer = scorer.name(), "scorer failed");
        }
    }
    ratings
}

async fn persist(
    event: &AiResponseEvent,
    room: &RoomId,
    ratings: &[(String, Score)],
) -> Result<(), ()> {
    for (name, score) in ratings {
        let Ok(confidence) = Confidence::new(score.value) else {
            tracing::warn!(scorer = name, "invalid score");
            return Err(());
        };
        let Some(host) = current_turn_host() else {
            tracing::warn!("no room owner to store ratings");
            return Ok(());
        };
        let mut metadata = details(event, name, score);
        metadata.insert("score_value".into(), score.value.into());
        metadata.insert("streaming".into(), event.streaming.into());
        metadata.extend(score.metadata.clone());
        let observation = Observation {
            id: SystemEnvironment.new_observation_id(),
            room_id: room.clone(),
            channel_id: Some(event.channel_id.clone()),
            content: format!("[{}] {:.2}: {}", score.dimension, score.value, score.reason),
            category: Some(format!("score:{}", score.dimension)),
            confidence,
            metadata,
            created_at: SystemEnvironment.now(),
        };
        if host.add_observation(observation).await.is_err() {
            tracing::warn!(scorer = name, "score observation could not be stored");
        }
    }
    Ok(())
}

fn details(event: &AiResponseEvent, name: &str, score: &Score) -> Metadata {
    Metadata::from_iter([
        ("scorer".into(), name.into()),
        ("dimension".into(), score.dimension.clone().into()),
        ("reason".into(), score.reason.clone().into()),
        ("latency_ms".into(), event.latency_ms.into()),
    ])
}

fn remember(
    recent: &mut VecDeque<Metadata>,
    limit: usize,
    event: &AiResponseEvent,
    ratings: &[(String, Score)],
) {
    if limit == 0 {
        return;
    }
    for (name, score) in ratings {
        let mut entry = details(event, name, score);
        entry.insert("value".into(), score.value.into());
        entry.insert("channel_id".into(), event.channel_id.as_str().into());
        entry.insert(
            "room_id".into(),
            event.room_id.as_ref().map(RoomId::as_str).into(),
        );
        while recent.len() >= limit {
            recent.pop_front();
        }
        recent.push_back(entry);
    }
}

#[cfg(test)]
mod tests {
    use super::super::{MockScorer, ScoreOptions};
    use super::*;
    use roomkit::{
        HookError,
        model::{ChannelId, ChannelType, EventSource, Room, RoomEvent, TextContent},
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Default)]
    struct Failing(AtomicBool);
    impl ConversationScorer for Failing {
        fn score<'a>(
            &'a self,
            _: &'a str,
            _: &'a str,
            _: &'a str,
            _: &'a str,
            _: ScoreOptions<'a>,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<Vec<Score>, HookError>> + Send + 'a>>
        {
            Box::pin(async { Err("unavailable".into()) })
        }
        fn close(
            &self,
        ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), HookError>> + Send + '_>> {
            self.0.store(true, Ordering::SeqCst);
            Box::pin(async { Err("unavailable".into()) })
        }
    }

    #[tokio::test]
    async fn a_failure_does_not_hide_the_other_scores_or_block_shutdown() -> Result<(), HookError> {
        let room = RoomId::new("r")?;
        let channel = ChannelId::new("ai")?;
        let mut context = RoomContext::new(Room::new(room.clone()));
        let mut response = AiResponseEvent::new(channel.clone(), "answer");
        let scorer = Arc::new(MockScorer::new(super::super::MockScorerOptions::default()));
        let failure = Arc::new(Failing::default());
        let hook: ScoringHook = ScoringHook::new(
            vec![
                Arc::<Failing>::clone(&failure),
                Arc::<MockScorer>::clone(&scorer),
            ],
            ScoringHookOptions::default(),
        );
        let ratings = evaluate(&hook.scorers, &response, &context).await;
        assert_eq!(
            ratings,
            vec![("MockScorer".into(), Score::new(1.0, "default"))]
        );
        response.room_id = Some(room.clone());
        for (id, text) in [
            (ChannelId::new("user")?, "question"),
            (channel, "earlier answer"),
        ] {
            context.recent_events.push(RoomEvent::new(
                room.clone(),
                EventSource::new(id, ChannelType::WEBSOCKET),
                TextContent::new(text),
            ));
        }
        let more = evaluate(&hook.scorers, &response, &context).await;
        assert!(persist(&response, &room, &more).await.is_ok());
        let invalid = [("invalid".into(), Score::new(1.1, "quality"))];
        assert!(persist(&response, &room, &invalid).await.is_err());
        assert_eq!(
            scorer
                .calls()
                .last()
                .and_then(|m| m.get("query"))
                .and_then(|v| v.as_str()),
            Some("question")
        );
        {
            let mut history = lock(&hook.recent_scores);
            remember(&mut history, 0, &response, &more);
            assert!(history.is_empty());
            remember(&mut history, 1, &response, &more);
            remember(&mut history, 1, &response, &ratings);
            assert_eq!(history.len(), 1);
            assert_eq!(
                history
                    .front()
                    .and_then(|m| m.get("scorer"))
                    .and_then(|v| v.as_str()),
                Some("MockScorer")
            );
        }
        let mut copy = hook.recent_scores();
        copy.clear();
        assert_eq!(hook.recent_scores().len(), 1);
        hook.close().await;
        assert!(failure.0.load(Ordering::SeqCst));
        Ok(())
    }
}
