//! Keep the echo guard on the session's playback clock, across successive replies.
use super::{Bound, VoiceChannelOptions, lock};
use crate::{
    clock::{Clock, TokioClock},
    voice::VoiceBackend,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Default)]
struct Rendered {
    total: Duration,
    candidate: bool,
    tail: Option<(String, Instant)>,
}

pub(super) struct History {
    pub(super) flush: bool,
    pub(super) keep_partial: bool,
    guard: Duration,
    wait: Option<Duration>,
    clock: Arc<dyn Clock>,
    rendered: Mutex<Rendered>,
}

impl History {
    pub(super) fn new(options: &VoiceChannelOptions, clock: Option<Arc<dyn Clock>>) -> Self {
        let policy = options.interruption_config();
        Self {
            flush: policy.is_none_or(|c| c.flush_partial_tts),
            keep_partial: policy.is_none_or(|c| c.keep_partial_transcript),
            wait: policy
                .map_or(options.enable_barge_in, |c| {
                    c.strategy != crate::voice::InterruptionStrategy::Disabled
                })
                .then(|| {
                    Duration::from_millis(u64::from(policy.map_or(1000, |c| c.transcript_wait_ms)))
                }),
            guard: Duration::from_millis(u64::from(policy.map_or(6000, |c| c.echo_guard_ms))),
            clock: clock.unwrap_or_else(|| Arc::new(TokioClock)),
            rendered: Mutex::default(),
        }
    }

    pub(super) fn measures_energy(&self) -> bool {
        self.wait.is_some()
    }

    pub(super) fn awaits_words(&self, duration: Duration, current: Duration) -> bool {
        self.wait.is_some_and(|wait| duration < wait)
            && lock(&self.rendered).total.saturating_add(current) < self.guard
    }

    pub(super) fn reference(
        &self,
        bound: &Bound,
        backend: &dyn VoiceBackend,
        pending: bool,
    ) -> Option<String> {
        let position = backend.rendered_audio(&bound.session);
        let audible = backend.is_playing(&bound.session);
        let playing = lock(&bound.playing);
        let mut history = lock(&self.rendered);
        if pending && let Some((words, deadline)) = &history.tail {
            return (self.clock.now() < *deadline).then(|| words.clone());
        }
        if audible
            && playing.start.zip(position).is_none_or(|(a, b)| b > a)
            && ((pending && history.candidate)
                || history.total.saturating_add(playing.played(position)) < self.guard)
        {
            history.candidate = true;
            history.tail = None;
            return Some(playing.words.clone());
        }
        None
    }
}

/// A dropped transport future only counts the portion that actually played.
pub(super) struct Progress<'a> {
    bound: &'a Bound,
    backend: &'a dyn VoiceBackend,
    pub(super) drained: bool,
}
impl<'a> Progress<'a> {
    pub(super) fn new(bound: &'a Bound, backend: &'a dyn VoiceBackend) -> Self {
        Self {
            bound,
            backend,
            drained: false,
        }
    }
}
impl Drop for Progress<'_> {
    fn drop(&mut self) {
        let history = &self.bound.playback_history;
        let position = self.backend.rendered_audio(&self.bound.session);
        let playing = lock(&self.bound.playing);
        let elapsed = playing.played(position);
        let rendered = if self.drained {
            playing.duration.unwrap_or(elapsed)
        } else {
            elapsed
        };
        self.bound
            .dialogue
            .finish(&playing.words, rendered, !self.drained);
        let mut state = lock(&history.rendered);
        state.total = state.total.saturating_add(rendered);
        if std::mem::take(&mut state.candidate) {
            state.tail = Some((
                playing.words.clone(),
                history.clock.now() + Duration::from_secs(10),
            ));
        }
    }
}
