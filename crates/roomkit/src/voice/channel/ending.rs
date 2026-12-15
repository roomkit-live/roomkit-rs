//! Session timeouts and graceful hang-up on the kit clock (RFC §12.2).
use super::{Bound, VoiceChannel, lock};
use crate::{
    ConversationStore,
    turns::TurnWiring,
    voice::{SessionEndReason, SessionEnding, VoiceSession, VoiceSessionState},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

/// How long to allow a goodbye to finish.
#[derive(Debug, Clone, Copy)]
pub struct HangUpOptions {
    /// Upper bound on the wait, including the initial grace period.
    pub within: Duration,
}
impl Default for HangUpOptions {
    fn default() -> Self {
        Self {
            within: Duration::from_secs(5),
        }
    }
}

struct Marks {
    opened: Instant,
    heard: Instant,
    answered: Instant,
    speaking: bool,
}
pub(super) struct Activity {
    clock: Option<TurnWiring>,
    marks: Mutex<Marks>,
    goodbye: std::sync::OnceLock<()>,
    ending: std::sync::OnceLock<()>,
}
impl Activity {
    pub(super) fn new(clock: Option<TurnWiring>) -> Self {
        let now = clock
            .as_ref()
            .map_or_else(Instant::now, TurnWiring::voice_instant);
        Self {
            clock,
            goodbye: std::sync::OnceLock::new(),
            ending: std::sync::OnceLock::new(),
            marks: Mutex::new(Marks {
                opened: now,
                heard: now,
                answered: now,
                speaking: false,
            }),
        }
    }
    pub(super) fn now(&self) -> Instant {
        self.clock
            .as_ref()
            .map_or_else(Instant::now, TurnWiring::voice_instant)
    }
    async fn sleep(&self, delay: Duration) {
        if let Some(clock) = &self.clock {
            clock.voice_sleep(delay).await;
        } else {
            tokio::time::sleep(delay).await;
        }
    }
    pub(super) fn caller(&self, speaking: bool) {
        let now = self.now();
        let mut marks = lock(&self.marks);
        marks.speaking = speaking;
        marks.heard = now;
    }
    pub(super) fn heard(&self) {
        lock(&self.marks).heard = self.now();
    }
    pub(super) fn answered(&self) {
        let now = self.now();
        lock(&self.marks).answered = now;
    }
    fn busy(&self, bound: &Bound) -> bool {
        bound.unheard.working()
            || bound.session.playback.active()
            || self
                .clock
                .as_ref()
                .is_some_and(|clock| clock.voice_room_works(bound.session.routing_room()))
    }
    async fn goodbye(&self, bound: &Bound, within: Duration) -> SessionEndReason {
        let start = self.now();
        loop {
            let elapsed = self.now().saturating_duration_since(start);
            let left = within.saturating_sub(elapsed);
            let grace = Duration::from_secs(1);
            if left.is_zero()
                || elapsed >= grace
                    && (!self.busy(bound)
                        || lock(&self.marks).heard.saturating_duration_since(start) > grace)
            {
                return SessionEndReason::HangUp;
            }
            self.sleep(left.min(Duration::from_millis(50))).await;
        }
    }
    fn next(&self, bound: &Bound, limits: SessionEnding) -> (Duration, SessionEndReason) {
        let now = self.now();
        let held = bound.session.state() != VoiceSessionState::Active || self.busy(bound);
        let mut marks = lock(&self.marks);
        if held {
            marks.answered = now;
        }
        if marks.speaking {
            marks.heard = now;
        }
        let remaining = |delay: Option<Duration>, since: Instant| {
            delay.map_or(Duration::MAX, |d| {
                d.saturating_sub(now.saturating_duration_since(since))
            })
        };
        [
            (
                remaining(limits.max_duration_seconds, marks.opened),
                SessionEndReason::MaxDuration,
            ),
            (
                remaining(limits.unanswered_seconds, marks.answered),
                SessionEndReason::Unanswered,
            ),
            (
                remaining(limits.silence_seconds, marks.heard.max(marks.answered)),
                SessionEndReason::Silence,
            ),
        ]
        .into_iter()
        .min_by_key(|(wait, _)| *wait)
        .unwrap_or((Duration::MAX, SessionEndReason::Silence))
    }
    async fn due(&self, bound: &Bound, limits: SessionEnding) -> SessionEndReason {
        loop {
            let (wait, reason) = self.next(bound, limits);
            if wait.is_zero() {
                return reason;
            }
            self.sleep(wait.min(Duration::from_secs(1))).await;
        }
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    /// Let a goodbye finish, within the configured bound, then disconnect this session.
    pub async fn hang_up(&self, session: &VoiceSession, options: HangUpOptions) {
        let bound = lock(&self.0.state)
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session))
            .cloned();
        if let Some(bound) = bound
            && bound.activity.goodbye.set(()).is_ok()
        {
            if options.within.is_zero() {
                self.end_session(&bound, SessionEndReason::HangUp).await;
            } else {
                self.schedule_end(&bound, Some(options.within));
            }
        }
    }

    pub(super) fn schedule_end(&self, bound: &Arc<Bound>, goodbye: Option<Duration>) {
        let limits = self.0.options.session_ending.unwrap_or_default();
        if goodbye.is_none() && limits == SessionEnding::default() {
            return;
        }
        let weak = Arc::downgrade(&self.0);
        let bound = Arc::clone(bound);
        let mut stopped = bound.stopped.subscribe();
        tokio::spawn(async move {
            let reason = tokio::select! {
                biased;
                _=stopped.wait_for(|v|*v)=>return,
                reason=async{
                    match goodbye{
                        Some(wait)=>bound.activity.goodbye(&bound,wait).await,
                        None=>bound.activity.due(&bound,limits).await,
                    }
                }=>reason,
            };
            let Some(inner) = weak.upgrade() else {
                return;
            };
            let channel = Self(inner);
            channel.end_session(&bound, reason).await;
        });
    }

    async fn end_session(&self, bound: &Bound, reason: SessionEndReason) {
        if bound.activity.ending.set(()).is_err()
            || bound.session.state() == VoiceSessionState::Ended
            || *bound.stopped.borrow()
        {
            return;
        }
        bound.session.set_end_reason(reason);
        if bound.session.set_state(VoiceSessionState::Ended).is_err() {
            return;
        }
        self.unbind_session(&bound.session);
        if let Some(backend) = &bound.backend
            && let Err(error) = backend.disconnect(&bound.session).await
        {
            tracing::warn!(%error,"could not disconnect ended voice session");
        }
    }
}
