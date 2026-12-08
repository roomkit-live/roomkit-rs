//! End the sessions nobody uses any more, and those a tool hangs up (RFC §12.2).
use crate::{RealtimeVoiceChannel, channel::Inner, lifecycle::Entry, mock::lock};
use roomkit::{
    turns::TurnWiring,
    voice::{SessionEndReason, SessionEnding, VoiceSession, VoiceSessionState},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::watch, time::Instant};

/// A session is looked at this often: nobody reports the end of a pause, nor of a
/// task delegated from the room.
const STEP: Duration = Duration::from_secs(1);
/// Time for the assistant to begin its goodbye once it asked to hang up.
const GOODBYE_STARTS: Duration = Duration::from_secs(1);
const GOODBYE_STEP: Duration = Duration::from_millis(50);

/// Optional arguments to [`RealtimeVoiceChannel::hang_up`] (RFC §12.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HangUpOptions {
    /// The longest wait for the goodbye. Defaults to 5 seconds.
    pub within: Duration,
}

impl Default for HangUpOptions {
    fn default() -> Self {
        Self {
            within: Duration::from_secs(5),
        }
    }
}

/// The last signs of one session's conversation, on the kit's clock.
pub(crate) struct Usage {
    wiring: Option<TurnWiring>,
    signs: Mutex<Signs>,
    hanging_up: watch::Sender<bool>,
}

struct Signs {
    started: Instant,
    heard: Instant,
    answered: Instant,
    /// When the audio received from the provider will have been played.
    voice_until: Instant,
    working: bool,
}

impl Usage {
    pub(crate) fn new(wiring: Option<TurnWiring>) -> Self {
        let now = now(wiring.as_ref());
        Self {
            wiring,
            signs: Mutex::new(Signs {
                started: now,
                heard: now,
                answered: now,
                voice_until: now,
                working: false,
            }),
            hanging_up: watch::Sender::new(false),
        }
    }

    fn now(&self) -> Instant {
        now(self.wiring.as_ref())
    }

    async fn sleep(&self, duration: Duration) {
        match &self.wiring {
            Some(wiring) => wiring.voice_sleep(duration).await,
            None => tokio::time::sleep(duration).await,
        }
    }

    /// The caller spoke.
    pub(crate) fn heard(&self) {
        lock(&self.signs).heard = self.now();
    }

    /// The assistant spoke or worked.
    pub(crate) fn answered(&self) {
        lock(&self.signs).answered = self.now();
    }

    /// The provider sent this much voice, which may be ahead of what is played.
    pub(crate) fn said(&self, voice: Duration) {
        let now = self.now();
        let mut signs = lock(&self.signs);
        let start = signs.voice_until.max(now);
        signs.voice_until = start.checked_add(voice).unwrap_or(start);
    }

    /// The voice not played yet was dropped.
    pub(crate) fn cut(&self) {
        let now = self.now();
        let mut signs = lock(&self.signs);
        signs.voice_until = signs.voice_until.min(now);
    }

    /// Whether the assistant works from now on. The end of its work is a sign of it.
    pub(crate) fn works(&self, working: bool) {
        let now = self.now();
        let mut signs = lock(&self.signs);
        if std::mem::replace(&mut signs.working, working) || working {
            signs.answered = now;
        }
    }

    /// As last marked: the end of a work is marked with the time it counts from.
    fn working(&self) -> bool {
        lock(&self.signs).working
    }

    /// Something holds the session: every delay but the longest duration starts again.
    fn exchange(&self) {
        let now = self.now();
        let mut signs = lock(&self.signs);
        signs.heard = now;
        signs.answered = now;
    }

    /// The first condition that will be met if nothing more happens.
    fn due(&self, ending: &SessionEnding) -> Option<(Instant, SessionEndReason)> {
        let signs = lock(&self.signs);
        let answered = signs.answered.max(signs.voice_until);
        [
            (
                signs.heard.max(answered),
                ending.silence_seconds,
                SessionEndReason::Silence,
            ),
            (
                answered,
                ending.unanswered_seconds,
                SessionEndReason::Unanswered,
            ),
            (
                signs.started,
                ending.max_duration_seconds,
                SessionEndReason::MaxDuration,
            ),
        ]
        .into_iter()
        .filter_map(|(since, delay, reason)| Some((since.checked_add(delay?)?, reason)))
        .min_by_key(|(due, _)| *due)
    }
}

fn now(wiring: Option<&TurnWiring>) -> Instant {
    wiring.map_or_else(Instant::now, TurnWiring::voice_instant)
}

impl Entry {
    /// Whether the session is out of the conversation, or its room works for it.
    fn held(&self) -> bool {
        self.session.state() != VoiceSessionState::Active
            || self
                .usage
                .wiring
                .as_ref()
                .is_some_and(|wiring| wiring.voice_room_works(&self.session.room_id))
    }

    /// Whether someone uses a session that is due. Its delay then starts again.
    fn in_use(&self, reason: SessionEndReason) -> bool {
        if self.usage.working() || self.held() {
            self.usage.exchange();
            return true;
        }
        if reason == SessionEndReason::Silence && self.flows.caller_speaking() {
            self.usage.heard();
            return true;
        }
        false
    }

    async fn due(&self, ending: &SessionEnding) -> SessionEndReason {
        let mut held = false;
        loop {
            // Read before the marks: one made meanwhile only lengthens the wait.
            let now = self.usage.now();
            let Some((due, reason)) = self.usage.due(ending) else {
                return std::future::pending().await;
            };
            let wait = due.saturating_duration_since(now);
            if !wait.is_zero() {
                self.usage.sleep(wait.min(STEP)).await;
            } else if reason == SessionEndReason::MaxDuration || !self.in_use(reason) {
                return reason;
            }
            let was_held = std::mem::replace(&mut held, self.held());
            // The whole delay starts again once it is seen over.
            if held || was_held {
                self.usage.exchange();
            }
        }
    }

    /// Wait for the end of what the assistant says, unless the caller speaks: an
    /// answer to them would only delay the end.
    async fn goodbye(&self, within: Duration) {
        let asked = self.usage.now();
        // Not before it had time to begin: the transcript of the words that asked
        // for the end may still come.
        let begun = asked + GOODBYE_STARTS;
        loop {
            let now = self.usage.now();
            let left = within.saturating_sub(now.saturating_duration_since(asked));
            if left.is_zero() {
                return;
            }
            let (voice_until, heard) = {
                let signs = lock(&self.usage.signs);
                (signs.voice_until, signs.heard)
            };
            let speaking =
                voice_until > now || self.usage.working() || !lock(&self.calls).settled();
            if now >= begun && (!speaking || heard > begun) {
                return;
            }
            self.usage.sleep(GOODBYE_STEP.min(left)).await;
        }
    }
}

impl Inner {
    /// Have a session that opens end by itself when it is due.
    pub(crate) fn follow(self: &Arc<Self>, entry: &Arc<Entry>) {
        {
            let now = entry.usage.now();
            lock(&entry.usage.signs).started = now;
            entry.usage.exchange();
        }
        let Some(ending) = lock(&self.options).session_ending else {
            return;
        };
        if ending == SessionEnding::default() {
            return;
        }
        let followed = Arc::clone(entry);
        self.end_after(entry, async move {
            let mut hanging_up = followed.usage.hanging_up.subscribe();
            tokio::select! {
                biased;
                // The end is bounded from there: a silence must not cut the goodbye.
                _ = hanging_up.wait_for(|asked| *asked) => None,
                reason = followed.due(&ending) => Some(reason),
            }
        });
    }

    fn end_after(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        wait: impl Future<Output = Option<SessionEndReason>> + Send + 'static,
    ) {
        let (channel, followed) = (Arc::downgrade(self), Arc::clone(entry));
        entry.runtime.spawn(async move {
            let mut ending = followed.ending.subscribe();
            let reason = tokio::select! {
                biased;
                _ = ending.wait_for(|ended| *ended) => None,
                reason = wait => reason,
            };
            if let Some((reason, channel)) = reason.zip(channel.upgrade()) {
                tracing::info!(session_id = %followed.session.id, ?reason, "ending voice session");
                channel.begin_end(&followed, Some(reason));
            }
        });
    }
}

impl RealtimeVoiceChannel {
    /// End a session once the assistant has said goodbye, and return at once (RFC §12.2).
    ///
    /// For a hang-up tool: the model reads the tool's result, says goodbye, and the
    /// session ends with its voice, or when the caller speaks again.
    pub async fn hang_up(&self, session: &VoiceSession, options: HangUpOptions) {
        let Some(entry) = self.0.entry(session) else {
            return;
        };
        if !entry.live() {
            self.0.end(&entry).await;
            return;
        }
        if entry.usage.hanging_up.send_replace(true) {
            return;
        }
        let leaving = Arc::clone(&entry);
        self.0.end_after(&entry, async move {
            leaving.goodbye(options.within).await;
            Some(SessionEndReason::HangUp)
        });
    }
}
