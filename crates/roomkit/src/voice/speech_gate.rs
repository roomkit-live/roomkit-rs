//! Coordinate an agent and speech recognition in one session.
use tokio::sync::watch;

#[derive(Clone, Copy, Debug, Default)]
struct State {
    token: u64,
    revision: u64,
    committed: u64,
    paused: bool,
    stopped: bool,
}

/// A pause shared by the host's VAD, transcriber and action dispatcher.
#[derive(Clone, Debug)]
pub struct SpeechGate(watch::Sender<State>);

impl Default for SpeechGate {
    fn default() -> Self {
        Self(watch::channel(State::default()).0)
    }
}

impl SpeechGate {
    /// Version of the instructions a generation started with.
    pub fn revision(&self) -> u64 {
        self.0.borrow().revision
    }

    /// Pause dispatch. Supersede earlier transcription tokens.
    pub fn begin(&self) -> u64 {
        let mut token = 0;
        self.0.send_modify(|s| {
            s.token += 1;
            s.paused = !s.stopped;
            token = s.token;
        });
        token
    }

    /// Accept a nonempty current transcript once, before steering.
    pub fn commit(&self, token: u64, transcript: &str) -> bool {
        self.0.send_if_modified(|s| {
            if s.stopped
                || !s.paused
                || s.token != token
                || s.committed == token
                || transcript.trim().is_empty()
            {
                return false;
            }
            s.revision += 1;
            s.committed = token;
            true
        })
    }

    /// Resume after steering or an empty transcript.
    pub fn resume(&self, token: u64) {
        self.0.send_modify(|s| {
            if s.token == token {
                s.paused = false;
            }
        });
    }

    /// End the session and reject pending dispatches.
    pub fn stop(&self) {
        self.0.send_modify(|s| {
            s.stopped = true;
            s.paused = false;
        });
    }

    /// Whether the current instructions still permit dispatch.
    pub async fn wait(&self, revision: Option<u64>) -> bool {
        let mut rx = self.0.subscribe();
        rx.wait_for(|s| !s.paused)
            .await
            .is_ok_and(|s| !s.stopped && revision.is_none_or(|v| v == s.revision))
    }
}

#[tokio::test]
async fn empty_segments_resume_and_corrections_invalidate() {
    let gate = SpeechGate::default();
    let revision = gate.revision();
    let old = gate.begin();
    let current = gate.begin();
    assert!(!gate.commit(old, "late"));
    gate.resume(old);
    assert!(!gate.commit(current, " "));
    gate.resume(current);
    assert!(gate.wait(Some(revision)).await);
    let next = gate.begin();
    assert!(gate.commit(next, "continue"));
    assert!(!gate.commit(next, "duplicate"));
    gate.resume(next);
    assert!(!gate.wait(Some(revision)).await);
    gate.begin();
    gate.stop();
    assert!(!gate.wait(None).await);
}
