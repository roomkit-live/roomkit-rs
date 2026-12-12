//! Per-session language detection, pinning and release (RFC §12.2).
use super::TranscriptionResult;
use crate::ChannelError;
use std::{collections::HashMap, sync::Mutex};

/// Language detection and recovery thresholds.
#[derive(Clone, Debug)]
pub struct SttLanguageLockOptions {
    /// Language that asks the recognizer to detect a language.
    pub detect_language: String,
    /// Preferred recognition language for each reported language.
    pub prefer: HashMap<String, String>,
    /// Matching final results needed to pin a language.
    pub lock_after: usize,
    /// Consecutive unsuitable finals before resuming detection.
    pub release_after: usize,
    /// Minimum confidence of a fitting result when confidence is reported.
    pub min_confidence: f64,
}
impl Default for SttLanguageLockOptions {
    fn default() -> Self {
        Self {
            detect_language: "multi".into(),
            prefer: HashMap::new(),
            lock_after: 1,
            release_after: 2,
            min_confidence: 0.5,
        }
    }
}

#[derive(Debug, Default)]
struct State {
    locked: Option<String>,
    candidate: Option<String>,
    count: usize,
}

/// Learns the most suitable language independently for each voice session.
#[derive(Debug, Default)]
pub struct SttLanguageLock {
    options: SttLanguageLockOptions,
    sessions: Mutex<HashMap<String, State>>,
}
impl SttLanguageLock {
    /// Construct a language policy.
    ///
    /// # Errors
    /// Detection needs a nonblank language, positive thresholds and a confidence in [0, 1].
    pub fn new(options: SttLanguageLockOptions) -> Result<Self, ChannelError> {
        if options.detect_language.trim().is_empty() {
            return Err("detect_language must not be blank".into());
        }
        if options.lock_after == 0 || options.release_after == 0 {
            return Err("lock_after and release_after must be at least 1".into());
        }
        if !(0.0..=1.0).contains(&options.min_confidence) {
            return Err("min_confidence must be between 0 and 1".into());
        }
        Ok(Self {
            options,
            ..Self::default()
        })
    }
    fn states(&self) -> std::sync::MutexGuard<'_, HashMap<String, State>> {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
    /// Return the language to send to the recognizer next.
    pub fn language_for(&self, session_id: &str) -> String {
        self.states()
            .get(session_id)
            .and_then(|s| s.locked.clone())
            .unwrap_or_else(|| self.options.detect_language.clone())
    }
    /// Observe a final result and return the next language for this session.
    pub fn observe(&self, session_id: &str, result: &TranscriptionResult) -> String {
        let mut sessions = self.states();
        let state = sessions.entry(session_id.to_owned()).or_default();
        let target = result
            .language
            .as_ref()
            .filter(|s| !s.is_empty())
            .map(|lang| self.options.prefer.get(lang).unwrap_or(lang));
        let spoken = !result.text.trim().is_empty();
        if let Some(locked) = &state.locked {
            let fits = spoken
                && result
                    .confidence
                    .is_none_or(|c| c >= self.options.min_confidence)
                && target.is_none_or(|lang| lang == locked);
            if fits {
                state.count = 0;
            } else {
                state.count += 1;
                if state.count >= self.options.release_after {
                    *state = State::default();
                }
            }
        } else if spoken && let Some(lang) = target {
            if state.candidate.as_ref() != Some(lang) {
                state.candidate = Some(lang.clone());
                state.count = 0;
            }
            state.count += 1;
            if state.count >= self.options.lock_after {
                state.locked = state.candidate.take();
                state.count = 0;
            }
        }
        state
            .locked
            .clone()
            .unwrap_or_else(|| self.options.detect_language.clone())
    }
    /// Release all state for this session.
    pub fn forget(&self, session_id: &str) {
        self.states().remove(session_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // Python tests/test_voice_stt_language.py
    #[test]
    fn agreement_and_recovery_are_scoped_to_one_session() -> Result<(), ChannelError> {
        let policy = SttLanguageLock::new(SttLanguageLockOptions {
            prefer: HashMap::from([("fr".into(), "fr-CA".into())]),
            lock_after: 2,
            ..Default::default()
        })?;
        let mut result = TranscriptionResult::new("bonjour");
        result.language = Some("fr".into());
        assert_eq!(policy.observe("a", &result), "multi");
        result.language = Some("fr-CA".into());
        assert_eq!(policy.observe("a", &result), "fr-CA");
        assert_eq!(policy.language_for("b"), "multi");
        let empty = TranscriptionResult::new("");
        assert_eq!(policy.observe("a", &empty), "fr-CA");
        assert_eq!(policy.observe("a", &result), "fr-CA");
        result.confidence = Some(0.2);
        assert_eq!(policy.observe("a", &result), "fr-CA");
        result.language = Some("de".into());
        assert_eq!(policy.observe("a", &result), "multi");
        policy.observe("a", &result);
        policy.forget("a");
        assert_eq!(policy.observe("a", &result), "multi");
        Ok(())
    }
}
