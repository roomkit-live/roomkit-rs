//! A VAD utterance snapshots its language. Continuous streams reconnect on changes.
use super::{VoiceChannel, lock};
use crate::{
    ChannelError, ConversationStore,
    voice::{SttLanguageLock, TranscriptionResult, VoiceSession},
};
use std::sync::Arc;
use tokio::sync::watch;

pub(super) struct Language {
    policy: Option<Arc<SttLanguageLock>>,
    current: watch::Sender<Option<String>>,
}
impl Language {
    pub(super) fn new(policy: Option<Arc<SttLanguageLock>>, id: &str) -> Self {
        let initial = policy.as_ref().map(|p| p.language_for(id));
        Self {
            policy,
            current: watch::channel(initial).0,
        }
    }
    pub(super) fn current(&self) -> Option<String> {
        self.current.borrow().clone()
    }
    pub(super) fn subscribe(&self) -> watch::Receiver<Option<String>> {
        self.current.subscribe()
    }
    fn set(&self, language: Option<String>) {
        self.current.send_if_modified(|previous| {
            if *previous == language {
                return false;
            }
            *previous = language;
            true
        });
    }
    pub(super) fn observe(&self, id: &str, result: &TranscriptionResult) {
        if let Some(policy) = &self.policy {
            self.set(Some(policy.observe(id, result)));
        }
    }
    pub(super) fn forget(&self, id: &str) {
        if let Some(policy) = &self.policy {
            policy.forget(id);
        }
    }
}

impl<S: ConversationStore> VoiceChannel<S> {
    /// Choose a language from the next stream or flush. None restores the provider default.
    ///
    /// # Errors
    /// The session must be bound and its recognizer must accept language overrides.
    pub fn set_stt_language(
        &self,
        session: &VoiceSession,
        language: Option<&str>,
    ) -> Result<(), ChannelError> {
        let stt = self
            .0
            .options
            .stt
            .as_ref()
            .ok_or("set_stt_language requires an STT provider")?;
        if !stt.supports_language_override() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "STT provider does not support a per-session language",
            )
            .into());
        }
        let state = lock(&self.0.state);
        let bound = state
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session))
            .ok_or("voice session is not bound")?;
        bound.language.set(language.map(str::to_owned));
        Ok(())
    }
    /// Get the selected language or None for the provider default.
    pub fn get_stt_language(&self, session: &VoiceSession) -> Option<String> {
        lock(&self.0.state)
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session))
            .and_then(|b| b.language.current())
    }
}
