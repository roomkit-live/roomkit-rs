//! The voice session that issued a tool call (RFC §21.4, §23.3).
use super::VoiceSession;
use std::{future::Future, sync::Arc};

tokio::task_local! {
    static CALLER: Option<Arc<VoiceSession>>;
}

/// The session whose tool handler is running, including work carrying its context.
#[must_use]
pub fn get_current_voice_session() -> Option<Arc<VoiceSession>> {
    CALLER.try_with(Clone::clone).ok().flatten()
}

/// Install the originating session for the duration of a handler or its hand-back.
#[doc(hidden)]
pub fn within_voice_session<F: Future>(
    session: Option<Arc<VoiceSession>>,
    work: F,
) -> impl Future<Output = F::Output> {
    CALLER.scope(session, work)
}
