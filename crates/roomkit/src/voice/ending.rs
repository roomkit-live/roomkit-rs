//! When a voice channel ends a session by itself (RFC §12.2).
use crate::ChannelError;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// Why the framework ended a voice session that nobody hung up (RFC §12.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionEndReason {
    /// Nobody spoke for `silence_seconds`.
    Silence,
    /// The assistant answered nothing for `unanswered_seconds`.
    Unanswered,
    /// The session reached `max_duration_seconds`.
    MaxDuration,
    /// The channel's `hang_up` was called.
    HangUp,
}

/// The conditions on which a voice channel ends a session by itself (RFC §12.2).
///
/// Each is off when `None`. Silence is not counted while the assistant speaks or
/// prepares its answer, while a tool, a delegation or a task delegated from the
/// room runs, nor while the session is paused or reconnects.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SessionEnding {
    /// End once nobody has spoken for this long.
    pub silence_seconds: Option<Duration>,
    /// End once the assistant has neither spoken nor worked for this long, though
    /// speech is heard: a song or a television holds no session open. It also ends
    /// the session of a person who speaks longer than this without an answer.
    pub unanswered_seconds: Option<Duration>,
    /// End this long after the session started, whatever is happening.
    pub max_duration_seconds: Option<Duration>,
}

impl SessionEnding {
    /// Refuse a condition that would be met at once.
    ///
    /// # Errors
    /// A delay of zero.
    #[doc(hidden)]
    pub fn validate(&self) -> Result<(), ChannelError> {
        for (name, delay) in [
            ("silence_seconds", self.silence_seconds),
            ("unanswered_seconds", self.unanswered_seconds),
            ("max_duration_seconds", self.max_duration_seconds),
        ] {
            if delay.is_some_and(|delay| delay.is_zero()) {
                return Err(format!("{name} must be positive and finite").into());
            }
        }
        Ok(())
    }
}
