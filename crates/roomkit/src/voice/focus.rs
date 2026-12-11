//! Audio focus: the other applications lowered while a voice session lasts (RFC §12.13).
//!
//! A local transport, one that captures from and plays to the devices of the
//! machine it runs on, shares them with every other application there. The
//! audio focus lowers those applications while one holder at least holds it,
//! and brings them back once none does. The framework decides when; a
//! [`DuckingProvider`] does it on its platform.
use super::VoiceFuture;
use crate::RoomKitError;
use std::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicBool, Ordering},
};

/// Lowers every other application's output on its platform (RFC §12.13).
///
/// A provider never lowers the process it runs in (the agent's own voice),
/// and what it lowered comes back when that process ends, even without
/// [`restore`](Self::restore) or [`close`](Self::close). One that cannot lower
/// the others fails [`lower`](Self::lower) before it changes any output.
///
/// [`AudioFocus`] calls it one call at a time, and never drops a call it
/// started before it returned.
pub trait DuckingProvider: Send + Sync {
    /// Name reported in logs.
    fn name(&self) -> &str {
        std::any::type_name::<Self>()
    }
    /// Lower the others to `level_db`, fading over `fade_ms`; fails when they
    /// cannot be lowered (no permission, no means on this platform).
    fn lower(&self, level_db: f64, fade_ms: u32) -> VoiceFuture<'_>;
    /// Bring the others back to their own level, fading over `fade_ms`.
    fn restore(&self, fade_ms: u32) -> VoiceFuture<'_>;
    /// Release the provider's resources.
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}

/// How far the others are lowered, and how fast (RFC §12.13).
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AudioFocusConfig {
    level_db: f64,
    fade_ms: u32,
}

/// The lowest level the others may be lowered to, in dB.
const MIN_LEVEL_DB: f64 = -60.0;
/// The longest fade, in milliseconds.
const MAX_FADE_MS: u32 = 5000;

impl AudioFocusConfig {
    /// A configuration lowering the others to `level_db` (from -60 to 0),
    /// each fade lasting `fade_ms` (from 0 to 5000).
    ///
    /// # Errors
    /// [`RoomKitError::Value`] when either is out of its bounds.
    pub fn new(level_db: f64, fade_ms: u32) -> Result<Self, RoomKitError> {
        if !level_db.is_finite() || !(MIN_LEVEL_DB..=0.0).contains(&level_db) {
            return Err(RoomKitError::Value(format!(
                "level_db must be a finite number from -60 to 0, not {level_db}"
            )));
        }
        if fade_ms > MAX_FADE_MS {
            return Err(RoomKitError::Value(format!(
                "fade_ms must be a whole number from 0 to 5000, not {fade_ms}"
            )));
        }
        Ok(Self { level_db, fade_ms })
    }
    /// The others' level while lowered, in dB.
    #[must_use]
    pub fn level_db(&self) -> f64 {
        self.level_db
    }
    /// How long each fade lasts, in milliseconds.
    #[must_use]
    pub fn fade_ms(&self) -> u32 {
        self.fade_ms
    }
}

impl Default for AudioFocusConfig {
    /// -15 dB, over 300 ms.
    fn default() -> Self {
        Self {
            level_db: -15.0,
            fade_ms: 300,
        }
    }
}

/// What [`AudioFocus::new`] takes beside its provider: Python's
/// `AudioFocus(provider, config=AudioFocusConfig())`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct AudioFocusOptions {
    /// How far the others are lowered, and how fast.
    pub config: AudioFocusConfig,
}

/// The other applications lowered while one holder at least holds the focus.
///
/// Each holder is a name: a session's id, `"wake-word"`, the application's.
/// The first request lowers the others, the abandon of the last brings them
/// back. A provider's failure fails no request and no abandon: it is kept in
/// [`error`](Self::error), and the session goes on at the others' own level.
/// Its calls need a tokio runtime. Clones share one focus.
#[derive(Clone)]
pub struct AudioFocus {
    inner: Arc<Inner>,
}

struct Inner {
    provider: Arc<dyn DuckingProvider>,
    config: AudioFocusConfig,
    state: Mutex<State>,
    // One provider call at a time, in the order they were asked for.
    calls: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct State {
    holders: Vec<String>,
    lowered: bool,
    // A lowering failed during this hold: not tried again until no holder remains.
    failed: bool,
    error: Option<String>,
    closed: bool,
}

enum Change {
    Lower,
    Restore,
}

impl std::fmt::Debug for AudioFocus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let state = self.inner.state();
        f.debug_struct("AudioFocus")
            .field("provider", &self.inner.provider.name())
            .field("config", &self.inner.config)
            .field("holders", &state.holders)
            .field("lowered", &state.lowered)
            .finish_non_exhaustive()
    }
}

impl AudioFocus {
    /// A focus lowering the others through `provider`, as `options.config`
    /// says.
    #[must_use]
    pub fn new(provider: Arc<dyn DuckingProvider>, options: AudioFocusOptions) -> Self {
        Self {
            inner: Arc::new(Inner {
                provider,
                config: options.config,
                state: Mutex::default(),
                calls: tokio::sync::Mutex::new(()),
            }),
        }
    }

    /// The level and fade the others are lowered with.
    #[must_use]
    pub fn config(&self) -> AudioFocusConfig {
        self.inner.config
    }

    /// The provider that lowers the others.
    #[must_use]
    pub fn provider(&self) -> &Arc<dyn DuckingProvider> {
        &self.inner.provider
    }

    /// Who holds the focus, in the order they first requested it.
    #[must_use]
    pub fn holders(&self) -> Vec<String> {
        self.inner.state().holders.clone()
    }

    /// Whether the others are lowered.
    #[must_use]
    pub fn lowered(&self) -> bool {
        self.inner.state().lowered
    }

    /// Why the provider's last call failed; `None` when it succeeded.
    #[must_use]
    pub fn error(&self) -> Option<String> {
        self.inner.state().error.clone()
    }

    /// Hold the focus under `holder`.
    ///
    /// Returns once the others are lowered (`true`) or their lowering failed
    /// (`false`). A holder that requests again still holds it once. Dropped
    /// before it returns, the request leaves no hold. After
    /// [`close`](Self::close), holds nothing and returns `false`.
    pub async fn request(&self, holder: &str) -> bool {
        {
            let mut state = self.inner.state();
            if state.closed {
                return false;
            }
            if !state.holders.iter().any(|h| h == holder) {
                state.holders.push(holder.to_owned());
            }
        }
        // Cancelled (dropped), the request holds nothing (RFC §12.13, Cancellation).
        let hold = Cancelled {
            inner: Some(Arc::clone(&self.inner)),
            holder,
        };
        settled(&self.inner).await;
        hold.disarm();
        let state = self.inner.state();
        state.lowered && state.holders.iter().any(|h| h == holder)
    }

    /// Stop holding the focus under `holder`.
    ///
    /// The last holder's abandon brings the others back, and returns once they
    /// are. A holder that does not hold the focus changes nothing.
    pub async fn abandon(&self, holder: &str) {
        if !self.inner.drop_holder(holder) {
            return;
        }
        settled(&self.inner).await;
    }

    /// Drop every holder, bring the others back, then close the provider. A
    /// second close does nothing.
    pub async fn close(&self) {
        {
            let mut state = self.inner.state();
            if state.closed {
                return;
            }
            state.closed = true;
            state.holders.clear();
            state.failed = false;
        }
        settled(&self.inner).await;
        let _turn = self.inner.calls.lock().await;
        if let Err(error) = self.inner.provider.close().await {
            tracing::warn!(
                provider = self.inner.provider.name(),
                %error,
                "ducking provider failed to close"
            );
        }
    }
}

impl Inner {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Whether `holder` held the focus.
    fn drop_holder(&self, holder: &str) -> bool {
        let mut state = self.state();
        let before = state.holders.len();
        state.holders.retain(|h| h != holder);
        if state.holders.is_empty() {
            // Released: the next request tries to lower again.
            state.failed = false;
        }
        state.holders.len() != before
    }

    fn next_change(&self) -> Option<Change> {
        let state = self.state();
        let held = !state.holders.is_empty() && !state.closed;
        if held && !state.lowered && !state.failed {
            Some(Change::Lower)
        } else if !held && state.lowered {
            Some(Change::Restore)
        } else {
            None
        }
    }
}

/// Brings the provider to what the holders want, on a task of its own: a
/// caller dropped mid-call never cuts the provider's call, whose outcome the
/// focus must know to bring the others back.
async fn settled(inner: &Arc<Inner>) {
    // A settle that panicked leaves the state as it last wrote it.
    drop(tokio::spawn(settle(Arc::clone(inner))).await);
}

async fn settle(inner: Arc<Inner>) {
    let _turn = inner.calls.lock().await;
    let config = inner.config;
    while let Some(change) = inner.next_change() {
        match change {
            Change::Lower => {
                let outcome = inner.provider.lower(config.level_db, config.fade_ms).await;
                let mut state = inner.state();
                match outcome {
                    Ok(()) => {
                        state.lowered = true;
                        state.error = None;
                    }
                    Err(error) => {
                        tracing::warn!(
                            provider = inner.provider.name(),
                            %error,
                            "other applications not lowered"
                        );
                        state.failed = true;
                        state.error = Some(describe(&error));
                    }
                }
            }
            Change::Restore => {
                let outcome = inner.provider.restore(config.fade_ms).await;
                let mut state = inner.state();
                state.lowered = false;
                match outcome {
                    Ok(()) => state.error = None,
                    Err(error) => {
                        tracing::warn!(
                            provider = inner.provider.name(),
                            %error,
                            "other applications not restored"
                        );
                        state.error = Some(describe(&error));
                    }
                }
            }
        }
    }
}

fn describe(error: &crate::ChannelError) -> String {
    let text = error.to_string();
    if text.is_empty() {
        "ducking provider failed".to_owned()
    } else {
        text
    }
}

/// A request's hold, dropped with the request when its caller gives up.
struct Cancelled<'a> {
    inner: Option<Arc<Inner>>,
    holder: &'a str,
}

impl Cancelled<'_> {
    fn disarm(mut self) {
        self.inner = None;
    }
}

impl Drop for Cancelled<'_> {
    fn drop(&mut self) {
        let Some(inner) = self.inner.take() else {
            return;
        };
        if !inner.drop_holder(self.holder) {
            return;
        }
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(settle(inner));
        }
    }
}

/// One call [`MockDuckingProvider`] received.
#[derive(Clone, Debug, PartialEq)]
pub enum DuckingCall {
    /// `lower(level_db, fade_ms)`.
    Lower {
        /// The level asked for, in dB.
        level_db: f64,
        /// The fade asked for, in milliseconds.
        fade_ms: u32,
    },
    /// `restore(fade_ms)`.
    Restore {
        /// The fade asked for, in milliseconds.
        fade_ms: u32,
    },
    /// `close()`.
    Close,
}

/// What [`MockDuckingProvider::new`] takes: Python's
/// `MockDuckingProvider(*, fail_lower=False, fail_restore=False)`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MockDuckingProviderOptions {
    /// Whether `lower` fails: the others stay at their level.
    pub fail_lower: bool,
    /// Whether `restore` fails.
    pub fail_restore: bool,
}

/// A ducking provider that lowers nothing, for tests and examples: Python's
/// `MockDuckingProvider`. It records each call ([`calls`](Self::calls)) and
/// fails where it is told to.
#[derive(Debug, Default)]
pub struct MockDuckingProvider {
    calls: Mutex<Vec<DuckingCall>>,
    fail_lower: AtomicBool,
    fail_restore: AtomicBool,
}

impl MockDuckingProvider {
    /// A mock that recorded nothing yet.
    #[must_use]
    pub fn new(options: MockDuckingProviderOptions) -> Self {
        Self {
            calls: Mutex::default(),
            fail_lower: AtomicBool::new(options.fail_lower),
            fail_restore: AtomicBool::new(options.fail_restore),
        }
    }

    /// The calls received, in order: Python's `calls`.
    #[must_use]
    pub fn calls(&self) -> Vec<DuckingCall> {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Whether `lower` fails.
    #[must_use]
    pub fn fail_lower(&self) -> bool {
        self.fail_lower.load(Ordering::SeqCst)
    }

    /// Make `lower` fail from now on, or succeed again.
    pub fn set_fail_lower(&self, fail: bool) {
        self.fail_lower.store(fail, Ordering::SeqCst);
    }

    /// Whether `restore` fails.
    #[must_use]
    pub fn fail_restore(&self) -> bool {
        self.fail_restore.load(Ordering::SeqCst)
    }

    /// Make `restore` fail from now on, or succeed again.
    pub fn set_fail_restore(&self, fail: bool) {
        self.fail_restore.store(fail, Ordering::SeqCst);
    }

    fn record(&self, call: DuckingCall) {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(call);
    }
}

impl DuckingProvider for MockDuckingProvider {
    fn name(&self) -> &'static str {
        "MockDuckingProvider"
    }

    fn lower(&self, level_db: f64, fade_ms: u32) -> VoiceFuture<'_> {
        self.record(DuckingCall::Lower { level_db, fade_ms });
        let fail = self.fail_lower();
        Box::pin(async move {
            if fail {
                Err("mock lowering refused".into())
            } else {
                Ok(())
            }
        })
    }

    fn restore(&self, fade_ms: u32) -> VoiceFuture<'_> {
        self.record(DuckingCall::Restore { fade_ms });
        let fail = self.fail_restore();
        Box::pin(async move {
            if fail {
                Err("mock restoring refused".into())
            } else {
                Ok(())
            }
        })
    }

    fn close(&self) -> VoiceFuture<'_> {
        self.record(DuckingCall::Close);
        Box::pin(async { Ok(()) })
    }
}

#[cfg(test)]
mod tests;
