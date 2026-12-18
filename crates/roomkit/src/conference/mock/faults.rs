//! Script a failure or a delay without holding any locks across subscriber code.
use super::{Arc, ChannelError, HashMap, HashSet, MockConferenceBackend, Mutex, lock};
use std::time::Duration;

/// Scope of a fault reset.
#[derive(Default, Clone, Debug)]
pub struct ClearOptions {
    /// Leave out to clear all operations.
    pub operation: Option<String>,
}
const METHODS: &[&str] = &[
    "ensure_room",
    "close_room",
    "mint_access",
    "list_participants",
    "remove_participant",
    "mute_track",
    "unmute_track",
    "join_as_bot",
    "leave",
    "update_bot_grants",
    "subscribe_track",
    "unsubscribe_track",
    "publish_audio",
    "stop_playback",
    "publish_video",
    "close",
];
const EMISSIONS: &[&str] = &[
    "participant_joined",
    "participant_left",
    "track_published",
    "track_unpublished",
    "track_muted",
    "track_unmuted",
    "track_audio",
    "track_video",
    "active_speaker_changed",
    "connection_quality",
    "bot_session_ended",
];

/// Inject the error on every call, or a fixed number of calls.
#[derive(Default, Clone)]
pub struct FailOptions {
    /// Produce one owned error per invocation. The default error names the method.
    pub error: Option<Arc<dyn Fn() -> ChannelError + Send + Sync>>,
    /// None keeps failing until cleared.
    pub times: Option<usize>,
}
impl std::fmt::Debug for FailOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FailOptions")
            .field("times", &self.times)
            .finish_non_exhaustive()
    }
}
#[derive(Debug, Default)]
struct Injections {
    delays: HashMap<String, Duration>,
    failures: HashMap<String, FailOptions>,
}
/// Configurable failures and delays for conference calls and emissions.
#[derive(Debug)]
pub struct MockFaults {
    methods: HashSet<String>,
    emissions: HashSet<String>,
    configured: Mutex<Injections>,
}
impl MockFaults {
    /// The method names that may fail, and event names that may only be delayed.
    pub fn new(methods: HashSet<String>, emissions: HashSet<String>) -> Self {
        Self {
            methods,
            emissions,
            configured: Mutex::default(),
        }
    }
    pub(super) fn conference() -> Self {
        Self::new(
            METHODS.iter().map(|s| (*s).into()).collect(),
            EMISSIONS.iter().map(|s| (*s).into()).collect(),
        )
    }
    fn check(&self, operation: &str) -> Result<(), ChannelError> {
        if self.methods.contains(operation) || self.emissions.contains(operation) {
            Ok(())
        } else {
            Err(format!("unknown conference operation {operation}").into())
        }
    }
    /// Make a method fail.
    ///
    /// # Errors
    /// The operation is an emission, unknown or has a zero repeat count.
    pub fn fail(&self, operation: &str, options: FailOptions) -> Result<(), ChannelError> {
        if !self.methods.contains(operation)
            || self.emissions.contains(operation)
            || options.times == Some(0)
        {
            return Err(format!("invalid failure for {operation}").into());
        }
        lock(&self.configured)
            .failures
            .insert(operation.into(), options);
        Ok(())
    }
    /// Delay a call or event before delivery.
    ///
    /// # Errors
    /// Unknown operation or invalid duration.
    pub fn delay(&self, operation: &str, seconds: f64) -> Result<(), ChannelError> {
        self.check(operation)?;
        let duration = Duration::try_from_secs_f64(seconds)?;
        lock(&self.configured)
            .delays
            .insert(operation.into(), duration);
        Ok(())
    }
    /// Clear one or all rules.
    ///
    /// # Errors
    /// The named operation is unknown.
    pub fn clear(&self, options: ClearOptions) -> Result<(), ChannelError> {
        let mut config = lock(&self.configured);
        if let Some(name) = options.operation {
            let name = name.as_str();
            self.check(name)?;
            config.delays.remove(name);
            config.failures.remove(name);
        } else {
            *config = Injections::default();
        }
        Ok(())
    }
    pub(super) async fn wait(&self, operation: &str) {
        let delay = lock(&self.configured)
            .delays
            .get(operation)
            .copied()
            .unwrap_or_default();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
    }
    /// Wait and consume one configured failure.
    ///
    /// # Errors
    /// Returns the injected error.
    pub async fn apply(&self, operation: &str) -> Result<(), ChannelError> {
        self.wait(operation).await;
        let factory = {
            let mut config = lock(&self.configured);
            let Some(fault) = config.failures.get_mut(operation) else {
                return Ok(());
            };
            let factory = fault.error.clone();
            if let Some(times) = &mut fault.times {
                *times -= 1;
                if *times == 0 {
                    config.failures.remove(operation);
                }
            }
            factory
        };
        Err(factory.map_or_else(
            || format!("mock backend failed: {operation}").into(),
            |make| make(),
        ))
    }
}
impl MockConferenceBackend {
    /// Inject a backend failure.
    ///
    /// # Errors
    /// See [`MockFaults::fail`].
    pub fn fail(&self, method: &str, options: FailOptions) -> Result<(), ChannelError> {
        self.faults.fail(method, options)
    }
    /// Inject a delay.
    ///
    /// # Errors
    /// See [`MockFaults::delay`].
    pub fn delay(&self, operation: &str, seconds: f64) -> Result<(), ChannelError> {
        self.faults.delay(operation, seconds)
    }
}
