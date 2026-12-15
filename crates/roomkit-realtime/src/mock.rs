//! Calls recorded by the public in-memory provider and transport (RFC §12.4).
mod notifications;
pub use notifications::{
    SimulateDelegationOptions, SimulateTranscriptionOptions, SimulateUsageOptions,
};
mod av;
pub use av::{MockRealtimeAudioVideoProvider, MockRealtimeAudioVideoProviderOptions};
mod provider;
mod transport;
pub use provider::{MockRealtimeProvider, MockRealtimeProviderOptions};
use roomkit::model::Metadata;
use roomkit::voice::VoiceSession;
use serde_json::json;
use std::sync::{Mutex, MutexGuard, PoisonError};
pub use transport::MockRealtimeTransport;

pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// One method invocation observed by the public mocks.
#[derive(Clone, Debug, PartialEq)]
pub struct MockCall {
    /// Called method.
    pub method: String,
    /// Arguments observed by the method.
    pub args: Metadata,
}

impl MockCall {
    /// A method invocation without arguments.
    pub fn new(method: impl Into<String>) -> Self {
        Self {
            method: method.into(),
            args: Metadata::new(),
        }
    }
}

fn record(calls: &Mutex<Vec<MockCall>>, method: &str, session: &VoiceSession, arguments: Metadata) {
    let mut args = Metadata::from_iter([("session_id".into(), json!(session.id))]);
    args.extend(arguments);
    lock(calls).push(MockCall {
        method: method.into(),
        args,
    });
}
