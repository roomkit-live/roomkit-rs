//! Per-channel protocol observers (§15.6).
use crate::model::{ChannelId, Metadata, ProtocolTrace};
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};
use tokio::runtime::Handle;

/// A synchronous observer returns None. An asynchronous one returns its work.
pub type Work = Option<Pin<Box<dyn Future<Output = ()> + Send>>>;
/// One local protocol observer, called outside the channel lock.
pub type Observer = Arc<dyn Fn(ProtocolTrace) -> Work + Send + Sync>;
pub(crate) type Forward = Arc<dyn Fn(ProtocolTrace) + Send + Sync>;
type Emitter = Arc<dyn Fn(Metadata) + Send + Sync>;

/// Restrict one observer to a list of protocols. Empty lists accept all.
#[derive(Clone, Debug, Default)]
pub struct OnTraceOptions {
    /// Python `protocols=None`.
    pub protocols: Option<Vec<String>>,
}

#[derive(Clone)]
struct Subscription {
    callback: Observer,
    options: OnTraceOptions,
    runtime: Option<Handle>,
}

#[derive(Default)]
struct State {
    callbacks: Vec<Subscription>,
    framework: Option<(Forward, Option<Handle>)>,
}

/// Embed once in a channel that emits traces. Clones share the same observers.
#[derive(Default, Clone)]
pub struct ChannelTraces(Arc<Mutex<State>>);

impl std::fmt::Debug for ChannelTraces {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelTraces").finish_non_exhaustive()
    }
}

impl ChannelTraces {
    fn state(&self) -> MutexGuard<'_, State> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub(crate) fn enable(&self, forward: Option<Forward>) {
        self.state().framework = forward.map(|f| (f, Handle::try_current().ok()));
    }
    pub(crate) fn enabled(&self) -> bool {
        let state = self.state();
        state.framework.is_some() || !state.callbacks.is_empty()
    }
    pub(crate) fn add(&self, callback: Observer, options: OnTraceOptions) {
        self.state().callbacks.push(Subscription {
            callback,
            options,
            runtime: Handle::try_current().ok(),
        });
    }
    pub(crate) fn emit(&self, trace: ProtocolTrace) {
        let (callbacks, framework) = {
            let state = self.state();
            (state.callbacks.clone(), state.framework.clone())
        };
        // A transport can emit on a native thread. Each observer retains the
        // runtime where it was installed, independently of later registrations.
        let fallback = framework
            .as_ref()
            .and_then(|(_, runtime)| runtime.clone())
            .or_else(|| Handle::try_current().ok())
            .or_else(|| {
                callbacks
                    .iter()
                    .find_map(|callback| callback.runtime.clone())
            });
        for Subscription {
            callback,
            options,
            runtime,
        } in callbacks
        {
            if options
                .protocols
                .as_ref()
                .is_some_and(|p| !p.is_empty() && !p.contains(&trace.protocol))
            {
                continue;
            }
            let runtime = runtime.as_ref().or(fallback.as_ref());
            let _guard = runtime.map(Handle::enter);
            if let Ok(Some(work)) = catch_unwind(AssertUnwindSafe(|| callback(trace.clone())))
                && let Some(runtime) = runtime
            {
                drop(runtime.spawn(work));
            }
        }
        if let (Some((forward, _)), Some(runtime)) = (framework, fallback) {
            let _guard = runtime.enter();
            forward(trace);
        }
    }

    // A backend can outlive the channel. Never keep its observers alive.
    #[doc(hidden)]
    pub fn emitter(&self, id: ChannelId) -> Option<Emitter> {
        if !self.enabled() {
            return None;
        }
        let weak = Arc::downgrade(&self.0);
        Some(Arc::new(move |mut fields| {
            let Some(state) = weak.upgrade() else {
                return;
            };
            fields.insert("channel_id".into(), id.as_str().into());
            if let Ok(trace) = serde_json::from_value::<ProtocolTrace>(serde_json::Value::Object(
                fields.into_iter().collect(),
            )) {
                Self(state).emit(trace);
            } else {
                tracing::warn!("invalid protocol trace from transport");
            }
        }))
    }
}
