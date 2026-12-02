//! The tool call a handler runs within, which a task it spawns with
//! [`keep_context`](crate::keep_context) carries (RFC §21.4): Python's
//! `ContextVar` of the current tool call, which `asyncio.create_task`
//! copies. The call is an AI channel's (`roomkit_ai::current_tool_call`);
//! the kit only carries it, as it carries its own context.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

mod owner;
pub use owner::{OwnerToolContext, OwnerToolIdentity, OwnerToolScope, ToolCallScope};

/// The call a handler runs within, as its channel's crate scopes it.
type Call = Arc<dyn ToolCallScope>;

tokio::task_local! {
    static TOOL_CALL: Call;
    static CLOSING_CALLERS: Arc<CallerScopes>;
}

/// The tool call the current task runs within, as its channel scoped it;
/// `None` outside one. For `roomkit_ai::current_tool_call`.
#[doc(hidden)]
pub fn current_tool_call_scope() -> Option<Arc<dyn ToolCallScope>> {
    TOOL_CALL.try_with(Arc::clone).ok()
}

/// The current tool scope and the callers whose shutdown this task runs.
/// Internal channel teardown reads their identities without installing any
/// caller's tool, actor or turn context on the shutdown task (RFC §12.10.4).
#[doc(hidden)]
pub fn current_tool_call_scopes() -> Vec<Arc<dyn ToolCallScope>> {
    let mut scopes: Vec<_> = current_tool_call_scope().into_iter().collect();
    if let Ok(callers) = CLOSING_CALLERS.try_with(|callers| callers.snapshot()) {
        scopes.extend(callers);
    }
    scopes
}

/// Wake a channel waiting for handlers when another caller joins this shutdown.
#[doc(hidden)]
pub fn shutdown_caller_changes() -> Option<tokio::sync::watch::Receiver<()>> {
    CLOSING_CALLERS
        .try_with(|callers| callers.changed.subscribe())
        .ok()
}

/// Every caller of the kit's one shutdown, including callers joining later.
#[derive(Default)]
pub(crate) struct CallerScopes {
    scopes: Mutex<Vec<Call>>,
    changed: tokio::sync::watch::Sender<()>,
}

impl std::fmt::Debug for CallerScopes {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CallerScopes")
            .field("count", &self.snapshot().len())
            .finish()
    }
}

impl CallerScopes {
    pub(crate) fn join(&self) {
        let current = current_tool_call_scopes();
        let mut scopes = self.scopes.lock().unwrap_or_else(PoisonError::into_inner);
        let count = scopes.len();
        for scope in current {
            if !scopes.iter().any(|held| Arc::ptr_eq(held, &scope)) {
                scopes.push(scope);
            }
        }
        if scopes.len() != count {
            self.changed.send_replace(());
        }
    }

    fn snapshot(&self) -> Vec<Call> {
        self.scopes
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn scope<F: Future>(self: Arc<Self>, work: F) -> impl Future<Output = F::Output> {
        CLOSING_CALLERS.scope(self, work)
    }
}

/// Runs `work` within the tool call `call`. For `roomkit_ai`'s handlers.
#[doc(hidden)]
pub async fn within_tool_call_scope<F: Future>(call: Arc<dyn ToolCallScope>, work: F) -> F::Output {
    TOOL_CALL.scope(call, work).await
}

/// Schedule a retained call's reports under its readable snapshot. This
/// reinstalls no live turn depth; the executor still owns that lifetime.
pub(crate) fn in_tool_call_scope<T>(call: Call, work: impl FnOnce() -> T) -> T {
    TOOL_CALL.sync_scope(call, work)
}

/// `future` within the tool call its caller runs within, if any: what
/// [`keep_context`](crate::keep_context) carries into a spawned task.
pub(crate) fn within_current_tool_call<F>(
    future: F,
) -> impl Future<Output = F::Output> + Send + 'static
where
    F: Future + Send + 'static,
{
    // Observers also enter here directly, without keep_context's boxed
    // input. Keep their large futures out of each carrier's initial state.
    let future = Box::pin(future);
    let call = current_tool_call_scope();
    let callers = CLOSING_CALLERS.try_with(Arc::clone).ok();
    async move {
        let work = async move {
            match call {
                Some(call) => TOOL_CALL.scope(call, future).await,
                None => future.await,
            }
        };
        match callers {
            Some(callers) => callers.scope(work).await,
            None => work.await,
        }
    }
}
