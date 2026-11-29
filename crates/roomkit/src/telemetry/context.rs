//! The span the current code runs under, Python's `ContextVar` of
//! `roomkit.telemetry.context`: a tokio task-local the kit scopes around
//! the work of each span it opens, which [`keep_context`](crate::keep_context)
//! carries into a task the work spawns, as `asyncio.create_task` copies the
//! context. A task spawned plainly runs under no span.

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use super::TelemetryProvider;
use super::open::{KitTelemetry, Late};

/// The current span: its id, the provider that started it, and the
/// provider's own context for it.
#[derive(Clone)]
struct Current {
    telemetry: KitTelemetry,
    span_id: Option<String>,
    context: Option<Arc<dyn Any + Send + Sync>>,
    /// The span of the call this work is that opens once the call goes in:
    /// from then on, the current one.
    late: Option<Arc<Late>>,
}

impl Current {
    /// The current span: the late one once it opened.
    fn span_id(&self) -> Option<String> {
        self.late
            .as_ref()
            .and_then(|late| late.id())
            .map(str::to_owned)
            .or_else(|| self.span_id.clone())
    }

    /// The provider's own context of the current span.
    fn span_context(&self) -> Option<Arc<dyn Any + Send + Sync>> {
        match self.late.as_deref().filter(|late| late.id().is_some()) {
            Some(late) => late.context(),
            None => self.context.clone(),
        }
    }
}

impl fmt::Debug for Current {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Current")
            .field("span_id", &self.span_id())
            .finish_non_exhaustive()
    }
}

tokio::task_local! {
    // `None` where a task spawned under no span runs: every scope below is
    // this one type, with no future around the work, which an `async` block
    // would hold twice, doubling at each scope a call goes through.
    static CURRENT: Option<Current>;
}

/// What is current here, if anything.
fn read<T>(with: impl FnOnce(&Current) -> Option<T>) -> Option<T> {
    CURRENT
        .try_with(|current| current.as_ref().and_then(with))
        .ok()
        .flatten()
}

/// Python `get_current_span()`: the id of the span the current code runs
/// under, which a span it starts names as its parent; `None` outside the
/// kit's work.
#[must_use]
pub fn get_current_span() -> Option<String> {
    read(Current::span_id)
}

/// The telemetry provider of the kit whose call this is: the one a
/// provider written outside this crate records its metrics on (an email
/// provider's `roomkit.delivery.send_ms`), and starts its spans with;
/// `None` outside the kit's work. Python's kit sets that provider on each
/// channel and each provider, in an attribute (`_telemetry`); a Rust
/// provider reads it here, during the call.
#[must_use]
pub fn current_telemetry() -> Option<Arc<dyn TelemetryProvider>> {
    read(|current| Some(Arc::clone(&current.telemetry.provider)))
}

/// `work` with `provider` as its current telemetry, under no span, as the
/// kit runs a call: for a binding or a replay that calls a provider outside
/// a kit's call, as Python's code sets a provider's `_telemetry` itself.
/// What `work` records through [`current_telemetry`] reaches `provider`;
/// nothing that can hold personal data is recorded. Hidden: for the crates
/// beside this one.
pub fn with_telemetry<F: Future>(
    provider: Arc<dyn TelemetryProvider>,
    work: F,
) -> impl Future<Output = F::Output> {
    let telemetry = KitTelemetry {
        provider,
        sensitive: false,
        suppressed: Arc::default(),
    };
    within_optional_span(&telemetry, None, work)
}

/// The telemetry of the kit whose call this is.
pub(crate) fn current_kit_telemetry() -> Option<KitTelemetry> {
    read(|current| Some(current.telemetry.clone()))
}

/// Whether the kit whose call this is records what can hold personal data
/// on its spans. Hidden: for the crates beside this one.
#[doc(hidden)]
#[must_use]
pub fn current_records_sensitive_data() -> bool {
    read(|current| Some(current.telemetry.sensitive)).unwrap_or(false)
}

/// Python `get_current_telemetry_ctx()`: the current span's context as its
/// provider gave it ([`TelemetryProvider::get_span_context`], or
/// [`TelemetryProvider::extract_context`] for a span of another process),
/// under which a provider written outside this crate starts a span, in the
/// current span's trace; `None` under no span, or when the provider gives
/// no context.
///
/// [`TelemetryProvider::get_span_context`]: super::TelemetryProvider::get_span_context
/// [`TelemetryProvider::extract_context`]: super::TelemetryProvider::extract_context
#[must_use]
pub fn get_current_telemetry_ctx() -> Option<Arc<dyn Any + Send + Sync>> {
    read(Current::span_context)
}

/// What names the current span to the executor of a turn: its id, with what
/// names it to another process, for an executor elsewhere to continue its
/// trace (RFC §10.6.9), Python's `_trace`; `None` under no span.
pub(crate) fn current_trace() -> Option<BTreeMap<String, String>> {
    read(|current| {
        let span_id = current.span_id().filter(|span_id| !span_id.is_empty())?;
        let mut carrier = current.telemetry.provider.inject_context(&span_id);
        carrier.insert("span_id".to_owned(), span_id);
        Some(carrier)
    })
}

/// `work`, a turn's, continuing the span `trace`, its request's, names,
/// whichever process runs it and whatever its context holds: what it opens
/// sits under that span, in the owner's trace (RFC §10.6.9, §15.7), Python's
/// `_run_work`. Under the kit's `telemetry`.
pub(crate) fn within_turn_trace<F: Future>(
    telemetry: Option<KitTelemetry>,
    trace: Option<&BTreeMap<String, String>>,
    work: F,
) -> impl Future<Output = F::Output> + use<F> {
    let held = CURRENT.try_with(Option::clone).ok().flatten();
    let named = trace.and_then(|trace| Some((trace, trace.get("span_id")?)));
    let parent = held.as_ref().and_then(Current::span_id);
    let same_provider = held
        .as_ref()
        .zip(telemetry.as_ref())
        .is_some_and(|(current, worker)| {
            Arc::ptr_eq(&current.telemetry.provider, &worker.provider)
        });
    let current = match (named, telemetry) {
        (Some((trace, span_id)), Some(telemetry))
            if !span_id.is_empty() && (!same_provider || parent.as_ref() != Some(span_id)) =>
        {
            let context = telemetry.provider.extract_context(trace);
            Some(Current {
                telemetry,
                span_id: Some(span_id.clone()),
                context,
                late: None,
            })
        }
        // Even when the owner traced nothing, generations and hooks on a
        // standalone worker report to its provider. An inherited span ID is
        // still a parent, but a different provider cannot use its local context.
        (_, Some(telemetry)) if !same_provider => Some(Current {
            telemetry,
            span_id: parent,
            context: None,
            late: None,
        }),
        _ => held,
    };
    CURRENT.scope(current, work)
}

/// `work` under no span and no telemetry: a task of another process's.
#[cfg(test)]
pub(crate) fn within_no_span<F: Future>(work: F) -> impl Future<Output = F::Output> {
    CURRENT.scope(None, work)
}

/// The late span of the call the current work is, if it has one: for the run
/// that adopts the call, which is another's work.
pub(crate) fn current_late_span() -> Option<Arc<Late>> {
    read(|current| current.late.clone())
}

/// The call the current work is goes in: its late span, if it has one and
/// nothing ended it, opens.
pub(crate) fn current_call_goes_in() {
    if let Some(late) = current_late_span() {
        late.open();
    }
}

/// `work` under `late`, which is the current span once it opens, and until
/// then under whatever is current.
pub(super) fn within_late_span<F: Future>(
    telemetry: &KitTelemetry,
    late: Arc<Late>,
    work: F,
) -> impl Future<Output = F::Output> + use<F> {
    let current = Current {
        telemetry: telemetry.clone(),
        span_id: get_current_span(),
        context: read(|current| current.context.clone()),
        late: Some(late),
    };
    CURRENT.scope(Some(current), work)
}

/// `work` with `telemetry` the current one, under `span_id` if any.
pub(crate) fn within_optional_span<F: Future>(
    telemetry: &KitTelemetry,
    span_id: Option<String>,
    work: F,
) -> impl Future<Output = F::Output> + use<F> {
    let context = span_id
        .as_deref()
        .and_then(|span_id| telemetry.provider.get_span_context(span_id));
    let current = Current {
        telemetry: telemetry.clone(),
        span_id,
        context,
        late: None,
    };
    CURRENT.scope(Some(current), work)
}

/// `future` under the current span, if any: what
/// [`keep_context`](crate::keep_context) and the kit's execution context
/// carry into a spawned task. It reads the span when called, in the task
/// that spawns.
pub(crate) fn within_current_span<F: Future>(future: F) -> impl Future<Output = F::Output> {
    let current = CURRENT.try_with(Option::clone).ok().flatten();
    CURRENT.scope(current, future)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::telemetry::MockTelemetryProvider;

    /// The telemetry a call is given is the current one within it, and none
    /// is current outside it.
    #[tokio::test]
    async fn work_given_a_telemetry_records_on_it() {
        let mock = Arc::new(MockTelemetryProvider::default());
        let given: Arc<dyn TelemetryProvider> = Arc::<MockTelemetryProvider>::clone(&mock);
        with_telemetry(given, async {
            let current = current_telemetry().expect("the given telemetry is current");
            current.record_metric(
                "a.measure",
                1.0,
                crate::telemetry::RecordMetricOptions::default(),
            );
            assert!(!current_records_sensitive_data());
        })
        .await;
        assert!(current_telemetry().is_none());
        let names: Vec<String> = mock.metrics().into_iter().map(|(name, ..)| name).collect();
        assert_eq!(names, ["a.measure"]);
    }

    // Python: tests/test_telemetry.py::TestTelemetryContextPropagation::test_telemetry_context_none_by_default
    #[tokio::test]
    async fn no_span_is_current_outside_the_kit_s_work() {
        assert_eq!(get_current_span(), None);
        assert!(current_telemetry().is_none());
    }

    // Python: tests/test_telemetry.py::TestTelemetryContextPropagation::test_telemetry_context_set_and_retrieved
    #[tokio::test]
    async fn a_span_is_current_within_its_work_and_a_kept_task_s() {
        let telemetry = KitTelemetry {
            provider: Arc::new(MockTelemetryProvider::default()),
            sensitive: false,
            suppressed: Arc::default(),
        };
        let read = within_optional_span(&telemetry, Some("s1".to_owned()), async {
            let spawned = tokio::spawn(crate::keep_context(async { get_current_span() }));
            let plain = tokio::spawn(async { get_current_span() });
            (
                get_current_span(),
                spawned.await.unwrap(),
                plain.await.unwrap(),
            )
        })
        .await;
        assert_eq!(read, (Some("s1".to_owned()), Some("s1".to_owned()), None));
        assert_eq!(get_current_span(), None, "the scope ends with its work");
    }
}
