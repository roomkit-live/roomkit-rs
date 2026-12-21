//! A round's generation recovered from its provider's refusal (RFC §6.4):
//! a context too long for the model compacted and replayed once, a
//! refusal worth another try tried again under the channel's retry
//! policy, then the channel's router asked for another provider. Python's
//! `_generate_stream_with_retry`, `_rerouted` and `_rerouted_stream`.
//!
//! One rule holds for every recovery: a generation that handed anything is
//! never read again, by a replay, a retry or another provider, since the
//! room and the turn already hold what it handed.

use std::sync::Arc;
use std::time::Duration;

use roomkit::model::RetryPolicy;
use roomkit_core::rules::transcript::Message;

use super::generation::{Attempt, Failed, Generation};
use super::rules::Limits;
use super::text_window::RoundWindows;
use super::{Loop, TurnItem};
use crate::error::AiError;
use crate::provider::{AiContext, DynAiProvider, ProviderError, ProviderStream, StreamEvent};
use crate::router::{AiRouter, RouteRequest};
use crate::steering::Steering;
use crate::stream::{Yielder, items};
use crate::tool_search::{max_tools_refusal, past_max_tools};
use crate::tools::AiTool;
use crate::turn_budget::warn_if_priced_otherwise;

/// What a round's generation is read with: the loop's steering, its
/// reader, the text a round replays of the round before, the windows of its
/// reasoning and its answer's text, the turn's limits.
pub(super) type Reading<'a> = (
    &'a Steering,
    &'a Yielder<Result<TurnItem, ProviderError>>,
    &'a str,
    &'a mut RoundWindows,
    &'a Limits,
    &'a super::provider_calls::ProviderCalls,
);

/// How a channel's generations recover from their provider's refusals:
/// Python's `retry_policy`, and the router a spent generation is handed to.
#[derive(Clone, Default)]
pub(crate) struct Resilience {
    /// How a refusal worth another try is tried again; `None` tries
    /// nothing again.
    pub(crate) retry_policy: Option<RetryPolicy>,
    /// The router asked once the retries are spent, a routed channel's; a
    /// channel serving one provider has none.
    pub(crate) router: Option<Arc<dyn AiRouter>>,
}

impl Resilience {
    /// The channel's `retry_policy`, and its `router` when it has one.
    ///
    /// # Errors
    ///
    /// Refuses a policy whose delay or multiplier is not greater than 0,
    /// as Python's `RetryPolicy` does (`gt=0`).
    pub(crate) fn checked(
        retry_policy: Option<RetryPolicy>,
        router: Option<Arc<dyn AiRouter>>,
    ) -> Result<Self, AiError> {
        if let Some(policy) = &retry_policy {
            policy.check().map_err(|refused| AiError::RetryPolicy {
                reason: refused.to_string(),
            })?;
        }
        Ok(Self {
            retry_policy,
            router,
        })
    }
}

impl std::fmt::Debug for Resilience {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("Resilience")
            .field("retry_policy", &self.retry_policy)
            .field("router", &self.router.as_ref().map(|router| router.name()))
            .finish()
    }
}

impl Loop {
    /// Reads the round's generation, asked on `messages` with the `asked`
    /// tools and system prompt, `reading` as [`Generation::read`] takes it.
    /// A refusal before the provider handed anything is recovered from, in
    /// Python's order:
    /// - a context too long for the model is compacted and replayed, once
    ///   per call, before any retry: replaying the same context would be
    ///   refused again;
    /// - a refusal not worth another try fails the call;
    /// - one worth another try is tried again, at most the policy's
    ///   `max_retries` times, each after its delay;
    /// - once the retries are spent, the channel's router is asked for
    ///   another provider, which gets one attempt; once it served, the
    ///   turn's later rounds stay on it.
    ///
    /// # Errors
    ///
    /// The provider's error, whether the generation handed anything before
    /// it, and what the room was handed; a provider the router handed the
    /// generation to that failed before it handed anything leaves the turn's
    /// provider's error, its own the source.
    pub(super) async fn generate(
        self: &mut Arc<Self>,
        early: &mut super::early::Early,
        messages: &[Message],
        (tools, system_prompt): (Vec<AiTool>, Option<String>),
        reading: Reading<'_>,
    ) -> Result<Generation, Failed> {
        let (steering, out, prefix, window, limits, provider_calls) = reading;
        let mut context = AiContext {
            tools,
            ..self.round_context(messages, system_prompt)
        };
        let policy = self.resilience.retry_policy.clone().unwrap_or(RetryPolicy {
            max_retries: 0,
            ..RetryPolicy::default()
        });
        let observation = self.observe(steering).await?;
        let mut compacted = false;
        let mut attempt = 0;
        // What any try received, held text included: the round's, which
        // its tries and another provider's attempt share (Python's
        // `note_received`); and what the latest told it used.
        let mut received = false;
        let mut told = roomkit::model::Metadata::new();
        let last = loop {
            if steering.cut_requested() {
                return Ok(Generation::cut_unread(&told));
            }
            let mut sending = super::deferred::declared_for(
                self.provider.dyn_supports_deferred_tools(),
                &context,
            );
            sending.messages.extend(observation.iter().cloned());
            let stream = request(&*self.provider, &sending);
            let reading = (steering, out, prefix, &mut *window, limits, provider_calls);
            let asked = self.attempt(&sending, &mut told, early);
            let failure = match Generation::read(stream, reading, asked).await {
                Ok(generation) => return Ok(generation),
                Err(failure) => failure,
            };
            if !failure.streamed {
                window.thinking.drop_reasoning();
            }
            received |= failure.received;
            let failure = Failed {
                received,
                ..failure
            };
            if failure.streamed {
                return Err(failure);
            }
            if !compacted && failure.error.is_context_overflow() {
                // One compacted replay, then the ordinary retries: an error
                // that only read as an overflow keeps its retries.
                compacted = true;
                Self::idle(self)
                    .map_err(Failed::before_streaming)?
                    .compact(&mut context, messages, &failure.error)
                    .map_err(|refused| Failed {
                        received,
                        ..refused
                    })?;
                continue;
            }
            if !failure.error.retryable {
                return Err(failure);
            }
            if attempt >= policy.max_retries {
                break failure;
            }
            let delay = retry_delay(&policy, attempt);
            tracing::warn!(
                target: "roomkit::ai",
                error = %failure.error,
                attempt = attempt + 1,
                of = policy.max_retries,
                ?delay,
                "a generation failed: trying it again"
            );
            if cut_while(steering, tokio::time::sleep(delay))
                .await
                .is_none()
            {
                return Ok(Generation::cut_unread(&told));
            }
            attempt += 1;
        };
        let Some(chosen) = cut_while(steering, self.rerouted(&last.error)).await else {
            return Ok(Generation::cut_unread(&told));
        };
        let Some(other) = chosen else {
            return Err(last);
        };
        let reading = (steering, out, prefix, window, limits, provider_calls);
        // A fallback can stream early reads too. Install it for their gates,
        // restoring the original provider if the attempt fails before output.
        let state = Self::idle(self).map_err(Failed::before_streaming)?;
        let original = std::mem::replace(&mut state.provider, other);
        context.messages.extend(observation);
        let read = rerouted(self, &context, (last, &mut told), reading, early).await;
        if read.is_err() && early.reads.is_empty() {
            Self::idle(self).map_err(Failed::before_streaming)?.provider = original;
        }
        read
    }

    async fn observe(
        self: &mut Arc<Self>,
        steering: &Steering,
    ) -> Result<Option<crate::AiMessage>, Failed> {
        if self.views.policy.is_none() {
            return Ok(None);
        }
        let state = Self::idle(self).map_err(Failed::before_streaming)?;
        let sample = state
            .views
            .sample(&state.context.room_id, &state.context.channel_id);
        // The generation checks the cut again before sending a request.
        Ok(cut_while(steering, sample).await.flatten())
    }

    fn attempt<'a>(
        self: &'a Arc<Self>,
        context: &'a AiContext,
        told: &'a mut roomkit::model::Metadata,
        early: &'a mut super::early::Early,
    ) -> Attempt<'a> {
        Attempt {
            owner: self,
            declared: self.early_declarations(early.round, &context.tools),
            early,
            held: context.response_schema.is_some(),
            served_by: self.served_by(),
            told,
            span: self.turn_span.as_ref(),
        }
    }

    /// The provider the channel's router hands a generation to once the
    /// turn's provider spent its retries on `error`; `None` without a router,
    /// or when it names none (Python's `_rerouted`).
    async fn rerouted(&self, error: &ProviderError) -> Option<Arc<dyn DynAiProvider>> {
        let router = self.resilience.router.as_ref()?;
        let asked = self.route_request.clone();
        let asked = asked.unwrap_or_else(|| RouteRequest::new(crate::RouteReason::Turn, ""));
        let request = asked.retry(Arc::clone(&self.provider), error.clone());
        let other = router.route(request).await?;
        warn_if_priced_otherwise(self.budget.as_ref(), &*other);
        Some(other)
    }
}

/// `provider`'s structured stream on `context`, unless `context` declares
/// more tools than `provider` accepts in one request, a tool held unseen
/// counted: that request is never made, and the stream fails before it with
/// an error not worth another try (RFC §6.4). Python's `_structured_stream`.
fn request<'a>(provider: &'a dyn DynAiProvider, context: &'a AiContext) -> ProviderStream<'a> {
    let declared = context.tools.len();
    match provider.dyn_max_tools() {
        Some(max_tools) if past_max_tools(declared, Some(max_tools)) => {
            let refused = max_tools_refusal(provider.dyn_name(), max_tools, declared);
            Box::pin(items(
                move |out: Yielder<Result<StreamEvent, ProviderError>>| async move {
                    out.give(Err(refused)).await;
                },
            ))
        }
        _ => provider.dyn_generate_structured_stream(context),
    }
}

/// `provider`'s generation on `context`, the one attempt the router handed
/// it once the turn's provider spent its retries on `spent` with nothing
/// handed: Python's `_rerouted_stream`. It is a second chance, not the
/// turn's provider: a failure before it handed anything leaves `spent`'s
/// error, its own riding as the source; one after is the turn's.
async fn rerouted(
    owner: &Arc<Loop>,
    context: &AiContext,
    (spent, told): (Failed, &mut roomkit::model::Metadata),
    reading: Reading<'_>,
    early: &mut super::early::Early,
) -> Result<Generation, Failed> {
    let provider = &*owner.provider;
    tracing::warn!(target: "roomkit::ai", error = %spent.error, provider = provider.dyn_name(), "retries spent: the router hands the generation over");
    let context = super::deferred::declared_for(provider.dyn_supports_deferred_tools(), context);
    let stream = request(provider, &context);
    let attempt = owner.attempt(&context, told, early);
    let (steering, out, prefix, window, limits, provider_calls) = reading;
    let read = Generation::read(
        stream,
        (steering, out, prefix, &mut *window, limits, provider_calls),
        attempt,
    )
    .await;
    match read {
        Err(failure) if !failure.streamed => {
            window.thinking.drop_reasoning();
            tracing::error!(target: "roomkit::ai", error = %failure.error, "the provider the router handed the generation to failed");
            // What the round's tries told counts, the fallback's included
            // (RFC §6.4).
            Err(Failed {
                error: Box::new(spent.error.with_source(*failure.error)),
                received: spent.received || failure.received,
                reports: failure.reports,
                ..spent
            })
        }
        Ok(generation) => Ok(generation),
        Err(failure) => Err(Failed {
            received: true,
            ..failure
        }),
    }
}

/// How long the loop waits before trying a generation again after
/// `attempt` tries failed: Python's `min(base_delay_seconds *
/// exponential_base ** attempt, max_delay_seconds)`. A delay no `Duration`
/// holds (an infinite cap) waits as long as one can.
fn retry_delay(policy: &RetryPolicy, attempt: u32) -> Duration {
    let exponent = i32::try_from(attempt).unwrap_or(i32::MAX);
    let delay = policy.base_delay_seconds * policy.exponential_base.powi(exponent);
    Duration::try_from_secs_f64(delay.min(policy.max_delay_seconds)).unwrap_or(Duration::MAX)
}

/// What `work` gives, unless a steering `Cancel` reaches the loop first:
/// `None`, `work` dropped. A retry's backoff and the router's choice are
/// part of the generation a `Cancel` aborts at once (RFC §21.3), as
/// Python's cut cancels whatever its generation awaits.
async fn cut_while<T>(steering: &Steering, work: impl Future<Output = T>) -> Option<T> {
    tokio::select! {
        biased;
        () = steering.cancel_reached() => None,
        done = work => Some(done),
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    // Python: tests/test_channels/test_ai_retry.py::TestRetry::test_backoff_delays_are_exponential
    #[test]
    fn backoff_delays_are_exponential() {
        let policy = RetryPolicy {
            max_retries: 3,
            base_delay_seconds: 1.0,
            max_delay_seconds: 10.0,
            exponential_base: 2.0,
            ..RetryPolicy::default()
        };
        let delays: Vec<Duration> = (0..5)
            .map(|attempt| retry_delay(&policy, attempt))
            .collect();
        let seconds = |s: u64| Duration::from_secs(s);
        assert_eq!(
            delays,
            [seconds(1), seconds(2), seconds(4), seconds(8), seconds(10)]
        );
    }
}
