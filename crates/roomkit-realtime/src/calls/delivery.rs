//! Provider-facing replies, subsequent declarations, and the observer that owns a call's report.
use super::{Destination, Entry, Execution, Inner, Reservation, execute, lock, texts};
use roomkit::{ChannelError, model::ToolCallOutcome, turns::TurnWiring};
use std::sync::atomic::Ordering;

pub(super) enum Delivery {
    Finished,
    Interrupted,
    Backend(
        tokio::sync::oneshot::Sender<crate::ToolCallResult>,
        crate::ToolCallResult,
    ),
}

impl Inner {
    pub(super) async fn deliver_answer(
        self: &std::sync::Arc<Self>,
        entry: &Entry,
        reservation: &Reservation,
        event: &mut roomkit::ToolCallEvent,
        answer: &mut execute::Answer,
        destination: Destination,
    ) -> Delivery {
        match destination {
            Destination::Provider {
                generation,
                response,
            } => {
                if self.send_answer(entry, reservation, event, answer).await
                    && !event.cancelled
                    && answer.retain
                {
                    self.publish_after_result(entry, &event.name, generation, response, answer)
                        .await;
                }
                Delivery::Finished
            }
            Destination::Transcript => {
                self.inject_recovered(entry, event, answer, &reservation.call)
                    .await
            }
            Destination::Backend(reply) => Delivery::Backend(
                reply,
                answer.for_backend(event.refused, lock(&self.options).tool_result_max_length),
            ),
        }
    }

    async fn publish_after_result(
        &self,
        entry: &Entry,
        name: &str,
        generation: u64,
        response: Option<u64>,
        answer: &mut execute::Answer,
    ) {
        let publication = if let Some(skill) = answer.skill.take() {
            self.publish_skill(entry, *skill).await
        } else {
            self.update_declaration(entry, generation, response, name, answer.matches.as_deref())
                .await
        };
        if let Err(error) = publication {
            tracing::warn!(%error,"could not update a voice session's tool declarations");
        }
    }
    pub(super) async fn report_answer(
        &self,
        wiring: &TurnWiring,
        event: &roomkit::ToolCallEvent,
        execution: &Execution,
    ) -> Result<(), ChannelError> {
        let mut endings = execution.report_interrupts.subscribe();
        let claim = || !execution.reported.swap(true, Ordering::AcqRel);
        let tools = wiring.tools();
        loop {
            let notify = tools.observe_failed_tool_call(event, &self.id, Some(&claim));
            tokio::pin!(notify);
            tokio::select! {
                biased;
                result=&mut notify => return Ok(result?),
                _ = endings.changed() => {}
            }
            // A cut before the claim interrupts a stalled context read. Start a
            // new one for the same outcome. After the claim this notifier owns
            // the observers and the framework event and must finish them.
            if execution.reported.load(Ordering::Acquire) {
                return Ok(notify.await?);
            }
        }
    }

    async fn inject_recovered(
        self: &std::sync::Arc<Self>,
        entry: &Entry,
        event: &mut roomkit::ToolCallEvent,
        answer: &mut execute::Answer,
        execution: &Execution,
    ) -> Delivery {
        #[expect(
            clippy::wildcard_enum_match_arm,
            reason = "only a served or refused call has a distinct result header"
        )]
        let verb = match answer.outcome {
            ToolCallOutcome::Refused => "denied",
            ToolCallOutcome::Served => "completed",
            ToolCallOutcome::Cancelled => return Delivery::Interrupted,
            _ => "failed",
        };
        let result =
            texts::bounded_result(&answer.text, lock(&self.options).tool_result_max_length);
        let block = roomkit_core::rules::transcript::fence("tool_result", &result);
        let text = format!("[Tool {} {verb}]\n{block}", event.name);
        let options = crate::SessionInjectTextOptions {
            silent: true,
            ..Default::default()
        };
        let channel = crate::RealtimeVoiceChannel(std::sync::Arc::clone(self));
        let sent = tokio::select! {
            biased;
            why = execution.interrupted() => {
                if !answer.is_error() {
                    *answer = super::cancelled(event, why);
                }
                return Delivery::Interrupted;
            },
            sent = channel.inject_text(&entry.session, &text, &options) => sent,
        };
        if let Err(error) = sent {
            tracing::warn!(%error, tool = %event.name, "could not inject a recovered tool result");
            if !answer.is_error() {
                let kind = error
                    .downcast_ref::<roomkit::ClassedError>()
                    .map_or("RuntimeError", roomkit::ClassedError::class);
                event.error_detail = Some(format!("{kind}: {error}"));
                *answer = execute::Answer::failure(texts::failed(&event.name, kind));
            }
        }
        Delivery::Finished
    }

    async fn send_answer(
        &self,
        entry: &Entry,
        reservation: &Reservation,
        event: &roomkit::ToolCallEvent,
        answer: &execute::Answer,
    ) -> bool {
        let Some(expected) = reservation.begin_send() else {
            return false;
        };
        let limit = lock(&self.options).tool_result_max_length;
        let model_result = if answer.whole {
            answer.text.clone()
        } else {
            texts::bounded_result(&answer.text, limit)
        };
        // A result with images, for a model that reads them: its text bounded,
        // its images kept in place (RFC §12.4, §21.5).
        let parts = answer
            .parts
            .as_deref()
            .filter(|_| !answer.is_error())
            .map(|parts| {
                let (kept, cut) = texts::bounded_parts(parts, limit);
                if cut {
                    tracing::warn!(
                        tool = %event.name,
                        limit,
                        "tool result truncated, its images kept"
                    );
                }
                kept
            });
        let send = if answer.is_error() {
            self.provider
                .submit_tool_error(&entry.session, &event.tool_call_id, &model_result)
        } else if let Some(parts) = &parts {
            self.provider
                .submit_tool_parts(&entry.session, &event.tool_call_id, parts)
        } else {
            self.provider
                .submit_tool_result(&entry.session, &event.tool_call_id, &model_result)
        };
        let result = tokio::select! {
            biased;
            _ = reservation.call.interrupted() => return false,
            result = send => result,
        };
        if let Err(error) = result {
            lock(&entry.calls).withdraw(expected);
            entry.flows.update_idle(entry);
            tracing::warn!(%error, tool = %event.name, "could not send the tool result");
            return false;
        }
        true
    }
}
