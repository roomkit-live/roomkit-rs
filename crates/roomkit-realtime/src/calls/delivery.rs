//! Provider-facing replies, subsequent declarations, and the observer that owns a call's report.
use super::{Entry, Execution, Inner, Reservation, execute, lock, texts};
use roomkit::{ChannelError, turns::TurnWiring};
use std::sync::atomic::Ordering;

impl Inner {
    pub(super) async fn publish_after_result(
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

    pub(super) async fn send_answer(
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
        let send = if answer.error {
            self.provider
                .submit_tool_error(&entry.session, &event.tool_call_id, &model_result)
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
