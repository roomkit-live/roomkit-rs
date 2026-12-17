//! A failed gate ends the concurrent round before reporting its unclaimed calls.

use std::sync::Arc;

use roomkit::ToolCallReport;
use roomkit::model::{ToolCall, ToolCallOutcome};
use serde_json::Value;

use super::super::early::Read;
use super::super::generation::Called;
use super::super::{Loop, ToolEnd, place_under_its_id};
use crate::provider::ProviderError;
use crate::steering::Steering;
use crate::stream::try_join_all;

impl Loop {
    pub(in crate::tool_loop) async fn serve_round(
        &self,
        calls: &[Called],
        steering: &Steering,
        early: Vec<Read>,
    ) -> Result<Vec<ToolEnd>, ProviderError> {
        // Keep the executed arguments after dropping the futures: a failed gate
        // cuts its pending siblings, whose reports still describe what ran.
        let mut ran: Vec<ToolCall> = calls.iter().map(|called| called.call.clone()).collect();
        let result = self.serve_batches(calls, steering, early, &mut ran).await;
        if result.is_err() {
            for (called, ran) in calls.iter().zip(ran) {
                if !called.report.reported() {
                    crate::tools::within_reporting(Arc::clone(&called.report), async {
                        self.report_abandoned(called, ran).await;
                    })
                    .await;
                }
            }
        }
        result
    }

    /// A sequential call forms a batch of its own. Keep positions relative
    /// to the whole round for duplicate ids and reports, even across barriers.
    async fn serve_batches(
        &self,
        calls: &[Called],
        steering: &Steering,
        early: Vec<Read>,
        ran: &mut [ToolCall],
    ) -> Result<Vec<ToolEnd>, ProviderError> {
        let mut reads = early.into_iter();
        let mut batch = Vec::new();
        let mut ends = Vec::new();
        for (position, (called, ran)) in calls.iter().zip(ran).enumerate() {
            let read = reads.next();
            let call = async move {
                match read {
                    Some(Read::Pending(task)) => task.await,
                    Some(Read::Done(result)) => *result,
                    None => {
                        self.serve(
                            called,
                            place_under_its_id(calls, position),
                            steering.lifetime(),
                            ran,
                        )
                        .await
                    }
                }
            };
            if matches!(
                self.schedule.concurrency.get(&called.call.name),
                Some(crate::ToolConcurrency::Sequential)
            ) {
                if !batch.is_empty() {
                    ends.extend(try_join_all(std::mem::take(&mut batch)).await?);
                }
                ends.push(call.await?);
            } else {
                batch.push(call);
            }
        }
        if ends.is_empty() {
            return try_join_all(batch).await;
        }
        if !batch.is_empty() {
            ends.extend(try_join_all(batch).await?);
        }
        Ok(ends)
    }

    /// Python's `_report_unreported_calls`: observers alone see this cancellation;
    /// the reader closes the announced rows when it reads the round's failure.
    async fn report_abandoned(&self, called: &Called, ran: ToolCall) {
        let tool = serde_json::to_string(&ran.name).unwrap_or_default();
        let text = format!(
            "{{\"error\": \"Tool call cancelled\", \"tool\": {tool}, \"hint\": \"The turn ended before its result.\"}}"
        );
        let report =
            ToolCallReport::new(ran).ended(ToolCallOutcome::Cancelled, Value::String(text));
        if let Some(driven) = &self.driven {
            driven
                .report(&report, false, &called.report, &self.loops.reports)
                .await;
            return;
        }
        let Some(turn) = &self.turn else {
            if let Some(hooks) = &self.context.callbacks {
                hooks.report_abandoned_wired_tool(report, called.report.callback());
            }
            return;
        };
        let turn = turn.with_tool_report_claim(called.report.callback());
        turn.report_decided_tool_call(&report, called.duplicate)
            .await;
    }
}
