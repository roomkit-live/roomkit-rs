//! The result a voice caller receives from a background review loop.
use super::{LoopOutcome, LoopRun, PRODUCER_FAILED, execute_loop, failed_task_text};
use crate::{
    ConversationStore, RoomKit, RoomKitError,
    model::{Metadata, RoomId},
    orchestration::{
        StatusLevel,
        background::{BackgroundRun, background_failure_text, lifecycle_poster},
        voice_work::{VoiceWork, task_tool},
    },
    tasks::{
        handback::{bounded, result_text},
        json::dumps_object,
    },
};
use roomkit_core::rules::transcript::HANDBACK_OPENING;
use serde_json::json;
use std::sync::Arc;

pub(in crate::orchestration::strategies) fn install_voice_loop<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: &RoomId,
    owner: usize,
    run: Arc<LoopRun>,
) -> Result<(), RoomKitError> {
    let roles = run
        .reviewers
        .iter()
        .map(|r| {
            r.role
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or(r.channel_id.as_str())
        })
        .collect::<Vec<_>>()
        .join(", ");
    let definition = task_tool(
        "delegate_loop",
        &format!(
            "Submit work for review by specialists ({roles}). The producer will create content \
                 and reviewers will evaluate it. Pass the topic or task description."
        ),
        "The topic or task",
    );
    let answer = |status: &str, message: &str| {
        dumps_object(
            [("status", &json!(status)), ("message", &json!(message))],
            true,
        )
    };
    let voice = VoiceWork {
        definition,
        started: answer(
            "started",
            "Loop is running. Results will be delivered when ready.",
        ),
        busy: answer("already_running", "Loop is already running."),
    };
    voice.install(kit, room, owner, move |kit, call, release| {
        let metadata = Metadata::from_iter([
            ("room_id".into(), json!(call.room_id)),
            ("producer".into(), json!(run.producer.channel_id)),
        ]);
        let task = call
            .arguments
            .get("task")
            .and_then(|s| s.as_str())
            .unwrap_or_default()
            .to_owned();
        let (worker, room, run) = (kit.clone(), call.room_id.clone(), Arc::clone(&run));
        BackgroundRun {
            room_id: call.room_id,
            notify: call.channel_id,
            work: Box::pin(async move { execute_loop(&worker, &room, &run, &task).await }),
            told: Box::new(delivered_text),
            ended: |outcome| {
                (
                    if outcome.stopped == PRODUCER_FAILED {
                        StatusLevel::Failed
                    } else {
                        StatusLevel::Completed
                    },
                    outcome.stopped.to_owned(),
                )
            },
            post: lifecycle_poster(kit, "loop", metadata),
            release,
        }
    })
}

fn delivered_text(outcome: Option<&LoopOutcome>) -> String {
    let Some(outcome) = outcome else {
        return background_failure_text("review loop");
    };
    let header = if outcome.stopped == PRODUCER_FAILED {
        let why = failed_task_text(outcome.failure.as_ref());
        if outcome.output.is_empty() {
            return format!(
                "{HANDBACK_OPENING} review loop stopped before any output: {why}. Tell the user.]"
            );
        }
        format!("{HANDBACK_OPENING} review loop stopped: {why}. Its last output, not approved:]")
    } else {
        let status = if outcome.approved {
            "approved"
        } else {
            "max iterations reached, not approved"
        };
        format!("{HANDBACK_OPENING} review loop has completed ({status}). Share its result.]")
    };
    result_text(&header, &bounded(&outcome.output))
}
