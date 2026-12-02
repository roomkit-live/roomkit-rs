//! A voice-room install dispatches the same workers as a supervisor's text tool.
use super::{
    BackgroundRun, ChannelId, ConversationStore, Metadata, Presented, RoomId, RoomKit,
    RoomKitError, Team, Value, WorkerStrategy, dumps_object, json, outcome_text, pipeline_ended,
    run_workers, worker_roles_csv,
};
use crate::orchestration::{
    background::lifecycle_poster,
    voice_work::{Release, VoiceWork, task_tool},
};
use std::sync::Arc;

pub(in crate::orchestration::strategies::supervisor) fn install_voice_team<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: &RoomId,
    owner: usize,
    team: Arc<Team>,
    strategy: WorkerStrategy,
) -> Result<(), RoomKitError> {
    let roles = worker_roles_csv(&team.workers);
    let definition = task_tool(
        super::TEAM_TOOL,
        &format!(
            "Delegate analysis to specialist workers ({roles}). Call when the user requests \
                 analysis, research, or investigation. Workers run in {strategy} mode. Pass the topic."
        ),
        "The topic to analyze",
    );
    let started = dumps_object(
        [
            ("status", &json!("dispatched")),
            ("workers", &json!(roles)),
            (
                "message",
                &json!("Workers are running. Results will be delivered when ready."),
            ),
        ],
        true,
    );
    let busy = dumps_object(
        [
            ("status", &json!("already_running")),
            ("message", &json!("Workers are already running.")),
        ],
        true,
    );
    VoiceWork {
        definition,
        started,
        busy,
    }
    .install(kit, room, owner, move |kit, call, release| {
        let task = call
            .arguments
            .get("task")
            .and_then(|s| s.as_str())
            .unwrap_or_default()
            .to_owned();
        team_run(
            kit,
            &call.room_id,
            call.channel_id,
            &team,
            strategy,
            task,
            release,
        )
    })
}

pub(super) fn team_run<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: &RoomId,
    notify: ChannelId,
    team: &Arc<Team>,
    strategy: WorkerStrategy,
    task: String,
    release: Release,
) -> BackgroundRun<Vec<Presented>> {
    let workers: Vec<Value> = team
        .workers
        .iter()
        .map(|worker| json!(worker.channel_id))
        .collect();
    let metadata = Metadata::from_iter([
        ("room_id".to_owned(), json!(room)),
        ("strategy".to_owned(), json!(strategy.as_str())),
        ("workers".to_owned(), Value::Array(workers)),
    ]);
    let (worker, parent, team) = (kit.clone(), room.clone(), Arc::clone(team));
    BackgroundRun {
        room_id: room.clone(),
        notify,
        work: Box::pin(async move { run_workers(&worker, &parent, &team, strategy, &task).await }),
        told: Box::new(outcome_text),
        ended: pipeline_ended,
        post: lifecycle_poster(kit, "pipeline", metadata),
        release,
    }
}
