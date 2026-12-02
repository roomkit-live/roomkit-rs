//! Start at most one background run per installed voice strategy, across all of its channels.
use super::background::{BackgroundRun, start_background_run};
use crate::{
    ConversationStore, RoomKit, RoomKitError,
    context::ExecutionContext,
    model::RoomId,
    turn::{OwnerCall, OwnerToolAnswer},
};
use serde_json::Value;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

pub(super) type Release = Box<dyn FnOnce(bool) + Send>;

pub(super) struct VoiceWork {
    pub(super) definition: Value,
    pub(super) started: String,
    pub(super) busy: String,
}

/// The single required task argument shared by the loop and supervisor voice tools.
pub(super) fn task_tool(name: &str, description: &str, task_description: &str) -> Value {
    serde_json::json!({
        "name": name,
        "description": description,
        "parameters": {
            "type": "object",
            "properties": {"task": {"type": "string", "description": task_description}},
            "required": ["task"]
        }
    })
}

impl VoiceWork {
    pub(super) fn install<S, T, F>(
        self,
        kit: &RoomKit<S>,
        room: &RoomId,
        owner: usize,
        build: F,
    ) -> Result<(), RoomKitError>
    where
        S: ConversationStore,
        T: Send + 'static,
        F: Fn(&RoomKit<S>, OwnerCall, Release) -> BackgroundRun<T> + Send + Sync + 'static,
    {
        let Self {
            definition,
            started,
            busy,
        } = self;
        let running = Arc::new(AtomicBool::new(false));
        let serve: crate::turns::served::OwnerServe<S> = Arc::new(move |kit, call| {
            let answer = if running.swap(true, Ordering::AcqRel) {
                OwnerToolAnswer::Served(Value::String(busy.clone()))
            } else {
                let flag = Arc::clone(&running);
                let release = Box::new(move |_| flag.store(false, Ordering::Release));
                let run = build(&kit, call, release);
                let depth = ExecutionContext::current().turn_depth().unwrap_or(0);
                match start_background_run(&kit, run, depth) {
                    Ok(()) => OwnerToolAnswer::Served(Value::String(started.clone())),
                    Err(error) => {
                        running.store(false, Ordering::Release);
                        OwnerToolAnswer::Failed {
                            kind: error.class_name(),
                            message: error.to_string(),
                        }
                    }
                }
            };
            Box::pin(std::future::ready(answer))
        });
        kit.install_voice_tool(room, owner, &definition, &serve)
    }
}
