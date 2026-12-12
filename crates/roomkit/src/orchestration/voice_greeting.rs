//! The traditional voice transition from Python's `_handoff_greeting.py`.
//! The instruction starts its own turn after the outgoing speech has drained.
use std::{
    collections::HashSet,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use crate::{
    ConversationStore, HookExecution, HookRegistration, HookTrigger, ProcessInboundOptions,
    RoomKit, RoomKitError,
    kit::Publishing,
    model::{
        ChannelId, ChannelType, EventSource, EventType, HookResult, InboundMessage, RoomContext,
        RoomEvent, RoomId, TextContent, hook::BlockOptions,
    },
    tasks::Kind,
    voice::TtsText,
};

const INTRO: &str =
    "[The caller has just been transferred to you — please introduce yourself briefly]";
const DRAIN: Duration = Duration::from_secs(15);

struct Greeting {
    channel: ChannelId,
    prompt: String,
    farewell: Option<String>,
    pending: Mutex<HashSet<RoomId>>,
}

pub(super) fn install<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: Option<&RoomId>,
    channel: &ChannelId,
    prompt: Option<&str>,
    farewell: Option<&str>,
    priority: i32,
) -> Result<(), RoomKitError> {
    let register = |mut hook: HookRegistration| {
        if let Some(id) = room {
            hook.name = format!("pipeline{}_{id}", hook.name);
            kit.hook_engine().replace_room_hook(id, hook)
        } else {
            hook.name = format!("{}_{}", hook.name, uuid::Uuid::new_v4().simple());
            kit.hook_engine().register(hook)
        }
    };
    let greeting = Arc::new(Greeting {
        channel: channel.clone(),
        prompt: prompt.filter(|s| !s.is_empty()).unwrap_or(INTRO).to_owned(),
        farewell: farewell.filter(|s| !s.is_empty()).map(str::to_owned),
        pending: Mutex::default(),
    });
    register(greeting.handoff(kit, priority))?;
    if greeting.farewell.is_some() {
        register(greeting.guard(priority.saturating_sub(1)))?;
    }
    Ok(())
}

impl Greeting {
    fn guard(self: Arc<Self>, priority: i32) -> HookRegistration {
        HookRegistration {
            name: "_block_farewell".into(),
            priority,
            ..HookRegistration::new(
                HookTrigger::BeforeTts,
                HookExecution::Sync,
                move |_: TtsText<true>, context: RoomContext| {
                    let blocked = self
                        .pending
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .contains(&context.room.id);
                    async move {
                        if blocked {
                            HookResult::<TtsText<true>>::block(
                                "handoff_transition",
                                BlockOptions::default(),
                            )
                        } else {
                            HookResult::allow(crate::model::hook::AllowOptions::default())
                        }
                    }
                },
            )
        }
    }

    fn handoff<S: ConversationStore>(
        self: &Arc<Self>,
        kit: &RoomKit<S>,
        priority: i32,
    ) -> HookRegistration {
        let weak = kit.downgrade();
        let state = Arc::clone(self);
        HookRegistration {
            name: "_on_handoff".into(),
            priority,
            ..HookRegistration::new(
                HookTrigger::OnHandoff,
                HookExecution::Async,
                move |event: RoomEvent, _: RoomContext| {
                    if let Some(kit) = weak.upgrade() {
                        state.start(kit, event);
                    }
                    async {}
                },
            )
        }
    }

    fn start<S: ConversationStore>(self: &Arc<Self>, kit: RoomKit<S>, event: RoomEvent) {
        let room = event.room_id;
        let agent = event
            .metadata
            .get("to_agent")
            .and_then(serde_json::Value::as_str)
            .and_then(|s| ChannelId::new(s).ok());
        let Some(agent) = agent else { return };
        let tasks = Arc::clone(&kit.inner.tasks);
        self.pending
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(room.clone());
        let state = Arc::clone(self);
        let id = room.clone();
        let launched = tasks.spawn_alone(Kind::Turn, async move {
            state
                .pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&id);
            if let Err(error) = state.introduce(&kit, &id, agent).await {
                tracing::warn!(room = %id, %error, "Voice handoff greeting failed");
            }
        });
        if launched.is_none() {
            self.pending
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&room);
        }
    }

    async fn introduce<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        room: &RoomId,
        agent: ChannelId,
    ) -> Result<(), RoomKitError> {
        self.farewell(kit, room).await?;
        let mut cue = InboundMessage::new(
            self.channel.clone(),
            crate::delivery::targets::SYSTEM_SENDER_ID,
            TextContent::new(self.prompt.clone()),
        );
        cue.event_type = EventType::Instruction;
        cue.addressed_to = Some(vec![agent]);
        let options = ProcessInboundOptions {
            room_id: Some(room.clone()),
            ..Default::default()
        };
        let publishing = Publishing {
            own: true,
            ..Default::default()
        };
        if let Ok(result) = tokio::time::timeout(
            Duration::from_secs(30),
            kit.run_message(cue, options, publishing),
        )
        .await
        {
            if result?.blocked {
                tracing::warn!(%room, "Voice handoff instruction was blocked");
            }
        } else {
            tracing::warn!(%room, "Voice handoff greeting timed out");
        }
        Ok(())
    }

    async fn farewell<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        room: &RoomId,
    ) -> Result<(), RoomKitError> {
        let Some(vc) = kit.inner.channel(&self.channel) else {
            return Ok(());
        };
        let Some(wait) = vc.classic_playback_wait(room, DRAIN) else {
            return Ok(());
        };
        wait.await;
        let Some(text) = &self.farewell else {
            return Ok(());
        };
        let bindings = kit.store().list_bindings(room).await?;
        let Some(binding) = bindings
            .iter()
            .find(|b| b.channel_id == self.channel)
            .cloned()
        else {
            return Ok(());
        };
        let mut context = RoomContext::new(
            kit.get_room(room, crate::kit::GetRoomOptions::default())
                .await?,
        );
        context.bindings = bindings;
        let source = EventSource::new(self.channel.clone(), ChannelType::VOICE);
        let event = RoomEvent::new(room.clone(), source, TextContent::new(text.clone()));
        vc.deliver(event, binding, context)
            .await
            .map_err(|e| RoomKitError::Value(e.to_string()))?;
        if let Some(wait) = vc.classic_playback_wait(room, DRAIN) {
            wait.await;
        }
        Ok(())
    }
}
