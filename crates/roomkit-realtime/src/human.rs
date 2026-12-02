//! The realtime channel owns the person's tools and their registration.
use crate::{RealtimeVoiceChannelOptions, RealtimeVoiceProvider, ReasoningBackend};
use roomkit::{
    ChannelError,
    model::{ChannelId, ChannelType},
};
use roomkit_ai::{AskOptions, HumanInputToolHandler, ToolHandler, ToolResult};
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) struct HumanTools {
    pub(crate) handler: HumanInputToolHandler,
    pub(crate) definitions: Vec<Value>,
    registration: AtomicU64,
}
impl HumanTools {
    pub(crate) fn new(
        options: &RealtimeVoiceChannelOptions,
        channel: &ChannelId,
        provider: &dyn RealtimeVoiceProvider,
        backend: Option<&dyn ReasoningBackend>,
        skills: bool,
    ) -> Result<Option<Self>, ChannelError> {
        let Some(handler) = options.human_input_handler.clone() else {
            return Ok(None);
        };
        let backend = backend
            .map(ReasoningBackend::served_names)
            .unwrap_or_default();
        for name in handler.tool_names() {
            if backend.contains(name)
                || crate::search::reserved(
                    name,
                    options.tool_search != Some(false),
                    !provider.supports_mid_session_reconfigure(),
                    skills,
                )
            {
                return Err(format!(
                    "Human-input tool '{name}' is already served on channel '{channel}'"
                )
                .into());
            }
        }
        let definitions = handler
            .tools()
            .into_iter()
            .map(serde_json::to_value)
            .collect::<Result<_, _>>()?;
        Ok(Some(Self {
            handler,
            definitions,
            registration: AtomicU64::new(0),
        }))
    }
    pub(crate) fn serves(&self, name: &str) -> bool {
        self.handler.tool_names().contains(name)
    }
    pub(crate) fn registered(&self, registration: u64) {
        self.registration.store(registration, Ordering::Release);
    }
    pub(crate) fn tool_handler(&self) -> ToolHandler {
        let human = self.handler.clone();
        ToolHandler::new(move |name, arguments| {
            let human = human.clone();
            async move {
                human
                    .ask(
                        &name,
                        arguments,
                        AskOptions {
                            channel_type: ChannelType::REALTIME_VOICE,
                        },
                    )
                    .await
                    .map(ToolResult::Text)
            }
        })
    }
    pub(crate) async fn close(&self, channel: &ChannelId) {
        let token = self.registration.load(Ordering::Acquire);
        self.handler
            .handler()
            .close(roomkit::human_input::CloseOptions {
                channel_id: Some(channel.to_string()),
                registration: (token != 0).then_some(token),
            })
            .await;
    }
}
