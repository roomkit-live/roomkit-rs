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
    unoffered: std::sync::Mutex<std::collections::HashSet<String>>,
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
        let definitions: Vec<_> = handler.tools().into_iter().map(|tool| serde_json::json!({
            "name": tool.name, "description": tool.description, "parameters": tool.parameters
        })).collect();
        let tools = Some(definitions.as_slice());
        crate::tools::validate_defaults(channel, tools)?;
        crate::tools::validate_backend_names(channel, tools, backend)?;
        crate::tools::validate_host_names(
            channel,
            tools,
            options.tool_search,
            !provider.supports_mid_session_reconfigure(),
            skills,
            None,
        )?;
        Ok(Some(Self {
            handler,
            definitions,
            registration: AtomicU64::new(0),
            unoffered: std::sync::Mutex::default(),
        }))
    }
    pub(crate) fn serves(&self, name: &str) -> bool {
        self.handler.tool_names().contains(name)
    }
    pub(crate) fn declares(&self, name: &str) -> bool {
        self.definitions
            .iter()
            .any(|tool| crate::search::name(tool) == Some(name))
    }
    pub(crate) fn warn_unoffered(&self, offered: &[Value], channel: &ChannelId) {
        let mut warned = crate::mock::lock(&self.unoffered);
        for name in self.handler.tool_names() {
            if !offered
                .iter()
                .any(|tool| crate::search::name(tool) == Some(name))
                && warned.insert(name.clone())
            {
                tracing::warn!(%channel, tool = %name, "the human-input handler serves a tool with no declaration");
            }
        }
    }
    pub(crate) fn registered(&self, registration: u64) {
        self.registration.store(registration, Ordering::Release);
    }
    pub(crate) fn tool_handler(&self, conference: bool) -> ToolHandler {
        let human = self.handler.clone();
        ToolHandler::new(move |name, arguments| {
            let human = human.clone();
            async move {
                human
                    .ask(
                        &name,
                        arguments,
                        AskOptions {
                            channel_type: if conference {
                                ChannelType::CONFERENCE
                            } else {
                                ChannelType::REALTIME_VOICE
                            },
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
