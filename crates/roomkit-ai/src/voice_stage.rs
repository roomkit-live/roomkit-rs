//! Live AI tool handles passed to a realtime conversation pipeline.
use crate::{AiToolHandle, ToolHandler, ToolPolicy};
use roomkit::voice::orchestration::SessionAgent;
use std::sync::{Arc, PoisonError, RwLock};

type Prompt = Arc<dyn Fn(Option<&str>) -> Option<String> + Send + Sync>;

/// An agent's native tools and policy, shared with the speech-to-speech host.
#[doc(hidden)]
pub struct VoiceAgent {
    pub(crate) prompt: Prompt,
    pub(crate) voice: Option<String>,
    /// Application tools in declaration order.
    pub tools: Vec<AiToolHandle>,
    /// Base policy, resolved for the participant of each session.
    pub policy: ToolPolicy,
    pub(crate) composed: Option<ToolHandler>,
    pub(crate) handler: Arc<RwLock<Option<ToolHandler>>>,
    /// Agent features that cannot be served by a realtime session.
    pub unserved: Vec<&'static str>,
}
impl SessionAgent for VoiceAgent {
    fn voice(&self) -> Option<String> {
        self.voice.clone()
    }
    fn prompt(&self, language: Option<&str>) -> Option<String> {
        (self.prompt)(language)
    }
}
impl VoiceAgent {
    /// The currently registered application handler.
    pub fn handler(&self) -> Option<ToolHandler> {
        self.composed.clone().or_else(|| {
            self.handler
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        })
    }
}

impl std::fmt::Debug for VoiceAgent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VoiceAgent")
            .field("tools", &self.tools)
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}
