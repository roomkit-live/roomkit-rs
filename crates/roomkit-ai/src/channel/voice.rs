//! A live agent's settings on a speech-to-speech session and its driven backend.
use super::{AiChannel, AiProvider, Arc, IdentityPrompt, PoisonError};

impl<P: AiProvider> AiChannel<P> {
    pub(super) fn unserved_in_voice(&self) -> Vec<&'static str> {
        [
            (self.skills.is_some(), "skills"),
            (self.human_input.is_some(), "a human-input handler"),
            (self.planner.is_some(), "planning"),
            (self.sandbox.is_some(), "a sandbox"),
            (
                self.external_tool_handler.is_some(),
                "an external tool handler",
            ),
            (self.host_tools.has_sources(), "tool sources"),
        ]
        .into_iter()
        .filter_map(|(present, name)| present.then_some(name))
        .collect()
    }
    pub(crate) fn voice_stage(
        &self,
        identity: Option<IdentityPrompt>,
        voice: Option<String>,
    ) -> crate::VoiceAgent {
        let base = Arc::clone(&self.system_prompt);
        let prompt = Arc::new(move |language: Option<&str>| {
            let mut prompt = base
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
                .unwrap_or_default();
            if let Some(block) = identity
                .as_ref()
                .and_then(|identity| identity.block(language))
            {
                prompt.push_str(&block);
            }
            (!prompt.is_empty()).then_some(prompt)
        });
        let mut unserved = self.unserved_in_voice();
        if self.server_instructions.after(None).is_some() {
            unserved.push("MCP server instructions");
        }
        crate::VoiceAgent {
            prompt,
            voice,
            tools: self.extra_tools(),
            policy: self.policy.clone(),
            handler: Arc::clone(&self.tool_handler),
            composed: self.host_tools.composed.clone(),
            unserved,
        }
    }
}
