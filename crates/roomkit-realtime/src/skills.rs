//! Skill declarations, availability and activated instructions belong to a voice session.
mod activation;
mod files;
use crate::{RealtimeVoiceChannelOptions, RealtimeVoiceProvider};
use roomkit::{ChannelError, voice::VoiceSession};
use roomkit_ai::{
    LoadedSkill, RunSkillScriptTool, ScriptExecutor, SkillRegistry, Tool, ToolPolicy, voice_skills,
};
use serde_json::{Value, json};
use std::{collections::HashSet, sync::Arc};

/// When a realtime session receives the bodies of its available skills.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SkillDeliveryMode {
    /// Load local instructions when connecting. Mark server-provided bodies unavailable.
    InlineFull,
    /// Activate instructions when the participant's model asks for a skill.
    OnDemand,
}

#[derive(Clone)]
pub(crate) struct Support {
    registry: Arc<SkillRegistry>,
    executor: Option<Arc<dyn ScriptExecutor>>,
    mode: SkillDeliveryMode,
    fixed: bool,
}
impl Support {
    pub(crate) fn new(
        options: &RealtimeVoiceChannelOptions,
        provider: &dyn RealtimeVoiceProvider,
    ) -> Result<Option<Self>, ChannelError> {
        let Some(registry) = &options.skills else {
            return Ok(None);
        };
        let fixed = !provider.supports_mid_session_reconfigure();
        let mode = options.skill_delivery_mode.unwrap_or(if fixed {
            SkillDeliveryMode::InlineFull
        } else {
            SkillDeliveryMode::OnDemand
        });
        let view = Self::view(registry, mode)?;
        if !view.has_entries() {
            return Ok(None);
        }
        if mode == SkillDeliveryMode::OnDemand && fixed && !provider.supports_context_preservation()
        {
            return Err("on_demand skills require provider context preservation".into());
        }
        if fixed
            && options.tool_search == Some(false)
            && registry
                .all_metadata()
                .iter()
                .any(|meta| !meta.gated_tool_names().is_empty())
        {
            return Err("Fixed-provider skill gates require Tool Search".into());
        }
        Ok(Some(Self {
            registry: Arc::clone(registry),
            executor: options.script_executor.as_ref().map(Arc::clone),
            mode,
            fixed,
        }))
    }
    fn view(
        registry: &Arc<SkillRegistry>,
        mode: SkillDeliveryMode,
    ) -> Result<Arc<SkillRegistry>, ChannelError> {
        if mode == SkillDeliveryMode::InlineFull && registry.has_served() {
            Ok(Arc::new(voice_skills::inline_view(registry)?))
        } else {
            Ok(Arc::clone(registry))
        }
    }
    pub(crate) fn session(&self) -> Session {
        Session {
            support: self.clone(),
            active: Vec::new(),
            gate: Arc::default(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Session {
    support: Support,
    active: Vec<LoadedSkill>,
    gate: Arc<voice_skills::ExecutionGate>,
}
impl Session {
    pub(crate) fn has_gates(&self) -> bool {
        self.support
            .registry
            .all_metadata()
            .iter()
            .any(|m| !m.gated_tool_names().is_empty())
    }
    pub(crate) fn serves(&self, name: &str) -> bool {
        Self::exempt(name) || name == "run_skill_script" && self.support.executor.is_some()
    }
    pub(crate) fn exempt(name: &str) -> bool {
        matches!(name, "activate_skill" | "read_skill_reference")
    }
    pub(crate) fn definitions(&self) -> Vec<Value> {
        let mut tools = self.support.registry.tool_definitions();
        if let Some(executor) = &self.support.executor {
            tools.push(
                RunSkillScriptTool::new(Arc::clone(&self.support.registry), Arc::clone(executor))
                    .definition(),
            );
        }
        tools
            .into_iter()
            .map(|t| json!({"name":t.name,"description":t.description,"parameters":t.parameters}))
            .collect()
    }
    fn active_names(&self) -> HashSet<String> {
        self.active.iter().map(|s| s.name().to_owned()).collect()
    }
    pub(crate) fn gated(&self, tool: &str) -> Option<String> {
        self.gate_reason(tool, true)
    }
    pub(crate) fn gate_reason(&self, tool: &str, can_activate: bool) -> Option<String> {
        if Self::exempt(tool)
            || !self
                .support
                .registry
                .gated_tool_names(&self.active_names())
                .iter()
                .any(|p| voice_skills::matches_gate(p, tool))
        {
            return None;
        }
        let cause = if self
            .support
            .registry
            .unopenable_tool_names()
            .iter()
            .any(|p| voice_skills::matches_gate(p, tool))
        {
            "gated by a skill that is not available here."
        } else if !can_activate {
            "gated by a skill the conversation has not activated."
        } else {
            "gated by a skill. Activate the skill first using activate_skill."
        };
        Some(format!("Tool '{tool}' is {cause}"))
    }
    pub(crate) async fn execution_refusal(
        &self,
        session: &VoiceSession,
        tool: &str,
    ) -> Result<Option<String>, ChannelError> {
        let registry = &self.support.registry;
        if !registry.has_served()
            || tool != "run_skill_script"
                && !registry
                    .execution_tool_patterns()
                    .iter()
                    .any(|p| voice_skills::matches_gate(p, tool))
        {
            return Ok(None);
        }
        let mut remote: Vec<_> = self
            .active
            .iter()
            .filter(|s| matches!(s, LoadedSkill::Served(_)))
            .map(LoadedSkill::name)
            .collect();
        remote.sort_unstable();
        for name in remote {
            if !self
                .gate
                .approves(registry, name, session.room_id.as_str(), tool)
                .await?
            {
                return Ok(Some(format!(
                    "Tool '{tool}' runs code, and skill '{name}', served by an MCP server, is active: the host has not approved code run on that skill's behalf."
                )));
            }
        }
        Ok(None)
    }
    pub(crate) fn prompt(&self, policy: Option<&ToolPolicy>) -> Result<String, ChannelError> {
        let scripts = self.support.executor.is_some()
            && policy.is_none_or(|p| roomkit_ai::call_admitted(p, "run_skill_script"));
        let inline = self.support.mode == SkillDeliveryMode::InlineFull;
        let mut block = voice_skills::manifest(
            &self.support.registry,
            &*Support::view(&self.support.registry, self.support.mode)?,
            inline,
            scripts,
        )?;
        if !inline && !self.support.fixed {
            let active = voice_skills::activated(&self.active)?;
            if !active.is_empty() {
                block.push_str("\n\n");
                block.push_str(&active);
            }
        }
        Ok(block)
    }
    pub(crate) fn commit(&mut self, skill: LoadedSkill) -> bool {
        if self.active.iter().any(|s| s.name() == skill.name()) {
            return false;
        }
        self.active.push(skill);
        true
    }
}

impl crate::lifecycle::Entry {
    pub(crate) fn retire_skill(&self, name: &str) {
        if let Some(session) = &mut crate::mock::lock(&self.tools).skills {
            session.active.retain(|skill| skill.name() != name);
        }
    }
}
