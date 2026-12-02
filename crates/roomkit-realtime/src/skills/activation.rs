use super::{Session, SkillDeliveryMode};
use roomkit::ChannelError;
use roomkit_ai::{LoadedSkill, ToolPolicy, dumps, missing_required_tools, voice_skills};
use serde_json::{Value, json};
use std::collections::HashSet;

use crate::search::DiscoveryReply as Prepared;

impl Prepared {
    fn missing(text: &str, names: &[String]) -> Self {
        Self {
            text: dumps(&json!({"error":text,"available_skills":names})),
            skill: None,
            matches: Vec::new(),
            refused: true,
        }
    }
}
impl Session {
    pub(crate) fn missing(
        &self,
        skill: &LoadedSkill,
        tools: &[Value],
        policy: Option<&ToolPolicy>,
    ) -> Result<Vec<String>, ChannelError> {
        let registry = &self.support.registry;
        let mut active = self.active_names();
        active.insert(skill.name().to_owned());
        let closed: Vec<_> = registry.closed_tool_names(&active).into_iter().collect();
        let names = tools
            .iter()
            .filter_map(crate::search::name)
            .filter(|n| Self::exempt(n) || policy.is_none_or(|p| roomkit_ai::call_admitted(p, n)));
        Ok(missing_required_tools(
            skill.metadata(),
            names,
            &closed,
            Some(&registry.requires_match),
        )?)
    }
    pub(crate) async fn prepare(
        &self,
        entry: &crate::lifecycle::Entry,
        requested: &str,
        tools: &[Value],
        policy: Option<&ToolPolicy>,
        fixed_search: bool,
    ) -> Result<Prepared, ChannelError> {
        let name = voice_skills::registry_name(requested);
        let registry = &self.support.registry;
        let inline = self.support.mode == SkillDeliveryMode::InlineFull;
        let available = registry.skill_names();
        if inline && registry.is_served(&name) {
            return Ok(Prepared::missing(
                &format!(
                    "Skill '{name}' is unavailable in this session: {}",
                    voice_skills::INLINE_UNAVAILABLE
                ),
                &available,
            ));
        }
        let skill = match registry.load_skill(&name).await {
            Ok(Some(skill)) => skill,
            Err(err) => {
                entry.retire_skill(&name);
                return Ok(Prepared::missing(&err.to_string(), &available));
            }
            Ok(None) => return Ok(self.unknown(&name, tools, policy, fixed_search)),
        };
        let missing = self.missing(&skill, tools, policy)?;
        if !missing.is_empty() {
            return Ok(Prepared {
                text: roomkit_ai::texts::error_envelope(&format!(
                    "Required tools not available: {}",
                    missing.join(", ")
                )),
                skill: None,
                matches: vec![],
                refused: true,
            });
        }
        let body = !inline && self.support.fixed;
        let active = self.active.iter().any(|s| s.name() == skill.name());
        let mut reply = voice_skills::activation(&skill, body, inline, active)?;
        if body {
            reply.insert(
                "required_tools".into(),
                json!(self.required_schemas(&skill, tools, policy)?),
            );
            if active {
                reply.insert("already_active".into(), json!(true));
            }
        }
        Ok(Prepared {
            text: dumps(&Value::Object(reply)),
            skill: Some(Box::new(skill)),
            matches: Vec::new(),
            refused: false,
        })
    }
    fn unknown(
        &self,
        name: &str,
        tools: &[Value],
        policy: Option<&ToolPolicy>,
        fixed: bool,
    ) -> Prepared {
        let registry = &self.support.registry;
        let unavailable = registry.get_unavailable_reason(name);
        let error = voice_skills::missing(registry, name);
        let available = registry.skill_names();
        let text = name.to_lowercase();
        if unavailable.is_some() || text.is_empty() {
            return Prepared::missing(&error, &available);
        }
        let mut matched: Vec<_> = tools
            .iter()
            .filter_map(crate::search::name)
            .filter(|n| {
                n.to_lowercase().contains(&text)
                    && !self.serves(n)
                    && self.gated(n).is_none()
                    && policy.is_none_or(|p| roomkit_ai::call_admitted(p, n))
            })
            .map(str::to_owned)
            .collect();
        matched.sort();
        matched.dedup();
        if matched.is_empty() {
            return Prepared::missing(&error, &available);
        }
        let named = matched
            .iter()
            .take(8)
            .map(String::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        let hint = if fixed {
            format!(
                "'{name}' is not a skill, but these TOOLS match — read one's complete schema with list_tools(name=...), then call it with call_tool: {named}."
            )
        } else {
            format!(
                "'{name}' is not a skill, but these TOOLS match and are now in your tool list — call one directly instead: {named}."
            )
        };
        Prepared {
            text: dumps(&json!({"error":error,"available_skills":available,"tools_hint":hint})),
            skill: None,
            matches: matched,
            refused: false,
        }
    }
    fn required_schemas(
        &self,
        skill: &LoadedSkill,
        catalogue: &[Value],
        policy: Option<&ToolPolicy>,
    ) -> Result<Vec<Value>, ChannelError> {
        let mut seen = HashSet::new();
        let mut schemas = Vec::new();
        for required in skill.metadata().required_tool_names() {
            for schema in catalogue {
                let Some(name) = crate::search::name(schema) else {
                    continue;
                };
                if policy.is_some_and(|p| !roomkit_ai::call_admitted(p, name))
                    || seen.contains(name)
                {
                    continue;
                }
                if self
                    .support
                    .registry
                    .requires_match
                    .call(&required, &HashSet::from([name.to_owned()]))?
                {
                    seen.insert(name.to_owned());
                    schemas.push(schema.clone());
                }
            }
        }
        Ok(schemas)
    }
}

impl crate::channel::Inner {
    pub(crate) async fn publish_skill(
        &self,
        entry: &crate::lifecycle::Entry,
        skill: LoadedSkill,
    ) -> Result<(), ChannelError> {
        use crate::mock::lock;
        let _guard = entry.connection.lock().await;
        if !entry.live() {
            return Ok(());
        }
        let policy = self.session_policy(&entry.session).await?;
        let mut pending = lock(&entry.tools).clone();
        let Some(session) = &mut pending.skills else {
            return Ok(());
        };
        session.commit(skill.clone());
        let prompt_changes = session.support.mode == SkillDeliveryMode::OnDemand
            && session
                .active
                .iter()
                .any(|active| !active.instructions().trim().is_empty());
        let gates_change = !skill.metadata().gated_tool_names().is_empty();
        if self.provider.supports_mid_session_reconfigure() && (prompt_changes || gates_change) {
            let mut prompt = lock(&entry.session.metadata)
                .get("system_prompt")
                .and_then(Value::as_str)
                .map(str::to_owned);
            pending.prompt(&mut prompt, policy.as_ref())?;
            let options = crate::ReconfigureOptions {
                tools: self.declaration(policy.as_ref(), &pending, true),
                system_prompt: prompt,
                ..crate::ReconfigureOptions::default()
            };
            let mut ending = entry.ending.subscribe();
            tokio::select! {
                biased;
                _ = ending.wait_for(|closed| *closed) => return Ok(()),
                result = self.provider.reconfigure(std::sync::Arc::clone(&entry.session), &options) => result?,
            }
        }
        if entry.live()
            && let Some(session) = &mut lock(&entry.tools).skills
        {
            session.commit(skill);
        }
        Ok(())
    }
}
