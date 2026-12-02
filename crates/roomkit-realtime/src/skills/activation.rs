use super::{Session, SkillDeliveryMode};
use roomkit::ChannelError;
use roomkit_ai::{LoadedSkill, dumps, missing_required_tools, voice_skills};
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
    ) -> Result<Vec<String>, ChannelError> {
        let registry = &self.support.registry;
        let mut active = self.active_names();
        active.insert(skill.name().to_owned());
        let closed: Vec<_> = registry.closed_tool_names(&active).into_iter().collect();
        let names = tools.iter().filter_map(crate::search::name);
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
        catalogue: &crate::search::Catalogue,
        policy: Option<&roomkit_ai::ToolPolicy>,
    ) -> Result<Prepared, ChannelError> {
        let tools = catalogue.permitted(policy);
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
            Ok(None) => return Ok(self.unknown(&name, &tools, catalogue)),
        };
        let missing = self.missing(&skill, &tools)?;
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
                json!(self.required_schemas(&skill, &tools)?),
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
        catalogue: &crate::search::Catalogue,
    ) -> Prepared {
        let registry = &self.support.registry;
        let unavailable = registry.get_unavailable_reason(name);
        let error = voice_skills::missing(registry, name);
        let available = registry.skill_names();
        let reachable = tools
            .iter()
            .filter_map(crate::search::name)
            .filter(|n| !catalogue.reserved(n) && !self.serves(n) && self.gated(n).is_none());
        let Some((hint, matched)) = unavailable
            .is_none()
            .then(|| voice_skills::tool_hint(name, reachable, catalogue.serves("call_tool")))
            .flatten()
        else {
            return Prepared::missing(&error, &available);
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
    ) -> Result<Vec<Value>, ChannelError> {
        let mut seen = HashSet::new();
        let mut schemas = Vec::new();
        for required in skill.metadata().required_tool_names() {
            for schema in catalogue {
                let Some(name) = crate::search::name(schema) else {
                    continue;
                };
                if seen.contains(name) {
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
        let mut pending = self.session_catalogue(entry);
        let Some(session) = &mut pending.skills else {
            return Ok(());
        };
        let newly_active = session.commit(skill.clone());
        let prompt_changes = session.support.mode == SkillDeliveryMode::OnDemand
            && session
                .active
                .iter()
                .any(|active| !active.instructions().trim().is_empty());
        let gates_change = !skill.metadata().gated_tool_names().is_empty();
        if self.provider.supports_mid_session_reconfigure() && (prompt_changes || gates_change) {
            let options = crate::ReconfigureOptions {
                tools: self.declaration(policy.as_ref(), &pending, true),
                system_prompt: self.session_prompt(entry, &pending, None, policy.as_ref())?,
                ..crate::ReconfigureOptions::default()
            };
            let mut ending = entry.ending.subscribe();
            tokio::select! {
                biased;
                _ = ending.wait_for(|closed| *closed) => return Ok(()),
                result = self.provider.reconfigure(std::sync::Arc::clone(&entry.session), &options) => result?,
            }
        }
        if newly_active
            && entry.live()
            && let Some(session) = &mut lock(&entry.tools).skills
        {
            session.commit(skill);
        }
        Ok(())
    }
}
