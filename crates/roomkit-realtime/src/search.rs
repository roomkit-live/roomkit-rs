//! The complete host catalogue and the subset currently visible to a voice model.
mod definitions;
mod query;
use crate::{RealtimeVoiceChannelOptions, channel::Inner, lifecycle::Entry, mock::lock};
pub(crate) use query::DiscoveryReply;
use roomkit::ChannelError;
use roomkit_ai::{ToolPolicy, discovery};
use serde_json::Value;
use std::{collections::HashSet, sync::Arc};

#[derive(Clone, Default)]
pub(crate) struct Catalogue {
    pub(crate) tools: Vec<Value>,
    pub(crate) generation: u64,
    pub(crate) active: bool,
    pub(crate) skills: Option<crate::skills::Session>,
    fixed: bool,
    pinned: HashSet<String>,
    threshold: usize,
    exposed: HashSet<String>,
    retained: HashSet<String>,
    response: u64,
    pub(crate) current_response: Option<u64>,
    exposed_response: Option<u64>,
}

pub(super) fn name(tool: &Value) -> Option<&str> {
    tool.get("name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
}
impl Catalogue {
    pub(crate) fn replaced(
        &self,
        tools: Vec<Value>,
        settings: &RealtimeVoiceChannelOptions,
        fixed: bool,
        skills: Option<crate::skills::Session>,
    ) -> Result<Self, ChannelError> {
        let count = tools
            .iter()
            .filter_map(name)
            .filter(|n| skills.as_ref().is_none_or(|s| !s.serves(n)))
            .count();
        let fixed_gates = fixed
            && skills
                .as_ref()
                .is_some_and(crate::skills::Session::has_gates);
        let catalogue = Self {
            tools,
            generation: self.generation.wrapping_add(1),
            fixed,
            active: settings
                .tool_search
                .unwrap_or(fixed_gates || count > settings.tool_search_threshold),
            skills,
            threshold: settings.tool_search_threshold,
            pinned: settings.tool_search_pinned.iter().cloned().collect(),
            response: self.response,
            current_response: self.current_response,
            ..Self::default()
        };
        if fixed
            && settings.tool_search != Some(false)
            && catalogue.tools.iter().any(|t| name(t) == Some("call_tool"))
        {
            return Err("call_tool is reserved by fixed-declaration Tool Search".into());
        }
        Ok(catalogue)
    }
    pub(crate) fn response(&mut self, start: bool) {
        if start {
            self.response = self.response.wrapping_add(1);
            self.current_response = Some(self.response);
        } else {
            self.current_response = None;
        }
    }
    pub(crate) fn serves(&self, name: &str) -> bool {
        self.active
            && (matches!(name, "find_tools" | "list_tools") || self.fixed && name == "call_tool")
    }
    pub(crate) fn prompt(
        &self,
        prompt: &mut Option<String>,
        policy: Option<&ToolPolicy>,
    ) -> Result<(), ChannelError> {
        if let Some(skills) = &self.skills {
            let text = prompt.get_or_insert_with(String::new);
            text.push_str("\n\n");
            text.push_str(&skills.prompt(policy)?);
        }
        if self.active {
            let preamble = if self.fixed {
                definitions::FIXED_PREAMBLE
            } else {
                discovery::PREAMBLE
            };
            let text = prompt.get_or_insert_with(String::new);
            text.push_str("\n\n");
            text.push_str(preamble);
        }
        Ok(())
    }
    pub(crate) fn exempt(&self, name: &str) -> bool {
        self.serves(name) || self.skills.is_some() && crate::skills::Session::exempt(name)
    }
    pub(crate) fn skill_tool(&self, name: &str) -> bool {
        self.skills.as_ref().is_some_and(|s| s.serves(name))
    }
    pub(crate) fn admitted(&self, name: &str, policy: Option<&ToolPolicy>) -> bool {
        self.exempt(name)
            || policy.is_none_or(|p| roomkit_ai::call_admitted(p, name))
                && self.skills.as_ref().is_none_or(|s| s.gated(name).is_none())
    }
    pub(crate) fn callable(&self) -> Vec<Value> {
        let mut all = self.tools.clone();
        if let Some(skills) = &self.skills {
            all.extend(skills.definitions());
        }
        all
    }
    fn visible(&self, policy: Option<&ToolPolicy>) -> Vec<Value> {
        let mut result = if self.active {
            definitions::definitions(self.fixed)
        } else {
            Vec::new()
        };
        let mut seen: HashSet<String> = result.iter().filter_map(name).map(str::to_owned).collect();
        result.extend(
            self.callable()
                .iter()
                .filter(|tool| {
                    let Some(n) = name(tool) else {
                        return true;
                    };
                    self.admitted(n, policy)
                        && (!self.active
                            || self.skill_tool(n)
                            || self.pinned.contains(n)
                            || !self.fixed
                                && (self.retained.contains(n) || self.exposed.contains(n)))
                        && seen.insert(n.to_owned())
                })
                .cloned(),
        );
        result
    }
    pub(crate) fn schema(&self, requested: &str) -> Option<Value> {
        if self.serves(requested) {
            return definitions::definitions(self.fixed)
                .into_iter()
                .find(|t| name(t) == Some(requested));
        }
        self.callable()
            .into_iter()
            .find(|t| name(t) == Some(requested))
    }
    fn reveal(&mut self, names: &[String], response: Option<u64>) -> bool {
        let names: HashSet<_> = names
            .iter()
            .filter(|n| !self.pinned.contains(*n) && !self.serves(n) && !self.skill_tool(n))
            .cloned()
            .collect();
        if self.fixed || names.is_empty() {
            return false;
        }
        if response.is_some() && response == self.exposed_response {
            self.exposed.extend(names);
        } else {
            self.exposed = names;
        }
        self.exposed_response = response;
        true
    }
    fn retain(&mut self, called: &str) -> bool {
        if self.fixed
            || self.serves(called)
            || self.pinned.contains(called)
            || !self.tools.iter().any(|t| name(t) == Some(called))
        {
            return false;
        }
        self.retained.insert(called.to_owned()) && !self.exposed.contains(called)
    }
}
impl Inner {
    pub(crate) fn candidate(
        &self,
        entry: &Entry,
        tools: Vec<Value>,
    ) -> Result<Catalogue, ChannelError> {
        let catalogue = lock(&entry.tools);
        let skills = catalogue
            .skills
            .clone()
            .or_else(|| self.skills.as_ref().map(crate::skills::Support::session));
        catalogue.replaced(
            tools,
            &lock(&self.options),
            !self.provider.supports_mid_session_reconfigure(),
            skills,
        )
    }
    pub(crate) fn declaration(
        &self,
        policy: Option<&ToolPolicy>,
        catalogue: &Catalogue,
        configured: bool,
    ) -> Option<Vec<Value>> {
        if !self.provider.supports_tools()
            || !configured && !catalogue.active && catalogue.skills.is_none()
        {
            return None;
        }
        Some(catalogue.visible(policy))
    }
    pub(crate) async fn update_declaration(
        &self,
        entry: &Entry,
        generation: u64,
        response: Option<u64>,
        called: &str,
        matches: Option<&[String]>,
    ) -> Result<(), ChannelError> {
        if !lock(&entry.tools).active {
            return Ok(());
        }
        let _connection = entry.connection.lock().await;
        if !entry.live() {
            return Ok(());
        }
        let policy = self.session_policy(&entry.session).await?;
        let mut pending = lock(&entry.tools).clone();
        if generation != pending.generation
            || !pending.active
            || !pending.admitted(called, policy.as_ref())
        {
            return Ok(());
        }
        let changed = match matches {
            Some(names) => pending.reveal(names, response),
            None => pending.retain(called),
        };
        if changed {
            let options = crate::ReconfigureOptions {
                tools: Some(pending.visible(policy.as_ref())),
                ..crate::ReconfigureOptions::default()
            };
            let mut ending = entry.ending.subscribe();
            tokio::select! {
                biased;
                _ = ending.wait_for(|end| *end) => return Ok(()),
                result = self.provider.reconfigure(Arc::clone(&entry.session), &options) => result?,
            }
        }
        // Only the exposure belongs to this update. Audio callbacks can advance the response meanwhile.
        let mut catalogue = lock(&entry.tools);
        catalogue.exposed = pending.exposed;
        catalogue.exposed_response = pending.exposed_response;
        catalogue.retained = pending.retained;
        Ok(())
    }
}
