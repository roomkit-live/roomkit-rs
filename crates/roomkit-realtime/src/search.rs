//! The complete host catalogue and the subset currently visible to a voice model.
mod definitions;
mod query;
use crate::{RealtimeVoiceChannelOptions, channel::Inner, lifecycle::Entry, mock::lock};
pub(crate) use query::DiscoveryReply;
use roomkit::{ChannelError, voice::VoiceSession};
use roomkit_ai::{ToolPolicy, discovery};
use serde_json::Value;
use std::{collections::HashSet, sync::Arc};

#[derive(Clone, Default)]
pub(crate) struct Catalogue {
    pub(crate) tools: Vec<Value>,
    pub(crate) generation: u64,
    pub(crate) active: bool,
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
    ) -> Result<Self, ChannelError> {
        let count = tools.iter().filter_map(name).count();
        let catalogue = Self {
            tools,
            generation: self.generation.wrapping_add(1),
            fixed,
            active: settings
                .tool_search
                .unwrap_or(count > settings.tool_search_threshold),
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
    pub(crate) fn prompt(&self, prompt: &mut Option<String>) {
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
    }
    fn admitted(&self, name: &str, policy: Option<&ToolPolicy>) -> bool {
        self.serves(name) || policy.is_none_or(|p| roomkit_ai::call_admitted(p, name))
    }
    fn visible(&self, policy: Option<&ToolPolicy>) -> Vec<Value> {
        let mut result = if self.active {
            definitions::definitions(self.fixed)
        } else {
            Vec::new()
        };
        let mut seen: HashSet<String> = result.iter().filter_map(name).map(str::to_owned).collect();
        result.extend(
            self.tools
                .iter()
                .filter(|tool| {
                    let Some(n) = name(tool) else {
                        return true;
                    };
                    self.admitted(n, policy)
                        && (!self.active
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
        self.tools
            .iter()
            .find(|t| name(t) == Some(requested))
            .cloned()
    }
    fn reveal(&mut self, names: &[String], response: Option<u64>) -> bool {
        let names: HashSet<_> = names
            .iter()
            .filter(|n| !self.pinned.contains(*n) && !self.serves(n))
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
        lock(&entry.tools).replaced(
            tools,
            &lock(&self.options),
            !self.provider.supports_mid_session_reconfigure(),
        )
    }
    pub(crate) async fn declaration(
        &self,
        session: &VoiceSession,
        catalogue: &Catalogue,
        configured: bool,
    ) -> Result<Option<Vec<Value>>, ChannelError> {
        if !self.provider.supports_tools() || !configured && !catalogue.active {
            return Ok(None);
        }
        let policy = self.session_policy(session).await?;
        Ok(Some(catalogue.visible(policy.as_ref())))
    }
    pub(crate) async fn update_declaration(
        &self,
        entry: &Entry,
        generation: u64,
        response: Option<u64>,
        called: &str,
        matches: Option<&[String]>,
    ) -> Result<(), ChannelError> {
        let _connection = entry.connection.lock().await;
        if !entry.live() {
            return Ok(());
        }
        let policy = self.session_policy(&entry.session).await?;
        let tools = {
            let mut catalogue = lock(&entry.tools);
            if generation != catalogue.generation
                || !catalogue.active
                || !catalogue.admitted(called, policy.as_ref())
            {
                return Ok(());
            }
            let changed = match matches {
                Some(names) => catalogue.reveal(names, response),
                None => catalogue.retain(called),
            };
            if !changed {
                return Ok(());
            }
            catalogue.visible(policy.as_ref())
        };
        let mut ending = entry.ending.subscribe();
        let options = crate::ReconfigureOptions {
            tools: Some(tools),
            ..crate::ReconfigureOptions::default()
        };
        tokio::select! {
            biased;
            _ = ending.wait_for(|end| *end) => Ok(()),
            result = self.provider.reconfigure(Arc::clone(&entry.session), &options) => result,
        }
    }
}
