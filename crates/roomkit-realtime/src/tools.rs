//! Validation shared by constructor, per-session and replacement declarations.
use roomkit::ChannelError;
use roomkit::model::ChannelId;
use serde_json::Value;
use std::collections::HashSet;

impl crate::channel::Inner {
    /// Warn once at construction, after resolving the backend for this provider mode
    /// (RFC §12.4, §12.4.1). Only the voice model can activate channel skills.
    pub(crate) fn warn_unavailable_tools(&self) {
        let (configured, application) = {
            let options = crate::mock::lock(&self.options);
            (
                options.reasoning_backend.is_some(),
                options
                    .tools
                    .as_ref()
                    .is_some_and(|tools| !tools.is_empty()),
            )
        };
        let channel = &self.id;
        let provider = self.provider.name();
        if configured && self.backend.is_none() {
            tracing::warn!(
                %channel, provider,
                "provider cannot delegate to the configured reasoning backend"
            );
        }
        if self.provider.supports_tools() {
            return;
        }
        let warn = |kind: &str| {
            tracing::warn!(
                %channel, provider, kind,
                "provider cannot call tools and no backend serves this category"
            );
        };
        if self.backend.is_none() {
            if application {
                warn("application");
            }
            if self
                .human
                .as_ref()
                .is_some_and(|h| !h.definitions.is_empty())
            {
                warn("human-input");
            }
        }
        if self.skills.is_some() {
            warn("skill");
        }
    }
}

/// Default settings updated by `RealtimeVoiceChannel.configure` for future sessions.
#[derive(Clone, Debug, Default)]
pub struct ConfigureOptions {
    /// Replacement system instructions.
    pub system_prompt: Option<String>,
    /// Replacement voice.
    pub voice: Option<String>,
    /// Replacement tool declarations. An empty list clears them.
    pub tools: Option<Vec<Value>>,
}

impl crate::RealtimeVoiceChannel {
    /// Update defaults for sessions opened after this call.
    ///
    /// # Errors
    /// Returns an error for duplicate or unsupported tool names before changing any setting.
    pub fn configure(&self, options: ConfigureOptions) -> Result<(), ChannelError> {
        validate_defaults(&self.0.id, options.tools.as_deref())?;
        let pipeline = crate::mock::lock(&self.0.pipeline);
        if let Some(name) =
            names(options.tools.as_deref()).find(|n| pipeline.as_ref().is_some_and(|p| p.serves(n)))
        {
            return Err(format!(
                "Tool '{name}' is already served by the conversation pipeline on channel '{}'",
                self.0.id
            )
            .into());
        }
        for name in names(options.tools.as_deref()) {
            if let Some(clash) = self.0.strategy_clash(name) {
                return Err(self.0.collision(name, &clash).into());
            }
        }
        let mut defaults = crate::mock::lock(&self.0.options);
        validate_backend_names(
            &self.0.id,
            options.tools.as_deref(),
            self.0.backend.as_deref(),
        )?;
        validate_host_names(
            &self.0.id,
            options.tools.as_deref(),
            defaults.tool_search,
            !self.0.provider.supports_mid_session_reconfigure(),
            self.0.skills.is_some(),
            self.0.human.as_ref(),
        )?;
        if let Some(prompt) = options.system_prompt {
            defaults.system_prompt = Some(prompt);
        }
        if let Some(voice) = options.voice {
            defaults.voice = Some(voice);
        }
        if let Some(tools) = options.tools {
            defaults.tools = Some(tools);
        }
        Ok(())
    }

    /// The application handler for this channel's tool calls.
    pub fn tool_handler(&self) -> Option<roomkit_ai::ToolHandler> {
        crate::mock::lock(&self.0.options).tool_handler.clone()
    }

    /// Replace or remove the application handler.
    pub fn set_tool_handler(&self, handler: Option<roomkit_ai::ToolHandler>) {
        crate::mock::lock(&self.0.options).tool_handler = handler;
    }
}

pub(crate) fn names(tools: Option<&[Value]>) -> impl Iterator<Item = &str> {
    tools
        .into_iter()
        .flatten()
        .filter_map(|tool| tool.get("name")?.as_str())
}

pub(crate) fn validate(channel: &ChannelId, tools: Option<&[Value]>) -> Result<(), ChannelError> {
    for name in names(tools) {
        if !roomkit_ai::some_vendor_accepts_tool_name(name) {
            return Err(format!(
                "Tool {name:?} given to channel {channel} is accepted by no provider (RFC §6.7)"
            )
            .into());
        }
    }
    Ok(())
}

pub(crate) fn validate_defaults(
    channel: &ChannelId,
    tools: Option<&[Value]>,
) -> Result<(), ChannelError> {
    validate(channel, tools)?;
    let mut seen = HashSet::new();
    for name in names(tools) {
        if !seen.insert(name) {
            return Err(
                format!("Tool {name:?} is given twice to channel {channel} (RFC §21.1)").into(),
            );
        }
    }
    Ok(())
}

pub(crate) fn validate_host_names(
    channel: &ChannelId,
    tools: Option<&[Value]>,
    search: Option<bool>,
    fixed: bool,
    skills: bool,
    human: Option<&crate::human::HumanTools>,
) -> Result<(), ChannelError> {
    let search = search != Some(false);
    for name in names(tools) {
        if search && fixed && name == "call_tool" {
            return Err("call_tool is reserved by fixed-declaration Tool Search".into());
        }
        if crate::search::reserved(name, search, fixed, skills)
            || human.is_some_and(|h| h.declares(name))
        {
            let hint = if matches!(name, "find_tools" | "list_tools") {
                " or pass tool_search=False"
            } else {
                ""
            };
            return Err(format!("Tool '{name}' is a tool channel '{channel}' serves itself: rename it{hint} (RFC §21.1)").into());
        }
    }
    Ok(())
}

pub(crate) fn validate_backend_names(
    channel: &ChannelId,
    tools: Option<&[Value]>,
    backend: Option<&dyn crate::ReasoningBackend>,
) -> Result<(), ChannelError> {
    if let Some(backend) = backend {
        let served = backend.served_names();
        if let Some(name) = names(tools).find(|n| served.contains(*n)) {
            return Err(format!("Tool '{name}' on channel '{channel}' is served by its reasoning backend itself (RFC §12.4.1); give the tool another name").into());
        }
    }
    Ok(())
}
pub(crate) fn validate_bounds(
    options: &crate::RealtimeVoiceChannelOptions,
) -> Result<(), ChannelError> {
    if options.reasoning_timeout_s.is_zero() {
        return Err("reasoning_timeout_s must be positive".into());
    }
    if options.tool_search_threshold == 0 {
        return Err("tool_search_threshold must be a positive integer".into());
    }
    if options.tool_result_max_length == 0 {
        return Err("tool_result_max_length must be a positive integer".into());
    }
    if let Some(ending) = &options.session_ending {
        ending.validate()?;
    }
    let bounds = std::iter::once(("tool_timeout_seconds", options.tool_timeout_seconds)).chain(
        options
            .tool_timeouts
            .iter()
            .flatten()
            .map(|(name, duration)| (name.as_str(), *duration)),
    );
    for (name, bound) in bounds {
        if bound.is_some_and(|time| time.is_zero()) {
            return Err(
                format!("tool timeout for '{name}' must be positive or None, got 0.0").into(),
            );
        }
    }
    Ok(())
}
