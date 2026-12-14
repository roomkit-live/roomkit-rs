//! Handshake ordering, timing and provider configuration (RFC §12.4).
use super::Entry;
use crate::ConnectOptions;
use crate::channel::Inner;
use crate::mock::lock;
use roomkit::ChannelError;
use roomkit::voice::{VoiceSession, VoiceSessionState};
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use tokio::time::Instant;

/// Both sides use the same monotonic epoch for setup measurements.
fn stamp(session: &VoiceSession, name: &str) {
    static EPOCH: OnceLock<Instant> = OnceLock::new();
    let seconds = EPOCH.get_or_init(Instant::now).elapsed().as_secs_f64();
    let mut metadata = lock(&session.metadata);
    let timings = metadata
        .entry("connection_timing")
        .or_insert_with(|| serde_json::json!({}));
    if let Some(timings) = timings.as_object_mut() {
        timings.insert(name.into(), serde_json::json!(seconds));
    }
}

impl Inner {
    fn configuration(
        &self,
        session: &VoiceSession,
        stage: crate::ReconfigureOptions,
    ) -> Result<ConnectOptions, ChannelError> {
        let defaults = lock(&self.options);
        let mut config = ConnectOptions {
            system_prompt: stage
                .system_prompt
                .or_else(|| defaults.system_prompt.clone()),
            voice: stage.voice.or_else(|| defaults.voice.clone()),
            tools: stage.tools.or_else(|| defaults.tools.clone()),
            temperature: defaults.temperature,
            server_vad: self.conference.as_ref().map_or_else(
                || self.provider.full_duplex() || !self.local_vad(),
                |c| c.server_vad,
            ),
            provider_config: self
                .conference
                .as_ref()
                .and_then(|c| c.provider_config.clone()),
            input_sample_rate: defaults.input_sample_rate,
            output_sample_rate: defaults.output_sample_rate,
        };
        let mut meta = lock(&session.metadata);
        meta.insert("connection_timing".into(), serde_json::json!({}));
        for (field, target) in [
            ("system_prompt", &mut config.system_prompt),
            ("voice", &mut config.voice),
        ] {
            if let Some(value) = meta.get(field) {
                *target = serde_json::from_value(value.clone())?;
            }
        }
        if let Some(value) = meta.get("tools") {
            config.tools = serde_json::from_value(value.clone())?;
        }
        if let Some(value) = meta.get("temperature") {
            config.temperature = serde_json::from_value(value.clone())?;
        }
        if let Some(value) = meta.get("provider_config") {
            config.provider_config = serde_json::from_value(value.clone())?;
        }
        meta.insert(
            "system_prompt".into(),
            serde_json::json!(config.system_prompt),
        );
        crate::tools::validate(&self.id, config.tools.as_deref())?;
        Ok(config)
    }

    pub(super) async fn connect(
        &self,
        entry: &Entry,
        connection: crate::SessionConnection,
        admitted: Option<&roomkit::recorder::RoomKey>,
    ) -> Result<(), ChannelError> {
        let _guard = entry.connection.lock().await;
        if *entry.ending.borrow() {
            return Err("voice session ended during connection".into());
        }
        let stage = self.pipeline_settings(entry).await?.unwrap_or_default();
        let mut config = self.configuration(&entry.session, stage)?;
        entry
            .session
            .realtime
            .set(roomkit::voice::RealtimeBinding {
                room: admitted.cloned(),
                conference: self.conference.is_some(),
                server_vad: config.server_vad,
                input_sample_rate: config.input_sample_rate,
                output_sample_rate: config.output_sample_rate,
            })
            .map_err(|_| "realtime session is already bound")?;
        if config.server_vad && self.local_vad() {
            tracing::info!("local VAD observes speech only on a full-duplex provider");
        }
        let tools = config.tools.take();
        let configured = tools.is_some();
        let candidate = self.candidate(entry, tools.unwrap_or_default());
        let policy = self.session_policy(&entry.session).await?;
        config.tools = self.declaration(policy.as_ref(), &candidate.effective, configured);
        if self.provider.supports_tools() {
            config.system_prompt = self
                .server_instructions
                .after(config.system_prompt.as_deref());
            candidate
                .effective
                .prompt(&mut config.system_prompt, policy.as_ref())?;
        }
        lock(&entry.tools).install(candidate.base);
        if let Some(audio) = &self.audio {
            audio.engine.on_session_active(&entry.session)?;
        }
        let provider = async {
            stamp(&entry.session, "provider_connect_started_at");
            self.connect_provider(entry, &config).await?;
            stamp(&entry.session, "provider_ready_at");
            Ok::<(), ChannelError>(())
        };
        let accept = async |handle| {
            self.transport
                .accept_shared(Arc::clone(&entry.session), handle)
                .await?;
            entry
                .flows
                .negotiate(&entry.session, &lock(&self.options))?;
            if let Some(audio) = &self.audio {
                let rate = entry.flows.capture_rate(config.input_sample_rate);
                audio.engine.realtime_capture_rate(&entry.session.id, rate);
            }
            entry.flows.mark_transport_ready();
            stamp(&entry.session, "transport_ready_at");
            Ok::<(), ChannelError>(())
        };
        match connection {
            crate::SessionConnection::Ready(handle) => {
                accept(handle).await?;
                provider.await?;
            }
            crate::SessionConnection::Deferred(handle) => {
                let transport = async { accept(handle.await?).await };
                tokio::try_join!(transport, provider)?;
            }
        }
        let mut sessions = lock(&self.sessions);
        entry.session.set_state(VoiceSessionState::Active)?;
        if let Some(index) = sessions
            .entries
            .iter()
            .position(|item| std::ptr::eq(Arc::as_ptr(item), entry))
        {
            let published = sessions.entries.remove(index);
            sessions.entries.push(published);
        }
        entry.active.store(true, Ordering::Release);
        Ok(())
    }

    async fn connect_provider(
        &self,
        entry: &Entry,
        config: &ConnectOptions,
    ) -> Result<(), ChannelError> {
        let result = self
            .provider
            .connect(Arc::clone(&entry.session), config)
            .await;
        // A lazy conference connection has no caller to receive its error.
        // Preserve a provider's typed error callback when it supplied one.
        if self.conference.is_some()
            && result.is_err()
            && !entry.connection_error_reported.load(Ordering::Acquire)
            && let Some(wiring) = lock(&self.wiring).as_ref()
        {
            wiring.voice_provider_error(
                &entry.session,
                self.provider.name(),
                "ChannelError".into(),
                "Conference model connection failed".into(),
            );
        }
        result
    }

    pub(crate) async fn reconfigure(
        &self,
        entry: &Entry,
        options: &crate::ReconfigureOptions,
    ) -> Result<(), ChannelError> {
        let _guard = entry.connection.lock().await;
        if !entry.live() || entry.session.state() == VoiceSessionState::Ended {
            return Ok(());
        }
        let policy = self.session_policy(&entry.session).await?;
        let mut effective = options.clone();
        let replacement = options
            .tools
            .as_ref()
            .map(|t| self.candidate(entry, t.clone()));
        if let Some(candidate) = &replacement {
            effective.tools = self.declaration(policy.as_ref(), &candidate.effective, true);
        }
        let current = self.session_catalogue(entry);
        let candidate = replacement.as_ref().map_or(&current, |c| &c.effective);
        effective.system_prompt =
            self.session_prompt(entry, candidate, effective.system_prompt, policy.as_ref())?;
        if current.active && !candidate.active && effective.system_prompt.is_none() {
            effective.system_prompt = Some(String::new());
        }
        let mut ending = entry.ending.subscribe();
        tokio::select! {
            biased;
            _ = ending.wait_for(|end| *end) => return Ok(()),
            result = self.provider.reconfigure(Arc::clone(&entry.session), &effective) => result?,
        }
        if entry.live() && entry.session.state() != VoiceSessionState::Ended {
            let mut metadata = lock(&entry.session.metadata);
            if let Some(prompt) = &options.system_prompt {
                metadata.insert("system_prompt".into(), serde_json::json!(prompt));
            }
            if let Some(tools) = &options.tools {
                metadata.insert("tools".into(), serde_json::json!(tools));
                if let Some(candidate) = replacement {
                    lock(&entry.tools).install(candidate.base);
                }
            }
        }
        Ok(())
    }
}
