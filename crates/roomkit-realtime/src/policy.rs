//! Resolve both channel and stage policies for the participant on this connection.
use crate::{channel::Inner, mock::lock};
use roomkit::{ChannelError, voice::VoiceSession};
use roomkit_ai::ToolPolicy;

impl Inner {
    pub(crate) async fn session_policy(
        &self,
        session: &VoiceSession,
    ) -> Result<Option<ToolPolicy>, ChannelError> {
        let agent = self
            .entry(session)
            .and_then(|entry| lock(&entry.agent).clone());
        self.policy_for(session, agent.as_deref()).await
    }

    pub(crate) async fn policy_for(
        &self,
        session: &VoiceSession,
        agent: Option<&roomkit_ai::VoiceAgent>,
    ) -> Result<Option<ToolPolicy>, ChannelError> {
        let channel = lock(&self.options).tool_policy.clone();
        let stage = agent.map(|a| &a.policy);
        let needs_role = channel
            .as_ref()
            .into_iter()
            .chain(stage)
            .any(|p| !p.role_overrides.is_empty());
        let wiring = lock(&self.wiring)
            .clone()
            .filter(|_| self.conference.is_none() && needs_role);
        let role = match wiring {
            Some(wiring) => wiring.voice_participant_role(session).await?,
            None => None,
        };
        let base = channel.as_ref().map(|p| p.resolve(role)).transpose()?;
        let stage = stage.map(|p| p.resolve(role)).transpose()?;
        Ok(match (base, stage) {
            (Some(base), Some(stage)) => Some(base.intersection(&stage)),
            (Some(one), None) | (None, Some(one)) => Some(one.into_owned()),
            (None, None) => None,
        })
    }
}
