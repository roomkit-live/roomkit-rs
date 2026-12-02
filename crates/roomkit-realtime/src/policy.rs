//! Resolve the policy of a session against the participant currently stored in its room.
use crate::{channel::Inner, mock::lock};
use roomkit::{ChannelError, voice::VoiceSession};
use roomkit_ai::ToolPolicy;

impl Inner {
    pub(crate) async fn session_policy(
        &self,
        session: &VoiceSession,
    ) -> Result<Option<ToolPolicy>, ChannelError> {
        let Some(policy) = lock(&self.options).tool_policy.clone() else {
            return Ok(None);
        };
        if policy.role_overrides.is_empty() {
            return Ok(Some(policy));
        }
        let wiring = lock(&self.wiring).clone();
        let role = match wiring {
            Some(wiring) => wiring.voice_participant_role(session).await?,
            None => None,
        };
        if role.is_none() {
            return Ok(Some(policy));
        }
        Ok(Some(policy.resolve(role)?.into_owned()))
    }
}
