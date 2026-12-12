//! Session identities retained for observations, with a fresh input on every bind.
use super::*;
use roomkit::voice::VoiceSessionState;

#[derive(Clone)]
pub(super) struct Active {
    pub(super) session: Arc<VoiceSession>,
    pub(super) input: VoiceChannelSession,
    resets_at_bind: usize,
    stops_at_bind: usize,
}

pub(super) struct Member {
    pub(super) id: String,
    pub(super) active: Option<Active>,
    pub(super) session: Arc<VoiceSession>,
}

fn count(rx: &watch::Receiver<HashMap<String, usize>>, stream: &str) -> usize {
    rx.borrow().get(stream).copied().unwrap_or_default()
}

async fn next_count(
    rx: &watch::Receiver<HashMap<String, usize>>,
    stream: &str,
    before: usize,
) -> Result<(), ChannelError> {
    let mut rx = rx.clone();
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        rx.wait_for(|counts| counts.get(stream).copied().unwrap_or_default() > before),
    )
    .await??;
    Ok(())
}

impl Fixture {
    pub(super) fn bind(&self, participant: String, id: String) -> Result<(), ChannelError> {
        let mut members = lock(&self.sessions);
        if members
            .get(&participant)
            .is_some_and(|m| m.active.is_some())
        {
            return Err("participant already has a bound session".into());
        }
        let session = Arc::new(VoiceSession::new(
            id.clone(),
            self.binding.room_id.clone(),
            ParticipantId::new(participant.clone())?,
            self.binding.channel_id.clone(),
            VoiceSessionOptions {
                state: VoiceSessionState::Active,
                ..Default::default()
            },
        ));
        let input = self.channel.bind_session(
            Arc::clone(&session),
            &self.binding.room_id,
            self.binding.clone(),
        )?;
        lock(&self.transport.played.sessions).insert(id.clone(), Arc::downgrade(&session));
        let active = Active {
            session,
            input,
            resets_at_bind: self.vad_resets.as_ref().map_or(0, |r| count(r, &id)),
            stops_at_bind: self.stopped.as_ref().map_or(0, |rx| count(rx, &id)),
        };
        members.insert(
            participant,
            Member {
                id,
                session: Arc::clone(&active.session),
                active: Some(active),
            },
        );
        Ok(())
    }

    pub(super) fn active(&self, who: &str) -> Result<Active, ChannelError> {
        lock(&self.sessions)
            .get(who)
            .and_then(|m| m.active.clone())
            .ok_or_else(|| "participant has no bound session".into())
    }

    pub(super) async fn leave(&self, who: &str) -> Result<(), ChannelError> {
        let active = lock(&self.sessions)
            .get_mut(who)
            .and_then(|m| m.active.take())
            .ok_or("participant has no bound session")?;
        active.session.set_state(VoiceSessionState::Ended)?;
        self.channel.unbind_session(&active.session);
        let id = &active.session.id;
        if let Some(resets) = &self.vad_resets {
            next_count(resets, id, active.resets_at_bind).await?;
        }
        if let Some(stopped) = &self.stopped {
            next_count(stopped, id, active.stops_at_bind).await?;
        }
        active.input.wait().await?;
        // The blocking release may still own the SDK binding after the last reset.
        // Keep the ended handle for calls after leave. Wait for the worker's
        // reference to go away before allowing reuse of the same session id.
        let retired = Arc::downgrade(&active.session);
        drop(active);
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            while retired.strong_count() > 1 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await?;
        Ok(())
    }
}
