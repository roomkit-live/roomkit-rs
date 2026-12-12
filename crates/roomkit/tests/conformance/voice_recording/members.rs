//! Session identities retained for observations, with a fresh input on every bind.
use super::*;

#[derive(Clone)]
pub(super) struct Active {
    pub(super) session: Arc<VoiceSession>,
    pub(super) input: VoiceChannelSession,
    resets_at_bind: usize,
    stops_at_bind: usize,
}

pub(super) struct Member {
    pub(super) transport: Arc<Transport>,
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
    pub(super) async fn bind(
        &self,
        run: &Run,
        participant: String,
        spec: &Value,
    ) -> Result<(), ChannelError> {
        if lock(&self.sessions)
            .get(&participant)
            .is_some_and(|m| m.active.is_some())
        {
            return Err("participant already has a bound session".into());
        }
        let mut options = roomkit::voice::JoinOptions::default();
        let transport = if spec["push"].as_bool() == Some(true) {
            let (backend, session) = lock(&self.pushed)
                .get(&participant)
                .cloned()
                .ok_or("missing incoming session")?;
            options.session = Some(session);
            backend
        } else {
            let backend = self.transport_for(spec)?;
            if let Some(id) = optional(spec, "session_id")? {
                lock(&backend.ids).insert(participant.clone(), id);
            }
            if spec.get("backend").is_some() {
                options.backend = Some(Arc::<Transport>::clone(&backend));
            }
            options.participant_id = Some(ParticipantId::new(participant.clone())?);
            backend
        };
        let room = optional(spec, "room_id")?.unwrap_or_else(|| self.binding.room_id.clone());
        let session = run
            .kit()
            .join(&room, &self.binding.channel_id, options)
            .await?;
        lock(&self.pushed).remove(&participant);
        let id = session.id.clone();
        let input = self
            .channel
            .bound_input(&session)
            .ok_or("missing voice input")?;
        let mut members = lock(&self.sessions);
        lock(&self.history)
            .entry(participant.clone())
            .or_default()
            .push(Arc::clone(&session));
        let active = Active {
            session,
            input,
            resets_at_bind: self.vad_resets.as_ref().map_or(0, |r| count(r, &id)),
            stops_at_bind: self.stopped.as_ref().map_or(0, |rx| count(rx, &id)),
        };
        members.insert(
            participant,
            Member {
                transport,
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

    pub(super) async fn leave(&self, run: &Run, who: &str) -> Result<(), ChannelError> {
        let active = lock(&self.sessions)
            .get_mut(who)
            .and_then(|m| m.active.take())
            .ok_or("participant has no bound session")?;
        run.kit().leave(&active.session).await?;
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
            // Both the last member and the session history retain the ended handle.
            while retired.strong_count() > 2 {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await?;
        Ok(())
    }
}
