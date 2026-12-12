//! Keep session signals scoped to the bound transport and the kit clock.
use super::{Bound, VoiceChannel, lock};
use crate::{
    ConversationStore, WeakRoomKit,
    model::ChannelType,
    voice::{AudioLevelEvent, VoiceSessionState},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

/// Reserve each digit at receipt, before a transport callback hands work to
/// Tokio. Only context lookup and observer submission need ordering. Hook
/// bodies still run independently, and a dropped report releases the next.
#[derive(Default)]
pub(super) struct Digits {
    last: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
}

impl Digits {
    pub(super) fn report(
        &self,
        hooks: &crate::turns::ChannelTurnHooks,
        event: crate::voice::DtmfDetectedEvent,
    ) -> impl Future<Output = ()> + Send + 'static {
        let hooks = hooks.clone();
        let (done, wait) = tokio::sync::oneshot::channel();
        let previous = lock(&self.last).replace(wait);
        async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            hooks.observe_after_context(&event).await;
            let _ = done.send(());
        }
    }
}

#[derive(Default)]
pub(super) struct Levels {
    input: Mutex<Option<Instant>>,
    output: Mutex<Option<Instant>>,
}

impl Bound {
    pub(super) async fn level<const INPUT: bool>(&self, data: &[u8]) {
        let Some(hooks) = &self.hooks else { return };
        if data.len() < 2 || !hooks.has_turn_hooks::<AudioLevelEvent<INPUT>>() {
            return;
        }
        let now = hooks.parts().0.voice_instant();
        {
            let mut prev = lock(if INPUT {
                &self.levels.input
            } else {
                &self.levels.output
            });
            if prev.is_some_and(|p| now.saturating_duration_since(p) < Duration::from_millis(100)) {
                return;
            }
            *prev = Some(now);
        }
        let (samples, _) = data.as_chunks::<2>();
        let energy: f64 = samples
            .iter()
            .map(|pair| f64::from(i16::from_le_bytes(*pair)).powi(2))
            .sum();
        let mean = energy / f64::from(u32::try_from(samples.len()).unwrap_or(u32::MAX));
        hooks
            .observe_after_context(&AudioLevelEvent::<INPUT> {
                session: Arc::clone(&self.session),
                level_db: (20.0 * (mean.sqrt() / 32768.0).log10()).max(-60.0),
                timestamp: SystemEnvironment.now(),
            })
            .await;
    }

    pub(super) fn announce_end(&self) {
        // Admission may fail or be cancelled before a session is announced.
        // A running notification owns the handoff to the end event.
        {
            let mut state = lock(&self.readiness);
            match *state {
                Readiness::Binding | Readiness::Ending => return,
                Readiness::Starting | Readiness::Announcing => {
                    *state = Readiness::Ending;
                    return;
                }
                Readiness::Listening | Readiness::Announced => *state = Readiness::Ending,
            }
        }
        self.emit_end();
    }

    fn notified(&self, next: Readiness) {
        let mut state = lock(&self.readiness);
        if matches!(*state, Readiness::Ending) {
            drop(state);
            self.emit_end();
        } else {
            *state = next;
        }
    }

    fn emit_end(&self) {
        if let Some(hooks) = &self.hooks
            && let Some((wiring, _, _)) = hooks.wired()
        {
            let wiring = wiring.clone();
            let session = Arc::clone(&self.session);
            hooks.spawn(Box::pin(async move {
                wiring.voice_session_ended(&session).await;
            }));
        }
    }
}

/// Binding and transport readiness can arrive in either order.
#[derive(Default)]
pub(super) enum Readiness {
    #[default]
    Binding,
    Starting,
    Listening,
    Announcing,
    Announced,
    Ending,
}

impl<S: ConversationStore> VoiceChannel<S> {
    pub(super) fn when_ready(
        kit: &WeakRoomKit<S>,
        bound: &Arc<Bound>,
    ) -> Result<(), crate::ChannelError> {
        let (Some(kit), Some(hooks)) = (kit.upgrade(), bound.hooks.as_ref()) else {
            return Err("voice channel closed during admission".into());
        };
        {
            let mut state = lock(&bound.readiness);
            if *bound.stopped.borrow() || bound.session.state() == VoiceSessionState::Ended {
                return Err("voice session closed during admission".into());
            }
            *state = Readiness::Starting;
        }
        let bound = Arc::clone(bound);
        hooks.spawn(Box::pin(async move {
            let session = &bound.session;
            kit.inner
                .wiring()
                .voice_event(
                    "voice_session_started",
                    session,
                    super::super::wiring::session_data(session),
                )
                .await;
            bound.notified(Readiness::Listening);
            if claim_ready(&bound) {
                announce(&kit.inner, &bound).await;
            }
        }));
        Ok(())
    }

    pub(super) fn subscribe_ready(
        &self,
        backend: &Arc<dyn crate::voice::VoiceBackend>,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        let owner = Arc::downgrade(backend);
        let weak = Arc::downgrade(&self.0);
        backend.on_session_ready(Arc::new(move |session| {
            let Some(inner) = weak.upgrade() else { return };
            if session.channel_id != inner.id {
                return;
            }
            let channel = Self(inner);
            let input = channel.bound_input(&session);
            if let Some(input) = &input
                && !input
                    .0
                    .backend
                    .as_ref()
                    .is_some_and(|b| owner.ptr_eq(&Arc::downgrade(b)))
            {
                return;
            }
            *lock(&session.ready_transport) = Some(std::sync::Weak::clone(&owner));
            // Check again after recording the signal to cover a concurrent bind.
            if let Some(input) = channel.bound_input(&session)
                && let Some(kit) = channel.0.kit.get().and_then(WeakRoomKit::upgrade)
                && let Some(hooks) = &input.0.hooks
                && claim_ready(&input.0)
            {
                let hooks = hooks.clone();
                hooks.spawn(Box::pin(async move {
                    announce(&kit.inner, &input.0).await;
                }));
            }
        }))
    }
}

fn claim_ready(bound: &Bound) -> bool {
    let mut state = lock(&bound.readiness);
    if !matches!(*state, Readiness::Listening)
        || *bound.stopped.borrow()
        || bound.session.state() == VoiceSessionState::Ended
    {
        return false;
    }
    if let Some(owner) = &bound.backend
        && !lock(&bound.session.ready_transport)
            .as_ref()
            .is_some_and(|b| b.ptr_eq(&Arc::downgrade(owner)))
    {
        return false;
    }
    *state = Readiness::Announcing;
    true
}

async fn announce<S: ConversationStore>(inner: &Arc<crate::kit::Inner<S>>, bound: &Bound) {
    let session = Arc::clone(&bound.session);
    let wiring = inner.wiring();
    let data = super::super::wiring::session_data(&session);
    wiring
        .voice_event("voice_session_ready", &session, data.clone())
        .await;
    inner
        .observe_voice_start(Arc::clone(&session), ChannelType::VOICE)
        .await;
    wiring.voice_event("session_started", &session, data).await;
    bound.notified(Readiness::Announced);
}
