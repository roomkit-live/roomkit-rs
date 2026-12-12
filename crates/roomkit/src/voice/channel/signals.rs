//! Keep session signals scoped to the bound transport and the kit clock.
use super::{Bound, VoiceChannel, lock};
use crate::{
    ConversationStore, WeakRoomKit,
    model::ChannelType,
    voice::{AudioLevelEvent, VoiceSession, VoiceSessionState},
};
use roomkit_core::ops::{Environment, SystemEnvironment};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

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

impl<S: ConversationStore> VoiceChannel<S> {
    pub(super) fn when_ready(kit: &WeakRoomKit<S>, bound: &Bound) {
        let Some(kit) = kit.upgrade() else {
            return;
        };
        let Some(hooks) = &bound.hooks else {
            return;
        };
        let inner = Arc::clone(&kit.inner);
        let session = Arc::clone(&bound.session);
        let mut stopped = bound.stopped.subscribe();
        let mut ready = session.readiness.subscribe();
        let initial = *ready.borrow_and_update();
        hooks.spawn(Box::pin(async move{
            let wiring=inner.wiring();
            wiring.voice_event("voice_session_started",&session,super::super::wiring::session_data(&session)).await;
            if initial==VoiceSessionState::Active{
                announce(&inner,session).await;
            } else if initial!=VoiceSessionState::Ended{
                // Waiting for a remote transport must not hold the kit's idle barrier.
                let weak=Arc::downgrade(&inner);
                tokio::spawn(async move{
                    tokio::select!{
                        biased;
                        _=stopped.wait_for(|done|*done)=>{},
                        result=ready.wait_for(|state|matches!(state,VoiceSessionState::Active|VoiceSessionState::Ended))=>{
                            let active=result.is_ok_and(|s|*s==VoiceSessionState::Active);
                            if active && let Some(inner)=weak.upgrade(){
                                let hooks=inner.wiring().channel_hooks(&session.room_id,&session.channel_id,&ChannelType::VOICE);
                                hooks.spawn(Box::pin(async move{ announce(&inner,session).await; }));
                            }
                        }
                    }
                });
            }
        }));
    }
}

async fn announce<S: ConversationStore>(
    inner: &Arc<crate::kit::Inner<S>>,
    session: Arc<VoiceSession>,
) {
    let wiring = inner.wiring();
    let data = super::super::wiring::session_data(&session);
    wiring
        .voice_event("voice_session_ready", &session, data.clone())
        .await;
    inner
        .observe_voice_start(Arc::clone(&session), ChannelType::VOICE)
        .await;
    wiring.voice_event("session_started", &session, data).await;
}
