//! Notify the room when its model delegates work to hosted or integrator reasoning.
mod ledger;
mod relay;
use super::{Entry, Inner, Signal, lock};
use crate::{DelegationTarget, RealtimeDelegationEvent};
pub(crate) use ledger::Ledger;
use roomkit::{model::ChannelType, turns::TurnWiring, voice::VoiceSessionState};
use std::sync::{Arc, atomic::Ordering};

impl Inner {
    pub(super) fn subscribe_delegations(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        self.provider
            .on_delegation(Arc::new(move |session, id, target| {
                let received = weak.upgrade().and_then(|inner| {
                    if session.state() == VoiceSessionState::Ended {
                        return None;
                    }
                    let entry = inner.entry(&session)?;
                    let depth = entry
                        .flows
                        .heard_depth
                        .load(Ordering::Acquire)
                        .saturating_add(1);
                    Some((inner, entry, Signal::Delegation { id, target, depth }))
                });
                Box::pin(async move {
                    if let Some((inner, entry, signal)) = received {
                        inner.receive_signal(&entry, signal).await?;
                    }
                    Ok(())
                })
            }));
    }

    pub(super) async fn observe_delegation(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        id: String,
        target: DelegationTarget,
        depth: u32,
    ) {
        if entry.session.state() == VoiceSessionState::Ended {
            return;
        }
        if target == DelegationTarget::Integrator {
            self.start_delegation(entry, id.clone(), depth);
        }
        let Some(wiring) = lock(&self.wiring).clone() else {
            return;
        };
        let hooks = wiring.channel_hooks(
            &entry.session.room_id,
            &self.id,
            &if self.conference.is_some() {
                ChannelType::CONFERENCE
            } else {
                ChannelType::REALTIME_VOICE
            },
        );
        let event = RealtimeDelegationEvent::new(Arc::clone(&entry.session), id, target);
        // Observers inherit the depth at receipt and run outside the provider's receive loop.
        TurnWiring::within_voice_transcript(depth, async {
            hooks.observe(&event, || {});
        })
        .await;
    }
}
