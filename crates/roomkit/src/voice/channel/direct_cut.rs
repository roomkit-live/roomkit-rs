//! Tie an interruption to the speaker write that the caller overlapped.
use super::{Bound, idle::CallerCut, lock};
use crate::{
    CommitEventOptions, ConversationStore, RoomKit, WeakRoomKit,
    model::ChannelType,
    voice::{BargeInEvent, TtsCancelledEvent, VoiceBackend},
};
use std::sync::Arc;
use tokio::sync::watch;

/// New caller turns wait until the interrupted words have reached history.
struct Pending(watch::Sender<usize>);
impl Drop for Pending {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

pub(super) fn claim<S: ConversationStore>(
    weak: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    backend: Option<&Arc<dyn VoiceBackend>>,
    id: u64,
) -> bool {
    if !bound.session.playback.is_direct(id) {
        return bound.session.playback.cut_claimed(id);
    }
    request(weak, bound, backend, id);
    true
}

pub(super) fn request<S: ConversationStore>(
    weak: &WeakRoomKit<S>,
    bound: &Arc<Bound>,
    backend: Option<&Arc<dyn VoiceBackend>>,
    id: u64,
) {
    if bound.protects_reply(id) {
        return;
    }
    let position = backend.and_then(|b| b.rendered_audio(&bound.session));
    let event = {
        let playback = lock(&bound.playing);
        let Some((heard, _)) = playback.timing(id, position) else {
            return;
        };
        if heard < bound.played_threshold {
            return;
        }
        BargeInEvent::new(
            Arc::clone(&bound.session),
            playback.words.clone(),
            u64::try_from(heard.as_millis()).unwrap_or(u64::MAX),
        )
    };
    let (Some(kit), Some(cut)) = (weak.upgrade(), bound.session.playback.claim_cut(id)) else {
        return;
    };
    let s = &bound.session;
    let hooks = kit
        .inner
        .wiring()
        .channel_hooks(&s.room_id, &s.channel_id, &ChannelType::VOICE);
    bound.session.playback.pending_cuts.send_modify(|n| *n += 1);
    let pending = Pending(bound.session.playback.pending_cuts.clone());
    let bound = Arc::clone(bound);
    let work = hooks.clone();
    let backend = backend.cloned();
    let runtime = cut.runtime();
    let _entered = runtime.enter();
    hooks.spawn(Box::pin(async move {
        if work.has_turn_hooks::<BargeInEvent>() {
            work.observe_and_wait(&event).await;
        }
        let position = backend
            .as_ref()
            .and_then(|b| b.rendered_audio(&bound.session));
        finish(&kit, &bound, id, cut, event, pending, position).await;
    }));
}

async fn finish<S: ConversationStore>(
    kit: &RoomKit<S>,
    bound: &Bound,
    id: u64,
    cut: CallerCut,
    event: BargeInEvent,
    pending: Pending,
    position: Option<std::time::Duration>,
) {
    let session = &bound.session;
    let (heard, words, note) = {
        let playing = lock(&bound.playing);
        let Some((heard, _)) = playing.timing(id, position) else {
            return;
        };
        if !cut.stop() {
            return;
        }
        (
            heard,
            playing.words.clone(),
            playing.interruption_note(session, heard),
        )
    };
    cut.drained().await;
    if let Some(note) = note
        && let Err(error) = kit
            .commit_event(&session.room_id, note, CommitEventOptions::default())
            .await
    {
        tracing::warn!(session = %session.id, %error, "could not record interrupted speech");
    }
    drop(pending);
    let hooks = kit.inner.wiring().channel_hooks(
        &session.room_id,
        &session.channel_id,
        &ChannelType::VOICE,
    );
    let cancelled = TtsCancelledEvent::new(
        event.session,
        "barge_in".into(),
        words,
        u64::try_from(heard.as_millis()).unwrap_or(u64::MAX),
    );
    hooks.observe_after_context(&cancelled).await;
}
