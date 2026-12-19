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
pub(super) struct Pending(watch::Sender<usize>);

impl Pending {
    pub(super) fn begin(bound: &Bound) -> Self {
        let cuts = &bound.session.playback.pending_cuts;
        cuts.send_modify(|n| *n += 1);
        Self(cuts.clone())
    }
}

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
    let hooks =
        kit.inner
            .wiring()
            .channel_hooks(&bound.room_id, s.routing_channel(), &bound.channel_type);
    let pending = Pending::begin(bound);
    let bound = Arc::clone(bound);
    let work = hooks.clone();
    // Without an observing hook there is no suspension before the cut. Claim the
    // transport write now so that a concurrent drain cannot hide the interruption.
    let observe = work.has_turn_hooks::<BargeInEvent>();
    let immediate = (!observe).then(|| stop(&bound, id, &cut, position));
    let backend = backend.cloned();
    let runtime = cut.runtime();
    let _entered = runtime.enter();
    hooks.spawn(Box::pin(async move {
        let result = if let Some(result) = immediate {
            result
        } else {
            work.observe_and_wait(&event).await;
            let position = backend
                .as_ref()
                .and_then(|b| b.rendered_audio(&bound.session));
            stop(&bound, id, &cut, position)
        };
        if let Some(snapshot) = result {
            finish(&kit, &bound, cut, event, pending, snapshot).await;
        }
    }));
}

pub(super) struct Replacement {
    room: crate::model::RoomId,
    kind: ChannelType,
    event: TtsCancelledEvent,
    note: Option<crate::model::RoomEvent>,
}

pub(super) fn replacement(bound: &Bound, backend: &dyn VoiceBackend) -> Replacement {
    let position = backend.rendered_audio(&bound.session);
    let mut playing = lock(&bound.playing);
    let heard = playing.freeze(position);
    let note = if bound.playback_history.keep_partial {
        playing.interruption_note(&bound.session, &bound.channel_type, heard)
    } else {
        None
    };
    let event = TtsCancelledEvent::new(
        Arc::clone(&bound.session),
        "new_tts".into(),
        playing.words.clone(),
        u64::try_from(heard.as_millis()).unwrap_or(u64::MAX),
    );
    Replacement {
        room: bound.room_id.clone(),
        event,
        note,
        kind: bound.channel_type.clone(),
    }
}

pub(super) async fn report_replacement<S: ConversationStore>(
    kit: Option<&WeakRoomKit<S>>,
    replaced: Option<Replacement>,
) -> Result<(), crate::ChannelError> {
    if let Some(Replacement {
        event,
        note,
        kind,
        room,
    }) = replaced
        && let Some(kit) = kit.and_then(WeakRoomKit::upgrade)
    {
        let session = &event.session;
        if let Some(note) = note {
            kit.commit_event(&room, note, CommitEventOptions::default())
                .await?;
        }
        let hooks = kit
            .inner
            .wiring()
            .channel_hooks(&room, session.routing_channel(), &kind);
        hooks.observe_after_context(&event).await;
    }
    Ok(())
}

struct Snapshot {
    heard: std::time::Duration,
    words: String,
    note: Option<crate::model::RoomEvent>,
}

fn stop(
    bound: &Bound,
    id: u64,
    cut: &CallerCut,
    position: Option<std::time::Duration>,
) -> Option<Snapshot> {
    let mut playing = lock(&bound.playing);
    playing.timing(id, position)?;
    if !cut.stop() {
        return None;
    }
    let heard = playing.freeze(position);
    Some(Snapshot {
        heard,
        words: playing.words.clone(),
        note: if bound.playback_history.keep_partial {
            playing.interruption_note(&bound.session, &bound.channel_type, heard)
        } else {
            None
        },
    })
}

async fn finish<S: ConversationStore>(
    kit: &RoomKit<S>,
    bound: &Bound,
    cut: CallerCut,
    event: BargeInEvent,
    pending: Pending,
    snapshot: Snapshot,
) {
    let session = &bound.session;
    let room = bound.room_id.clone();
    let Snapshot { heard, words, note } = snapshot;
    cut.drained().await;
    if let Some(note) = note
        && let Err(error) = kit
            .commit_event(&room, note, CommitEventOptions::default())
            .await
    {
        tracing::warn!(session = %session.id, %error, "could not record interrupted speech");
    }
    drop(pending);
    let hooks =
        kit.inner
            .wiring()
            .channel_hooks(&room, session.routing_channel(), &bound.channel_type);
    let cancelled = TtsCancelledEvent::new(
        event.session,
        "barge_in".into(),
        words,
        u64::try_from(heard.as_millis()).unwrap_or(u64::MAX),
    );
    hooks.observe_after_context(&cancelled).await;
}

/// Reason reported to observers when explicitly stopping an utterance.
#[derive(Clone, Debug)]
pub struct InterruptOptions {
    /// The reason recorded with the cancelled playback.
    pub reason: String,
}
impl Default for InterruptOptions {
    fn default() -> Self {
        Self {
            reason: "explicit".into(),
        }
    }
}

/// Reason reported when interrupting all conversations in one room.
#[derive(Clone, Debug)]
pub struct InterruptAllOptions {
    /// The reason recorded for each cancelled playback.
    pub reason: String,
}
impl Default for InterruptAllOptions {
    fn default() -> Self {
        Self {
            reason: "task_delivery".into(),
        }
    }
}
impl<S: ConversationStore> super::VoiceChannel<S> {
    /// Stop the utterance playing on this session, if any.
    pub async fn interrupt(
        &self,
        session: &crate::voice::VoiceSession,
        options: InterruptOptions,
    ) -> bool {
        let bound = lock(&self.0.state)
            .sessions
            .get(&session.id)
            .filter(|b| std::ptr::eq(b.session.as_ref(), session))
            .cloned();
        let Some(bound) = bound else {
            return false;
        };
        let Some(id) = session.playback.id() else {
            return false;
        };
        let Some(cut) = session.playback.claim_cut(id) else {
            return false;
        };
        let position = bound
            .backend
            .as_ref()
            .and_then(|b| b.rendered_audio(session));
        let Some(snapshot) = stop(&bound, id, &cut, position) else {
            return false;
        };
        cut.drained().await;
        let event = TtsCancelledEvent::new(
            Arc::clone(&bound.session),
            options.reason,
            snapshot.words,
            u64::try_from(snapshot.heard.as_millis()).unwrap_or(u64::MAX),
        );
        let report = Replacement {
            room: bound.room_id.clone(),
            kind: bound.channel_type.clone(),
            event,
            note: snapshot.note,
        };
        if let Err(error) = report_replacement(self.0.kit.get(), Some(report)).await {
            tracing::warn!(%error,"failed to record explicit interruption");
        }
        true
    }
    /// Stop all current utterances in this room and count playback interruptions.
    pub async fn interrupt_all(
        &self,
        room_id: &crate::model::RoomId,
        options: InterruptAllOptions,
    ) -> usize {
        let sessions = self.sessions(room_id);
        let cuts = sessions.iter().map(|b| {
            self.interrupt(
                &b.session,
                InterruptOptions {
                    reason: options.reason.clone(),
                },
            )
        });
        futures_util::future::join_all(cuts)
            .await
            .into_iter()
            .filter(|cut| *cut)
            .count()
    }
}
