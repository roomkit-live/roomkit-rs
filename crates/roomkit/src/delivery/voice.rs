//! Select live model sessions and retain their identities through a queued delivery.
use super::{
    outcome::{DeliveryOutcome, DeliveryOutcomeStatus},
    strategy::DeliveryContext,
};
use crate::{
    ConversationStore, ProcessInboundOptions, RoomKitError,
    channel::DynChannel,
    kit::Publishing,
    model::{
        Access, ChannelBinding, ChannelId, DeliveryError, EventType, InboundMessage, RoomStatus,
        TextContent, Visibility,
    },
    turns::TurnWiring,
    voice::{RealtimeModelHost, VoiceSession, VoiceSessionState, WaitIdleOptions},
};
use roomkit_core::rules::{publications, reports};
use std::{sync::Arc, time::Duration};
mod reservation;

/// The channel instance and sessions present when the strategy admitted this delivery.
#[derive(Clone)]
pub(super) struct Pinned {
    channel: Arc<dyn DynChannel>,
    sessions: Vec<Arc<VoiceSession>>,
}

impl Pinned {
    pub(super) fn same(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.channel, &other.channel)
            && self.sessions.len() == other.sessions.len()
            && self
                .sessions
                .iter()
                .zip(&other.sessions)
                .all(|(a, b)| Arc::ptr_eq(a, b))
    }
}

fn active(channel: &dyn DynChannel, room_id: &crate::model::RoomId) -> Vec<Arc<VoiceSession>> {
    channel
        .realtime_model_host()
        .filter(|host| host.realtime_model_plugged())
        .map(|host| {
            host.get_room_sessions(room_id)
                .into_iter()
                .filter(|s| s.state() != VoiceSessionState::Ended)
                .collect()
        })
        .unwrap_or_default()
}

fn denied(status: RoomStatus, binding: &ChannelBinding) -> Option<DeliveryOutcome> {
    if matches!(status, RoomStatus::Closed | RoomStatus::Archived) {
        Some(DeliveryOutcome::blocked("room_closed"))
    } else if matches!(binding.access, Access::WriteOnly | Access::None) {
        Some(DeliveryOutcome::blocked("channel_cannot_read"))
    } else {
        None
    }
}

pub(super) async fn prepare<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
    binding: &ChannelBinding,
    channel: Arc<dyn DynChannel>,
) -> Result<Option<DeliveryOutcome>, RoomKitError> {
    let pinned = ctx.voice.get();
    if ctx.addressed_to.is_some()
        || (pinned.is_none()
            && !channel
                .realtime_model_host()
                .is_some_and(RealtimeModelHost::realtime_model_plugged))
    {
        return Ok(ctx
            .session_id
            .as_ref()
            .map(|_| DeliveryOutcome::blocked("session_requires_realtime")));
    }
    let Some(room) = ctx.kit.store().get_room(&ctx.room_id).await? else {
        return Ok(Some(DeliveryOutcome::unavailable(
            "room_unavailable",
            Vec::new(),
        )));
    };
    if let Some(outcome) = denied(room.status, binding) {
        return Ok(Some(outcome));
    }
    if let Some(pinned) = pinned {
        return Ok((!Arc::ptr_eq(&pinned.channel, &channel)).then(|| {
            DeliveryOutcome::unavailable("voice_channel_replaced", vec![id.to_string()])
        }));
    }
    let mut sessions = active(&*channel, &ctx.room_id);
    if let Some(requested) = &ctx.session_id {
        sessions.retain(|s| &s.id == requested);
    } else if ctx.channel_id.is_some() && sessions.len() > 1 {
        return Ok(Some(DeliveryOutcome::unavailable(
            "ambiguous_voice_session",
            vec![id.to_string()],
        )));
    }
    if sessions.is_empty() {
        return Ok(Some(DeliveryOutcome::unavailable(
            "voice_session_unavailable",
            vec![ctx.session_id.clone().unwrap_or_else(|| id.to_string())],
        )));
    }
    ctx.voice.get_or_init(|| Pinned { channel, sessions });
    Ok(None)
}

pub(super) async fn wait<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
    timeout: Duration,
    buffer: Duration,
) -> Result<(), crate::ChannelError> {
    let Some(channel) = ctx.kit.inner.channel(id) else {
        return Ok(());
    };
    let idle = if let Some(playback) = channel.classic_playback_wait(&ctx.room_id, timeout) {
        playback.await;
        Ok(())
    } else if let Some(host) = channel
        .realtime_model_host()
        .filter(|host| host.realtime_model_plugged())
    {
        let scope = WaitIdleOptions {
            timeout,
            session_ids: ctx
                .voice
                .get()
                .map(|pinned| pinned.sessions.iter().map(|s| s.id.clone()).collect()),
        };
        host.wait_idle(&ctx.room_id, &scope).await
    } else {
        return Ok(());
    };
    if let Err(err) = idle {
        if err.is::<tokio::time::error::Elapsed>() {
            tracing::warn!(room_id = %ctx.room_id, "Voice idle timeout; delivering");
            return Ok(());
        }
        return Err(err);
    }
    if !buffer.is_zero() {
        tokio::time::sleep(buffer).await;
    }
    Ok(())
}

async fn validate<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
    pinned: &Pinned,
    session: &Arc<VoiceSession>,
) -> Result<Result<bool, DeliveryOutcome>, RoomKitError> {
    let binding = ctx.kit.store().get_binding(&ctx.room_id, id).await?;
    let room = ctx.kit.store().get_room(&ctx.room_id).await?;
    let current = ctx.kit.inner.channel(id);
    let (Some(binding), Some(room), Some(_)) = (
        binding,
        room,
        current.filter(|c| Arc::ptr_eq(c, &pinned.channel)),
    ) else {
        let mut out = DeliveryOutcome::unavailable("channel_unavailable", vec![id.to_string()]);
        out.error = Some(DeliveryError::new(
            "channel_unavailable",
            "Channel unavailable",
        ));
        return Ok(Err(out));
    };
    if let Some(out) = denied(room.status, &binding) {
        return Ok(Err(out));
    }
    if !active(&*pinned.channel, &ctx.room_id)
        .iter()
        .any(|s| Arc::ptr_eq(s, session))
    {
        return Ok(Err(problem(
            DeliveryOutcomeStatus::Unavailable,
            "voice_session_replaced",
            "Pinned session changed",
            true,
        )));
    }
    Ok(Ok(binding.muted
        || binding.output_muted
        || !binding.can_write()
        || TurnWiring::voice_delivery_is_hook_injected()))
}

fn problem(
    status: DeliveryOutcomeStatus,
    reason: &str,
    message: &str,
    retryable: bool,
) -> DeliveryOutcome {
    let mut outcome = DeliveryOutcome::new(status);
    outcome.reason = Some(reason.into());
    outcome.error = Some(DeliveryError {
        code: reason.into(),
        message: message.into(),
        retryable,
    });
    outcome
}

/// Injects the pinned sessions once per key, retaining every target's
/// outcome. A report is first recorded in the room, and injected unless its
/// hooks blocked it or made it silent (RFC §22.1, Report delivery).
pub(super) async fn deliver<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
    pinned: &Pinned,
) -> Result<DeliveryOutcome, RoomKitError> {
    if ctx.report.is_some()
        && let Some(recorded) = record_report(ctx, id).await?
    {
        return Ok(recorded);
    }
    let mut rows = Vec::new();
    for session in &pinned.sessions {
        rows.push((
            session.id.clone(),
            reservation::deliver(ctx, id, pinned, session).await?,
        ));
    }
    Ok(aggregate(rows))
}

/// Commits the report a realtime delivery injects to the room, before the
/// injection (RFC §22.1, Report delivery): a `REPORT` the framework writes on
/// `id`, shown to the room's transports alone, the session being the agent
/// told. The outcome that ends the delivery there, a refusal or a silent
/// report's, which is shown and never injected; `None` to inject. A keyed
/// delivery records under its publication key, so a replay records nothing
/// twice and goes on to its sessions' own replay. Python's `_record_report`.
async fn record_report<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
) -> Result<Option<DeliveryOutcome>, RoomKitError> {
    let stored = ctx
        .idempotency_key
        .as_deref()
        .map(publications::publication_key);
    let message = InboundMessage {
        event_type: EventType::Report,
        metadata: ctx.metadata.clone(),
        report: ctx.report.clone(),
        silent: ctx.silent,
        visibility: Visibility::Transport,
        idempotency_key: stored.clone(),
        chain_depth: ctx.chain_depth,
        ..InboundMessage::new(
            id.clone(),
            super::targets::SYSTEM_SENDER_ID,
            TextContent::new(ctx.content.clone()),
        )
    };
    let publishing = Publishing {
        key: stored.filter(|key| publications::is_reserved(key)),
        runtime_record: None,
        own: true,
        report_record: true,
    };
    let options = ProcessInboundOptions {
        room_id: Some(ctx.room_id.clone()),
        ..ProcessInboundOptions::default()
    };
    let result = ctx.kit.run_message(message, options, publishing).await?;
    if result.blocked {
        if result.duplicate {
            return Ok(None);
        }
        let reason = result.reason.unwrap_or_else(|| "report_blocked".to_owned());
        return Ok(Some(DeliveryOutcome::blocked(reason)));
    }
    if result.event.as_ref().is_some_and(reports::is_silent_report) {
        return Ok(Some(DeliveryOutcome::new(DeliveryOutcomeStatus::Sent)));
    }
    Ok(None)
}

fn aggregate(rows: Vec<(String, DeliveryOutcome)>) -> DeliveryOutcome {
    let Some((_, worst)) = rows
        .iter()
        .min_by_key(|(_, out)| std::cmp::Reverse(severity(out.status)))
    else {
        return DeliveryOutcome::new(DeliveryOutcomeStatus::Unavailable);
    };
    let mut answer = worst.clone();
    answer.duplicate = rows.iter().all(|(_, o)| o.duplicate);
    answer.session_ids = rows
        .iter()
        .filter(|(_, o)| o.status == DeliveryOutcomeStatus::Sent)
        .map(|(s, _)| s.clone())
        .collect();
    answer.session_outcomes = rows.into_iter().collect();
    answer
}

fn severity(status: DeliveryOutcomeStatus) -> u8 {
    match status {
        DeliveryOutcomeStatus::Sent | DeliveryOutcomeStatus::Queued => 0,
        DeliveryOutcomeStatus::Blocked => 1,
        DeliveryOutcomeStatus::Unavailable => 2,
        DeliveryOutcomeStatus::Failed => 3,
        DeliveryOutcomeStatus::Unknown => 4,
    }
}

pub(super) use reservation::replay_explicit;

pub(super) fn wait_failed(error: &crate::ChannelError) -> DeliveryOutcome {
    let code = error
        .downcast_ref::<RoomKitError>()
        .map_or_else(|| "RuntimeError".to_owned(), RoomKitError::class_name);
    DeliveryOutcome::failed(
        "strategy_failed",
        DeliveryError::new(code, error.to_string()),
    )
}
