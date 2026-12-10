//! Reserve keyed submissions before I/O. Only a proven non-send may be retried.
use super::{Pinned, active, aggregate, problem, validate};
use crate::{
    ConversationStore, RoomKitError, StoreError, VoiceDeliveryRecord,
    delivery::{
        outcome::{DeliveryOutcome, DeliveryOutcomeStatus as Status},
        strategy::DeliveryContext,
        voice_record::hash,
    },
    locks::HeldLock,
    model::{ChannelId, RoomId},
    voice::{
        EVENT_INTENT, InjectionStatus, SessionInjectTextOptions, VoiceInjectionResult, VoiceSession,
    },
};
use roomkit_core::rules::transcript::{mark_report, without_mark_copies};
use std::sync::Arc;
mod attempt;
use attempt::Attempt;

fn record<S>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
    session_id: &str,
    key: &str,
) -> VoiceDeliveryRecord {
    VoiceDeliveryRecord::new(
        ctx.room_id.clone(),
        id.clone(),
        session_id,
        key,
        hash(&ctx.content),
    )
}
fn unknown(reason: &str) -> DeliveryOutcome {
    problem(Status::Unknown, reason, reason, false)
}
fn store_error(err: &StoreError, reason: &str) -> DeliveryOutcome {
    if matches!(err, StoreError::VoiceDeliveryUnsupported) {
        return DeliveryOutcome::blocked("voice_idempotency_unsupported");
    }
    problem(Status::Failed, reason, &err.to_string(), true)
}

fn replay(stored: &VoiceDeliveryRecord, expected: &VoiceDeliveryRecord) -> Option<DeliveryOutcome> {
    if stored.content_hash != expected.content_hash {
        return Some(DeliveryOutcome::blocked("voice_idempotency_conflict"));
    }
    if stored.retryable() {
        return None;
    }
    let mut out = stored
        .outcome
        .clone()
        .unwrap_or_else(|| unknown("voice_delivery_unresolved"));
    out.duplicate = true;
    Some(out)
}
fn lock_key(request: &VoiceDeliveryRecord) -> Result<RoomId, RoomKitError> {
    Ok(RoomId::new(format!(
        "voice-delivery:{}",
        hash(&format!("{}:{}", request.room_id, request.key_hash()))
    ))?)
}
pub(in crate::delivery) async fn replay_explicit<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
) -> Result<Option<DeliveryOutcome>, RoomKitError> {
    let (Some(id), Some(session), Some(key)) =
        (&ctx.channel_id, &ctx.session_id, &ctx.idempotency_key)
    else {
        return Ok(None);
    };
    let request = record(ctx, id, session, key);
    let lease = ctx.kit.inner.locks.lock(&lock_key(&request)?).await?;
    let outcome = match ctx
        .kit
        .store()
        .get_voice_delivery(&ctx.room_id, &request.key_hash())
        .await
    {
        Ok(Some(stored)) => {
            replay(&stored, &request).map(|out| aggregate(vec![(session.clone(), out)]))
        }
        Ok(None) => None,
        Err(err) => Some(store_error(&err, "voice_reservation_read_failed")),
    };
    lease.release().await?;
    Ok(outcome)
}

pub(super) async fn deliver<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
    pinned: &Pinned,
    session: &Arc<VoiceSession>,
) -> Result<DeliveryOutcome, RoomKitError> {
    let Some(key) = ctx.idempotency_key.as_ref() else {
        return Ok(submit(ctx, id, pinned, session, &mut false).await);
    };
    let request = record(ctx, id, &session.id, key);
    let slot = lock_key(&request)?;
    let lease = ctx.kit.inner.locks.lock(&slot).await?;
    if let Some(refusal) = reserve(ctx, id, pinned, session, &request).await {
        lease.release().await?;
        return Ok(refusal);
    }
    let mut attempt = Attempt::new(ctx.kit.clone(), lease, request);
    let submission = submit(ctx, id, pinned, session, &mut attempt.started);
    let outcome =
        crate::host_locks::with_borrowed_lock(&ctx.kit.lock_manager(), &slot, submission).await;
    attempt.finish(outcome).await
}

async fn reserve<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
    pinned: &Pinned,
    session: &Arc<VoiceSession>,
    request: &VoiceDeliveryRecord,
) -> Option<DeliveryOutcome> {
    let store = ctx.kit.store();
    match store
        .get_voice_delivery(&ctx.room_id, &request.key_hash())
        .await
    {
        Ok(Some(stored)) => {
            if let Some(out) = replay(&stored, request) {
                return Some(out);
            }
        }
        Ok(None) => {}
        Err(err) => return Some(store_error(&err, "voice_reservation_failed")),
    }
    match validate(ctx, id, pinned, session).await {
        Ok(Ok(_)) => {}
        Ok(Err(out)) => return Some(out),
        Err(err) => {
            return Some(problem(
                Status::Failed,
                "voice_reservation_failed",
                &err.to_string(),
                true,
            ));
        }
    }
    match store.claim_voice_delivery(request.clone()).await {
        Ok(owner) if owner.attempt_id != request.attempt_id => {
            return Some(
                replay(&owner, request).unwrap_or_else(|| unknown("voice_reservation_contended")),
            );
        }
        Ok(_) => {}
        Err(err) => return Some(store_error(&err, "voice_reservation_failed")),
    }
    None
}

async fn submit<S: ConversationStore>(
    ctx: &DeliveryContext<S>,
    id: &ChannelId,
    pinned: &Pinned,
    session: &Arc<VoiceSession>,
    started: &mut bool,
) -> DeliveryOutcome {
    let silent = match validate(ctx, id, pinned, session).await {
        Ok(Ok(value)) => value,
        Ok(Err(out)) => return out,
        Err(err) => {
            return problem(
                Status::Failed,
                "voice_preflight_failed",
                &err.to_string(),
                true,
            );
        }
    };
    let Some(host) = pinned.channel.realtime_model_host() else {
        return DeliveryOutcome::unavailable("channel_unavailable", vec![id.to_string()]);
    };
    // An instruction directs the model; content is what someone said; a
    // report is an event the model judges, the event intent (RFC §12.4).
    let (role, text) = match &ctx.report {
        // A reported event: marked as one, what it says in a block of its
        // own, its copies of the runtime's marks replaced as it is written
        // (RFC §12.4, A reported event).
        Some(report) => (
            EVENT_INTENT,
            mark_report(&without_mark_copies(&ctx.content), report),
        ),
        None if ctx.instruction => ("system", ctx.content.clone()),
        None => ("user", ctx.content.clone()),
    };
    let options = SessionInjectTextOptions {
        role: role.into(),
        silent,
        chain_depth: if silent { 0 } else { ctx.chain_depth },
        ..Default::default()
    };
    *started = true;
    let call = host.inject_text(session, &text, &options);
    // The runtime's own text (a hand-back, a report's mark) was cleaned as
    // it was written: the injection keeps its marks (RFC §6.4).
    let runtime = ctx.runtime_record.is_some() || ctx.report.is_some();
    let out = match crate::voice::within_delivery(runtime, call).await {
        Ok(result) => reported(result, &session.id),
        Err(err) => problem(
            Status::Unknown,
            "voice_submission_unknown",
            &err.to_string(),
            false,
        ),
    };
    if out.status == Status::Sent
        && !active(&*pinned.channel, &ctx.room_id)
            .iter()
            .any(|s| Arc::ptr_eq(s, session))
    {
        return unknown("voice_session_changed_during_submission");
    }
    out
}
fn reported(result: Option<VoiceInjectionResult>, sid: &str) -> DeliveryOutcome {
    let Some(result) = result else {
        return unknown("voice_acceptance_unreported");
    };
    match result.status {
        InjectionStatus::Sent => {
            let mut out = DeliveryOutcome::new(Status::Sent);
            out.session_ids.push(sid.into());
            out
        }
        InjectionStatus::NotSent => {
            let why = result
                .reason
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or("voice_injection_not_sent");
            problem(Status::Failed, why, why, result.retryable)
        }
        InjectionStatus::Unknown => unknown(
            result
                .reason
                .as_deref()
                .filter(|s| !s.is_empty())
                .unwrap_or("voice_injection_unknown"),
        ),
    }
}
