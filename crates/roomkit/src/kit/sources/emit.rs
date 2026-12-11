//! The two paths out of emit: ordinary inbound, or a reported delivery.
use std::sync::{Arc, Weak};

use super::{Attachment, news};
use crate::kit::{Inner, RoomKit};
use crate::model::{ChannelId, DeliveryOutcome, EventReport, InboundMessage, Metadata};
use crate::sources::{EmitCallback, SourceRouting};
use crate::{ConversationStore, DeliverOptions, InboundResult, RoomKitError};
use roomkit_core::rules::transcoding::text_of;
use serde_json::json;

pub(super) fn callback<S: ConversationStore>(
    kit: Weak<Inner<S>>,
    entry: &Arc<Attachment>,
    id: &ChannelId,
    routing: Option<SourceRouting<S>>,
) -> EmitCallback {
    let permits = entry.permits.clone();
    let routing = routing.map(Arc::new);
    let channel = id.clone();
    let entry = Arc::downgrade(entry);
    let reporting = Weak::clone(&entry);
    EmitCallback {
        status: Arc::new(move |status, error| {
            if let Some(entry) = reporting.upgrade() {
                entry.set_status(status, error);
            }
        }),
        send: Arc::new(move |message| {
            let permits = permits.clone();
            let routing = routing.clone();
            let channel = channel.clone();
            let kit = Weak::clone(&kit);
            let entry = Weak::clone(&entry);
            Box::pin(async move {
                let _permit = match &permits {
                    Some(s) => s.acquire().await.ok(),
                    None => None,
                };
                let Some(entry) = entry.upgrade().filter(|a| a.active()) else {
                    return Ok(detached(routing.is_some()));
                };
                let kit = RoomKit {
                    inner: kit.upgrade().ok_or(RoomKitError::KitClosed)?,
                };
                kit.inner.open()?;
                match routing.as_deref() {
                    Some(route) => report(&kit, &entry, &channel, message, route).await,
                    None => {
                        kit.process_inbound(message, crate::ProcessInboundOptions::default())
                            .await
                    }
                }
            })
        }),
    }
}

fn detached(reports: bool) -> InboundResult {
    InboundResult {
        blocked: true,
        reason: Some("source_detached".into()),
        delivery_outcome: reports.then(|| Box::new(DeliveryOutcome::blocked("source_detached"))),
        ..Default::default()
    }
}

async fn report<S: ConversationStore>(
    kit: &RoomKit<S>,
    entry: &Attachment,
    id: &ChannelId,
    message: InboundMessage,
    routing: &SourceRouting<S>,
) -> Result<InboundResult, RoomKitError> {
    let route = match routing {
        SourceRouting::Fixed(route) => route,
        SourceRouting::Decide(decide) => match decide(message.clone()).await {
            Ok(Some(ref route)) => return publish(kit, entry, message, route).await,
            Ok(None) => return Ok(answer(DeliveryOutcome::blocked("not_delivered"))),
            Err(error) => {
                let data = Metadata::from_iter([
                    ("source_name".into(), json!(entry.provider.name())),
                    ("error".into(), json!(error.message)),
                ]);
                news::announce(&kit.inner, id, "source_decision_failed", data).await;
                return Ok(answer(DeliveryOutcome::failed(
                    "source_decision_failed",
                    error,
                )));
            }
        },
    };
    publish(kit, entry, message, route).await
}

async fn publish<S: ConversationStore>(
    kit: &RoomKit<S>,
    entry: &Attachment,
    message: InboundMessage,
    route: &crate::sources::SourceDelivery<S>,
) -> Result<InboundResult, RoomKitError> {
    if !entry.active() {
        return Ok(detached(true));
    }
    let name = entry.provider.name();
    let mut report = message.report.unwrap_or_else(|| EventReport::new(name));
    name.clone_into(&mut report.source);
    let options = DeliverOptions {
        channel_id: route.channel_id.clone(),
        addressed_to: route.addressed_to.clone(),
        session_id: route.session_id.clone(),
        strategy: route.strategy.clone(),
        silent: route.silent,
        report: Some(report),
        metadata: message.metadata,
        ..Default::default()
    };
    Ok(answer(
        kit.deliver(&route.room_id, text_of(&message.content), options)
            .await?,
    ))
}

fn answer(outcome: DeliveryOutcome) -> InboundResult {
    let blocked = outcome.unsuccessful();
    InboundResult {
        blocked,
        reason: outcome.reason.clone().filter(|_| blocked),
        delivery_outcome: Some(Box::new(outcome)),
        ..Default::default()
    }
}
