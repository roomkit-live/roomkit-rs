//! A message's entry: scope and work budget precede the channel's callbacks.

use roomkit_core::model::{ChannelType, InboundMessage};
use roomkit_core::ops::{Entry, Inbound, InboundTarget};
use roomkit_core::rules::chain_depth::Draw;

use super::inject::Entered;
use super::telemetry;
use super::{ProcessInboundOptions, RoomKit};
use crate::context::{self, ExecutionContext};
use crate::deadline::CallDeadline;
use crate::delivery_keys::NamedGuard;
use crate::driver;
use crate::error::RoomKitError;
use crate::inbound::InboundResult;
use crate::store::ConversationStore;

const PROCESS_INBOUND: &str = "process_inbound";

enum Preflight {
    Ready(Option<Draw>),
    Refused(Box<InboundResult>),
}

/// What the delivery path publishes a message under; neither for any
/// other message.
#[derive(Debug, Default)]
pub(crate) struct Publishing {
    /// The key of the publication namespace its event may keep (RFC §22.1).
    pub(crate) key: Option<String>,
    /// The runtime record of the runtime's own text (a background result
    /// handed back), which its event carries (RFC §6.4).
    pub(crate) runtime_record: Option<String>,
    /// Whether the message is the delivery path's own, which the framework
    /// wrote itself (RFC §10.4): the identity step leaves it alone (RFC
    /// §11.6). `false` for a caller's message, whatever its sender id.
    pub(crate) own: bool,
    /// Whether the message is the record of a report a delivery injects
    /// into a realtime session (RFC §22.1, Report delivery): it needs no
    /// address, the session being the agent told (RFC §10.1.2 rule 3).
    pub(crate) report_record: bool,
}

/// What belongs to this call before any await, kept through its arrival.
struct MessageCall {
    deadline: CallDeadline,
    named: NamedGuard,
    charged: Option<Draw>,
}

impl<S: ConversationStore> RoomKit<S> {
    /// The public inbound path, also used by a delivery publication.
    pub(crate) async fn run_message(
        &self,
        mut message: InboundMessage,
        options: ProcessInboundOptions,
        publication: Publishing,
    ) -> Result<InboundResult, RoomKitError> {
        let deadline = CallDeadline::new(self.config().process_timeout);
        message.content.check()?;
        self.inner.open()?;
        let named = self.inner.delivery_keys.naming(
            message.delivery_key.as_deref(),
            options.organization_id.as_deref(),
        );
        let charged = match self.precharge_named(&message, &options, deadline).await? {
            Preflight::Ready(draw) => draw,
            Preflight::Refused(refused) => {
                let span =
                    self.inner
                        .inbound_span(&message, &message.sender_id, options.room_id.as_ref());
                let result = Ok(*refused);
                telemetry::end_inbound_span(span, &result, options.defer_delivery);
                return result;
            }
        };
        let call = MessageCall {
            deadline,
            named,
            charged,
        };
        if let Some(limit) = &self.inner.inbound_limit
            && !limit.acquire(&message.channel_id)
        {
            return Ok(InboundResult {
                blocked: true,
                reason: Some(crate::sends::RATE_LIMITED.to_owned()),
                ..InboundResult::default()
            });
        }
        let is_host = self
            .config()
            .channel(&message.channel_id)
            .is_some_and(|channel| channel.channel_type == ChannelType::HOST);
        let channel = self.inner.channel(&message.channel_id);
        let (Some(channel), false) = (channel, is_host) else {
            // The core reports an unknown/host channel, without callbacks or
            // a span. A cap refusal was already reported with the raw sender.
            return Box::pin(self.traced_message(message, options, publication, call, false)).await;
        };
        message.sender_id = channel.normalize_address(&message.sender_id);
        let span = self
            .inner
            .inbound_span(&message, &message.sender_id, options.room_id.as_ref());
        let deferred = options.defer_delivery;
        let connection = message
            .session
            .clone()
            .map(|s| (message.channel_id.clone(), s));
        let result = span
            .within(Box::pin(async {
                let result = self
                    .traced_message(message, options, publication, call, true)
                    .await?;
                if let Some(event) = &result.event {
                    self.inner.flush_traces(&event.room_id).await;
                }
                if let Some((id, session)) = connection {
                    self.connect_admitted(channel.as_ref(), id, session, &result)
                        .await?;
                }
                Ok(result)
            }))
            .await;
        telemetry::end_inbound_span(span, &result, deferred);
        result
    }

    // The committed event identifies the routed room, also when delivery
    // is deferred. A refusal opens no new connection.
    async fn connect_admitted(
        &self,
        channel: &dyn crate::channel::DynChannel,
        channel_id: crate::model::ChannelId,
        session: crate::model::InboundSession,
        result: &InboundResult,
    ) -> Result<(), RoomKitError> {
        let Some(event) = result.event.as_ref().filter(|_| !result.blocked) else {
            return Ok(());
        };
        let Some(binding) = self
            .store()
            .get_binding(&event.room_id, &channel_id)
            .await?
        else {
            return Ok(());
        };
        channel
            .connect_session(session, event.room_id.clone(), binding)
            .await
            .map_err(|err| RoomKitError::Channel {
                channel_id,
                error: crate::turns::record_of(err.as_ref()),
            })
    }

    /// Capture and charge the room's current work once. A scoped read comes
    /// first; a missing room is left for routing to create, as in Python.
    async fn precharge_named(
        &self,
        message: &InboundMessage,
        options: &ProcessInboundOptions,
        deadline: CallDeadline,
    ) -> Result<Preflight, RoomKitError> {
        let Some(room) = options.room_id.as_ref() else {
            return Ok(Preflight::Ready(None));
        };
        let Some(draw) = ExecutionContext::current().work_budget(room) else {
            return Ok(Preflight::Ready(None));
        };
        if let Some(organization) = options.organization_id.as_deref() {
            match deadline.until(self.store().get_room(room)).await {
                Some(Ok(Some(found))) if found.organization_id.as_deref() != Some(organization) => {
                    return Err(RoomKitError::RoomNotFound(room.clone()));
                }
                Some(Ok(_)) => {}
                Some(Err(error)) => return Err(error.into()),
                None => {
                    let entry = Entry::Message {
                        room_id: room.clone(),
                        organization_id: options.organization_id.clone(),
                        message: Box::new(message.clone()),
                        answers: None,
                    };
                    let ended = self.entry_timed_out(&entry).await?;
                    return Ok(Preflight::Refused(Box::new(
                        ended.into_result(options.defer_delivery, &self.inner.tasks),
                    )));
                }
            }
        }
        if !draw.take() {
            return Ok(Preflight::Refused(Box::new(InboundResult {
                blocked: true,
                reason: Some("reentry_loop_cap".to_owned()),
                ..Default::default()
            })));
        }
        Ok(Preflight::Ready(Some(draw)))
    }

    /// The remaining inbound pipeline under its span, with its acquired charge.
    async fn traced_message(
        &self,
        mut message: InboundMessage,
        options: ProcessInboundOptions,
        publication: Publishing,
        call: MessageCall,
        ask_channel: bool,
    ) -> Result<InboundResult, RoomKitError> {
        let answers = ask_channel
            .then(|| self.inner.answer(&message))
            .flatten()
            .map(|mut answers| {
                answers.publication = publication.key;
                answers.runtime_record = publication.runtime_record;
                answers.framework_own = publication.own;
                answers.report_record = publication.report_record;
                answers
            });
        let ProcessInboundOptions {
            room_id,
            defer_delivery,
            organization_id,
        } = options;
        let MessageCall {
            deadline,
            named,
            charged,
        } = call;
        let entered = if let Some(room_id) = room_id {
            let entry = Entry::Message {
                room_id,
                organization_id,
                message: Box::new(message),
                answers: answers.map(Box::new),
            };
            self.enter_named(
                entry,
                PROCESS_INBOUND,
                defer_delivery,
                Some(named),
                deadline,
                charged,
            )
            .await?
        } else {
            context::as_deep_as_its_turn(&mut message.chain_depth);
            self.inner.open()?;
            let target = InboundTarget::Routed;
            let routed = match answers {
                Some(answers) => {
                    Inbound::answered(self.config(), target, organization_id, message, answers)
                }
                None => Inbound::new(self.config(), target, organization_id, message),
            };
            let ran = driver::run_inbound(
                &self.inner,
                PROCESS_INBOUND,
                None,
                (routed, deadline),
                defer_delivery,
                Some(named),
            )
            .await;
            Entered::ran(ran, RoomKitError::from)?
        };
        Ok(entered.into_result(defer_delivery, &self.inner.tasks))
    }
}
