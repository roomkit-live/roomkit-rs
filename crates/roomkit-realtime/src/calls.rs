//! An id belongs to one session until its result goes out (§12.4).
mod execute;
mod handler;
use crate::{RealtimeToolArguments, channel::Inner, lifecycle::Entry, mock::lock};
use roomkit::{
    ChannelError,
    model::{ChannelType, Metadata},
    turns::TurnWiring,
    voice::VoiceSessionState,
};
use roomkit_ai::texts;
use std::sync::{Arc, atomic::Ordering};

mod book;
pub(crate) use book::{Book, Execution};
use book::{ENDED, Reservation};

#[derive(Debug)]
pub(crate) struct Call {
    id: String,
    name: String,
    arguments: Metadata,
    depth: u32,
    refusal: Option<String>,
    mute_input: bool,
    catalogue_generation: u64,
    response: Option<u64>,
}

impl Call {
    fn received(depth: u32, id: String, name: String, arguments: RealtimeToolArguments) -> Self {
        let (arguments, mut refusal) = match arguments {
            RealtimeToolArguments::Object(args) => (args, None),
            RealtimeToolArguments::Text(text) => (
                roomkit_ai::tool_arguments(&text),
                Some(roomkit_ai::unreadable_call_error(&name)),
            ),
            RealtimeToolArguments::Cut(text) => (
                roomkit_ai::tool_arguments(&text),
                Some(roomkit_ai::cut_call_error(&name)),
            ),
        };
        if name.is_empty() {
            refusal = Some(Metadata::from_iter([
                ("error".into(), "Tool call named no tool".into()),
                (
                    "hint".into(),
                    "This call named no tool, so it did not run. Call a tool by its name.".into(),
                ),
            ]));
        }
        Self {
            id,
            name,
            arguments,
            depth,
            mute_input: true,
            catalogue_generation: 0,
            response: None,
            refusal: refusal.map(|body| serde_json::Value::Object(body).to_string()),
        }
    }

    pub(crate) fn without_muting(mut self) -> Self {
        self.mute_input = false;
        self
    }

    fn refuse_id(&mut self) {
        self.refusal = Some(if self.id.is_empty() {
            let what = if self.name.is_empty() {
                "A tool call".to_owned()
            } else {
                format!("Tool call '{}'", self.name)
            };
            texts::error_envelope(&format!("{what} came without an id"))
        } else {
            texts::call_id_in_flight(&self.id)
        });
    }
}

fn cancelled(event: &mut roomkit::ToolCallEvent, why: &str) -> execute::Answer {
    event.cancelled = true;
    event.refused = false;
    event.error_detail = None;
    execute::Answer::failure(serde_json::json!({
        "error":"Tool call cancelled","tool":event.name,"hint":format!("{why} before its result; nothing was sent.")
    }).to_string())
}

impl Inner {
    pub(crate) fn subscribe_calls(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        self.provider
            .on_tool_call_cancelled(Arc::new(move |session, ids| {
                let inner = weak.upgrade();
                Box::pin(async move {
                    if let Some(inner) = inner
                        && let Some(entry) = inner.entry(&session)
                    {
                        inner.provider_cancellation(&entry, ids).await?;
                    }
                    Ok(())
                })
            }));
        let weak = Arc::downgrade(self);
        self.provider
            .on_tool_call(Arc::new(move |session, id, name, args| {
                let Some(inner) = weak.upgrade() else {
                    return Box::pin(async { Ok(()) });
                };
                let entry = inner.entry(&session);
                let depth = entry.as_ref().map_or(1, |entry| {
                    entry
                        .flows
                        .heard_depth
                        .load(Ordering::Acquire)
                        .saturating_add(1)
                });
                let call = Call::received(depth, id, name, args);
                Box::pin(async move {
                    if let Some(entry) = entry {
                        inner.provider_call(&entry, call).await?;
                    } else if session.channel_id == inner.id
                        && session.state() == VoiceSessionState::Ended
                    {
                        inner.start_call(&inner.late_calls(&session), call);
                    }
                    Ok(())
                })
            }));
    }

    pub(crate) fn start_call(self: &Arc<Self>, entry: &Arc<Entry>, mut call: Call) {
        {
            let catalogue = lock(&entry.tools);
            if call.refusal.is_none() {
                call.refusal = catalogue.unwrap(&mut call.name, &mut call.arguments);
            }
            call.catalogue_generation = catalogue.generation;
            call.response = catalogue.current_response;
        }
        let reservation = Reservation::take(self, entry, &mut call);
        let (inner, active) = (Arc::clone(self), Arc::clone(entry));
        let words = entry.flows.earlier_words();
        entry.runtime.spawn(async move {
            let depth = call.depth;
            let origin = reservation.call.origin.clone();
            if let Err(error) = TurnWiring::within_voice_transcript(
                depth,
                origin.scope(Box::pin(inner.serve(&active, call, reservation, words))),
            )
            .await
            {
                tracing::warn!(%error, session_id = %active.session.id, "realtime tool call failed");
            }
        });
    }
    async fn serve(
        &self,
        entry: &Entry,
        call: Call,
        reservation: Reservation,
        words: impl Future<Output = ()>,
    ) -> Result<(), ChannelError> {
        let mut event = roomkit::ToolCallEvent::new(
            self.id.clone(),
            ChannelType::REALTIME_VOICE,
            call.id,
            call.name,
            call.arguments,
        );
        event.room_id = Some(entry.session.room_id.clone());
        event.session = Some(Arc::clone(&entry.session));
        let wiring = lock(&self.wiring).clone();
        let execution = &reservation.call;
        let mut answer = tokio::select! {
            biased;
            why = execution.interrupted() => cancelled(&mut event, why),
            result = async {
                words.await;
                self.tool_answer(entry, &mut event, wiring.as_ref(), call.depth, call.refusal, execution).await
            } => result.unwrap_or_else(|error| {
                event.error_detail = Some(error.to_string());
                execute::Answer::failure(texts::failed(&event.name, "RoomKitError"))
            })
        };
        let delivered = self.send_answer(entry, &reservation, &event, &answer).await;
        if delivered && !event.cancelled && answer.retain {
            let publication = if let Some(skill) = answer.skill.take() {
                self.publish_skill(entry, *skill).await
            } else {
                self.update_declaration(
                    entry,
                    call.catalogue_generation,
                    call.response,
                    &event.name,
                    answer.matches.as_deref(),
                )
                .await
            };
            if let Err(error) = publication {
                tracing::warn!(%error, "could not update a voice session's tool declarations");
            }
        }
        if !execution.reported.load(Ordering::Acquire)
            && let Some(wiring) = wiring
        {
            event.result = Some(answer.text.into());
            event.is_error = answer.error;
            self.report_answer(&wiring, &event, execution).await?;
        }
        Ok(())
    }

    async fn report_answer(
        &self,
        wiring: &TurnWiring,
        event: &roomkit::ToolCallEvent,
        execution: &Execution,
    ) -> Result<(), ChannelError> {
        let mut endings = execution.report_interrupts.subscribe();
        let claim = || !execution.reported.swap(true, Ordering::AcqRel);
        let tools = wiring.tools();
        loop {
            let notify = tools.observe_failed_tool_call(event, &self.id, Some(&claim));
            tokio::pin!(notify);
            tokio::select! {
                biased;
                result=&mut notify => return Ok(result?),
                _ = endings.changed() => {}
            }
            // A cut before the claim interrupts a stalled context read. Start a
            // new one for the same outcome. After the claim this notifier owns
            // the observers and the framework event and must finish them.
            if execution.reported.load(Ordering::Acquire) {
                return Ok(notify.await?);
            }
        }
    }

    async fn send_answer(
        &self,
        entry: &Entry,
        reservation: &Reservation,
        event: &roomkit::ToolCallEvent,
        answer: &execute::Answer,
    ) -> bool {
        if !reservation.begin_send() {
            return false;
        }
        let limit = lock(&self.options).tool_result_max_length;
        let model_result = if answer.whole {
            answer.text.clone()
        } else {
            texts::bounded_result(&answer.text, limit)
        };
        let send = if answer.error {
            self.provider
                .submit_tool_error(&entry.session, &event.tool_call_id, &model_result)
        } else {
            self.provider
                .submit_tool_result(&entry.session, &event.tool_call_id, &model_result)
        };
        let result = tokio::select! {
            biased;
            _ = reservation.call.interrupted() => return false,
            result = send => result,
        };
        if let Err(error) = result {
            lock(&entry.calls).awaiting = false;
            entry.flows.update_idle(entry);
            tracing::warn!(%error, tool = %event.name, "could not send the tool result");
            return false;
        }
        true
    }
}
