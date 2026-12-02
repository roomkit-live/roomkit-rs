//! An id belongs to one session until its result goes out (§12.4).
mod backend;
pub(crate) use backend::BackendTools;
mod delivery;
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
    backend: Option<tokio::sync::oneshot::Sender<crate::ToolCallResult>>,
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
            backend: None,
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
        self.spawn_call(entry, call, None);
    }

    fn spawn_call(
        self: &Arc<Self>,
        entry: &Arc<Entry>,
        mut call: Call,
        starts: Option<&roomkit::StartOrder>,
    ) -> Arc<Execution> {
        let reservation = Reservation::take(self, entry, &mut call);
        let execution = Arc::clone(&reservation.call);
        let (inner, active) = (Arc::clone(self), Arc::clone(entry));
        let words = entry.flows.earlier_words();
        let work = roomkit_ai::within_delegated_tool_policy(execution.backend, async move {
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
        // A delegation hands over a parallel round in model order. Give each
        // call its first poll in that order, then let their handlers overlap.
        if let Some(starts) = starts {
            entry.runtime.spawn(starts.in_turn(work));
        } else {
            entry.runtime.spawn(work);
        }
        execution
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
        let backend_result = call.backend.map(|reply| {
            let result =
                answer.for_backend(event.refused, lock(&self.options).tool_result_max_length);
            (reply, result)
        });
        if backend_result.is_none()
            && self.send_answer(entry, &reservation, &event, &answer).await
            && !event.cancelled
            && answer.retain
        {
            self.publish_after_result(
                entry,
                &event.name,
                call.catalogue_generation,
                call.response,
                &mut answer,
            )
            .await;
        }
        if !execution.reported.load(Ordering::Acquire)
            && let Some(wiring) = wiring
        {
            event.result = Some(answer.text.into());
            event.is_error = answer.error;
            self.report_answer(&wiring, &event, execution).await?;
        }
        if let Some((reply, result)) = backend_result {
            drop(reply.send(result));
        }
        Ok(())
    }
}
