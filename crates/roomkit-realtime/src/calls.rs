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
use std::{
    collections::HashSet,
    sync::{Arc, atomic::Ordering},
};

#[derive(Default)]
pub(crate) struct Book {
    tasks: tokio::sync::watch::Sender<usize>,
    held: HashSet<String>,
    awaiting: bool,
}

impl Book {
    pub(crate) fn tasks(&self) -> tokio::sync::watch::Receiver<usize> {
        self.tasks.subscribe()
    }
    pub(crate) fn settled(&self) -> bool {
        self.held.is_empty() && !self.awaiting
    }
    pub(crate) fn answer_started(&mut self) -> bool {
        std::mem::take(&mut self.awaiting)
    }
}

#[derive(Debug)]
pub(crate) struct Call {
    id: String,
    name: String,
    arguments: Metadata,
    depth: u32,
    refusal: Option<String>,
}

impl Call {
    fn received(entry: &Entry, id: String, name: String, arguments: RealtimeToolArguments) -> Self {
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
            depth: entry
                .flows
                .heard_depth
                .load(Ordering::Acquire)
                .saturating_add(1),
            refusal: refusal.map(|body| serde_json::Value::Object(body).to_string()),
        }
    }
}

/// Dropping the future releases only the id this call acquired.
struct Reservation {
    entry: Arc<Entry>,
    id: String,
    held: bool,
}
impl Reservation {
    fn take(entry: &Arc<Entry>, call: &mut Call) -> Self {
        let held = {
            let mut book = lock(&entry.calls);
            book.tasks.send_modify(|count| *count += 1);
            !call.id.is_empty() && book.held.insert(call.id.clone())
        };
        if !held {
            call.refusal = Some(if call.id.is_empty() {
                let what = if call.name.is_empty() {
                    "A tool call".to_owned()
                } else {
                    format!("Tool call '{}'", call.name)
                };
                texts::error_envelope(&format!("{what} came without an id"))
            } else {
                texts::call_id_in_flight(&call.id)
            });
        }
        entry.flows.update_idle(entry);
        Self {
            entry: Arc::clone(entry),
            id: call.id.clone(),
            held,
        }
    }
    fn release(&mut self) {
        if std::mem::take(&mut self.held) {
            lock(&self.entry.calls).held.remove(&self.id);
            self.entry.flows.update_idle(&self.entry);
        }
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        self.release();
        lock(&self.entry.calls)
            .tasks
            .send_modify(|count| *count -= 1);
    }
}

impl Inner {
    pub(crate) fn subscribe_calls(self: &Arc<Self>) {
        let weak = Arc::downgrade(self);
        self.provider
            .on_tool_call(Arc::new(move |session, id, name, args| {
                let target = weak.upgrade().and_then(|inner| {
                    let entry = inner.entry(&session)?;
                    let call = Call::received(&entry, id, name, args);
                    Some((inner, entry, call))
                });
                Box::pin(async move {
                    if let Some((inner, entry, call)) = target {
                        inner.receive_tool_signal(&entry, call).await?;
                    }
                    Ok(())
                })
            }));
    }

    pub(crate) fn start_call(self: &Arc<Self>, entry: &Arc<Entry>, mut call: Call) {
        let words = entry.flows.earlier_words();
        let reservation = Reservation::take(entry, &mut call);
        let (inner, active) = (Arc::clone(self), Arc::clone(entry));
        let mut ending = entry.ending.subscribe();
        entry.runtime.spawn(async move {
            let depth = call.depth;
            tokio::select! {
                biased;
                _ = ending.wait_for(|ended| *ended) => {}
                result = TurnWiring::within_voice_transcript(depth, async { words.await; inner.serve(&active, call, reservation).await }) => {
                    if let Err(error) = result {
                        tracing::warn!(%error, session_id = %active.session.id, "realtime tool call failed");
                    }
                }
            }
        });
    }

    async fn serve(
        &self,
        entry: &Entry,
        call: Call,
        mut reservation: Reservation,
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
        let answer = self
            .tool_answer(entry, &mut event, wiring.as_ref(), call.depth, call.refusal)
            .await
            .unwrap_or_else(|error| {
                event.error_detail = Some(error.to_string());
                execute::Answer::failure(texts::failed(&event.name, "RoomKitError"))
            });
        if reservation.held && entry.live() && entry.session.state() != VoiceSessionState::Ended {
            lock(&entry.calls).awaiting = true;
            // A provider may issue the id again inside submit_tool_result.
            reservation.release();
            let limit = lock(&self.options).tool_result_max_length;
            let model_result = texts::bounded_result(&answer.text, limit);
            let result = if answer.error {
                self.provider
                    .submit_tool_error(&entry.session, &event.tool_call_id, &model_result)
                    .await
            } else {
                self.provider
                    .submit_tool_result(&entry.session, &event.tool_call_id, &model_result)
                    .await
            };
            if let Err(error) = result {
                lock(&entry.calls).awaiting = false;
                entry.flows.update_idle(entry);
                tracing::warn!(%error, tool = %event.name, "could not send the tool result");
            }
        }
        if !answer.reported
            && let Some(wiring) = wiring
        {
            event.result = Some(answer.text.into());
            event.is_error = answer.error;
            wiring
                .tools()
                .observe_failed_tool_call(&event, &self.id, None)
                .await?;
        }
        Ok(())
    }
}
