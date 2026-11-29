//! A turn's work on the executor: the channel's `on_event()`, its output,
//! then its stream, advanced as the owner's pulls allow (RFC §10.6.4):
//! deltas ahead of the owner's reader within what it granted, never past
//! any other item without a later pull, each item sent after the arguments
//! its calls' gates fixed.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use tokio::sync::Notify;

use roomkit_core::model::{ChannelBinding, RoomContext};
use roomkit_core::rules::discussion::TURN_KEY;
use roomkit_core::rules::visible_events;

use super::link::FrameSender;
use super::record::RecordChanges;
use crate::channel::DynChannel;
use crate::discussion_turn::IssuedMark;
use crate::stream::{ResponseItem, ResponseStream, UsageMarker};
use crate::turn::TurnHost;
use crate::turns::codec::{encode_loop_end, encode_output};
use crate::turns::error::{CHANNEL_ERROR, one, stream_failure};
use crate::turns::pipe::Uncarried;
use crate::turns::pulls::PullGate;
use crate::turns::wire::{Frame, Item, TurnRequest};
use crate::turns::{MemoryTurn, lock};

/// The pulls a turn's stream reads on, shared by its work and its
/// controls.
#[derive(Debug, Default)]
pub(super) struct Flow {
    pub(super) gate: Mutex<PullGate>,
    pub(super) wake: Notify,
}

impl Flow {
    /// Returns once the stream may read an item, or its reader closed it.
    async fn granted(&self) {
        loop {
            let mut woken = std::pin::pin!(self.wake.notified());
            woken.as_mut().enable();
            {
                let gate = lock(&self.gate);
                if gate.granted() || gate.closing {
                    return;
                }
            }
            woken.await;
        }
    }

    fn closing(&self) -> bool {
        lock(&self.gate).closing
    }

    /// Whether the stream may read an item now, or its reader closed it:
    /// `granted` would not wait.
    fn is_granted(&self) -> bool {
        let gate = lock(&self.gate);
        gate.granted() || gate.closing
    }
}

/// The turn's work: the channel's `on_event()`, its output, then its
/// stream as the owner pulls it.
pub(super) async fn work(
    turn: Arc<MemoryTurn>,
    sender: Arc<FrameSender>,
    changes: Arc<RecordChanges>,
    host: TurnHost,
    flow: Arc<Flow>,
    request: TurnRequest,
    channel: Arc<dyn DynChannel>,
) {
    let TurnRequest {
        mut event,
        binding,
        context,
        notes,
        in_place,
        ..
    } = request;
    // A discussion's turn: its notes came in the request, and the mark that
    // lets the channel read them here is this process's until the turn ends.
    let mark = in_place.then(|| IssuedMark::new(notes));
    if let Some(mark) = &mark {
        event
            .metadata
            .insert(TURN_KEY.to_owned(), mark.mark().clone());
    }
    let context = reader_context(&*channel, &binding, context);
    // `on_event()` is called within the turn and its context, so the work
    // it does before its future, as much as its future's, is the turn's.
    let reaction = host
        .clone()
        .scope(async move { channel.on_event(event, binding, context).await });
    let answered = turn.turn_context().scope(reaction).await;
    let output = match answered {
        Ok(output) => output,
        Err(error) => {
            let error = turn.error_classes.record(&*error);
            return refuse_or_send(&sender, &Frame::Error { error });
        }
    };
    let stream = host.take_stream();
    changes.watch(&output.response_metadata);
    let frame = Frame::Output {
        output: encode_output(output),
        streams: stream.is_some(),
    };
    if let Err(why) = sender.send(&frame) {
        return refuse(&sender, "output", &why);
    }
    if let Some(stream) = stream {
        let mut pump = Pump {
            turn: &turn,
            sender: &sender,
            changes: &changes,
            host: &host,
            flow: &flow,
        };
        Box::pin(pump.serve(stream)).await;
    }
}

/// The context the channel's turn is handed: the room as the channel may
/// know it, a refused row and one its visibility hides left out (RFC §7.5
/// rule 8). The request keeps it whole, which the turn's hooks read (RFC
/// §7.5, host code reads the history whole). A channel that filters for
/// itself, the ACP channel, is handed it whole too
/// (`Channel::filters_own_context`), as the Python implementation's
/// `_reader_context` hands it.
fn reader_context(
    channel: &dyn DynChannel,
    binding: &ChannelBinding,
    context: RoomContext,
) -> RoomContext {
    if channel.filters_own_context() {
        return context;
    }
    let recent_events = visible_events(&context, &binding.channel_id);
    RoomContext {
        recent_events,
        ..context
    }
}

/// What a read of the stream gave.
type Read = Option<Result<ResponseItem, crate::channel::ChannelError>>;

/// The advance of one turn's stream.
struct Pump<'a> {
    turn: &'a MemoryTurn,
    sender: &'a FrameSender,
    changes: &'a RecordChanges,
    host: &'a TurnHost,
    flow: &'a Flow,
}

impl Pump<'_> {
    /// Advances `stream` until its end, a failure or a close, its text
    /// deltas sent by burst: those read without a wait between them go as
    /// one item once the stream waits, for its channel or for a pull, or
    /// before any other frame (`FrameSender`).
    async fn serve(&mut self, mut stream: ResponseStream) {
        loop {
            if !self.flow.is_granted() && !self.flush() {
                return;
            }
            self.flow.granted().await;
            if self.flow.closing() {
                return;
            }
            let (read, closing, flushed) = self.read(&mut stream).await;
            if let Err(why) = flushed {
                return refuse(self.sender, "stream item", &why);
            }
            let delta = matches!(
                read,
                Some(Ok(ResponseItem::Text(_)
                    | ResponseItem::Thinking(_)
                    | ResponseItem::Usage(_)))
            );
            if let Err(why) = self.changes.report(self.sender, delta) {
                return refuse(self.sender, "stream item", &why);
            }
            let reported = self
                .host
                .with_ran_with(|ran_with| self.sender.report_args(ran_with));
            if let Err(why) = reported {
                return refuse(self.sender, "tool arguments", &why);
            }
            self.report_told_ends(&read);
            // An item read once the reader closed is the reader's no more;
            // the stream's end or its failure still crosses.
            if closing && matches!(read, Some(Ok(_))) {
                return self.closed_on(read);
            }
            if !self.send(read) {
                return;
            }
        }
    }

    /// Sends, as `tool_ended`, each call's end the channel told before its
    /// end item but the end `read` is, so that a reader's stop before that
    /// item closes the call with it, as Python's executor sends a call's
    /// `ended` before each item (RFC §10.6.4, §12.2 step 13s).
    fn report_told_ends(&self, read: &Read) {
        let ending = match read {
            Some(Ok(ResponseItem::ToolCallEnd(end))) => Some(end.tool_id.as_str()),
            _ => None,
        };
        self.sender
            .report_ended(&self.host.take_told_ends_but(ending));
    }

    /// Sends the burst kept, the stream about to wait for a pull: whether
    /// the stream goes on.
    fn flush(&self) -> bool {
        match self.sender.flush() {
            Ok(_) => true,
            Err(why) => {
                refuse(self.sender, "stream item", &why);
                false
            }
        }
    }

    /// Reads one item, in the context of the stream's first reader and
    /// within the turn's host; whether the reader closed meanwhile, and
    /// whether the burst kept went, the stream waiting for its channel.
    async fn read(&self, stream: &mut ResponseStream) -> (Read, bool, Result<bool, Uncarried>) {
        lock(&self.flow.gate).start_read();
        let next = crate::stream::next_item(stream);
        let mut next = pin!(
            self.turn
                .stream_context()
                .scope(self.host.clone().scope(next))
        );
        let mut flushed = Ok(false);
        let read = match poll_fn(|cx| Poll::Ready(next.as_mut().poll(cx))).await {
            Poll::Ready(read) => read,
            Poll::Pending => {
                // The stream waits: the burst kept goes now.
                flushed = self.sender.flush();
                next.await
            }
        };
        let mut gate = lock(&self.flow.gate);
        gate.end_read();
        match &read {
            Some(Ok(
                ResponseItem::Text(_) | ResponseItem::Thinking(_) | ResponseItem::Usage(_),
            )) => gate.read_deltas(1),
            Some(Ok(_)) | None => gate.read_other(),
            Some(Err(_)) => {}
        }
        (read, gate.closing, flushed)
    }

    /// An item read once the reader closed the stream: a call's end still
    /// reaches the owner, the call closed with its own outcome; any other
    /// is dropped.
    fn closed_on(&self, read: Read) {
        if let Some(Ok(ResponseItem::ToolCallEnd(end))) = read {
            self.host.end_sent(&end.tool_id);
            self.sender.send_ended(end);
        }
    }

    /// Sends what a generation used.
    fn send_usage(&self, marker: UsageMarker) -> Result<(), Uncarried> {
        let item = Item::Usage {
            usage: marker.usage,
            model: marker.model,
            provider: marker.provider,
            partial: marker.partial,
        };
        self.sender.send(&Frame::Item { item }).map(drop)
    }

    /// Sends what `read` gave, a text delta kept for the burst; whether
    /// the stream goes on.
    fn send(&mut self, read: Read) -> bool {
        let sent = match read {
            Some(Ok(ResponseItem::Text(text))) => {
                self.sender.add_text(text);
                return true;
            }
            Some(Ok(ResponseItem::ToolCallStart(start))) => self.sender.send_start(start),
            Some(Ok(ResponseItem::ToolCallEnd(end))) => {
                self.host.end_sent(&end.tool_id);
                self.sender.send_end(end)
            }
            Some(Ok(ResponseItem::Thinking(thinking))) => self
                .sender
                .send(&Frame::Item {
                    item: Item::Thinking { thinking },
                })
                .map(drop),
            Some(Ok(ResponseItem::SegmentBreak)) => self
                .sender
                .send(&Frame::Item {
                    item: Item::SegmentBreak,
                })
                .map(drop),
            Some(Ok(ResponseItem::LoopEnd(marker))) => {
                let item = encode_loop_end(&marker);
                self.sender.send(&Frame::Item { item }).map(drop)
            }
            Some(Ok(ResponseItem::Usage(marker))) => self.send_usage(marker),
            Some(Ok(ResponseItem::InstructionRead(marker))) => self
                .sender
                .send(&Frame::Item {
                    item: Item::InstructionRead {
                        text: marker.text,
                        runtime_record: marker.runtime_record,
                    },
                })
                .map(drop),
            Some(Err(error)) => {
                // The ends told early crossed before it (`report_told_ends`).
                let error = self
                    .turn
                    .error_classes
                    .encode_with(&*error, || stream_failure(&*error));
                refuse_or_send(self.sender, &Frame::Error { error });
                return false;
            }
            None => {
                let item = Item::StreamEnd;
                refuse_or_send(self.sender, &Frame::Item { item });
                return false;
            }
        };
        match sent {
            Ok(()) => true,
            Err(why) => {
                refuse(self.sender, "stream item", &why);
                false
            }
        }
    }
}

/// Sends `frame`; one that cannot cross is refused to the owner.
fn refuse_or_send(sender: &FrameSender, frame: &Frame) {
    if let Err(why) = sender.send(frame) {
        refuse(sender, "error", &why);
    }
}

/// Tells the owner the turn's `what` cannot cross the backend: the turn
/// fails with that error.
fn refuse(sender: &FrameSender, what: &str, why: &Uncarried) {
    tracing::warn!(target: "roomkit::turns", what, why = %why.0, "a turn's frame cannot cross the turn backend");
    let error = one(
        CHANNEL_ERROR,
        format!("the turn's {what} cannot cross the turn backend: {}", why.0),
    );
    drop(sender.send(&Frame::Error { error }));
}
