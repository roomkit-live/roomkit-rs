//! One generation, read from its provider's stream, and what the loop reads
//! of its calls (RFC §6.4 "What a provider hands the loop for a call").

use std::collections::{BTreeSet, HashSet};

use roomkit::model::{Metadata, ToolCall, UsageMarker};

use super::TurnItem;
use super::resilience::Reading;
use super::text_window::RoundWindows;
use crate::provider::{
    AiToolCall, ProviderError, ProviderStream, RoundTranscript, StreamDone, StreamEvent,
    StreamToolCall,
};
use crate::steering::Steering;
use crate::stream::{Yielder, next};

/// The most calls one generation's round runs: far above a model's
/// legitimate fan-out, far below a looping one's, which can fill its whole
/// output with calls (roomkit's `_MAX_TOOL_CALLS_PER_ROUND`).
pub(super) const MAX_CALLS_PER_ROUND: usize = 32;

/// A generation, read whole: its text, its calls, how it ended.
#[derive(Debug)]
pub(super) struct Generation {
    /// What the model wrote, which it reads back.
    pub(super) text: String,
    /// What the room was handed of it: its text less a replayed prefix.
    pub(super) delivered: String,
    pub(super) calls: Vec<Called>,
    pub(super) provider_calls: Vec<AiToolCall>,
    pub(super) provider_results: Vec<super::ToolEnd>,
    pub(super) done: StreamDone,
    /// The usage each of its done events reported, those that did, in
    /// order: each one's priced as one response (RFC §6.4). A generation
    /// whose end reported none counts what it told before it, once.
    pub(super) reports: Vec<Metadata>,
    /// Its usage is what its done event reported, the generation's whole;
    /// false when it is what it told before its end, or nothing.
    pub(super) whole: bool,
    /// A `Cancel` stopped it before its end (RFC §21.3).
    pub(super) cancelled: bool,
    /// The round's reasoning, once the read returned.
    pub(super) thinking: String,
    /// What it said, in the order it came, which its replay keeps (RFC §6.4).
    pub(super) transcript: RoundTranscript,
}

/// A call as the loop reads it.
#[derive(Clone, Debug)]
pub(super) struct Called {
    /// The call, its id unique in the response, its arguments a mapping.
    pub(super) call: ToolCall,
    /// Why it never runs, when it does not (RFC §6.4).
    pub(super) partial: Option<Partial>,
    /// Provider-owned data of the call, which its replay carries.
    pub(super) metadata: Metadata,
    /// It came under an id an earlier call of its round holds: refused
    /// before anything else is read of it (RFC §12.4). Python's
    /// `AnnouncedCall.duplicate`.
    pub(super) duplicate: bool,
    pub(super) report: std::sync::Arc<crate::tools::Occurrence>,
}

impl Called {
    pub(super) fn announce(given: StreamToolCall, duplicate: bool) -> Self {
        let partial = match (given.partial, given.garbled) {
            (false, _) => None,
            (true, true) => Some(Partial::Unreadable),
            (true, false) => Some(Partial::Cut),
        };
        let mut call = ToolCall::new(given.id, given.name, given.arguments);
        call.intent = given.intent;
        let report = crate::tools::announce_tool_call(&call.id);
        let duplicate = duplicate || report.duplicate();
        Self {
            report,
            call,
            partial,
            metadata: given.metadata,
            duplicate,
        }
    }

    /// The call as its round's replay and `AFTER_TOOL_ROUND` read it, Python's
    /// `AIToolCall`: its intent, its metadata and why it never runs its own.
    pub(super) fn replayed(&self) -> AiToolCall {
        AiToolCall {
            arguments: self.call.arguments.clone(),
            metadata: self.metadata.clone(),
            partial: self.partial.is_some(),
            garbled: self.partial == Some(Partial::Unreadable),
            intent: self.call.intent.clone(),
            ..AiToolCall::new(self.call.id.clone(), self.call.name.clone())
        }
    }
}

/// A generation its provider failed: the error, whether the stream had
/// handed anything before it, and what the room was handed of its text.
pub(super) struct Failed {
    /// Boxed: the failure rides the result of every round, which stays small.
    pub(super) error: Box<ProviderError>,
    /// The read passed on an event before the failure: never read again by
    /// a retry, a replay or another provider. Reasoning is none, nor is text a
    /// response schema held (Python's `emitted`, counted after
    /// `hold_until_checked`).
    pub(super) streamed: bool,
    /// The provider handed an event before the failure, held text included:
    /// it took the request (Python's `received`, RFC §6.4).
    pub(super) received: bool,
    /// The text delivered before the failure, which the room keeps: the
    /// turn's last segment when the failure ends it `error` (RFC §6.4).
    pub(super) delivered: String,
    /// The usage each done event it handed before the failure reported,
    /// which the turn's usage keeps, or what it told before, when no done
    /// event reported any (RFC §6.4).
    pub(super) reports: Vec<Metadata>,
}

impl Failed {
    /// A failure before the provider handed anything.
    pub(super) fn before_streaming(error: ProviderError) -> Self {
        Self {
            error: Box::new(error),
            streamed: false,
            received: false,
            delivered: String::new(),
            reports: Vec::new(),
        }
    }
}

/// How one try of a round's generation is read: whether a response schema
/// holds its text, the model and the provider that serve it, and what the
/// round's tries told they used before their end, the latest, which its
/// tries share as Python's round state does.
pub(super) struct Attempt<'a> {
    pub(super) early: &'a mut super::early::Early,
    pub(super) owner: &'a std::sync::Arc<super::Loop>,
    pub(super) declared: &'a [crate::tools::AiTool],
    pub(super) held: bool,
    pub(super) served_by: (&'a str, &'a str),
    pub(super) told: &'a mut Metadata,
    /// The turn's span, which keeps what the generation told until it is
    /// counted.
    pub(super) span: Option<&'a super::spans::TurnSpan>,
}

/// Why a call never runs, whatever its tool.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Partial {
    /// The response was cut short over its arguments.
    Cut,
    /// The model wrote arguments that read as no object.
    Unreadable,
}

impl Generation {
    pub(super) fn remember_prefix(&self, prefix: &mut String) {
        if !self.text.is_empty() {
            prefix.clone_from(&self.text);
        }
    }

    pub(super) fn later_calls(&mut self, early: &super::Early) -> &mut [Called] {
        self.calls.get_mut(early.reads.len()..).unwrap_or_default()
    }

    /// Reads a provider's answer from its `stream`, to the stream's end,
    /// handing its text to `out` as it comes. A stream that ends without its
    /// done event is read whole all the same, its calls kept, with no finish
    /// reason and no usage, and one that goes on past its done event is read
    /// on, a failure there failing the generation as streamed, as Python's
    /// stream round reads it. A `Cancel` `steering` received stops the read
    /// at once, the provider's next event awaited or not, which is dropped
    /// with the stream (RFC §21.3); a
    /// done event whose usage the turn's price cannot read stops it there,
    /// the count that raises as Python's does at that event following.
    /// A generation under a response schema (`held`) holds its text until
    /// its first call or its end, which its provider checked: a failure, a
    /// stop or an end before either hands none of it (RFC §6.7, Python's
    /// `hold_until_checked`).
    ///
    /// # Errors
    ///
    /// Returns the provider's error, whether the stream had handed
    /// anything before it, and the text the room was handed.
    pub(super) async fn read(
        stream: ProviderStream<'_>,
        (steering, out, prefix, window, limits, provider_calls): Reading<'_>,
        attempt: Attempt<'_>,
    ) -> Result<Self, Failed> {
        let reading = (steering, out, prefix, &mut *window, limits, provider_calls);
        let result = Self::read_stream(stream, reading, attempt).await;
        window.text.flush();
        window.composition.close();
        result
    }

    /// Read one attempt; its caller closes composition before any retry,
    /// fallback or execution. Dropping the windows handles a cancelled read.
    async fn read_stream(
        mut stream: ProviderStream<'_>,
        (steering, out, prefix, window, limits, provider_calls): Reading<'_>,
        attempt: Attempt<'_>,
    ) -> Result<Self, Failed> {
        let (held, told) = (attempt.held, attempt.told);
        let told_to = (attempt.served_by, attempt.span);
        let mut transcript = RoundTranscript::new();
        let mut delivered = String::new();
        let mut replayed = Replayed::new(prefix);
        let mut holding = Vec::new();
        let mut calls = Vec::new();
        let mut served_calls = Vec::new();
        let mut served_results = Vec::new();
        let mut done = StreamDone::default();
        let mut reports = Vec::new();
        let (mut streamed, mut received, mut unpriced) = (false, false, false);
        loop {
            let Ok(next_event) = next_unless_cut(&mut stream, steering, attempt.early).await else {
                window.thinking.end();
                return Ok(Self::cut(transcript, delivered, (done, reports), told));
            };
            let Some(event) = next_event else { break };
            let event = match event {
                Ok(event) => event,
                Err(error) => {
                    window.thinking.end();
                    count_told(&mut done, &mut reports, told);
                    return Err(Failed {
                        error: Box::new(error),
                        streamed,
                        received,
                        delivered,
                        reports,
                    });
                }
            };
            received = true;
            streamed = streamed || hands_an_answer(&event, held);
            let read = (&mut transcript, &mut replayed, &mut delivered);
            match event {
                StreamEvent::TextDelta(delta) if held => holding.push(delta.text),
                StreamEvent::TextDelta(delta) => {
                    read_text(vec![delta.text], read, window, out).await;
                }
                StreamEvent::ToolCallDelta(delta) => {
                    window.thinking.end();
                    window.text.flush();
                    window.composition.add(delta);
                }
                // A whole call alone does not close the reasoning window.
                StreamEvent::ToolCall(call) => {
                    read_text(std::mem::take(&mut holding), read, window, out).await;
                    window.text.flush();
                    transcript.add_call(call.id.clone());
                    if provider_calls.takes(&call) {
                        let (call, result) = provider_calls.hand(call, steering, out).await;
                        served_calls.push(call);
                        served_results.push(result);
                    } else {
                        let tools = (attempt.owner, attempt.declared);
                        let reader = (steering, out, limits);
                        attempt.early.offer(tools, &call, calls.len(), reader).await;
                        if attempt.early.reads.len() == calls.len() + 1 {
                            attempt.early.announced_at = delivered.len();
                        }
                        calls.push(call);
                    }
                }
                StreamEvent::Done(ended) => {
                    read_text(std::mem::take(&mut holding), read, window, out).await;
                    unpriced = limits.cannot_price(&ended.usage);
                    take_done(ended, &mut done, &mut reports);
                    if unpriced {
                        break;
                    }
                }
                StreamEvent::Usage(now) => tell(now.usage, (&mut *told, told_to), out).await,
                // A delta with a signature or redacted data alone reaches no
                // reader; the round replays it all the same (RFC §6.4).
                StreamEvent::ThinkingDelta(delta) => {
                    transcript.add_thinking(&delta);
                    if !delta.thinking.is_empty() {
                        window.thinking.add(&delta.thinking);
                        out.give(Ok(TurnItem::Thinking(delta.thinking))).await;
                    }
                }
            }
        }
        finish_stream(window, unpriced, replayed, &mut delivered, out).await;
        let whole = count_told(&mut done, &mut reports, told);
        Ok(Self {
            text: transcript.text(),
            delivered,
            calls: read_calls(calls, attempt.early.calls.clone()),
            provider_calls: served_calls,
            provider_results: served_results,
            done,
            reports,
            whole,
            cancelled: false,
            thinking: String::new(),
            transcript,
        })
    }

    /// A generation a `Cancel` stopped before its provider handed anything:
    /// in a retry's backoff, while the router chose another provider, or
    /// before an attempt began; what the round's tries `told` counts.
    pub(super) fn cut_unread(told: &Metadata) -> Self {
        let nothing = (StreamDone::default(), Vec::new());
        Self::cut(RoundTranscript::new(), String::new(), nothing, told)
    }

    /// A generation a `Cancel` stopped after it said what `transcript`
    /// holds, `delivered` of its text handed to the room, and after the end
    /// `done` it handed, if any, its usage among `reports`; with none, what
    /// it `told` before counts.
    fn cut(
        transcript: RoundTranscript,
        delivered: String,
        (mut done, mut reports): (StreamDone, Vec<Metadata>),
        told: &Metadata,
    ) -> Self {
        let whole = count_told(&mut done, &mut reports, told);
        Self {
            text: transcript.text(),
            delivered,
            calls: Vec::new(),
            provider_calls: Vec::new(),
            provider_results: Vec::new(),
            done,
            reports,
            whole,
            cancelled: true,
            thinking: String::new(),
            transcript,
        }
    }

    /// The round as the next one replays it, its calls as the loop kept them,
    /// their intents taken: its reasoning, its text and its calls, in the
    /// order they came (RFC §6.4). `None` for calls it never made, which the
    /// loop's own never are: the round then reads from its text and its calls.
    pub(super) fn said(&self) -> Option<Vec<crate::provider::AiContentPart>> {
        let calls: Vec<AiToolCall> = self
            .provider_calls
            .iter()
            .cloned()
            .chain(self.calls.iter().map(Called::replayed))
            .collect();
        match self.transcript.parts(&calls) {
            Ok(parts) => Some(parts),
            Err(error) => {
                tracing::error!(target: "roomkit::ai", %error, "a round's replay lost its reasoning");
                None
            }
        }
    }
}

/// Whether `event` is part of the answer the room holds: reasoning is not,
/// nor is text a response schema holds (`held`), nor what the generation
/// told it used; a failure after any of them is tried again (RFC §6.4).
fn hands_an_answer(event: &StreamEvent, held: bool) -> bool {
    !(matches!(
        event,
        StreamEvent::ThinkingDelta(_) | StreamEvent::ToolCallDelta(_) | StreamEvent::Usage(_)
    ) || held && matches!(event, StreamEvent::TextDelta(_)))
}

/// A steering `Cancel` reached the loop: the read stops (RFC §21.3).
struct Cut;

/// The stream's next item, `None` at its end, unless a steering `Cancel`
/// reached the loop first: while the provider holds its next event, which
/// the cut drops with its wait, or as that event came (RFC §21.3).
async fn next_unless_cut(
    stream: &mut ProviderStream<'_>,
    steering: &Steering,
    early: &mut super::Early,
) -> Result<Option<Result<StreamEvent, ProviderError>>, Cut> {
    let next_event = tokio::select! {
        biased;
        () = steering.cancel_reached() => return Err(Cut),
        event = early.during(next(stream)) => event,
    };
    if next_event.is_some() && steering.cancelled() {
        return Err(Cut);
    }
    Ok(next_event)
}

/// Whether the generation's end reported its usage, its whole; when it did
/// not, what it `told` before counts, once: a cut's, a failure's, a done
/// event's without counters (RFC §6.4, Python's `_count_told`).
fn count_told(done: &mut StreamDone, reports: &mut Vec<Metadata>, told: &Metadata) -> bool {
    if !done.usage.is_empty() {
        return true;
    }
    if !told.is_empty() {
        done.usage.clone_from(told);
        reports.push(told.clone());
    }
    false
}

/// Who serves a generation, and the turn's span, which what it tells
/// reaches.
type ToldTo<'a> = ((&'a str, &'a str), Option<&'a super::spans::TurnSpan>);

/// Keeps what a generation told it used before its end as the round's
/// `told` and on the turn's span, and hands it to the reader as a partial
/// marker under the model and the provider that serve it, which the
/// generation's own replaces (RFC §6.4).
async fn tell(
    usage: Metadata,
    (told, ((model, provider), span)): (&mut Metadata, ToldTo<'_>),
    out: &Yielder<Result<TurnItem, ProviderError>>,
) {
    told.clone_from(&usage);
    if let Some(span) = span {
        span.told(&usage);
    }
    let marker = UsageMarker {
        usage,
        model: Some(model.to_owned()),
        provider: Some(provider.to_owned()),
        partial: true,
    };
    out.give(Ok(TurnItem::Usage(marker))).await;
}

/// Takes a done event `ended` as Python's stream round does: the last one
/// says how the generation ended, one with no usage leaving what an earlier
/// one reported, and each one's usage is kept among `reports`.
fn take_done(mut ended: StreamDone, done: &mut StreamDone, reports: &mut Vec<Metadata>) {
    if ended.usage.is_empty() {
        ended.usage = std::mem::take(&mut done.usage);
    } else {
        reports.push(ended.usage.clone());
    }
    *done = ended;
}

async fn finish_stream(
    window: &mut RoundWindows,
    unpriced: bool,
    mut replayed: Replayed<'_>,
    delivered: &mut String,
    out: &Yielder<Result<TurnItem, ProviderError>>,
) {
    window.thinking.end();
    // Python's loop raises at a usage it cannot price, past no `finish`.
    let finished = if unpriced {
        Vec::new()
    } else {
        replayed.finish()
    };
    window.text.add(&finished);
    deliver(finished, delivered, out).await;
    window.text.flush();
}

/// Reads the generation's `texts`, in order, into its `transcript`, past
/// what it `replayed` of the round before, handing the room what it
/// releases.
async fn read_text(
    texts: Vec<String>,
    (transcript, replayed, delivered): (&mut RoundTranscript, &mut Replayed<'_>, &mut String),
    window: &mut RoundWindows,
    out: &Yielder<Result<TurnItem, ProviderError>>,
) {
    for text in texts {
        window.thinking.end();
        transcript.add_text(&text);
        let released = replayed.add(text);
        window.text.add(&released);
        deliver(released, delivered, out).await;
    }
}

/// Hands `pieces` to the room, each in turn, and keeps them in
/// `delivered`.
async fn deliver(
    pieces: Vec<String>,
    delivered: &mut String,
    out: &Yielder<Result<TurnItem, ProviderError>>,
) {
    for piece in pieces.into_iter().filter(|piece| !piece.is_empty()) {
        delivered.push_str(&piece);
        out.give(Ok(TurnItem::Text(piece))).await;
    }
}

/// Withholds the text a round replays of the round of calls before it (a
/// model repeating `Let me look.` after a call) until new text or a
/// difference settles it: a prefix followed by new text is dropped, while
/// a generation that ends inside it gets it back, as it may be the whole
/// answer (RFC §6.4). Python's `_PrefixDeduplicator`.
struct Replayed<'a> {
    prefix: &'a str,
    active: bool,
    offset: usize,
    held: Vec<String>,
}

impl<'a> Replayed<'a> {
    fn new(prefix: &'a str) -> Self {
        Self {
            prefix,
            active: !prefix.is_empty(),
            offset: 0,
            held: Vec::new(),
        }
    }

    /// The pieces ready to hand to the room once `text` came.
    fn add(&mut self, text: String) -> Vec<String> {
        if !self.active {
            return vec![text];
        }
        let end = self.offset + text.len();
        let released = if end <= self.prefix.len() {
            if self.prefix.get(self.offset..end) == Some(text.as_str()) {
                self.offset = end;
                self.held.push(text);
                return Vec::new();
            }
            std::mem::take(&mut self.held)
                .into_iter()
                .chain([text])
                .collect()
        } else {
            let tail = self.prefix.get(self.offset..).unwrap_or_default();
            match text.strip_prefix(tail) {
                Some(rest) => vec![rest.to_owned()],
                None => std::mem::take(&mut self.held)
                    .into_iter()
                    .chain([text])
                    .collect(),
            }
        };
        self.active = false;
        self.held.clear();
        released
    }

    /// What it still holds, when no new text followed the prefix.
    fn finish(&mut self) -> Vec<String> {
        std::mem::take(&mut self.held)
    }
}

/// The calls of a response, as the loop reads them: the first
/// [`MAX_CALLS_PER_ROUND`], and, for one its provider marked `partial`, why it
/// never runs, for one under an id an earlier call of the round took, that it
/// is a duplicate. The calls past the bound are dropped before the round's
/// assistant message is written, so that no call reaches the model without its
/// result, and logged.
fn read_calls(calls: Vec<StreamToolCall>, mut prefix: Vec<Called>) -> Vec<Called> {
    log_dropped(&calls);
    let mut holders: HashSet<_> = prefix.iter().map(|c| c.call.id.clone()).collect();
    prefix.extend(
        calls
            .into_iter()
            .take(MAX_CALLS_PER_ROUND)
            .skip(prefix.len())
            .map(|given| {
                let duplicate = !holders.insert(given.id.clone());
                Called::announce(given, duplicate)
            }),
    );
    prefix
}

/// Logs the calls of a round past [`MAX_CALLS_PER_ROUND`], which never run:
/// how many, and the tools they named.
fn log_dropped(calls: &[StreamToolCall]) {
    let Some(dropped) = calls
        .get(MAX_CALLS_PER_ROUND..)
        .filter(|rest| !rest.is_empty())
    else {
        return;
    };
    let tools: BTreeSet<&str> = dropped.iter().map(|call| call.name.as_str()).collect();
    tracing::warn!(
        target: "roomkit::ai",
        requested = calls.len(),
        kept = MAX_CALLS_PER_ROUND,
        dropped = dropped.len(),
        tools = ?tools,
        "a round asked more tool calls than it runs, the rest dropped: the model is looping"
    );
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;

    use super::*;

    // Python hands AFTER_TOOL_ROUND the calls themselves, their `partial` and
    // `garbled` with them.
    #[test]
    fn a_call_that_never_runs_says_why_to_its_hook() {
        let read = |partial| {
            let called = Called {
                call: ToolCall::new("c1", "x", Metadata::new()),
                partial,
                metadata: Metadata::new(),
                duplicate: false,
                report: crate::tools::Occurrence::detached("c1"),
            };
            let call = called.replayed();
            (call.partial, call.garbled)
        };
        assert_eq!(read(None), (false, false));
        assert_eq!(read(Some(Partial::Cut)), (true, false));
        assert_eq!(read(Some(Partial::Unreadable)), (true, true));
    }

    // Python: tools/_turn_calls.py TurnCalls.announce: the first holds the id,
    // whatever it is, an empty one included, and only a later call under it is
    // a duplicate.
    #[test]
    fn only_a_later_call_under_an_id_is_a_duplicate() {
        let calls = ["c1", "c2", "c1", "", ""]
            .iter()
            .map(|id| StreamToolCall::new(*id, "now"))
            .collect();
        let read: Vec<(String, bool)> = read_calls(calls, Vec::new())
            .into_iter()
            .map(|called| (called.call.id, called.duplicate))
            .collect();
        assert_eq!(
            read,
            [
                ("c1".to_owned(), false),
                ("c2".to_owned(), false),
                ("c1".to_owned(), true),
                (String::new(), false),
                (String::new(), true),
            ]
        );
    }
}
