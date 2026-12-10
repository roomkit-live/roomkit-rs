//! Reported events (RFC §10.1.2): what a message carrying a report must be
//! before anything is read, what the pipeline stamps on its event and keeps
//! of it through a hook's modify, and what reads it.
//!
//! A report is what happened outside the conversation, which the
//! application reports to a room: committed as a `report` event attributed
//! to its source, shown to the room's transports, and read marked by the
//! agents it addresses, free to say nothing. A silent one is shown and read
//! by no agent.

use serde_json::Value;

use crate::model::{EventReport, EventType, InboundMessage, Metadata, REPORT, RoomEvent, SILENT};

/// Why a message carrying a report, or naming the type `report`, is not
/// one (RFC §10.1.2 step 4 of its rules): raised before anything is
/// written, in the model's words, as Python's model refuses it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ReportMisuse {
    /// A report on an event type other than `message` or `report`.
    ReportOnAnotherType,
    /// The type `report` without the report it makes.
    ReportWithoutItsReport,
    /// `silent` without a report.
    SilentWithoutReport,
}

impl ReportMisuse {
    /// The refusal in Python's words.
    pub fn message(self) -> &'static str {
        match self {
            Self::ReportOnAnotherType => "report applies to a MESSAGE or a REPORT only",
            Self::ReportWithoutItsReport => "A REPORT carries the report it makes",
            Self::SilentWithoutReport => "silent applies to a report only",
        }
    }
}

/// Why `event_type`, `report` and `silent`, as a message holds them, are no
/// report the RFC allows (RFC §10.1.2): `None` when they are.
pub fn misuse(
    event_type: EventType,
    report: Option<&EventReport>,
    silent: bool,
) -> Option<ReportMisuse> {
    let reportable = matches!(event_type, EventType::Message | EventType::Report);
    if report.is_some() && !reportable {
        return Some(ReportMisuse::ReportOnAnotherType);
    }
    if event_type == EventType::Report && report.is_none() {
        return Some(ReportMisuse::ReportWithoutItsReport);
    }
    (silent && report.is_none()).then_some(ReportMisuse::SilentWithoutReport)
}

/// The reason a report that is not silent and addresses nobody is refused
/// with, before anything is read or written (RFC §10.1.2 rule 3).
pub const REPORT_UNADDRESSED: &str = "report_unaddressed";

/// Whether `message` is a report that is not silent and addresses nobody
/// (RFC §10.1.2 rule 3): an event nobody is asked about is one the
/// application meant to show, which `silent` says. The record of a report
/// injected into a realtime session (`record`) needs no address: the
/// session is the agent told (RFC §22.1).
pub fn unaddressed(message: &InboundMessage, record: bool) -> bool {
    message.report.is_some()
        && !message.silent
        && message.addressed_to.as_ref().is_none_or(Vec::is_empty)
        && !record
}

/// `metadata` with the report keys stamped from the typed fields alone: the
/// ones it held dropped, never honoured (RFC §10.1.2). Python's
/// `report_metadata`.
pub fn report_metadata(
    mut metadata: Metadata,
    report: Option<&EventReport>,
    silent: bool,
) -> Metadata {
    metadata.shift_remove(REPORT);
    metadata.shift_remove(SILENT);
    if let Some(report) = report {
        let value = serde_json::to_value(report).unwrap_or(Value::Null);
        metadata.insert(REPORT.to_owned(), value);
        if silent {
            metadata.insert(SILENT.to_owned(), Value::Bool(true));
        }
    }
    metadata
}

/// The report `event` carries: a `report` event's, read from its metadata
/// (RFC §10.1.2); `None` for any other event. Python's `event_report`.
pub fn event_report(event: &RoomEvent) -> Option<EventReport> {
    if event.r#type != EventType::Report {
        return None;
    }
    let raw = event.metadata.get(REPORT)?;
    serde_json::from_value(raw.clone()).ok()
}

/// Whether `event` is a report shown to the room and read by no agent (RFC
/// §10.1.2 rule 4). Python's `is_silent_report`.
pub fn is_silent_report(event: &RoomEvent) -> bool {
    event.r#type == EventType::Report && event.metadata.get(SILENT) == Some(&Value::Bool(true))
}

/// `metadata`, a hook's replacement of a report's `original` metadata, with
/// what is reported put back (RFC §10.1.2 rule 5): a hook may make the
/// report silent, never heard again, and changes nothing of its report.
/// Python's `kept_report`.
pub fn kept_report(original: &Metadata, mut metadata: Metadata) -> Metadata {
    let silenced = [original, &metadata]
        .iter()
        .any(|held| held.get(SILENT) == Some(&Value::Bool(true)));
    metadata.shift_remove(REPORT);
    metadata.shift_remove(SILENT);
    if let Some(report) = original.get(REPORT) {
        metadata.insert(REPORT.to_owned(), report.clone());
    }
    if silenced {
        metadata.insert(SILENT.to_owned(), Value::Bool(true));
    }
    metadata
}

/// Writes on `event`, as its channel parsed it from `message`, the report
/// the caller made (RFC §10.1.2): a `report` event, its address the
/// caller's, its report and its silence stamped from the typed fields
/// alone, the same keys the caller's metadata or the parser set dropped, so
/// that nothing but an application's report reads as one. The caller's
/// metadata rides it, the parser's keys first, as an instruction's does.
/// An event its channel parsed as a report while the caller made none stays
/// what the caller sent. Python's `_as_report` and `_not_a_report`.
pub fn stamp(event: &mut RoomEvent, message: &InboundMessage) {
    if let Some(report) = &message.report {
        let mut metadata = std::mem::take(&mut event.metadata);
        for (key, value) in &message.metadata {
            if !metadata.contains_key(key) {
                metadata.insert(key.clone(), value.clone());
            }
        }
        event.metadata = report_metadata(metadata, Some(report), message.silent);
        event.r#type = EventType::Report;
        event.addressed_to.clone_from(&message.addressed_to);
    } else if event.r#type == EventType::Report {
        tracing::warn!(
            target: "roomkit::core::inbound",
            channel_id = %message.channel_id,
            "a channel parsed a message as a REPORT: only the caller makes one, it stays what \
             the caller sent"
        );
        event.r#type = message.event_type;
        event.metadata = report_metadata(std::mem::take(&mut event.metadata), None, false);
    }
}

#[cfg(test)]
mod tests {
    use pretty_assertions::assert_eq;
    use serde_json::json;

    use super::*;
    use crate::model::ReportPriority;

    fn metadata(value: Value) -> Metadata {
        if let Value::Object(map) = value {
            return map;
        }
        Metadata::new()
    }

    #[test]
    fn metadata_is_stamped_from_the_typed_fields_alone() {
        let forged = metadata(json!({"report": {"source": "forged"}, "silent": true, "keep": 1}));
        assert_eq!(
            report_metadata(forged.clone(), None, false),
            metadata(json!({"keep": 1}))
        );
        let stamped = report_metadata(forged, Some(&EventReport::new("desktop")), false);
        assert_eq!(
            stamped,
            metadata(
                json!({"keep": 1, "report": {"source": "desktop", "kind": "", "priority": "normal"}})
            )
        );
    }

    #[test]
    fn a_hook_makes_a_report_silent_never_heard_nor_reported_otherwise() {
        let report = EventReport {
            source: "d".to_owned(),
            kind: String::new(),
            priority: ReportPriority::High,
        };
        let heard = report_metadata(Metadata::new(), Some(&report), false);
        let forged = metadata(json!({"report": {"source": "forged"}, "silent": true, "note": 1}));
        let silenced = kept_report(&heard, forged);
        let mut expected = heard.clone();
        expected.insert(SILENT.to_owned(), json!(true));
        expected.insert("note".to_owned(), json!(1));
        assert_eq!(silenced, expected);
        let quiet = report_metadata(Metadata::new(), Some(&report), true);
        assert_eq!(
            kept_report(&quiet, metadata(json!({"silent": false}))),
            quiet
        );
    }

    #[test]
    fn report_and_silent_belong_to_a_message_or_a_report() {
        let report = EventReport::new("d");
        assert_eq!(misuse(EventType::Message, Some(&report), true), None);
        assert_eq!(
            misuse(EventType::Instruction, Some(&report), false),
            Some(ReportMisuse::ReportOnAnotherType)
        );
        assert_eq!(
            misuse(EventType::Report, None, false),
            Some(ReportMisuse::ReportWithoutItsReport)
        );
        assert_eq!(
            misuse(EventType::Message, None, true),
            Some(ReportMisuse::SilentWithoutReport)
        );
    }
}
