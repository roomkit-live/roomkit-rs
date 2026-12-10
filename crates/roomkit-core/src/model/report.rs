//! What happened outside the conversation (RFC §10.1.2): the report a
//! message carries, which makes it a `report` event, stored and shown to the
//! room, for the agents it addresses to judge.

use serde::{Deserialize, Serialize};

/// The metadata key under which a `report` event carries its report (RFC
/// §10.1.2), stamped from the typed field alone: the key a caller's metadata
/// or a parser set is dropped.
pub const REPORT: &str = "report";

/// The metadata key the pipeline stamps on a silent report (RFC §10.1.2
/// rule 4).
pub const SILENT: &str = "silent";

/// How urgent the source rated an event it reports (RFC §10.1.2), as a
/// desktop notification's urgency is: the integrator's to read, never the
/// framework's. Python's `Literal["low", "normal", "high", "critical"]`.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum ReportPriority {
    /// Worth knowing, not worth an interruption.
    Low,
    /// The default.
    #[default]
    Normal,
    /// Worth hearing soon.
    High,
    /// Worth hearing at once.
    Critical,
}

impl ReportPriority {
    /// The priority as its wire value: `low`, `normal`, `high`, `critical`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Low => "low",
            Self::Normal => "normal",
            Self::High => "high",
            Self::Critical => "critical",
        }
    }
}

/// What happened outside the conversation (RFC §10.1.2): a message carrying
/// it is committed as a `report` event, stored and shown to the room, which
/// the agents it addresses judge, free to say nothing.
///
/// The framework acts on neither `kind` nor `priority`: a source's decision,
/// a hook or a tool's gate reads them, in the same fields whatever the
/// source.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventReport {
    /// Where it comes from: the name of the source that emitted it, else the
    /// application's choice.
    pub source: String,
    /// What happened, in the source's words (`notification`,
    /// `file_created`).
    #[serde(default)]
    pub kind: String,
    /// How urgent the source rated it.
    #[serde(default)]
    pub priority: ReportPriority,
}

impl EventReport {
    /// The report of an event from `source`, of no kind, at the normal
    /// priority.
    pub fn new(source: impl Into<String>) -> Self {
        Self {
            source: source.into(),
            kind: String::new(),
            priority: ReportPriority::Normal,
        }
    }
}
