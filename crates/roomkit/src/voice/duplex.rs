//! Turn decisions and playback marks for interruptible cascades (RFC §12.4.1).

/// One user utterance overlapping one response.
#[derive(Default)]
pub struct DuplexTurn {
    candidate: String,
    closed: bool,
}

impl DuplexTurn {
    /// Start observing a new utterance.
    pub fn new() -> Self {
        Self::default()
    }

    /// Cut once on stop, a final yield, or two yields for the same opening.
    /// Other decisions (keep or wait) clear any provisional candidate.
    pub fn observe(&mut self, decision: &str, candidate: &str, is_final: bool) -> bool {
        if self.closed {
            return false;
        }
        let cut = decision == "stop"
            || (decision == "yield"
                && (is_final || (!candidate.is_empty() && self.candidate == candidate)));
        self.candidate.clear();
        if decision == "yield" && !cut {
            self.candidate.push_str(candidate);
        }
        self.closed = cut || is_final;
        cut
    }
}

/// One synthesized response, with its own monotone playback marks.
pub struct DuplexPlayback {
    text: String,
    marks: Vec<(u64, usize)>,
}

impl DuplexPlayback {
    /// Start a new response without any words confirmed.
    pub fn new(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            marks: Vec::new(),
        }
    }

    /// Record a completed source prefix. A rejection leaves all marks intact.
    pub fn mark(&mut self, prefix: &str, end_ms: u64) -> bool {
        if prefix.is_empty()
            || end_ms == 0
            || !self.text.starts_with(prefix)
            || self
                .marks
                .last()
                .is_some_and(|&(time, len)| end_ms < time || prefix.len() < len)
        {
            return false;
        }
        self.marks.push((end_ms, prefix.len()));
        true
    }

    /// Return the exact text completed at this playback position.
    pub fn heard(&self, played_ms: u64) -> &str {
        let count = self.marks.partition_point(|&(time, _)| time <= played_ms);
        let length = self
            .marks
            .get(..count)
            .and_then(|m| m.last())
            .map_or(0, |&(_, len)| len);
        self.text.get(..length).unwrap_or_default()
    }
}

impl std::fmt::Debug for DuplexTurn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuplexTurn")
            .field("closed", &self.closed)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for DuplexPlayback {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuplexPlayback")
            .field("marks", &self.marks.len())
            .finish_non_exhaustive()
    }
}
