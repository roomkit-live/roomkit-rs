//! Select a local frame before running expensive analysis.

/// The event requesting a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameTrigger {
    /// Voice activity started.
    Speech,
    /// A tool acted.
    Action,
    /// The model or host requested a frame.
    Request,
    /// A video filter reported a significant change.
    Change,
}

/// Enable specific observation triggers.
#[derive(Clone, Copy, Debug)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "each trigger is independently selectable"
)]
pub struct FrameSelection {
    /// Prepare a view while the user speaks.
    pub on_speech_start: bool,
    /// Show the effect of a tool.
    pub after_tool_action: bool,
    /// Allow an explicit frame request.
    pub on_request: bool,
    /// Include significant changes without an explicit request.
    pub on_change: bool,
}

impl Default for FrameSelection {
    fn default() -> Self {
        Self {
            on_speech_start: true,
            after_tool_action: true,
            on_request: true,
            on_change: false,
        }
    }
}

impl FrameSelection {
    /// Whether to process a frame for this event.
    pub fn accepts(&self, trigger: FrameTrigger) -> bool {
        match trigger {
            FrameTrigger::Speech => self.on_speech_start,
            FrameTrigger::Action => self.after_tool_action,
            FrameTrigger::Request => self.on_request,
            FrameTrigger::Change => self.on_change,
        }
    }
}

#[test]
fn significant_changes_require_opt_in() {
    let frames = FrameSelection::default();
    assert!(frames.accepts(FrameTrigger::Speech));
    assert!(frames.accepts(FrameTrigger::Action));
    assert!(frames.accepts(FrameTrigger::Request));
    assert!(!frames.accepts(FrameTrigger::Change));
}
