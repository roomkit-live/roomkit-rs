//! Accepted session references for standalone pipeline activation.
use crate::voice::VoiceSession;
use std::{borrow::Borrow, sync::Arc};

/// A borrowed session can be processed inline. An `Arc<VoiceSession>` also lets
/// the pipeline retain the original session for recording notifications at close.
pub trait PipelineSession: Borrow<VoiceSession> {
    /// Shared ownership when the caller can lend it to the recording.
    fn shared_session(&self) -> Option<&Arc<VoiceSession>> {
        None
    }
}

impl PipelineSession for VoiceSession {}
impl PipelineSession for Box<VoiceSession> {}
impl PipelineSession for std::rc::Rc<VoiceSession> {}
impl PipelineSession for &VoiceSession {}
impl PipelineSession for &mut VoiceSession {}

impl PipelineSession for Arc<VoiceSession> {
    fn shared_session(&self) -> Option<&Arc<VoiceSession>> {
        Some(self)
    }
}
