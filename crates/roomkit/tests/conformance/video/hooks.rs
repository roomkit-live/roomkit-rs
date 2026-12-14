use crate::ai_hooks::Scripted;
use base64::{Engine, engine::general_purpose::STANDARD};
use roomkit::video::{BridgeVideoEvent, VideoDetectionEvent, VideoSessionEvent, VisionEvent};
use serde_json::{Value, json};
impl<const START: bool> Scripted for VideoSessionEvent<START> {
    const MEMBER: &'static str = "video";
    fn record(&self) -> Value {
        json!({"participant_id":self.participant_id})
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl Scripted for VideoDetectionEvent {
    const MEMBER: &'static str = "video";
    fn record(&self) -> Value {
        json!({"participant_id":self.session.as_ref().map(|s|&s.participant_id),"kind":self.kind,"frame_sequence":self.frame_sequence,"labels":self.labels,"metadata":self.metadata,"confidence":self.confidence})
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl Scripted for BridgeVideoEvent {
    const MEMBER: &'static str = "video";
    fn record(&self) -> Value {
        json!({"participant_id":self.session.participant_id,"sequence":self.frame.sequence})
    }
    fn patched(mut self, patch: &Value) -> Result<Self, String> {
        self.frame.data = STANDARD
            .decode(
                patch["frame"]["data"]
                    .as_str()
                    .ok_or("missing frame bytes")?,
            )
            .map_err(|e| e.to_string())?
            .into();
        Ok(self)
    }
}
impl Scripted for VisionEvent {
    const MEMBER: &'static str = "video";
    fn record(&self) -> Value {
        json!({"participant_id":self.session.participant_id,"description":self.description,"labels":self.labels})
    }
    fn patched(mut self, patch: &Value) -> Result<Self, String> {
        macro_rules! change {
            ($field:ident) => {
                if let Some(v) = patch.get(stringify!($field)) {
                    self.$field = serde_json::from_value(v.clone()).map_err(|e| e.to_string())?;
                }
            };
        }
        change!(description);
        change!(confidence);
        change!(labels);
        change!(text);
        change!(faces);
        Ok(self)
    }
}
