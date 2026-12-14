//! What the room's hooks observe from public voice payloads.
use crate::ai_hooks::Scripted;
use roomkit::voice::VoiceSession;
use roomkit::voice::{AudioLevelEvent, BargeInEvent, PartialTranscriptionEvent, SpeechBoundary};
use roomkit_realtime::{RealtimeDelegationEvent, RealtimeTranscriptionEvent};
use serde_json::{Value, json};

fn voice(session: &VoiceSession) -> Value {
    json!({"session_id":session.id,"participant_id":session.participant_id,"room_id":session.room_id,"channel_id":session.channel_id})
}

impl<const START: bool> Scripted for SpeechBoundary<START> {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        voice(&self.0)
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl<const INPUT: bool> Scripted for AudioLevelEvent<INPUT> {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["level_db"] = json!(self.level_db);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}

impl Scripted for roomkit::voice::VadSilenceEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["silence_duration_ms"] = json!(self.silence_duration_ms);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}

impl Scripted for roomkit::voice::VadAudioLevelEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["level_db"] = json!(self.level_db);
        v["is_speech"] = json!(self.is_speech);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}

macro_rules! recording {
    ($event:ty $(,$extra:ident)?) => {
        impl Scripted for $event {
            const MEMBER: &'static str = "voice";
            fn record(&self) -> Value {
                if self.session.is_none(){
                    return json!({"room_id":self.room_id,"recording_id":self.id $(,stringify!($extra):self.$extra)?});
                }
                let mut v = self.session.as_deref().map_or_else(|| json!({}), voice);
                v["id"] = json!(self.id);
                v
            }
            fn member(&self)->&'static str{if self.session.is_some(){Self::MEMBER}else{"recording"}}
            fn patched(self, _: &Value) -> Result<Self, String> {
                Ok(self)
            }
        }
    };
}
recording!(roomkit::voice::RecordingStartedEvent);
recording!(roomkit::voice::RecordingStoppedEvent, urls);

impl Scripted for roomkit::voice::DtmfDetectedEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["digit"] = json!(self.digit);
        v["redacted_digit"] = json!(self.redacted_digit);
        v["duration_ms"] = json!(self.duration_ms);
        v["confidence"] = json!(self.confidence);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
macro_rules! voice_text_verdict {
    ($event:ty) => {
        impl Scripted for $event {
            const MEMBER: &'static str = "voice";
            fn record(&self) -> Value {
                let mut v = voice(&self.session);
                v["text"] = json!(self.text);
                v["confidence"] = json!(self.confidence);
                v
            }
            fn patched(self, _: &Value) -> Result<Self, String> {
                Ok(self)
            }
        }
    };
}
voice_text_verdict!(roomkit::voice::BackchannelEvent);
voice_text_verdict!(roomkit::voice::TurnCompleteEvent);
voice_text_verdict!(roomkit::voice::TurnIncompleteEvent);
impl Scripted for roomkit::voice::TtsCancelledEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["text"] = json!(self.text);
        v["reason"] = json!(self.reason);
        v["audio_position_ms"] = json!(self.audio_position_ms);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}

impl Scripted for BargeInEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["interrupted_text"] = json!(self.interrupted_text);
        v["audio_position_ms"] = json!(self.audio_position_ms);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl Scripted for PartialTranscriptionEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["text"] = json!(self.text);
        v["role"] = json!(self.role);
        v["confidence"] = json!(self.confidence);
        v["is_stable"] = json!(self.is_stable);
        v["language"] = json!(self.language);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl Scripted for RealtimeDelegationEvent {
    const MEMBER: &'static str = "delegation";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["delegation_id"] = json!(self.delegation_id);
        v["target"] = json!(self.target);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl Scripted for roomkit::voice::TranscriptionEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["speaker"] = json!(self.speaker);
        v["speaker_epoch"] = json!(self.speaker_epoch);
        v["sender_name"] = json!(self.sender_name);
        v["language"] = json!(self.language);
        if let Some(id) = &self.participant_id {
            v["participant_id"] = json!(id);
        }
        v["text"] = json!(self.text);
        v
    }
    fn patched(mut self, patch: &Value) -> Result<Self, String> {
        if let Some(text) = patch.get("text") {
            self.text = serde_json::from_value(text.clone()).map_err(|e| e.to_string())?;
        }
        if let Some(name) = patch.get("sender_name") {
            self.sender_name = serde_json::from_value(name.clone()).map_err(|e| e.to_string())?;
        }
        if let Some(id) = patch.get("participant_id") {
            self.participant_id = serde_json::from_value(id.clone()).map_err(|e| e.to_string())?;
        }
        Ok(self)
    }
}
impl Scripted for roomkit::voice::BridgeAudioEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        voice(&self.session)
    }
    fn patched(mut self, patch: &Value) -> Result<Self, String> {
        use base64::Engine as _;
        if let Some(data) = patch["frame"]["data"].as_str() {
            self.frame.data = base64::engine::general_purpose::STANDARD
                .decode(data)
                .map_err(|e| e.to_string())?
                .into();
        }
        Ok(self)
    }
}
impl Scripted for roomkit::voice::TtsText<false> {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        json!({"text": self.0})
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl Scripted for roomkit::voice::SpeakerChangeEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["speaker_id"] = json!(self.speaker_id);
        v["source"] = json!(self.source);
        v["confidence"] = json!(self.confidence);
        v["is_new_speaker"] = json!(self.is_new_speaker);
        v["speaker_epoch"] = json!(self.speaker_epoch);
        v
    }
    fn patched(self, _: &Value) -> Result<Self, String> {
        Ok(self)
    }
}
impl Scripted for roomkit::voice::TtsText<true> {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        json!({"text":self.0})
    }
    fn patched(self, patch: &Value) -> Result<Self, String> {
        serde_json::from_value(patch.get("text").unwrap_or(patch).clone())
            .map(Self)
            .map_err(|e| e.to_string())
    }
}
impl Scripted for RealtimeTranscriptionEvent {
    const MEMBER: &'static str = "voice";
    fn record(&self) -> Value {
        let mut v = voice(&self.session);
        v["text"] = json!(self.text);
        v["role"] = json!(self.role);
        v["is_final"] = json!(self.is_final);
        v["was_barge_in"] = json!(self.was_barge_in);
        v
    }
    fn patched(mut self, patch: &Value) -> Result<Self, String> {
        if let Some(text) = patch.get("text") {
            self.text = serde_json::from_value(text.clone()).map_err(|e| e.to_string())?;
        }
        Ok(self)
    }
}

// The same handler types serve kit, room and hook-engine registrations.
macro_rules! register {
    ($run:expr, $hook:expr, $trigger:expr, $apply:ident) => {{
        use crate::ai_hooks::turn_hook_handler;
        use roomkit::HookTrigger;
        use roomkit::voice::{
            AudioLevelEvent, BargeInEvent, PartialTranscriptionEvent, SpeechBoundary,
        };
        use roomkit_realtime::{RealtimeDelegationEvent, RealtimeTranscriptionEvent};
        match $trigger {
            HookTrigger::OnRecordingStarted if $run.has_conference => {
                Some($apply!(turn_hook_handler::<
                    roomkit::ConferenceRecordingStarted,
                >($hook, $run)))
            }
            HookTrigger::OnRecordingStopped if $run.has_conference => {
                Some($apply!(turn_hook_handler::<
                    roomkit::ConferenceRecordingStopped,
                >($hook, $run)))
            }
            HookTrigger::OnRecordingStarted => Some($apply!(turn_hook_handler::<
                roomkit::voice::RecordingStartedEvent,
            >($hook, $run))),
            HookTrigger::OnRecordingStopped => Some($apply!(turn_hook_handler::<
                roomkit::voice::RecordingStoppedEvent,
            >($hook, $run))),
            HookTrigger::OnSpeechStart | HookTrigger::OnSpeechEnd if $run.has_conference => None,
            HookTrigger::OnTranscription if $run.has_conference => Some($apply!(
                turn_hook_handler::<roomkit::ConferenceTranscription>($hook, $run)
            )),
            HookTrigger::OnSpeechStart => Some($apply!(turn_hook_handler::<SpeechBoundary<true>>(
                $hook, $run
            ))),
            HookTrigger::OnSpeechEnd => Some($apply!(turn_hook_handler::<SpeechBoundary<false>>(
                $hook, $run
            ))),
            HookTrigger::OnVadSilence => Some($apply!(turn_hook_handler::<
                roomkit::voice::VadSilenceEvent,
            >($hook, $run))),
            HookTrigger::OnVadAudioLevel => Some($apply!(turn_hook_handler::<
                roomkit::voice::VadAudioLevelEvent,
            >($hook, $run))),
            HookTrigger::OnInputAudioLevel => Some($apply!(turn_hook_handler::<
                AudioLevelEvent<true>,
            >($hook, $run))),
            HookTrigger::OnOutputAudioLevel => Some($apply!(turn_hook_handler::<
                AudioLevelEvent<false>,
            >($hook, $run))),
            HookTrigger::OnRealtimeDelegation => Some($apply!(turn_hook_handler::<
                RealtimeDelegationEvent,
            >($hook, $run))),
            HookTrigger::OnDtmf => Some($apply!(turn_hook_handler::<
                roomkit::voice::DtmfDetectedEvent,
            >($hook, $run))),
            HookTrigger::OnTurnComplete => Some($apply!(turn_hook_handler::<
                roomkit::voice::TurnCompleteEvent,
            >($hook, $run))),
            HookTrigger::OnTurnIncomplete => Some($apply!(turn_hook_handler::<
                roomkit::voice::TurnIncompleteEvent,
            >($hook, $run))),
            HookTrigger::OnBackchannel => Some($apply!(turn_hook_handler::<
                roomkit::voice::BackchannelEvent,
            >($hook, $run))),
            HookTrigger::OnTtsCancelled => Some($apply!(turn_hook_handler::<
                roomkit::voice::TtsCancelledEvent,
            >($hook, $run))),
            HookTrigger::OnBargeIn if $run.has_conference => {
                Some($apply!(turn_hook_handler::<roomkit::ConferenceBargeIn>(
                    $hook, $run
                )))
            }
            HookTrigger::OnBargeIn => Some($apply!(turn_hook_handler::<BargeInEvent>($hook, $run))),
            HookTrigger::OnPartialTranscription => Some($apply!(turn_hook_handler::<
                PartialTranscriptionEvent,
            >($hook, $run))),
            HookTrigger::OnTranscription if !crate::run::lock(&$run.voice_channels).is_empty() => {
                Some($apply!(turn_hook_handler::<RealtimeTranscriptionEvent>(
                    $hook, $run
                )))
            }
            HookTrigger::OnTranscription => Some($apply!(turn_hook_handler::<
                roomkit::voice::TranscriptionEvent,
            >($hook, $run))),
            HookTrigger::OnSpeakerChange => Some($apply!(turn_hook_handler::<
                roomkit::voice::SpeakerChangeEvent,
            >($hook, $run))),
            HookTrigger::AfterTts => Some($apply!(turn_hook_handler::<
                roomkit::voice::TtsText<false>,
            >($hook, $run))),
            HookTrigger::OnVideoSessionStarted => Some($apply!(turn_hook_handler::<
                roomkit::video::VideoSessionEvent<true>,
            >($hook, $run))),
            HookTrigger::OnVideoSessionEnded => Some($apply!(turn_hook_handler::<
                roomkit::video::VideoSessionEvent<false>,
            >($hook, $run))),
            HookTrigger::OnVideoDetection => Some($apply!(turn_hook_handler::<
                roomkit::video::VideoDetectionEvent,
            >($hook, $run))),
            HookTrigger::BeforeBridgeVideo => Some($apply!(turn_hook_handler::<
                roomkit::video::BridgeVideoEvent,
            >($hook, $run))),
            HookTrigger::OnVisionResult => Some($apply!(turn_hook_handler::<
                roomkit::video::VisionEvent,
            >($hook, $run))),
            HookTrigger::BeforeBridgeAudio => Some($apply!(turn_hook_handler::<
                roomkit::voice::BridgeAudioEvent,
            >($hook, $run))),
            HookTrigger::BeforeTts => Some($apply!(turn_hook_handler::<
                roomkit::voice::TtsText<true>,
            >($hook, $run))),
            _ => None,
        }
    }};
}
pub(crate) use register;

pub(crate) async fn add_room(
    run: &std::sync::Arc<crate::run::Run>,
    kit: &crate::Kit,
    room: &roomkit::model::RoomId,
    hook: &Value,
    trigger: roomkit::HookTrigger,
    execution: roomkit::HookExecution,
    options: &roomkit::AddRoomHookOptions,
) -> Option<Result<(), roomkit::RoomKitError>> {
    macro_rules! attach {
        ($handler:expr) => {
            kit.add_room_hook(room, trigger, execution, $handler, options.clone())
                .await
                .map(drop)
        };
    }
    register!(run, hook, trigger, attach)
}
