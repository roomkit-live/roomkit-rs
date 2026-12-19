//! Realtime speech-to-speech channels and provider contracts (RFC §12.4).
mod webrtc;
pub use webrtc::{WebRtcAnswer, WebRtcOffer, WebRtcOfferOptions};
mod av;
mod bridge;
pub use av::{
    RealtimeAudioVideoChannel, RealtimeAudioVideoChannelOptions, RealtimeAudioVideoProvider,
    RealtimeVideoCallback,
};
pub use bridge::{BridgeConnectOptions, RealtimeAVBridge, RealtimeAVBridgeOptions};
mod reasoning;
pub use reasoning::*;
mod callbacks;
mod calls;
pub use callbacks::*;
mod channel;
mod conference;
pub use conference::{ConferenceRealtimeConfig, ConferenceToolBoundOptions};
mod flows;
mod host;
mod human;
pub mod tasks;
pub use flows::WaitIdleOptions;
mod connection;
pub use connection::SessionConnection;
mod ending;
pub use ending::HangUpOptions;
mod events;
mod lifecycle;
// Shared with the companion providers for synchronous error dispatch.
#[doc(hidden)]
pub use lifecycle::notify_realtime_error;
mod text;
pub use events::{
    DelegationTarget, RealtimeDelegationEvent, RealtimeErrorEvent, RealtimeSpeechEvent,
    RealtimeToolCallEvent, SpeechEventType,
};
pub use roomkit::voice::transcription::{RealtimeTranscriptionEvent, TranscriptionRole};
pub use text::SessionInjectTextOptions;
mod mock;
mod pipeline;
mod policy;
mod provider;
mod recovery;
mod search;
mod skills;
pub use skills::SkillDeliveryMode;
mod tools;
pub use tools::ConfigureOptions;

pub use channel::{RealtimeVoiceChannel, RealtimeVoiceChannelOptions, StartSessionOptions};
pub use mock::{
    MockCall, MockRealtimeAudioVideoProvider, MockRealtimeAudioVideoProviderOptions,
    MockRealtimeProvider, MockRealtimeProviderOptions, MockRealtimeTransport,
    SimulateDelegationOptions, SimulateTranscriptionOptions, SimulateUsageOptions,
};
pub use provider::{
    ConnectOptions, InjectImageOptions, InjectTextOptions, InjectionStatus, RealtimeErrorCallback,
    RealtimeVoiceProvider, ReconfigureOptions, ReconfigureSessionOptions, VoiceInjectionResult,
};
// Python's names of `roomkit/voice/realtime/provider.py` its package does not
// export, which the providers read (RFC §12.4).
#[doc(hidden)]
pub use provider::{EVENT_INTENT, placed_intent};
