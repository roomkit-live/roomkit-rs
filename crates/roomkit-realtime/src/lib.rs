//! Realtime speech-to-speech channels and provider contracts (RFC §12.4).
mod channel;
mod connection;
pub use connection::SessionConnection;
mod events;
mod lifecycle;
pub use events::{
    DelegationTarget, RealtimeDelegationEvent, RealtimeErrorEvent, RealtimeSpeechEvent,
    RealtimeToolCallEvent, RealtimeTranscriptionEvent, SpeechEventType, TranscriptionRole,
};
mod mock;
mod provider;
mod tools;

pub use channel::{RealtimeVoiceChannel, RealtimeVoiceChannelOptions, StartSessionOptions};
pub use mock::{
    MockCall, MockRealtimeProvider, MockRealtimeProviderOptions, MockRealtimeTransport,
};
pub use provider::{
    ConnectOptions, InjectTextOptions, InjectionStatus, RealtimeErrorCallback,
    RealtimeVoiceProvider, ReconfigureOptions, ReconfigureSessionOptions, VoiceInjectionResult,
};
