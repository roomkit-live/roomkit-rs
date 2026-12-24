//! Voice sessions and the audio transport shared by voice channels (RFC §12.2).

pub(crate) fn is_realtime_voice(kind: &crate::model::ChannelType) -> bool {
    use crate::model::ChannelType;
    [
        ChannelType::REALTIME_VOICE,
        ChannelType::REALTIME_AUDIO_VIDEO,
    ]
    .contains(kind)
}

mod duplex;
pub use duplex::{DuplexPlayback, DuplexTurn};
mod speech_gate;
pub use speech_gate::SpeechGate;
mod aec;
pub use aec::AecProvider;
mod audio;
mod capture;
mod focus;
pub use capture::{
    AudioCaptureSource, CaptureBuffer, CaptureFrameCallback, CaptureMark, CaptureOptions,
    CaptureSubscribeOptions, CaptureSubscription, FeedBlocksOptions, MockCaptureSource, WakeWord,
    WakeWordDetection, WakeWordDetector, WakeWordListener, WakeWordListenerOptions,
};
pub use focus::{
    AudioFocus, AudioFocusConfig, AudioFocusOptions, DuckingCall, DuckingProvider,
    MockDuckingProvider, MockDuckingProviderOptions,
};
mod events;
pub use events::{
    AudioLevelEvent, BackchannelEvent, BargeInEvent, BridgeAudioEvent, BridgeAudioEventOptions,
    PartialTranscriptionEvent, PartialTranscriptionEventOptions, RecordingStartedEvent,
    RecordingStoppedEvent, SpeechBoundary, TranscriptionEvent, TranscriptionEventOptions,
    TtsCancelledEvent, TtsText, TurnCompleteEvent, TurnIncompleteEvent, VadAudioLevelEvent,
    VadSilenceEvent,
};
pub(crate) mod channel;
pub use channel::{
    FlushSttOptions, HangUpOptions, InterruptAllOptions, InterruptOptions, PlayOptions,
    SendDtmfOptions, TtsContextConfig, VoiceChannel, VoiceChannelOptions, VoiceChannelSession,
    WaitPlaybackDoneOptions, WavSource,
};
pub use channel::{JoinOptions, SpeakerChangeEvent};
mod context;
mod ending;
pub use ending::{SessionEndReason, SessionEnding};
#[doc(hidden)]
pub mod tools;
pub use context::{get_current_voice_session, within_voice_session};
mod bridge;
pub(crate) mod seats;
pub use bridge::{AudioBridge, AudioBridgeConfig, MixerProvider};
mod capabilities;
mod host;
#[doc(hidden)]
pub mod orchestration;
pub use host::{
    EVENT_INTENT, InjectionStatus, RealtimeModelHost, SessionInjectTextOptions,
    VoiceInjectionResult, WaitIdleOptions, hosts_realtime_model,
};
pub mod interruption;
pub mod pipeline;
pub use capabilities::{VoiceCapability, VoiceInfo};
#[doc(inline)]
pub use interruption::{InterruptionConfig, InterruptionStrategy};
#[doc(inline)]
pub use pipeline::{
    AgcConfig, AgcProvider, AudioPipeline, AudioPipelineContract, AudioPipelineOptions,
    AudioPostProcessor, AudioRecorder, BackchannelContext, BackchannelDecision,
    BackchannelDetector, DtmfDetectedEvent, DtmfDetector, DtmfEvent, PhraseBackchannelDetector,
    PhraseBackchannelDetectorOptions, RecordingChannelMode, RecordingConfig, RecordingHandle,
    RecordingMode, RecordingResult, RecordingTrigger, ResamplerProvider, SimpleAgcProvider,
    SimpleAgcProviderOptions, TurnContext, TurnDecision, TurnDetector, TurnEntry,
};
mod session;
mod session_span;
mod stt;
mod tts;
#[doc(hidden)]
pub use session_span::RecoveredToolSpan;
pub use stt::{
    SpeakerSegment, StreamingSttAdapter, StreamingSttAdapterOptions, StreamingSttConfig, SttAudio,
    SttLanguageLock, SttLanguageLockOptions, SttMode, SttProvider, TranscriptCursor,
    TranscriptionResult,
};
pub(crate) use tts::refusal;
pub use tts::{
    ConversationTurn, CustomVoice, DesignVoiceOptions, DialogueTurn, ReplicateVoiceOptions,
    StreamingTtsAdapter, TtsContext, TtsContextLevel, TtsMode, TtsProvider, TtsStreamFilter,
    VoiceConsentError, VoiceLibrary, VoiceLibraryAudio, check_dialogue, dialogue_transcript,
    filter_voices,
};
#[doc(hidden)]
pub mod transcription;
mod wiring;
pub(crate) use wiring::{admit, observe, within_delivery, within_event};

pub use audio::{AudioChunk, AudioFormat, AudioFrame, AudioFrameError, AudioFrameOptions};
#[doc(hidden)]
pub use session::RealtimeBinding;
pub use session::{
    ParseVoiceSessionOptions, VoiceSession, VoiceSessionEndedError, VoiceSessionOptions,
    VoiceSessionState, parse_voice_session,
};

use std::any::Any;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::ChannelError;
use bytes::Bytes;
use futures_core::Stream;

/// The connection supplied by the application to its voice transport.
/// A transport can recover its concrete connection with `downcast`.
pub type VoiceConnection = Arc<dyn Any + Send + Sync>;

/// A transport operation whose completion or error is observed by the channel.
pub type VoiceFuture<'a, T = ()> =
    Pin<Box<dyn Future<Output = Result<T, ChannelError>> + Send + 'a>>;

/// The two inputs to Python's `VoiceBackend.send_audio` (RFC §12.2).
pub enum VoiceAudio<'a> {
    /// A complete block of audio.
    Bytes(Bytes),
    /// A stream of decoded audio chunks; a failure ends the stream.
    Stream(Pin<Box<dyn Stream<Item = Result<AudioChunk, ChannelError>> + Send + 'a>>),
}

impl std::fmt::Debug for VoiceAudio<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Bytes(data) => f.debug_tuple("Bytes").field(&data.len()).finish(),
            Self::Stream(_) => f.write_str("Stream(..)"),
        }
    }
}

/// PCM bytes received from a client or realtime provider (RFC §12.2).
pub type AudioReceivedCallback =
    Arc<dyn Fn(Arc<VoiceSession>, Bytes) -> VoiceFuture<'static> + Send + Sync>;

/// A PCM block observed at playback time for its session.
pub type AudioPlayedCallback = Arc<dyn Fn(Arc<VoiceSession>, &AudioFrame) + Send + Sync>;

type AecTapCallback = Arc<dyn Fn(Arc<VoiceSession>, &str, &AudioFrame) + Send + Sync>;

/// A notification from a transport whose client disconnected.
pub type TransportDisconnectCallback = Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>;

type SpeakerCallback = Arc<dyn Fn(Arc<VoiceSession>, pipeline::DiarizationResult) + Send + Sync>;
type ProtocolTraceCallback = Arc<dyn Fn(crate::model::Metadata) + Send + Sync>;

/// The application transport for a voice session (RFC §12.2, §12.4).
pub trait VoiceBackend: Send + Sync + 'static {
    /// The transport's name.
    fn name(&self) -> &str;
    /// Whether attaching the channel opens a local session.
    fn auto_connect(&self) -> bool {
        false
    }
    /// Establish an outbound transport connection.
    fn connect<'a>(
        &'a self,
        _room_id: &'a crate::model::RoomId,
        _participant_id: &'a crate::model::ParticipantId,
        _channel_id: &'a crate::model::ChannelId,
        metadata: Option<crate::model::Metadata>,
    ) -> VoiceFuture<'a, Arc<VoiceSession>> {
        drop(metadata);
        Box::pin(async {
            Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "voice backend cannot originate sessions",
            )
            .into())
        })
    }
    /// Start receiving after the kit has bound an outgoing call.
    fn start_listening<'a>(&'a self, _session: &'a VoiceSession) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Register for keypad events carried by the signaling protocol.
    fn on_dtmf_received(
        &self,
        _callback: Arc<dyn Fn(Arc<VoiceSession>, DtmfEvent) + Send + Sync>,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        None
    }
    /// Find a session tracked by the transport.
    fn get_session(&self, _session_id: &str) -> Option<Arc<VoiceSession>> {
        None
    }
    /// Active transport sessions in one room.
    fn list_sessions(&self, _room_id: &crate::model::RoomId) -> Vec<Arc<VoiceSession>> {
        Vec::new()
    }
    /// Current input receiver, when the transport exposes it.
    fn audio_received_callback(&self) -> Option<AudioReceivedCallback> {
        None
    }
    /// Register a notification for newly usable audio paths.
    /// Return an unsubscribe handle when registered. Returning `None` selects
    /// the session's transition to [`VoiceSessionState::Active`] as the signal.
    fn on_session_ready(
        &self,
        _callback: Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        None
    }
    /// Register a transport speaker-label observer.
    fn on_speaker_change(&self, _callback: SpeakerCallback) -> Option<Box<dyn FnOnce() + Send>> {
        None
    }
    /// Attach or detach the protocol trace observer.
    fn set_trace_emitter(&self, _emitter: Option<ProtocolTraceCallback>) {}
    /// Gate provider input independently of microphone mute.
    fn set_input_gated(&self, _session: &VoiceSession, _gated: bool) {}
    /// Discard the queued utterance.
    fn cancel_audio<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a, bool> {
        Box::pin(async move {
            self.interrupt(session);
            Ok(true)
        })
    }
    /// Wait for queued audio to play. A transport can report a discarded utterance with false.
    fn wait_playback<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a, bool> {
        Box::pin(async move {
            while self.is_playing(session) {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            Ok(true)
        })
    }
    /// Forward a bridge chunk. Override for direct writes on an audio callback thread.
    ///
    /// # Errors
    /// The asynchronous fallback needs a running Tokio runtime.
    fn send_audio_sync(
        self: Arc<Self>,
        session: Arc<VoiceSession>,
        chunk: AudioChunk,
    ) -> Result<(), ChannelError> {
        tokio::runtime::Handle::try_current()?.spawn(async move {
            if let Err(error) = self
                .send_audio(&session, VoiceAudio::Bytes(chunk.data))
                .await
            {
                tracing::warn!(%error,"bridge audio delivery failed");
            }
        });
        Ok(())
    }
    /// Optional capabilities provided by this backend.
    fn capabilities(&self) -> VoiceCapability {
        VoiceCapability::NONE
    }
    /// Whether this backend supplies the acoustic echo canceller's rendered reference.
    fn feeds_aec_reference(&self) -> bool {
        false
    }
    /// Observe native echo cancellation inputs off the device thread. Each captured
    /// microphone block (`transport_raw`) has a matching `aec_reference` block
    /// in the same format, padded with silence when no reference was available.
    /// Deliver the pair in this order before the corresponding processed microphone
    /// block, serialized per session. Observers should return promptly.
    fn on_aec_tap(&self, _callback: AecTapCallback) -> Option<Box<dyn FnOnce() + Send>> {
        None
    }
    /// Whether the transport reports the samples its speaker plays.
    fn supports_playback_callback(&self) -> bool {
        false
    }
    /// Observe rendered blocks. Shared transports may return an unsubscribe operation.
    fn on_audio_played(&self, _callback: AudioPlayedCallback) -> Option<Box<dyn FnOnce() + Send>> {
        None
    }
    /// Bind an existing connection to a session.
    fn accept<'a>(
        &'a self,
        _session: &'a VoiceSession,
        _connection: VoiceConnection,
    ) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Bind the channel's shared session. Transports that run a reader after
    /// acceptance retain this handle for their audio and disconnect callbacks.
    /// Existing transports receive the same session through [`Self::accept`].
    fn accept_shared(
        &self,
        session: Arc<VoiceSession>,
        connection: VoiceConnection,
    ) -> VoiceFuture<'_> {
        Box::pin(async move { self.accept(&session, connection).await })
    }
    /// Send one validated telephone event through transport signalling (RFC 4733).
    /// The default transport does not support out-of-band digits.
    ///
    /// # Errors
    /// Returns an unsupported operation or a transport error.
    fn send_dtmf(
        &self,
        _session: &VoiceSession,
        _digit: char,
        _options: SendDtmfOptions,
    ) -> Result<(), ChannelError> {
        Err(std::io::Error::from(std::io::ErrorKind::Unsupported).into())
    }
    /// Send a PCM block or play a stream of chunks.
    fn send_audio<'a>(
        &'a self,
        session: &'a VoiceSession,
        audio: VoiceAudio<'a>,
    ) -> VoiceFuture<'a>;
    /// Send words to a transport that displays transcripts. An omitted role means "user".
    fn send_transcription<'a>(
        &'a self,
        _session: &'a VoiceSession,
        _text: &'a str,
        _role: Option<&'a str>,
    ) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Notify transports supporting application messages of a lifecycle change.
    fn send_message<'a>(
        &'a self,
        _session: &'a VoiceSession,
        _message: crate::model::Metadata,
    ) -> VoiceFuture<'a> {
        Box::pin(async { Ok(()) })
    }
    /// Subscribe to client audio. A shared backend may return an unsubscribe operation.
    fn on_audio_received(
        &self,
        _callback: AudioReceivedCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        None
    }
    /// Register a native speech-onset observer for this transport's sessions.
    fn on_barge_in(
        &self,
        _callback: Arc<dyn Fn(Arc<VoiceSession>) + Send + Sync>,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        None
    }
    /// Register a remote-disconnect observer. A transport may provide an
    /// unsubscribe operation for channels sharing its lifetime.
    fn on_client_disconnected(
        &self,
        _callback: TransportDisconnectCallback,
    ) -> Option<Box<dyn FnOnce() + Send>> {
        None
    }
    /// Signal that all audio of one provider response reached the transport.
    fn end_of_response(&self, _session: &VoiceSession) {}
    /// Ask the transport to mute or restore the session's microphone.
    fn set_input_muted(&self, _session: &VoiceSession, _muted: bool) {}
    /// Stop playback immediately when the caller interrupts a response.
    fn interrupt(&self, _session: &VoiceSession) {}
    /// Whether the transport is currently playing audio.
    fn is_playing(&self, _session: &VoiceSession) -> bool {
        false
    }
    /// Cumulative duration of response audio actually rendered for this session,
    /// excluding silence inserted by the device. Used to record interrupted answers.
    fn rendered_audio(&self, _session: &VoiceSession) -> Option<std::time::Duration> {
        None
    }
    /// Disconnect one session.
    fn disconnect<'a>(&'a self, session: &'a VoiceSession) -> VoiceFuture<'a>;
    /// Release the transport's resources.
    fn close(&self) -> VoiceFuture<'_> {
        Box::pin(async { Ok(()) })
    }
}
