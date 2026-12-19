//! Constructor and provider defaults from the pinned Python API.
use roomkit_realtime::*;

#[test]
fn simulated_delegation_defaults_to_integrator() {
    let options = SimulateDelegationOptions::default();
    // roomkit.voice.realtime.MockRealtimeProvider.simulate_delegation(target) = 'integrator'
    // roomkit.voice.realtime.MockRealtimeAudioVideoProvider.simulate_delegation(target) = 'integrator'
    assert_eq!(options.target, DelegationTarget::Integrator);
}

#[test]
fn model_host_injection_and_idle_defaults_match_python() {
    let defaults = SessionInjectTextOptions::default();
    // roomkit.RealtimeModelHost.inject_text(role) = 'user'
    assert_eq!(defaults.role, "user");
    // roomkit.RealtimeModelHost.inject_text(silent) = False
    assert!(!defaults.silent);
    // roomkit.RealtimeModelHost.inject_text(start_audio_stream) = False
    assert!(!defaults.start_audio_stream);
    // roomkit.RealtimeModelHost.inject_text(chain_depth) = 0
    assert_eq!(defaults.chain_depth, 0);
    let idle = WaitIdleOptions::default();
    // roomkit.RealtimeModelHost.wait_idle(timeout) = 15.0
    assert_eq!(idle.timeout, std::time::Duration::from_secs(15));
    // roomkit.RealtimeModelHost.wait_idle(session_ids) = None
    assert!(idle.session_ids.is_none());
}

#[test]
fn session_inject_text_options_match_python() {
    let defaults = SessionInjectTextOptions::default();
    // roomkit.RealtimeVoiceChannel.inject_text(role) = 'user'
    // roomkit.RealtimeAudioVideoChannel.inject_text(role) = 'user'
    assert_eq!(defaults.role, "user");
    // roomkit.RealtimeVoiceChannel.inject_text(silent) = False
    // roomkit.RealtimeAudioVideoChannel.inject_text(silent) = False
    assert!(!defaults.silent);
    // roomkit.RealtimeVoiceChannel.inject_text(start_audio_stream) = False
    // roomkit.RealtimeAudioVideoChannel.inject_text(start_audio_stream) = False
    assert!(!defaults.start_audio_stream);
    // roomkit.RealtimeVoiceChannel.inject_text(chain_depth) = 0
    // roomkit.RealtimeAudioVideoChannel.inject_text(chain_depth) = 0
    assert_eq!(defaults.chain_depth, 0);
}

#[test]
fn session_ending_defaults_match_python() {
    // roomkit.RealtimeVoiceChannel.__init__(session_ending) = None
    assert!(
        RealtimeVoiceChannelOptions::default()
            .session_ending
            .is_none()
    );
    // roomkit.RealtimeVoiceChannel.hang_up(within) = 5.0
    // roomkit.RealtimeAudioVideoChannel.hang_up(within) = 5.0
    assert_eq!(
        HangUpOptions::default().within,
        std::time::Duration::from_secs(5)
    );
    let ending = roomkit::voice::SessionEnding::default();
    // roomkit.voice.SessionEnding.__init__(silence_seconds) = None
    assert!(ending.silence_seconds.is_none());
    // roomkit.voice.SessionEnding.__init__(unanswered_seconds) = None
    assert!(ending.unanswered_seconds.is_none());
    // roomkit.voice.SessionEnding.__init__(max_duration_seconds) = None
    assert!(ending.max_duration_seconds.is_none());
}

#[test]
fn voice_tool_and_skill_options_match_python() {
    let defaults = RealtimeVoiceChannelOptions::default();
    // roomkit.RealtimeVoiceChannel.__init__(script_executor) = None
    assert!(defaults.script_executor.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(skill_delivery_mode) = None
    assert!(defaults.skill_delivery_mode.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(skills) = None
    assert!(defaults.skills.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(tool_policy) = None
    assert!(defaults.tool_policy.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(tool_search) = None
    assert!(defaults.tool_search.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(tool_search_pinned) = None
    assert_eq!(defaults.tool_search_pinned, Vec::<String>::new());
    // roomkit.RealtimeVoiceChannel.__init__(tool_search_threshold) = 20
    assert_eq!(defaults.tool_search_threshold, 20);
}

#[test]
fn realtime_voice_channel_options_matches_python() {
    let defaults = RealtimeVoiceChannelOptions::default();
    // roomkit.RealtimeVoiceChannel.__init__(recording) = None
    assert!(defaults.recording.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(reasoning_backend) = None
    assert!(defaults.reasoning_backend.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(reasoning_timeout_s) = 120.0
    assert_eq!(
        defaults.reasoning_timeout_s,
        std::time::Duration::from_secs(120)
    );
    // roomkit.RealtimeVoiceChannel.__init__(mute_on_tool_call) = False
    assert!(!defaults.mute_on_tool_call);
    // roomkit.RealtimeVoiceChannel.__init__(human_input_handler) = None
    assert!(defaults.human_input_handler.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(server_instructions) = None
    assert_eq!(defaults.server_instructions, []);
    // roomkit.RealtimeVoiceChannel.__init__(tool_handler) = None
    assert!(defaults.tool_handler.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(tool_timeout_seconds) = 10.0
    assert_eq!(
        defaults.tool_timeout_seconds,
        Some(std::time::Duration::from_secs(10))
    );
    // roomkit.RealtimeVoiceChannel.__init__(tool_timeouts) = None
    assert!(defaults.tool_timeouts.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(tool_concurrency) = None
    assert!(defaults.tool_concurrency.is_empty());
    // roomkit.RealtimeVoiceChannel.__init__(tool_invalidation) = None
    assert!(defaults.tool_invalidation.is_empty());
    // roomkit.RealtimeVoiceChannel.__init__(tool_recovery) = True
    assert!(defaults.tool_recovery);
    // roomkit.RealtimeVoiceChannel.__init__(tool_result_max_length) = 16384
    assert_eq!(defaults.tool_result_max_length, 16384);
    // roomkit.RealtimeVoiceChannel.__init__(pipeline) = None
    assert!(defaults.pipeline.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(transport_sample_rate) = None
    assert!(defaults.transport_sample_rate.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(emit_transcription_events) = True
    assert!(defaults.emit_transcription_events);
    // roomkit.RealtimeVoiceChannel.__init__(input_sample_rate) = 16000
    assert_eq!(defaults.input_sample_rate, 16000);
    // roomkit.RealtimeVoiceChannel.__init__(output_sample_rate) = 24000
    assert_eq!(defaults.output_sample_rate, 24000);
    // roomkit.RealtimeVoiceChannel.__init__(owns_transport) = True
    assert!(defaults.owns_transport);
    // roomkit.RealtimeVoiceChannel.__init__(system_prompt) = None
    assert!(defaults.system_prompt.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(temperature) = None
    assert!(defaults.temperature.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(tools) = None
    assert!(defaults.tools.is_none());
    // roomkit.RealtimeVoiceChannel.__init__(voice) = None
    assert!(defaults.voice.is_none());
}

#[test]
fn reconfigure_session_options_matches_python() {
    let defaults = ReconfigureSessionOptions::default();
    // roomkit.RealtimeVoiceChannel.reconfigure_session(provider_config) = None
    // roomkit.RealtimeAudioVideoChannel.reconfigure_session(provider_config) = None
    assert!(defaults.provider_config.is_none());
    // roomkit.RealtimeVoiceChannel.reconfigure_session(system_prompt) = None
    // roomkit.RealtimeAudioVideoChannel.reconfigure_session(system_prompt) = None
    assert!(defaults.system_prompt.is_none());
    // roomkit.RealtimeVoiceChannel.reconfigure_session(temperature) = None
    // roomkit.RealtimeAudioVideoChannel.reconfigure_session(temperature) = None
    assert!(defaults.temperature.is_none());
    // roomkit.RealtimeVoiceChannel.reconfigure_session(tools) = None
    // roomkit.RealtimeAudioVideoChannel.reconfigure_session(tools) = None
    assert!(defaults.tools.is_none());
    // roomkit.RealtimeVoiceChannel.reconfigure_session(voice) = None
    // roomkit.RealtimeAudioVideoChannel.reconfigure_session(voice) = None
    assert!(defaults.voice.is_none());
}

#[test]
fn start_session_options_matches_python() {
    let defaults = StartSessionOptions::default();
    // roomkit.RealtimeVoiceChannel.start_session(metadata) = None
    // roomkit.RealtimeAudioVideoChannel.start_session(metadata) = None
    assert!(defaults.metadata.is_empty());
    // roomkit.RealtimeVoiceChannel.start_session(organization_id) = None
    // roomkit.RealtimeAudioVideoChannel.start_session(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn mock_realtime_provider_options_matches_python() {
    let defaults = MockRealtimeProviderOptions::default();
    // roomkit.voice.realtime.MockRealtimeProvider.__init__(full_duplex) = False
    assert!(!defaults.full_duplex);
    // roomkit.voice.realtime.MockRealtimeProvider.__init__(model) = None
    assert!(defaults.model.is_none());
    // roomkit.voice.realtime.MockRealtimeProvider.__init__(tool_result_images) = False
    assert!(!defaults.tool_result_images);
}

#[test]
fn connect_options_matches_python() {
    let defaults = ConnectOptions::default();
    // roomkit.voice.realtime.RealtimeVoiceProvider.connect(input_sample_rate) = 16000
    assert_eq!(defaults.input_sample_rate, 16000);
    // roomkit.voice.realtime.RealtimeVoiceProvider.connect(output_sample_rate) = 24000
    assert_eq!(defaults.output_sample_rate, 24000);
    // roomkit.voice.realtime.RealtimeVoiceProvider.connect(provider_config) = None
    assert!(defaults.provider_config.is_none());
    // roomkit.voice.realtime.RealtimeVoiceProvider.connect(server_vad) = True
    assert!(defaults.server_vad);
    // roomkit.voice.realtime.RealtimeVoiceProvider.connect(system_prompt) = None
    assert!(defaults.system_prompt.is_none());
    // roomkit.voice.realtime.RealtimeVoiceProvider.connect(temperature) = None
    assert!(defaults.temperature.is_none());
    // roomkit.voice.realtime.RealtimeVoiceProvider.connect(tools) = None
    assert!(defaults.tools.is_none());
    // roomkit.voice.realtime.RealtimeVoiceProvider.connect(voice) = None
    assert!(defaults.voice.is_none());
}

#[test]
fn reconfigure_options_matches_python() {
    let defaults = ReconfigureOptions::default();
    // roomkit.voice.realtime.RealtimeVoiceProvider.reconfigure(provider_config) = None
    assert!(defaults.provider_config.is_none());
    // roomkit.voice.realtime.RealtimeVoiceProvider.reconfigure(system_prompt) = None
    assert!(defaults.system_prompt.is_none());
    // roomkit.voice.realtime.RealtimeVoiceProvider.reconfigure(temperature) = None
    assert!(defaults.temperature.is_none());
    // roomkit.voice.realtime.RealtimeVoiceProvider.reconfigure(tools) = None
    assert!(defaults.tools.is_none());
    // roomkit.voice.realtime.RealtimeVoiceProvider.reconfigure(voice) = None
    assert!(defaults.voice.is_none());
}

#[test]
fn inject_text_options_match_python() {
    let defaults = InjectTextOptions::default();
    // roomkit.voice.realtime.RealtimeVoiceProvider.inject_text(role) = 'user'
    assert_eq!(defaults.role, "user");
    // roomkit.voice.realtime.RealtimeVoiceProvider.inject_text(silent) = False
    assert!(!defaults.silent);
}

#[test]
fn realtime_flow_defaults_match_python() {
    let idle = WaitIdleOptions::default();
    // roomkit.RealtimeVoiceChannel.wait_idle(timeout) = 15.0
    // roomkit.RealtimeAudioVideoChannel.wait_idle(timeout) = 15.0
    assert_eq!(idle.timeout, std::time::Duration::from_secs(15));
    // roomkit.RealtimeVoiceChannel.wait_idle(session_ids) = None
    // roomkit.RealtimeAudioVideoChannel.wait_idle(session_ids) = None
    assert!(idle.session_ids.is_none());
    let transcription = SimulateTranscriptionOptions::default();
    // roomkit.voice.realtime.MockRealtimeProvider.simulate_transcription(role) = 'assistant'
    // roomkit.voice.realtime.MockRealtimeAudioVideoProvider.simulate_transcription(role) = 'assistant'
    assert_eq!(transcription.role, TranscriptionRole::Assistant);
    // roomkit.voice.realtime.MockRealtimeProvider.simulate_transcription(is_final) = True
    // roomkit.voice.realtime.MockRealtimeAudioVideoProvider.simulate_transcription(is_final) = True
    assert!(transcription.is_final);
    // roomkit.voice.realtime.MockRealtimeProvider.simulate_usage(details) = None
    // roomkit.voice.realtime.MockRealtimeAudioVideoProvider.simulate_usage(details) = None
    assert!(SimulateUsageOptions::default().details.is_none());
    let partial = roomkit::voice::PartialTranscriptionEventOptions::default();
    // roomkit.voice.PartialTranscriptionEvent.__init__(role) = 'user'
    assert_eq!(partial.role, "user");
    // roomkit.voice.PartialTranscriptionEvent.__init__(language) = None
    assert!(partial.language.is_none());
    // roomkit.voice.PartialTranscriptionEvent.__init__(timestamp) = <factory>
    assert!(partial.timestamp.is_none());
}

#[test]
fn configure_options_match_python() {
    let defaults = ConfigureOptions::default();
    // roomkit.RealtimeVoiceChannel.configure(system_prompt) = None
    // roomkit.RealtimeAudioVideoChannel.configure(system_prompt) = None
    assert!(defaults.system_prompt.is_none());
    // roomkit.RealtimeVoiceChannel.configure(voice) = None
    // roomkit.RealtimeAudioVideoChannel.configure(voice) = None
    assert!(defaults.voice.is_none());
    // roomkit.RealtimeVoiceChannel.configure(tools) = None
    // roomkit.RealtimeAudioVideoChannel.configure(tools) = None
    assert!(defaults.tools.is_none());
}

#[test]
fn reasoning_constructors_and_rendering_match_python() {
    let output = ReasoningOutput::new("Checking.");
    // roomkit.ReasoningOutput.__init__(spoken) = True
    assert!(output.spoken);
    // roomkit.ReasoningOutput.__init__(is_final) = False
    assert!(!output.is_final);
    let result = ToolCallResult::new("found");
    // roomkit.ToolCallResult.__init__(is_error) = False
    assert!(!result.is_error);
    // roomkit.ToolCallResult.__init__(refused) = False
    assert!(!result.refused);
    let lines = [
        TranscriptLine {
            role: TranscriptionRole::User,
            text: "hi".into(),
        },
        TranscriptLine {
            role: TranscriptionRole::Assistant,
            text: "hello".into(),
        },
    ];
    // roomkit.voice.realtime.render_transcript_request(instruction) = "Act on the user's most recent request in the conversation above."
    assert_eq!(
        render_transcript_request(&lines, true, &RenderTranscriptRequestOptions::default()),
        "Voice conversation so far:\nUSER: “hi”\nASSISTANT: “hello”\n\nAct on the user's most recent request in the conversation above."
    );
    assert_eq!(
        render_transcript_request(
            &[],
            false,
            &RenderTranscriptRequestOptions {
                instruction: "Go.".into()
            }
        ),
        "Go."
    );
}

#[test]
fn agent_reasoning_backend_options_matches_python() {
    // roomkit.AgentReasoningBackend.__init__(spoken_progress) = False
    assert!(!AgentReasoningBackendOptions::default().spoken_progress);
}

#[test]
fn ai_provider_reasoning_backend_options_matches_python() {
    let options = AIProviderReasoningBackendOptions::default();
    // roomkit.AIProviderReasoningBackend.__init__(max_tool_rounds) = 5
    assert_eq!(options.max_tool_rounds, 5);
    // roomkit.AIProviderReasoningBackend.__init__(system_prompt) = None
    assert!(options.system_prompt.is_none());
    // roomkit.AIProviderReasoningBackend.__init__(temperature) = None
    assert!(options.temperature.is_none());
    // roomkit.AIProviderReasoningBackend.__init__(spoken_progress) = False
    assert!(!options.spoken_progress);
}

#[test]
fn setup_realtime_delegation_defaults_as_python() {
    let defaults = tasks::SetupRealtimeDelegationOptions::default();
    // roomkit.tasks.setup_realtime_delegation(tool) = None
    assert!(defaults.tool.is_none());
}

#[test]
fn image_injection_defaults_match_python() {
    let defaults = InjectImageOptions::default();
    // roomkit.RealtimeVoiceChannel.inject_image(mime_type) = 'image/png'
    // roomkit.RealtimeAudioVideoChannel.inject_image(mime_type) = 'image/png'
    // roomkit.voice.realtime.RealtimeVoiceProvider.inject_image(mime_type) = 'image/png'
    assert_eq!(defaults.mime_type, "image/png");
    // roomkit.RealtimeVoiceChannel.inject_image(prompt) = ''
    // roomkit.RealtimeAudioVideoChannel.inject_image(prompt) = ''
    // roomkit.voice.realtime.RealtimeVoiceProvider.inject_image(prompt) = ''
    assert_eq!(defaults.prompt, "");
    // roomkit.RealtimeVoiceChannel.inject_image(silent) = False
    // roomkit.RealtimeAudioVideoChannel.inject_image(silent) = False
    // roomkit.voice.realtime.RealtimeVoiceProvider.inject_image(silent) = False
    assert!(!defaults.silent);
}

#[test]
fn conference_injection_and_idle_defaults_match_python() {
    let defaults = SessionInjectTextOptions::default();
    // roomkit.ConferenceChannel.inject_text(role) = 'user'
    assert_eq!(defaults.role, "user");
    // roomkit.ConferenceChannel.inject_text(silent) = False
    assert!(!defaults.silent);
    // roomkit.ConferenceChannel.inject_text(start_audio_stream) = False
    assert!(!defaults.start_audio_stream);
    // roomkit.ConferenceChannel.inject_text(chain_depth) = 0
    assert_eq!(defaults.chain_depth, 0);
    let idle = WaitIdleOptions::default();
    // roomkit.ConferenceChannel.wait_idle(timeout) = 15.0
    assert_eq!(idle.timeout, std::time::Duration::from_secs(15));
    // roomkit.ConferenceChannel.wait_idle(session_ids) = None
    assert!(idle.session_ids.is_none());
}
#[test]
fn conference_model_defaults() {
    let config = ConferenceRealtimeConfig::new(std::sync::Arc::new(MockRealtimeProvider::new(
        MockRealtimeProviderOptions::default(),
    )));
    // roomkit.ConferenceRealtimeConfig.__init__(system_prompt) = None
    assert!(config.system_prompt.is_none());
    // roomkit.ConferenceRealtimeConfig.__init__(voice) = None
    assert!(config.voice.is_none());
    // roomkit.ConferenceRealtimeConfig.__init__(tools) = None
    assert!(config.tools.is_none());
    // roomkit.ConferenceRealtimeConfig.__init__(tool_handler) = None
    assert!(config.tool_handler.is_none());
    // roomkit.ConferenceRealtimeConfig.__init__(temperature) = None
    assert!(config.temperature.is_none());
    // roomkit.ConferenceRealtimeConfig.__init__(provider_config) = None
    assert!(config.provider_config.is_none());
    // roomkit.ConferenceRealtimeConfig.__init__(tool_policy) = None
    assert!(config.tool_policy.is_none());
    // roomkit.ConferenceRealtimeConfig.__init__(human_input_handler) = None
    assert!(config.human_input_handler.is_none());
    // roomkit.ConferenceRealtimeConfig.__init__(input_sample_rate) = 24000
    assert_eq!(config.input_sample_rate, 24000);
    // roomkit.ConferenceRealtimeConfig.__init__(output_sample_rate) = 24000
    assert_eq!(config.output_sample_rate, 24000);
    // roomkit.ConferenceRealtimeConfig.__init__(server_vad) = True
    assert!(config.server_vad);
    // roomkit.ConferenceRealtimeConfig.__init__(tool_timeout_seconds) = 10.0
    assert_eq!(
        config.tool_timeout_seconds,
        Some(std::time::Duration::from_secs(10))
    );
    // roomkit.ConferenceRealtimeConfig.__init__(tool_timeouts) = <factory>
    assert!(config.tool_timeouts.is_empty());
    // roomkit.ConferenceRealtimeConfig.tool_bound(waits) = False
    assert_eq!(
        config.tool_bound("search", ConferenceToolBoundOptions::default()),
        config.tool_timeout_seconds
    );
    assert!(
        config
            .tool_bound("ask", ConferenceToolBoundOptions { waits: true })
            .is_none()
    );
}

#[test]
fn realtime_audio_video_defaults() {
    let options = RealtimeAudioVideoChannelOptions::default();
    // roomkit.RealtimeAudioVideoChannel.__init__(video_pipeline) = None
    assert!(options.video_pipeline.is_none());
    // roomkit.RealtimeAudioVideoChannel.__init__(vision) = None
    assert!(options.vision.is_none());
    // roomkit.RealtimeAudioVideoChannel.__init__(vision_interval_ms) = 2000
    assert_eq!(options.vision_interval_ms, 2000);
    // roomkit.voice.realtime.MockRealtimeAudioVideoProvider.__init__(model) = None
    assert!(
        MockRealtimeAudioVideoProviderOptions::default()
            .model
            .is_none()
    );
}

#[test]
fn standalone_bridge_options() {
    // roomkit.voice.realtime.RealtimeAVBridge.connect(participant_id) = None
    assert!(BridgeConnectOptions::default().participant_id.is_none());
    let opts = RealtimeAVBridgeOptions::default();
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(avatar) = None
    assert!(opts.avatar.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(video_pipeline) = None
    assert!(opts.video_pipeline.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(encoder) = None
    assert!(opts.encoder.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(connecting_frame) = None
    assert!(opts.connecting_frame.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(connecting_fps) = 5
    assert_eq!(opts.connecting_fps, 5);
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(provider_sample_rate) = 24000
    assert_eq!(opts.provider_sample_rate, 24000);
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(system_prompt) = None
    assert!(opts.system_prompt.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(voice) = None
    assert!(opts.voice.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(video_fps) = 25
    assert_eq!(opts.video_fps, 25);
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(on_call) = None
    assert!(opts.on_call.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(on_call_ended) = None
    assert!(opts.on_call_ended.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(on_transcription) = None
    assert!(opts.on_transcription.is_none());
    // roomkit.voice.realtime.RealtimeAVBridge.__init__(on_video_detection) = None
    assert!(opts.on_video_detection.is_none());
}

#[test]
fn direct_video_requires_permission() {
    // roomkit.voice.realtime.WebRTCOffer.__init__(video) = False
    assert!(!WebRtcOfferOptions::default().video);
}
