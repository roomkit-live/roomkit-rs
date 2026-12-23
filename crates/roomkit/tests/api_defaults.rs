//! Python's defaults, each Rust option's (step 5, lot 6): rustdoc shows no
//! default, so each line asserts the default of the Python parameter its
//! comment names, which `make api-parity` checks every defaulted parameter
//! in scope has.

use roomkit::AddRoomHookOptions;
use roomkit::ArchiveRoomOptions;
use roomkit::AttachChannelOptions;
use roomkit::BuzzChannelOptions;
use roomkit::CheckAllTimersOptions;
use roomkit::CheckRoomTimersOptions;
use roomkit::CloseRoomOptions;
use roomkit::CommitEventOptions;
use roomkit::CreateRoomOptions;
use roomkit::DefaultInboundRoomRouterOptions;
use roomkit::DeleteEventOptions;
use roomkit::DetachChannelOptions;
use roomkit::DiscordChannelOptions;
use roomkit::EmailChannelOptions;
use roomkit::GetBindingOptions;
use roomkit::GetRoomOptions;
use roomkit::GetTimelineOptions;
use roomkit::HasHooksOptions;
use roomkit::HookExecution;
use roomkit::HookOptions;
use roomkit::HostChannelOptions;
use roomkit::HttpChannelOptions;
use roomkit::IdentityHookOptions;
use roomkit::ImessageChannelOptions;
use roomkit::InMemoryStore;
use roomkit::ListBindingsOptions;
use roomkit::ListMembersOptions;
use roomkit::ListObservationsOptions;
use roomkit::ListTasksOptions;
use roomkit::MessengerChannelOptions;
use roomkit::MuteOptions;
use roomkit::MuteOutputOptions;
use roomkit::NormalizeOptions;
use roomkit::PauseRoomOptions;
use roomkit::PostOptions;
use roomkit::PostStatusOptions;
use roomkit::ProcessInboundOptions;
use roomkit::RcsChannelOptions;
use roomkit::RegenerateResponseOptions;
use roomkit::RegenerateTargetOptions;
use roomkit::RemoveRoomHookOptions;
use roomkit::ReopenRoomOptions;
use roomkit::ResumeRoomOptions;
use roomkit::RoomKitOptions;
use roomkit::RouteOptions;
use roomkit::SendEventOptions;
use roomkit::SendGreetingOptions;
use roomkit::SetAccessOptions;
use roomkit::SetAgentResponsePolicyOptions;
use roomkit::SetRoomTimersOptions;
use roomkit::SetVisibilityOptions;
use roomkit::SmsChannelOptions;
use roomkit::SubmitFeedbackOptions;
use roomkit::TeamsChannelOptions;
use roomkit::TelegramChannelOptions;
use roomkit::TransportChannelOptions;
use roomkit::UnmuteOptions;
use roomkit::UnmuteOutputOptions;
use roomkit::UpdateBindingMetadataOptions;
use roomkit::UpdateEventOptions;
use roomkit::UpdateRoomMetadataOptions;
use roomkit::identity::MockIdentityResolverOptions;
use roomkit::model::Access;
use roomkit::model::AgentResponsePolicy;
use roomkit::model::EventType;
use roomkit::model::IdentificationStatus;
use roomkit::model::Visibility;
use roomkit::model::hook::AllowOptions;
use roomkit::model::hook::BlockOptions;
use roomkit::model::hook::ModifyOptions;
use roomkit::model::identity::ChallengeOptions;
use roomkit::model::identity::PendingOptions;
use roomkit::model::identity::RejectOptions;
use roomkit::orchestration;
use roomkit::providers::email::SendOptions;
use roomkit::providers::rcs::{
    MockRcsProviderOptions, SendOptions as RcsSendOptions,
    VerifySignatureOptions as RcsVerifySignatureOptions,
};
use roomkit::providers::sms::{SendOptions as SmsSendOptions, VerifySignatureOptions};
use roomkit::store;
use roomkit::testing::EchoAgentOptions;
use roomkit::testing::RecordingTransportOptions;
use std::sync::Arc;
use std::time::Duration;

#[test]
fn add_room_hook_options_defaults_as_python() {
    let defaults = AddRoomHookOptions::default();
    // roomkit.RoomKit.add_room_hook(priority) = 0
    assert_eq!(defaults.priority, 0);
    // roomkit.RoomKit.add_room_hook(name) = ''
    assert_eq!(defaults.name, "");
    // roomkit.RoomKit.add_room_hook(fail_closed) = False
    assert!(!defaults.fail_closed);
    // roomkit.RoomKit.add_room_hook(needs_lock) = True
    assert!(defaults.needs_lock);
    // roomkit.RoomKit.add_room_hook(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn archive_room_options_defaults_as_python() {
    let defaults = ArchiveRoomOptions::default();
    // roomkit.RoomKit.archive_room(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn attach_source_options_defaults_as_python() {
    let defaults = roomkit::sources::AttachSourceOptions::<InMemoryStore>::default();
    // roomkit.RoomKit.attach_source(auto_restart) = True
    assert!(defaults.auto_restart);
    // roomkit.RoomKit.attach_source(restart_delay) = 5.0
    assert_eq!(defaults.restart_delay, Duration::from_secs(5));
    // roomkit.RoomKit.attach_source(max_restart_delay) = 300.0
    assert_eq!(defaults.max_restart_delay, Duration::from_secs(300));
    // roomkit.RoomKit.attach_source(max_restart_attempts) = None
    assert!(defaults.max_restart_attempts.is_none());
    // roomkit.RoomKit.attach_source(max_concurrent_emits) = 10
    assert_eq!(defaults.max_concurrent_emits, Some(10));
    // roomkit.RoomKit.attach_source(delivery) = None
    assert!(defaults.delivery.is_none());
}

#[test]
fn attach_channel_options_defaults_as_python() {
    let defaults = AttachChannelOptions::default();
    // roomkit.RoomKit.attach_channel(access) = <Access.READ_WRITE: 'read_write'>
    assert_eq!(defaults.access, Access::ReadWrite);
    // roomkit.RoomKit.attach_channel(category) = None
    assert!(defaults.category.is_none());
    // roomkit.RoomKit.attach_channel(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.attach_channel(visibility) = <Visibility.ALL: 'all'>
    assert_eq!(defaults.visibility, Visibility::All);
}

#[test]
fn check_all_timers_options_defaults_as_python() {
    let defaults = CheckAllTimersOptions::default();
    // roomkit.RoomKit.check_all_timers(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn check_room_timers_options_defaults_as_python() {
    let defaults = CheckRoomTimersOptions::default();
    // roomkit.RoomKit.check_room_timers(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn set_room_timers_options_defaults_as_python() {
    let defaults = SetRoomTimersOptions::default();
    // roomkit.RoomKit.set_room_timers(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn set_agent_response_policy_options_defaults_as_python() {
    let defaults = SetAgentResponsePolicyOptions::default();
    // roomkit.RoomKit.set_agent_response_policy(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn close_room_options_defaults_as_python() {
    let defaults = CloseRoomOptions::default();
    // roomkit.RoomKit.close_room(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn commit_event_options_defaults_as_python() {
    let defaults = CommitEventOptions::default();
    // roomkit.RoomKit.commit_event(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn create_room_options_defaults_as_python() {
    let defaults: CreateRoomOptions = CreateRoomOptions::default();
    // roomkit.RoomKit.create_room(orchestration) = <object object>
    assert!(defaults.orchestration.is_none());
    // roomkit.RoomKit.create_room(agent_response_policy) = None
    assert!(defaults.agent_response_policy.is_none());
    // roomkit.RoomKit.create_room(metadata) = None
    assert!(defaults.metadata.is_empty());
    // roomkit.RoomKit.create_room(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.create_room(room_id) = None
    assert!(defaults.room_id.is_none());
    // roomkit.RoomKit.create_room(recorders) = None
    assert_eq!(
        defaults.recorders,
        Vec::<roomkit::recorder::RoomRecorderBinding>::new()
    );
    // roomkit.RoomKit.create_room(timers) = None
    assert!(defaults.timers.is_none());
}

#[test]
fn default_inbound_room_router_options_defaults_as_python() {
    let defaults = DefaultInboundRoomRouterOptions::default();
    // roomkit.DefaultInboundRoomRouter.__init__(channel_of) = None
    assert!(defaults.channel_of.is_none());
}

#[test]
fn delete_event_options_defaults_as_python() {
    let defaults = DeleteEventOptions::default();
    // roomkit.RoomKit.delete_event(cascade_replies) = True
    assert!(defaults.cascade_replies);
    // roomkit.RoomKit.delete_event(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn detach_channel_options_defaults_as_python() {
    let defaults = DetachChannelOptions::default();
    // roomkit.RoomKit.detach_channel(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn get_binding_options_defaults_as_python() {
    let defaults = GetBindingOptions::default();
    // roomkit.RoomKit.get_binding(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn get_room_options_defaults_as_python() {
    let defaults = GetRoomOptions::default();
    // roomkit.RoomKit.get_room(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn ephemeral_options_default_as_python() {
    let typing = roomkit::PublishTypingOptions::default();
    // roomkit.RoomKit.publish_typing(is_typing) = True
    assert!(typing.is_typing);
    // roomkit.RoomKit.publish_typing(data) = None
    assert!(typing.data.is_none());
    // roomkit.RoomKit.publish_typing(organization_id) = None
    assert!(typing.organization_id.is_none());
    // roomkit.RoomKit.publish_presence(organization_id) = None
    assert!(
        roomkit::PublishPresenceOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.RoomKit.publish_read_receipt(organization_id) = None
    assert!(
        roomkit::PublishReadReceiptOptions::default()
            .organization_id
            .is_none()
    );
    let reaction = roomkit::PublishReactionOptions::default();
    // roomkit.RoomKit.publish_reaction(action) = 'add'
    assert_eq!(reaction.action, "add");
    // roomkit.RoomKit.publish_reaction(organization_id) = None
    assert!(reaction.organization_id.is_none());
    let tool_call = roomkit::PublishToolCallOptions::default();
    // roomkit.RoomKit.publish_tool_call(event_type) = <EphemeralEventType.TOOL_CALL_START: 'tool_call_start'>
    assert_eq!(
        tool_call.event_type,
        roomkit::realtime::EphemeralEventType::ToolCallStart
    );
    // roomkit.RoomKit.publish_tool_call(duration_ms) = None
    assert!(tool_call.duration_ms.is_none());
    // roomkit.RoomKit.publish_tool_call(organization_id) = None
    assert!(tool_call.organization_id.is_none());
    // roomkit.RoomKit.subscribe_room(organization_id) = None
    assert!(
        roomkit::SubscribeRoomOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.realtime.InMemoryRealtime.__init__(max_queue_size) = 100
    assert_eq!(
        roomkit::realtime::InMemoryRealtimeOptions::default().max_queue_size,
        100
    );
}

#[test]
fn read_marker_options_default_as_python() {
    // roomkit.RoomKit.mark_read(organization_id) = None
    assert!(
        roomkit::MarkReadOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.RoomKit.mark_all_read(organization_id) = None
    assert!(
        roomkit::MarkAllReadOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.RoomKit.list_read_markers(organization_id) = None
    assert!(
        roomkit::ListReadMarkersOptions::default()
            .organization_id
            .is_none()
    );
}

#[test]
fn get_timeline_options_defaults_as_python() {
    let defaults = GetTimelineOptions::default();
    // roomkit.RoomKit.get_timeline(after_index) = None
    assert!(defaults.after_index.is_none());
    // roomkit.RoomKit.get_timeline(before_index) = None
    assert!(defaults.before_index.is_none());
    // roomkit.RoomKit.get_timeline(include_blocked) = False
    assert!(!defaults.include_blocked);
    // roomkit.RoomKit.get_timeline(limit) = 50
    assert_eq!(defaults.limit, 50);
    // roomkit.RoomKit.get_timeline(newest_first) = False
    assert!(!defaults.newest_first);
    // roomkit.RoomKit.get_timeline(offset) = 0
    assert_eq!(defaults.offset, 0);
    // roomkit.RoomKit.get_timeline(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.get_timeline(visibility_filter) = None
    assert!(defaults.visibility_filter.is_none());
}

#[test]
fn has_hooks_options_defaults_as_python() {
    let defaults = HasHooksOptions::default();
    // roomkit.HookEngine.has_hooks(trigger) = None
    assert!(defaults.trigger.is_none());
}

#[test]
fn hook_options_defaults_as_python() {
    let defaults = HookOptions::default();
    // roomkit.RoomKit.hook(channel_ids) = None
    assert!(defaults.channel_ids.is_none());
    // roomkit.RoomKit.hook(channel_types) = None
    assert!(defaults.channel_types.is_none());
    // roomkit.RoomKit.hook(directions) = None
    assert!(defaults.directions.is_none());
    // roomkit.RoomKit.hook(event_types) = None
    assert!(defaults.event_types.is_none());
    // roomkit.RoomKit.hook(execution) = <HookExecution.SYNC: 'sync'>
    assert_eq!(defaults.execution, HookExecution::Sync);
    // roomkit.RoomKit.hook(fail_closed) = False
    assert!(!defaults.fail_closed);
    // roomkit.RoomKit.hook(name) = ''
    assert_eq!(defaults.name, "");
    // roomkit.RoomKit.hook(needs_lock) = True
    assert!(defaults.needs_lock);
    // roomkit.RoomKit.hook(priority) = 0
    assert_eq!(defaults.priority, 0);
    // roomkit.RoomKit.hook(timeout) = 30.0
    assert_eq!(defaults.timeout, Duration::from_secs(30));
}

#[test]
fn cli_channel_defaults_as_python() {
    let defaults = roomkit::CliChannelOptions::default();
    // roomkit.CLIChannel.__init__(channel_id) = 'cli'
    assert_eq!(defaults.channel_id.as_str(), "cli");
    // roomkit.CLIChannel.__init__(prompt) = 'You: '
    assert_eq!(defaults.prompt, "You: ");
    // roomkit.CLIChannel.__init__(user_color) = '\x1b[33m'
    assert_eq!(defaults.user_color, "\x1b[33m");
    // roomkit.CLIChannel.__init__(agent_color) = '\x1b[36m'
    assert_eq!(defaults.agent_color, "\x1b[36m");
    // roomkit.CLIChannel.__init__(thinking_color) = '\x1b[2;3m'
    assert_eq!(defaults.thinking_color, "\x1b[2;3m");
    // roomkit.CLIChannel.__init__(use_color) = None
    assert!(defaults.use_color.is_none());
    // roomkit.CLIChannel.__init__(agent_label) = None
    assert!(defaults.agent_label.is_none());
    // roomkit.CLIChannel.__init__(show_thinking) = False
    assert!(!defaults.show_thinking);
    // roomkit.CLIChannel.__init__(markdown) = False
    assert!(!defaults.markdown);
    // roomkit.CLIChannel.__init__(console) = False
    assert!(!defaults.console);
}

#[test]
fn cli_run_defaults_as_python() {
    let defaults = roomkit::CliRunOptions::default();
    // roomkit.CLIChannel.run(sender_id) = 'user'
    assert_eq!(defaults.sender_id, "user");
    // roomkit.CLIChannel.run(welcome) = None
    assert!(defaults.welcome.is_none());
    // roomkit.CLIChannel.run(content_factory) = None
    assert!(defaults.content_factory.is_none());
    // roomkit.CLIChannel.run(commands) = None
    assert!(defaults.commands.is_none());
    // roomkit.CLIChannel.run(addressed_to) = None
    assert!(defaults.addressed_to.is_none());
    // roomkit.CLIChannel.run(visibility) = None
    assert!(defaults.visibility.is_none());
    // roomkit.CLIChannel.run(status_extra) = None
    assert!(defaults.status_extra.is_none());
}

#[test]
fn host_channel_options_defaults_as_python() {
    let defaults = HostChannelOptions::default();
    // roomkit.HostChannel.__init__(channel_id) = 'host'
    assert_eq!(defaults.channel_id.as_str(), "host");
}

#[test]
fn list_bindings_options_defaults_as_python() {
    let defaults = ListBindingsOptions::default();
    // roomkit.RoomKit.list_bindings(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn list_members_options_defaults_as_python() {
    let defaults = ListMembersOptions::default();
    // roomkit.RoomKit.list_members(include_left) = False
    assert!(!defaults.include_left);
    // roomkit.RoomKit.list_members(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn mute_options_defaults_as_python() {
    let defaults = MuteOptions::default();
    // roomkit.RoomKit.mute(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn mute_output_options_defaults_as_python() {
    let defaults = MuteOutputOptions::default();
    // roomkit.RoomKit.mute_output(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn normalize_options_defaults_as_python() {
    let defaults = NormalizeOptions::default();
    // roomkit.ChannelAddressing.normalize(country_code) = None
    assert!(defaults.country_code.is_none());
}

#[test]
fn pause_room_options_defaults_as_python() {
    let defaults = PauseRoomOptions::default();
    // roomkit.RoomKit.pause_room(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn post_options_defaults_as_python() {
    let defaults = PostOptions::default();
    // roomkit.RoomKit.post(addressed_to) = ()
    assert_eq!(defaults.addressed_to, Vec::new());
    // roomkit.RoomKit.post(chain_depth) = 0
    assert_eq!(defaults.chain_depth, 0);
    // roomkit.RoomKit.post(channel_id) = None
    assert!(defaults.channel_id.is_none());
    // roomkit.RoomKit.post(idempotency_key) = None
    assert!(defaults.idempotency_key.is_none());
    // roomkit.RoomKit.post(metadata) = None
    assert!(defaults.metadata.is_empty());
    // roomkit.RoomKit.post(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.post(participant_id) = None
    assert!(defaults.participant_id.is_none());
}

#[test]
fn process_inbound_options_defaults_as_python() {
    let defaults = ProcessInboundOptions::default();
    // roomkit.RoomKit.process_inbound(defer_delivery) = False
    assert!(!defaults.defer_delivery);
    // roomkit.RoomKit.process_inbound(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.process_inbound(room_id) = None
    assert!(defaults.room_id.is_none());
}

#[test]
fn remove_room_hook_options_defaults_as_python() {
    let defaults = RemoveRoomHookOptions::default();
    // roomkit.RoomKit.remove_room_hook(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn reopen_room_options_defaults_as_python() {
    let defaults = ReopenRoomOptions::default();
    // roomkit.RoomKit.reopen_room(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn resume_room_options_defaults_as_python() {
    let defaults = ResumeRoomOptions::default();
    // roomkit.RoomKit.resume_room(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn wait_task_options_defaults_as_python() {
    // roomkit.TurnHost.wait_task(timeout) = None
    assert!(roomkit::WaitTaskOptions::default().timeout.is_none());
}

#[test]
fn submit_options_defaults_as_python() {
    let defaults = roomkit::tasks::SubmitOptions::default();
    // roomkit.tasks.TaskRunner.submit(context) = None
    assert!(defaults.context.is_none());
    // roomkit.tasks.TaskRunner.submit(on_complete) = None
    assert!(defaults.on_complete.is_none());
}

#[test]
fn delegated_task_options_defaults_as_python() {
    let defaults = roomkit::tasks::DelegatedTaskOptions::default();
    // roomkit.tasks.DelegatedTask.__init__(brief) = None
    assert!(defaults.brief.is_none());
    // roomkit.tasks.DelegatedTask.__init__(description) = None
    assert!(defaults.description.is_none());
    // roomkit.tasks.DelegatedTask.__init__(hand_back) = 'relay'
    assert_eq!(defaults.hand_back, "relay");
}

#[test]
fn delegated_task_wait_options_defaults_as_python() {
    // roomkit.tasks.DelegatedTask.wait(timeout) = None
    assert!(roomkit::tasks::WaitOptions::default().timeout.is_none());
}

#[test]
fn delegated_task_result_defaults_as_python() {
    let room = roomkit::model::RoomId::new("r").unwrap();
    let agent = roomkit::model::ChannelId::new("a").unwrap();
    let result = roomkit::tasks::DelegatedTaskResult::new("t", room.clone(), room, agent);
    // roomkit.tasks.DelegatedTaskResult.__init__(status) = <TaskStatus.COMPLETED: 'completed'>
    assert_eq!(result.status, roomkit::model::TaskStatus::Completed);
    // roomkit.tasks.DelegatedTaskResult.__init__(output) = None
    assert!(result.output.is_none());
    // roomkit.tasks.DelegatedTaskResult.__init__(error) = None
    assert!(result.error.is_none());
    // roomkit.tasks.DelegatedTaskResult.__init__(duration_ms) = 0.0
    assert!(result.duration_ms.abs() < f64::EPSILON);
    // roomkit.tasks.DelegatedTaskResult.__init__(metadata) = <factory>
    assert!(result.metadata.is_empty());
}

#[test]
fn delegate_options_defaults_as_python() {
    let defaults = roomkit::DelegateOptions::default();
    // roomkit.RoomKit.delegate(wait) = False
    assert!(!defaults.wait);
    // roomkit.RoomKit.delegate(context) = None
    assert!(defaults.context.is_none());
    // roomkit.RoomKit.delegate(share_channels) = None
    assert!(defaults.share_channels.is_none());
    // roomkit.RoomKit.delegate(notify) = None
    assert!(defaults.notify.is_none());
    // roomkit.RoomKit.delegate(on_complete) = None
    assert!(defaults.on_complete.is_none());
    // roomkit.RoomKit.delegate(post_status) = True
    assert!(defaults.post_status);
    // roomkit.RoomKit.delegate(require_structured_result) = False
    assert!(!defaults.require_structured_result);
    // roomkit.RoomKit.delegate(max_result_retries) = 3
    assert_eq!(defaults.max_result_retries, 3);
    // roomkit.RoomKit.delegate(max_result_chars) = 4000
    assert_eq!(defaults.max_result_chars.get(), 4_000);
    // roomkit.RoomKit.delegate(result_tool) = None
    assert!(defaults.result_tool.is_none());
    // roomkit.RoomKit.delegate(brief) = None
    assert!(defaults.brief.is_none());
    // roomkit.RoomKit.delegate(conversation) = 0
    assert_eq!(defaults.conversation, 0);
    // roomkit.RoomKit.delegate(hand_back) = 'relay'
    assert_eq!(defaults.hand_back, "relay");
    // roomkit.RoomKit.delegate(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.delegate(images) = ()
    assert_eq!(defaults.images.len(), 0);
}

#[test]
fn room_kit_options_defaults_as_python() {
    let defaults = RoomKitOptions::default();
    // roomkit.RoomKit.__init__(agent_response_policy) = <AgentResponsePolicy.AGENT_CHAIN: 'agent_chain'>
    assert_eq!(
        defaults.agent_response_policy,
        AgentResponsePolicy::AgentChain
    );
    // roomkit.RoomKit.__init__(inbound_router) = None
    assert!(defaults.inbound_router.is_none());
    // roomkit.RoomKit.__init__(max_chain_depth) = 5
    assert_eq!(defaults.max_chain_depth, 5);
    // roomkit.RoomKit.__init__(process_timeout) = 30.0
    assert_eq!(defaults.process_timeout, Duration::from_secs(30));
    // roomkit.RoomKit.__init__(close_grace) = 5.0
    assert_eq!(defaults.close_grace, Duration::from_secs(5));
    // roomkit.RoomKit.__init__(stt) = None
    assert!(defaults.stt.is_none());
    // roomkit.RoomKit.__init__(tts) = None
    assert!(defaults.tts.is_none());
    // roomkit.RoomKit.__init__(voice) = None
    assert!(defaults.voice.is_none());
    // roomkit.RoomKit.__init__(realtime) = None
    assert!(defaults.realtime.is_none());
    // roomkit.RoomKit.__init__(status_bus) = None
    assert!(defaults.status_bus.is_none());
    // roomkit.RoomKit.__init__(identity_resolver) = None
    assert!(defaults.identity_resolver.is_none());
    // roomkit.RoomKit.__init__(identity_channel_types) = None
    assert!(defaults.identity_channel_types.is_none());
    // roomkit.RoomKit.__init__(identity_timeout) = 10.0
    assert_eq!(defaults.identity_timeout, Duration::from_secs(10));
    // roomkit.RoomKit.__init__(task_runner) = None
    assert!(defaults.task_runner.is_none());
    // roomkit.RoomKit.__init__(verification_policy) = None
    assert!(defaults.verification_policy.is_none());
    // roomkit.RoomKit.__init__(media_resolver) = None
    assert!(defaults.media_resolver.is_none());
    // roomkit.RoomKit.__init__(attached_media) = None
    assert!(defaults.attached_media.is_none());
    // roomkit.RoomKit.__init__(orchestration) = None
    assert!(defaults.orchestration.is_none());
    // roomkit.RoomKit.__init__(inbound_rate_limit) = None
    assert!(defaults.inbound_rate_limit.is_none());
    // roomkit.RoomKit.__init__(persistence_policy) = None
    assert!(defaults.persistence_policy.is_none());
    // roomkit.RoomKit.__init__(store) = None
    let store: Arc<InMemoryStore> = defaults.store;
    assert_eq!(Arc::strong_count(&store), 1);
}

#[test]
fn identity_hook_options_defaults_as_python() {
    let defaults = IdentityHookOptions::default();
    // roomkit.RoomKit.identity_hook(channel_types) = None
    assert!(defaults.channel_types.is_none());
    // roomkit.RoomKit.identity_hook(channel_ids) = None
    assert!(defaults.channel_ids.is_none());
    // roomkit.RoomKit.identity_hook(directions) = None
    assert!(defaults.directions.is_none());
}

#[test]
fn mock_identity_resolver_options_defaults_as_python() {
    let defaults = MockIdentityResolverOptions::default();
    // roomkit.identity.MockIdentityResolver.__init__(mapping) = None
    assert!(defaults.mapping.is_empty());
    // roomkit.identity.MockIdentityResolver.__init__(ambiguous) = None
    assert!(defaults.ambiguous.is_empty());
    // roomkit.identity.MockIdentityResolver.__init__(unknown_status) = <IdentificationStatus.UNKNOWN: 'unknown'>
    assert_eq!(defaults.unknown_status, IdentificationStatus::Unknown);
}

#[test]
fn identity_hook_result_options_defaults_as_python() {
    // roomkit.models.IdentityHookResult.challenge(message) = None
    assert!(ChallengeOptions::default().message.is_none());
    let pending = PendingOptions::default();
    // roomkit.models.IdentityHookResult.pending(display_name) = None
    assert!(pending.display_name.is_none());
    // roomkit.models.IdentityHookResult.pending(candidates) = None
    assert!(pending.candidates.is_none());
    // roomkit.models.IdentityHookResult.reject(reason) = 'Unknown sender'
    assert_eq!(RejectOptions::default().reason, "Unknown sender");
}

#[test]
fn route_options_defaults_as_python() {
    let defaults = RouteOptions::default();
    // roomkit.InboundRoomRouter.route(channel_data) = None
    assert!(defaults.channel_data.is_none());
    // roomkit.InboundRoomRouter.route(identity) = None
    assert!(defaults.identity.is_none());
    // roomkit.InboundRoomRouter.route(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.InboundRoomRouter.route(participant_id) = None
    assert!(defaults.participant_id.is_none());
}

#[test]
fn regenerate_response_options_defaults_as_python() {
    let defaults = RegenerateResponseOptions::default();
    // roomkit.RoomKit.regenerate_response(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.regenerate_response(trigger_id) = None
    assert!(defaults.trigger_id.is_none());
}

#[test]
fn regenerate_target_options_defaults_as_python() {
    let defaults = RegenerateTargetOptions::default();
    // roomkit.RoomKit.regenerate_target(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn send_greeting_options_defaults_as_python() {
    let defaults = SendGreetingOptions::default();
    // roomkit.RoomKit.send_greeting(agent_id) = None
    assert!(defaults.agent_id.is_none());
    // roomkit.RoomKit.send_greeting(channel_id) = None
    assert!(defaults.channel_id.is_none());
    // roomkit.RoomKit.send_greeting(greeting) = None
    assert!(defaults.greeting.is_none());
    // roomkit.RoomKit.send_greeting(session) = None
    assert!(defaults.session.is_none());
    // roomkit.RoomKit.send_greeting(channel_type) = None
    assert!(defaults.channel_type.is_none());
    // roomkit.RoomKit.send_greeting(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn send_event_options_defaults_as_python() {
    let defaults = SendEventOptions::default();
    // roomkit.RoomKit.send_event(addressed_to) = None
    assert!(defaults.addressed_to.is_none());
    // roomkit.RoomKit.send_event(chain_depth) = 0
    assert_eq!(defaults.chain_depth, 0);
    // roomkit.RoomKit.send_event(created_at) = None
    assert!(defaults.created_at.is_none());
    // roomkit.RoomKit.send_event(event_type) = <EventType.MESSAGE: 'message'>
    assert_eq!(defaults.event_type, EventType::Message);
    // roomkit.RoomKit.send_event(idempotency_key) = None
    assert!(defaults.idempotency_key.is_none());
    // roomkit.RoomKit.send_event(metadata) = None
    assert!(defaults.metadata.is_empty());
    // roomkit.RoomKit.send_event(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.send_event(parent_event_id) = None
    assert!(defaults.parent_event_id.is_none());
    // roomkit.RoomKit.send_event(participant_id) = None
    assert!(defaults.participant_id.is_none());
    // roomkit.RoomKit.send_event(provider) = None
    assert!(defaults.provider.is_none());
    // roomkit.RoomKit.send_event(response_visibility) = None
    assert!(defaults.response_visibility.is_none());
    // roomkit.RoomKit.send_event(standalone) = False
    assert!(!defaults.standalone);
    // roomkit.RoomKit.send_event(visibility) = <Visibility.ALL: 'all'>
    assert_eq!(defaults.visibility, Visibility::All);
}

#[test]
fn set_access_options_defaults_as_python() {
    let defaults = SetAccessOptions::default();
    // roomkit.RoomKit.set_access(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn set_visibility_options_defaults_as_python() {
    let defaults = SetVisibilityOptions::default();
    // roomkit.RoomKit.set_visibility(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn transport_channel_options_defaults_as_python() {
    let defaults = TransportChannelOptions::default();
    // roomkit.TransportChannel.__init__(provider) = None
    assert!(defaults.provider.is_none());
    // roomkit.TransportChannel.__init__(addressing) = None
    assert!(defaults.addressing.is_none());
    // roomkit.TransportChannel.__init__(capabilities) = None
    assert!(defaults.capabilities.is_none());
    // roomkit.TransportChannel.__init__(country_code) = None
    assert!(defaults.country_code.is_none());
    // roomkit.TransportChannel.__init__(defaults) = None
    assert!(defaults.defaults.is_none());
    // roomkit.TransportChannel.__init__(requires_recipient) = True
    assert!(defaults.requires_recipient);
}

#[test]
fn email_channel_options_defaults_as_python() {
    let defaults = EmailChannelOptions::default();
    // roomkit.EmailChannel(provider) = None
    assert!(defaults.provider.is_none());
    // roomkit.EmailChannel(from_address) = None
    assert!(defaults.from_address.is_none());
}

#[test]
fn email_send_options_defaults_as_python() {
    let defaults = SendOptions::default();
    // roomkit.providers.email.EmailProvider.send(from_) = None
    assert!(defaults.from_.is_none());
    // roomkit.providers.email.EmailProvider.send(subject) = None
    assert!(defaults.subject.is_none());
}

#[test]
fn sms_channel_options_defaults_as_python() {
    let defaults = SmsChannelOptions::default();
    // roomkit.SMSChannel(provider) = None
    assert!(defaults.provider.is_none());
    // roomkit.SMSChannel(from_number) = None
    assert!(defaults.from_number.is_none());
    // roomkit.SMSChannel(default_country_code) = None
    assert!(defaults.default_country_code.is_none());
}

#[test]
fn sms_send_options_defaults_as_python() {
    // roomkit.providers.sms.SMSProvider.send(from_) = None
    assert!(SmsSendOptions::default().from_.is_none());
    // roomkit.providers.sms.SMSProvider.verify_signature(timestamp) = None
    assert!(VerifySignatureOptions::default().timestamp.is_none());
}

#[test]
fn http_channel_options_defaults_as_python() {
    // roomkit.HTTPChannel(provider) = None
    assert!(HttpChannelOptions::default().provider.is_none());
}

#[test]
fn discord_channel_options_defaults_as_python() {
    // roomkit.DiscordChannel(provider) = None
    assert!(DiscordChannelOptions::default().provider.is_none());
}

#[test]
fn buzz_channel_options_defaults_as_python() {
    // roomkit.BuzzChannel(provider) = None
    assert!(BuzzChannelOptions::default().provider.is_none());
}

#[test]
fn imessage_channel_options_defaults_as_python() {
    // roomkit.IMessageChannel(provider) = None
    assert!(ImessageChannelOptions::default().provider.is_none());
}

#[test]
fn messenger_channel_options_defaults_as_python() {
    // roomkit.MessengerChannel(provider) = None
    assert!(MessengerChannelOptions::default().provider.is_none());
}

#[test]
fn teams_channel_options_defaults_as_python() {
    // roomkit.TeamsChannel(provider) = None
    assert!(TeamsChannelOptions::default().provider.is_none());
}

#[test]
fn whatsapp_defaults_as_python() {
    let business = roomkit::WhatsappChannelOptions::default();
    // roomkit.WhatsAppChannel(provider) = None
    assert!(business.provider.is_none());
    // roomkit.WhatsAppChannel(default_country_code) = None
    assert!(business.default_country_code.is_none());
    let personal = roomkit::WhatsappPersonalChannelOptions::default();
    // roomkit.WhatsAppPersonalChannel(provider) = None
    assert!(personal.provider.is_none());
    // roomkit.WhatsAppPersonalChannel(default_country_code) = None
    assert!(personal.default_country_code.is_none());
    // roomkit.providers.whatsapp.WhatsAppProvider.send_template(params) = None
    assert!(
        roomkit::providers::whatsapp::SendTemplateOptions::default()
            .params
            .is_none()
    );
}

#[test]
fn telegram_channel_options_defaults_as_python() {
    // roomkit.TelegramChannel(provider) = None
    assert!(TelegramChannelOptions::default().provider.is_none());
}

#[test]
fn rcs_channel_options_defaults_as_python() {
    let defaults = RcsChannelOptions::default();
    // roomkit.RCSChannel(provider) = None
    assert!(defaults.provider.is_none());
    // roomkit.RCSChannel(fallback) = True
    assert!(defaults.fallback);
    // roomkit.RCSChannel(default_country_code) = None
    assert!(defaults.default_country_code.is_none());
}

#[test]
fn rcs_send_options_defaults_as_python() {
    // roomkit.providers.rcs.RCSProvider.send(fallback) = True
    assert!(RcsSendOptions::default().fallback);
    // roomkit.providers.rcs.RCSProvider.verify_signature(timestamp) = None
    assert!(RcsVerifySignatureOptions::default().timestamp.is_none());
}

#[test]
fn mock_rcs_provider_options_defaults_as_python() {
    let defaults = MockRcsProviderOptions::default();
    // roomkit.providers.rcs.MockRCSProvider.__init__(sender_id) = 'mock_rcs_agent'
    assert_eq!(defaults.sender_id, "mock_rcs_agent");
    // roomkit.providers.rcs.MockRCSProvider.__init__(simulate_fallback) = False
    assert!(!defaults.simulate_fallback);
    // roomkit.providers.rcs.MockRCSProvider.__init__(simulate_failure) = False
    assert!(!defaults.simulate_failure);
}

#[test]
fn unmute_options_defaults_as_python() {
    let defaults = UnmuteOptions::default();
    // roomkit.RoomKit.unmute(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn unmute_output_options_defaults_as_python() {
    let defaults = UnmuteOutputOptions::default();
    // roomkit.RoomKit.unmute_output(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn update_binding_metadata_options_defaults_as_python() {
    let defaults = UpdateBindingMetadataOptions::default();
    // roomkit.RoomKit.update_binding_metadata(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn update_event_options_defaults_as_python() {
    let defaults = UpdateEventOptions::default();
    // roomkit.RoomKit.update_event(content) = None
    assert!(defaults.content.is_none());
    // roomkit.RoomKit.update_event(metadata) = None
    assert!(defaults.metadata.is_none());
    // roomkit.RoomKit.update_event(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.update_event(source) = None
    assert!(defaults.source.is_none());
}

#[test]
fn allow_options_defaults_as_python() {
    let defaults = AllowOptions::default();
    // roomkit.HookResult.allow(injected) = None
    assert!(defaults.injected.is_none());
}

#[test]
fn block_options_defaults_as_python() {
    let defaults = BlockOptions::default();
    // roomkit.HookResult.block(injected) = None
    assert!(defaults.injected.is_none());
    // roomkit.HookResult.block(observations) = None
    assert!(defaults.observations.is_none());
    // roomkit.HookResult.block(tasks) = None
    assert!(defaults.tasks.is_none());
}

#[test]
fn modify_options_defaults_as_python() {
    let defaults = ModifyOptions::default();
    // roomkit.HookResult.modify(injected) = None
    assert!(defaults.injected.is_none());
}

#[test]
fn store_advance_delivered_index_options_defaults_as_python() {
    let defaults = store::AdvanceDeliveredIndexOptions::default();
    // roomkit.ConversationStore.advance_delivered_index(force) = False
    assert!(!defaults.force);
}

#[test]
fn store_commit_event_options_defaults_as_python() {
    let defaults = store::CommitEventOptions::default();
    // roomkit.ConversationStore.commit_event(activity) = True
    assert!(defaults.activity);
    // roomkit.ConversationStore.commit_event(target) = None
    assert!(defaults.target.is_none());
}

#[test]
fn store_delete_event_options_defaults_as_python() {
    let defaults = store::DeleteEventOptions::default();
    // roomkit.ConversationStore.delete_event(cascade_replies) = True
    assert!(defaults.cascade_replies);
}

#[test]
fn store_find_room_id_by_binding_options_defaults_as_python() {
    let defaults = store::FindRoomIdByBindingOptions::default();
    // roomkit.ConversationStore.find_room_id_by_binding(identity_id) = None
    assert!(defaults.identity_id.is_none());
    // roomkit.ConversationStore.find_room_id_by_binding(recipient_key) = None
    assert!(defaults.recipient_key.is_none());
    // roomkit.ConversationStore.find_room_id_by_binding(room_filter) = None
    assert!(defaults.room_filter.is_none());
}

#[test]
fn store_find_room_id_by_participant_options_defaults_as_python() {
    let defaults = store::FindRoomIdByParticipantOptions::default();
    // roomkit.ConversationStore.find_room_id_by_participant(identity_id) = None
    assert!(defaults.identity_id.is_none());
    // roomkit.ConversationStore.find_room_id_by_participant(room_filter) = None
    assert!(defaults.room_filter.is_none());
}

#[test]
fn store_find_room_ids_by_channel_options_defaults_as_python() {
    let defaults = store::FindRoomIdsByChannelOptions::default();
    // roomkit.ConversationStore.find_room_ids_by_channel(group) = None
    assert!(defaults.group.is_none());
    // roomkit.ConversationStore.find_room_ids_by_channel(limit) = 2
    assert_eq!(defaults.limit, 2);
    // roomkit.ConversationStore.find_room_ids_by_channel(room_filter) = None
    assert!(defaults.room_filter.is_none());
}

#[test]
fn store_find_latest_room_options_defaults_as_python() {
    let defaults = store::FindLatestRoomOptions::default();
    // roomkit.ConversationStore.find_latest_room(channel_type) = None
    assert!(defaults.channel_type.is_none());
    // roomkit.ConversationStore.find_latest_room(status) = None
    assert!(defaults.status.is_none());
}

#[test]
fn store_find_room_id_by_channel_options_defaults_as_python() {
    let defaults = store::FindRoomIdByChannelOptions::default();
    // roomkit.ConversationStore.find_room_id_by_channel(status) = None
    assert!(defaults.status.is_none());
}

#[test]
fn store_find_rooms_options_defaults_as_python() {
    let defaults = store::FindRoomsOptions::default();
    // roomkit.ConversationStore.find_rooms(limit) = 100
    assert_eq!(defaults.limit, 100);
    // roomkit.ConversationStore.find_rooms(metadata_filter) = None
    assert!(defaults.metadata_filter.is_none());
    // roomkit.ConversationStore.find_rooms(offset) = 0
    assert_eq!(defaults.offset, 0);
    // roomkit.ConversationStore.find_rooms(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.ConversationStore.find_rooms(status) = None
    assert!(defaults.status.is_none());
}

#[test]
fn store_get_conversation_options_defaults_as_python() {
    let defaults = store::GetConversationOptions::default();
    // roomkit.ConversationStore.get_conversation(after_index) = None
    assert!(defaults.after_index.is_none());
    // roomkit.ConversationStore.get_conversation(limit) = 50
    assert_eq!(defaults.limit, 50);
}

#[test]
fn store_get_event_count_options_defaults_as_python() {
    let defaults = store::GetEventCountOptions::default();
    // roomkit.ConversationStore.get_event_count(event_filter) = None
    assert!(defaults.event_filter.is_none());
}

#[test]
fn store_get_timeline_options_defaults_as_python() {
    let defaults = store::GetTimelineOptions::default();
    // roomkit.ConversationStore.get_timeline(after_index) = None
    assert!(defaults.after_index.is_none());
    // roomkit.ConversationStore.get_timeline(event_filter) = None
    assert!(defaults.event_filter.is_none());
    // roomkit.ConversationStore.get_timeline(limit) = 50
    assert_eq!(defaults.limit, 50);
    // roomkit.ConversationStore.get_timeline(newest_first) = False
    assert!(!defaults.newest_first);
}

#[test]
fn store_get_verification_options_defaults_as_python() {
    let defaults = store::GetVerificationOptions::default();
    // roomkit.ConversationStore.get_verification(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn store_link_address_options_defaults_as_python() {
    let defaults = store::LinkAddressOptions::default();
    // roomkit.ConversationStore.link_address(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn store_list_events_options_defaults_as_python() {
    let defaults = store::ListEventsOptions::default();
    // roomkit.ConversationStore.list_events(after_index) = None
    assert!(defaults.after_index.is_none());
    // roomkit.ConversationStore.list_events(before_index) = None
    assert!(defaults.before_index.is_none());
    // roomkit.ConversationStore.list_events(event_filter) = None
    assert!(defaults.event_filter.is_none());
    // roomkit.ConversationStore.list_events(limit) = 50
    assert_eq!(defaults.limit, 50);
    // roomkit.ConversationStore.list_events(newest_first) = False
    assert!(!defaults.newest_first);
    // roomkit.ConversationStore.list_events(offset) = 0
    assert_eq!(defaults.offset, 0);
    // roomkit.ConversationStore.list_events(visibility_filter) = None
    assert!(defaults.visibility_filter.is_none());
}

#[test]
fn store_list_rooms_options_defaults_as_python() {
    let defaults = store::ListRoomsOptions::default();
    // roomkit.ConversationStore.list_rooms(limit) = 50
    assert_eq!(defaults.limit, 50);
    // roomkit.ConversationStore.list_rooms(offset) = 0
    assert_eq!(defaults.offset, 0);
}

#[test]
fn store_list_tasks_options_defaults_as_python() {
    let defaults = store::ListTasksOptions::default();
    // roomkit.ConversationStore.list_tasks(status) = None
    assert!(defaults.status.is_none());
}

#[test]
fn store_patch_room_metadata_options_defaults_as_python() {
    let defaults = store::PatchRoomMetadataOptions::default();
    // roomkit.ConversationStore.patch_room_metadata(unset) = ()
    assert_eq!(defaults.unset, Vec::<String>::new());
}

#[test]
fn store_resolve_identity_options_defaults_as_python() {
    let defaults = store::ResolveIdentityOptions::default();
    // roomkit.ConversationStore.resolve_identity(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn store_unlink_address_options_defaults_as_python() {
    let defaults = store::UnlinkAddressOptions::default();
    // roomkit.ConversationStore.unlink_address(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn echo_agent_options_defaults_as_python() {
    let defaults = EchoAgentOptions::default();
    // roomkit.testing.EchoAgent.__init__(quote) = False
    assert!(!defaults.quote);
}

#[test]
fn recording_transport_options_defaults_as_python() {
    let defaults = RecordingTransportOptions::default();
    // roomkit.testing.RecordingTransport.__init__(capabilities) = None
    assert!(defaults.capabilities.is_none());
}

#[test]
fn process_delivery_status_options_defaults_as_python() {
    let defaults = roomkit::ProcessDeliveryStatusOptions::default();
    // roomkit.RoomKit.process_delivery_status(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn process_webhook_options_defaults_as_python() {
    let defaults = roomkit::ProcessWebhookOptions::default();
    // roomkit.RoomKit.process_webhook(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn list_observations_options_defaults_as_python() {
    let defaults = ListObservationsOptions::default();
    // roomkit.RoomKit.list_observations(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn update_room_metadata_options_defaults_as_python() {
    let defaults = UpdateRoomMetadataOptions::default();
    // roomkit.RoomKit.update_room_metadata(organization_id) = None
    // roomkit.TurnHost.update_room_metadata(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn submit_feedback_options_defaults_as_python() {
    let defaults = SubmitFeedbackOptions::default();
    // roomkit.RoomKit.submit_feedback(event_id) = None
    assert!(defaults.event_id.is_none());
    // roomkit.RoomKit.submit_feedback(channel_id) = None
    assert!(defaults.channel_id.is_none());
    // roomkit.RoomKit.submit_feedback(comment) = ''
    assert_eq!(defaults.comment, "");
    // roomkit.RoomKit.submit_feedback(dimension) = 'overall'
    assert_eq!(defaults.dimension, "overall");
    // roomkit.RoomKit.submit_feedback(metadata) = None
    assert!(defaults.metadata.is_none());
    // roomkit.RoomKit.submit_feedback(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn post_status_options_defaults_as_python() {
    let defaults = PostStatusOptions::default();
    // roomkit.TurnHost.post_status(detail) = ''
    assert_eq!(defaults.detail, "");
    // roomkit.TurnHost.post_status(metadata) = None
    assert!(defaults.metadata.is_none());
}

#[test]
fn status_bus_options_defaults_as_python() {
    let defaults = orchestration::StatusBusOptions::default();
    // roomkit.orchestration.StatusBus.__init__(backend) = None
    assert!(defaults.backend.is_none());
    // roomkit.orchestration.StatusBus.__init__(persist_path) = None
    assert!(defaults.persist_path.is_none());
    let post = orchestration::PostOptions::default();
    // roomkit.orchestration.StatusBus.post(detail) = ''
    assert_eq!(post.detail, "");
    // roomkit.orchestration.StatusBus.post(metadata) = None
    assert!(post.metadata.is_none());
    let post_async = orchestration::PostAsyncOptions::default();
    // roomkit.orchestration.StatusBus.post_async(detail) = ''
    assert_eq!(post_async.detail, "");
    // roomkit.orchestration.StatusBus.post_async(metadata) = None
    assert!(post_async.metadata.is_none());
    let recent = orchestration::RecentOptions::default();
    // roomkit.orchestration.StatusBus.recent(n) = 10
    assert_eq!(recent.n, 10);
    // roomkit.orchestration.StatusBus.recent(agent_id) = None
    assert!(recent.agent_id.is_none());
    // roomkit.orchestration.StatusBus.recent(status) = None
    assert!(recent.status.is_none());
    // roomkit.orchestration.StatusBus.has_completed(agent_id) = None
    assert!(
        orchestration::HasCompletedOptions::default()
            .agent_id
            .is_none()
    );
}

#[test]
fn status_backend_options_defaults_as_python() {
    let backend = orchestration::InMemoryStatusBackendOptions::default();
    // roomkit.orchestration.InMemoryStatusBackend.__init__(max_entries) = 500
    assert_eq!(backend.max_entries, 500);
    // roomkit.orchestration.InMemoryStatusBackend.__init__(persist_path) = None
    assert!(backend.persist_path.is_none());
    let recent = orchestration::backend::RecentOptions::default();
    // roomkit.orchestration.StatusBackend.recent(agent_id) = None
    assert!(recent.agent_id.is_none());
    // roomkit.orchestration.StatusBackend.recent(status) = None
    assert!(recent.status.is_none());
}

#[test]
fn recent_text_options_defaults_as_python() {
    let defaults = orchestration::RecentTextOptions::default();
    // roomkit.orchestration.StatusBus.recent_text(n) = 10
    assert_eq!(defaults.n, 10);
}

#[test]
fn background_setup_defaults_as_python() {
    let setup = roomkit::tasks::BackgroundSetup::default();
    // roomkit.tasks.BackgroundSetup.__init__(worker) = None
    assert_eq!(setup.worker(), None);
    // roomkit.tasks.BackgroundSetup.__init__(hand_back) = 'relay'
    assert_eq!(setup.hand_back(), "relay");
}

#[test]
fn tool_call_verdict_defaults_as_python() {
    let verdict = roomkit::ToolCallVerdict::default();
    // roomkit.ToolCallVerdict.__init__(result) = None
    assert!(verdict.result().is_none());
    // roomkit.ToolCallVerdict.__init__(blocked) = False
    assert!(!verdict.blocked());
    // roomkit.ToolCallVerdict.__init__(replaces_structured) = False
    assert!(!verdict.replaces_structured());
    // roomkit.ToolCallVerdict.__init__(structured_content) = None
    assert!(verdict.structured_content().is_none());
    // roomkit.ToolCallVerdict.__init__(error_detail) = None
    assert!(verdict.error_detail().is_none());
}

#[test]
fn setup_background_options_defaults_as_python() {
    let defaults = roomkit::SetupBackgroundOptions::default();
    // roomkit.RoomKit.setup_background(worker) = None
    assert!(defaults.worker.is_none());
    // roomkit.RoomKit.setup_background(hand_back) = 'relay'
    assert_eq!(defaults.hand_back, "relay");
}

#[test]
fn start_task_options_defaults_as_python() {
    let defaults = roomkit::StartTaskOptions::default();
    // roomkit.RoomKit.start_task(hand_back) = None
    assert!(defaults.hand_back.is_none());
    // roomkit.RoomKit.start_task(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn cancel_task_options_defaults_as_python() {
    let defaults = roomkit::CancelTaskOptions::default();
    // roomkit.RoomKit.cancel_task(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn delivery_handle_cancel_options_defaults_as_python() {
    let defaults = roomkit::CancelOptions::default();
    // roomkit.DeliveryHandle.cancel(reason) = 'caller_cancelled'
    assert_eq!(defaults.reason, "caller_cancelled");
    // roomkit.DeliveryHandle.cancel(timeout) = 5.0
    assert_eq!(defaults.timeout, Duration::from_secs(5));
}

#[test]
fn cancel_delivery_options_defaults_as_python() {
    let defaults = roomkit::CancelDeliveryOptions::default();
    // roomkit.RoomKit.cancel_delivery(reason) = 'caller_cancelled'
    assert_eq!(defaults.reason, "caller_cancelled");
    // roomkit.RoomKit.cancel_delivery(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn list_tasks_options_defaults_as_python() {
    let defaults = ListTasksOptions::default();
    // roomkit.RoomKit.list_tasks(status) = None
    assert!(defaults.status.is_none());
    // roomkit.RoomKit.list_tasks(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn deliver_options_defaults_as_python() {
    let defaults: roomkit::DeliverOptions = roomkit::DeliverOptions::default();
    // roomkit.RoomKit.deliver(channel_id) = None
    assert!(defaults.channel_id.is_none());
    // roomkit.RoomKit.deliver(strategy) = None
    assert!(defaults.strategy.is_none());
    // roomkit.RoomKit.deliver(metadata) = None
    assert!(defaults.metadata.is_empty());
    // roomkit.RoomKit.deliver(addressed_to) = None
    assert!(defaults.addressed_to.is_none());
    // roomkit.RoomKit.deliver(idempotency_key) = None
    assert!(defaults.idempotency_key.is_none());
    // roomkit.RoomKit.deliver(session_id) = None
    assert!(defaults.session_id.is_none());
    // roomkit.RoomKit.deliver(chain_depth) = 0
    assert_eq!(defaults.chain_depth, 0);
    // roomkit.RoomKit.deliver(instruction) = False
    assert!(!defaults.instruction);
    // roomkit.RoomKit.deliver(report) = None
    assert!(defaults.report.is_none());
    // roomkit.RoomKit.deliver(silent) = False
    assert!(!defaults.silent);
    // roomkit.RoomKit.deliver(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn delivery_strategy_options_defaults_as_python() {
    let idle = roomkit::WaitForIdleOptions::default();
    // roomkit.WaitForIdle.__init__(buffer) = 1.0
    assert_eq!(idle.buffer, Duration::from_secs(1));
    // roomkit.WaitForIdle.__init__(playback_timeout) = 15.0
    assert_eq!(idle.playback_timeout, Duration::from_secs(15));
    let queued = roomkit::QueuedOptions::default();
    // roomkit.Queued.__init__(buffer) = 1.0
    assert_eq!(queued.buffer, Duration::from_secs(1));
    // roomkit.Queued.__init__(playback_timeout) = 15.0
    assert_eq!(queued.playback_timeout, Duration::from_secs(15));
    // roomkit.Queued.__init__(separator) = '\n\n'
    assert_eq!(queued.separator, "\n\n");
}

#[test]
fn delivery_backend_options_defaults_as_python() {
    let backend = roomkit::InMemoryDeliveryBackendOptions::default();
    // roomkit.InMemoryDeliveryBackend.__init__(max_queue_size) = 1000
    assert_eq!(backend.max_queue_size, 1000);
    // roomkit.InMemoryDeliveryBackend.__init__(max_dead_letter_size) = 1000
    assert_eq!(backend.max_dead_letter_size, 1000);
    // roomkit.InMemoryDeliveryBackend.__init__(retry_delay) = 1.0
    assert_eq!(backend.retry_delay, Duration::from_secs(1));
    // roomkit.InMemoryDeliveryBackend.__init__(max_retry_delay) = 60.0
    assert_eq!(backend.max_retry_delay, Duration::from_secs(60));
    let dequeue = roomkit::DequeueOptions::default();
    // roomkit.DeliveryBackend.dequeue(batch_size) = 1
    // roomkit.InMemoryDeliveryBackend.dequeue(batch_size) = 1
    assert_eq!(dequeue.batch_size, 1);
    // roomkit.DeliveryBackend.dequeue(timeout) = 5.0
    // roomkit.InMemoryDeliveryBackend.dequeue(timeout) = 5.0
    assert_eq!(dequeue.timeout, Duration::from_secs(5));
    let nack = roomkit::NackOptions::default();
    // roomkit.DeliveryBackend.nack(error) = None
    // roomkit.InMemoryDeliveryBackend.nack(error) = None
    assert!(nack.error.is_none());
    let dead = roomkit::GetDeadLetterItemsOptions::default();
    // roomkit.DeliveryBackend.get_dead_letter_items(limit) = 50
    // roomkit.InMemoryDeliveryBackend.get_dead_letter_items(limit) = 50
    assert_eq!(dead.limit, 50);
    let worker = roomkit::delivery::RunWorkerLoopOptions::default();
    // roomkit.delivery.run_worker_loop(batch_size) = 1
    assert_eq!(worker.batch_size, 1);
    // roomkit.delivery.run_worker_loop(poll_timeout) = 5.0
    assert_eq!(worker.poll_timeout, Duration::from_secs(5));
    let execute: roomkit::delivery::ExecuteDeliveryOptions =
        roomkit::delivery::ExecuteDeliveryOptions::default();
    // roomkit.delivery.execute_delivery(strategy) = None
    assert!(execute.strategy.is_none());
    // roomkit.delivery.execute_delivery(hook_engine) = None
    assert!(execute.hook_engine.is_none());
    let kit = RoomKitOptions::default();
    // roomkit.RoomKit.__init__(delivery_strategy) = None
    assert!(kit.delivery_strategy.is_none());
    // roomkit.RoomKit.__init__(delivery_backend) = None
    assert!(kit.delivery_backend.is_none());
    // roomkit.RoomKit.__init__(delivery_gap_timeout) = 30.0
    assert_eq!(kit.delivery_gap_timeout, Duration::from_secs(30));
    // roomkit.RoomKit.__init__(lock_manager) = None
    assert!(kit.lock_manager.is_none());
    // roomkit.RoomKit.__init__(delivery_claim_lock_manager) = None
    assert!(kit.delivery_claim_lock_manager.is_none());
    // roomkit.RoomKit.__init__(telemetry) = None
    assert!(kit.telemetry.is_none());
}

#[test]
fn in_memory_lock_manager_options_defaults_as_python() {
    let defaults = roomkit::InMemoryLockManagerOptions::default();
    // roomkit.InMemoryLockManager.__init__(max_locks) = 1024
    assert_eq!(defaults.max_locks, 1024);
}

#[test]
fn ensure_participant_options_defaults_as_python() {
    let defaults = roomkit::EnsureParticipantOptions::default();
    // roomkit.RoomKit.ensure_participant(display_name) = None
    assert!(defaults.display_name.is_none());
    // roomkit.RoomKit.ensure_participant(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn resolve_participant_options_defaults_as_python() {
    let defaults = roomkit::ResolveParticipantOptions::default();
    // roomkit.RoomKit.resolve_participant(resolved_by) = 'manual'
    assert_eq!(defaults.resolved_by, "manual");
    // roomkit.RoomKit.resolve_participant(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn add_member_options_defaults_as_python() {
    let defaults = roomkit::AddMemberOptions::default();
    // roomkit.RoomKit.add_member(identity_id) = None
    assert!(defaults.identity_id.is_none());
    // roomkit.RoomKit.add_member(display_name) = None
    assert!(defaults.display_name.is_none());
    // roomkit.RoomKit.add_member(role) = ParticipantRole.MEMBER
    assert_eq!(defaults.role, roomkit::model::ParticipantRole::Member);
    // roomkit.RoomKit.add_member(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn remove_member_options_defaults_as_python() {
    let defaults = roomkit::RemoveMemberOptions::default();
    // roomkit.RoomKit.remove_member(status) = ParticipantStatus.LEFT
    assert_eq!(defaults.status, roomkit::model::ParticipantStatus::Left);
    // roomkit.RoomKit.remove_member(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn rename_member_options_defaults_as_python() {
    let defaults = roomkit::RenameMemberOptions::default();
    // roomkit.RoomKit.rename_member(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn is_member_options_defaults_as_python() {
    let defaults = roomkit::IsMemberOptions::default();
    // roomkit.RoomKit.is_member(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn steer_options_defaults_as_python() {
    let defaults = roomkit::SteerOptions::default();
    // roomkit.RoomKit.steer(turn_id) = None
    assert!(defaults.turn_id.is_none());
    // roomkit.RoomKit.steer(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn reject_input_options_defaults_as_python() {
    let defaults = roomkit::RejectInputOptions::default();
    // roomkit.RoomKit.reject_input(reason) = ''
    assert_eq!(defaults.reason, "");
}

#[test]
fn turn_timeouts_input_hold_timeout_defaults_as_python() {
    let defaults = roomkit::TurnTimeouts::default();
    // roomkit.TurnTimeouts.__init__(input_hold_timeout) = 60.0
    assert_eq!(defaults.input_hold_timeout, Duration::from_secs(60));
}

#[test]
fn human_input_handler_options_defaults_as_python() {
    use roomkit::human_input::{
        CloseOptions, CreateDetachedOptions, CreateOptions, HumanInputHandlerOptions,
        RejectOptions, WaitOptions,
    };
    // roomkit.HumanInputHandler.__init__(retention) = 128
    assert_eq!(HumanInputHandlerOptions::default().retention, 128);
    let create = CreateOptions::default();
    // roomkit.HumanInputHandler.create(room_id) = ''
    assert_eq!(create.room_id, "");
    // roomkit.HumanInputHandler.create(tool_call_id) = ''
    assert_eq!(create.tool_call_id, "");
    // roomkit.HumanInputHandler.create(channel_id) = ''
    assert_eq!(create.channel_id, "");
    // roomkit.HumanInputHandler.create(channel_type) = <ChannelType.AI: 'ai'>
    assert_eq!(create.channel_type, roomkit::model::ChannelType::AI);
    // roomkit.HumanInputHandler.create(actor_id) = None
    assert!(create.actor_id.is_none());
    let detached = CreateDetachedOptions::default();
    // roomkit.HumanInputHandler.create_detached(room_id) = ''
    assert_eq!(detached.room_id, "");
    // roomkit.HumanInputHandler.create_detached(tool_call_id) = ''
    assert_eq!(detached.tool_call_id, "");
    // roomkit.HumanInputHandler.create_detached(channel_id) = ''
    assert_eq!(detached.channel_id, "");
    // roomkit.HumanInputHandler.create_detached(channel_type) = <ChannelType.AI: 'ai'>
    assert_eq!(detached.channel_type, roomkit::model::ChannelType::AI);
    // roomkit.HumanInputHandler.create_detached(actor_id) = None
    assert!(detached.actor_id.is_none());
    // roomkit.HumanInputHandler.wait(timeout) = 300
    assert_eq!(WaitOptions::default().timeout, Duration::from_secs(300));
    let close = CloseOptions::default();
    // roomkit.HumanInputHandler.close(channel_id) = None
    assert!(close.channel_id.is_none());
    // roomkit.HumanInputHandler.close(registration) = None
    assert!(close.registration.is_none());
    // roomkit.HumanInputHandler.reject(reason) = ''
    assert_eq!(RejectOptions::default().reason, "");
}

#[test]
fn request_verification_options_defaults_as_python() {
    let defaults = roomkit::RequestVerificationOptions::default();
    // roomkit.RoomKit.request_verification(method) = 'link'
    assert_eq!(defaults.method, "link");
    // roomkit.RoomKit.request_verification(window_start) = None
    assert!(defaults.window_start.is_none());
    // roomkit.RoomKit.request_verification(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn complete_verification_options_defaults_as_python() {
    let defaults = roomkit::CompleteVerificationOptions::default();
    // roomkit.RoomKit.complete_verification(method) = None
    assert!(defaults.method.is_none());
    // roomkit.RoomKit.complete_verification(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn record_failed_attempt_options_defaults_as_python() {
    let defaults = roomkit::RecordFailedAttemptOptions::default();
    // roomkit.RoomKit.record_failed_attempt(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn revoke_verification_options_defaults_as_python() {
    let defaults = roomkit::RevokeVerificationOptions::default();
    // roomkit.RoomKit.revoke_verification(reason) = 'revoked'
    assert_eq!(defaults.reason, "revoked");
    // roomkit.RoomKit.revoke_verification(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn verification_of_options_defaults_as_python() {
    let defaults = roomkit::VerificationOfOptions::default();
    // roomkit.RoomKit.verification_of(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn verification_policy_defaults_as_python() {
    let defaults = roomkit::model::VerificationPolicy::default();
    // roomkit.VerificationPolicy.__init__(ttl) = 900.0
    assert_eq!(defaults.ttl, Duration::from_mins(15));
    // roomkit.VerificationPolicy.__init__(request_ttl) = 600.0
    assert_eq!(defaults.request_ttl, Duration::from_mins(10));
    // roomkit.VerificationPolicy.__init__(code_request_ttl) = 300.0
    assert_eq!(defaults.code_request_ttl, Duration::from_mins(5));
    // roomkit.VerificationPolicy.__init__(max_attempts) = 3
    assert_eq!(defaults.max_attempts, 3);
    // roomkit.VerificationPolicy.__init__(code_length) = 6
    assert_eq!(defaults.code_length, 6);
    // roomkit.VerificationPolicy.__init__(release_on_verify) = True
    assert!(defaults.release_on_verify);
    // roomkit.VerificationPolicy.__init__(release_max_messages) = 20
    assert_eq!(defaults.release_max_messages, 20);
    // roomkit.VerificationPolicy.__init__(release_max_age) = 3600.0
    assert_eq!(defaults.release_max_age, Duration::from_hours(1));
    // roomkit.VerificationPolicy.__init__(hold_unverified) = True
    assert!(defaults.hold_unverified);
}

#[test]
fn install_strategy_options_defaults_as_python() {
    let defaults = roomkit::InstallStrategyOptions::default();
    // roomkit.RoomKit.install_strategy(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn uninstall_strategy_options_defaults_as_python() {
    let defaults = roomkit::UninstallStrategyOptions::default();
    // roomkit.RoomKit.uninstall_strategy(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn claim_room_strategy_options_defaults_as_python() {
    let defaults = roomkit::ClaimRoomStrategyOptions::default();
    // roomkit.RoomKit.claim_room_strategy(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn speak_queue_options_defaults_as_python() {
    let defaults = roomkit::SpeakQueueOptions::default();
    // roomkit.RoomKit.speak_queue(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn listen_only_options_defaults_as_python() {
    let defaults = roomkit::ListenOnlyOptions::default();
    // roomkit.RoomKit.listen_only(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn talk_again_options_defaults_as_python() {
    let defaults = roomkit::TalkAgainOptions::default();
    // roomkit.RoomKit.talk_again(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn room_strategy_options_defaults_as_python() {
    let defaults = roomkit::RoomStrategyOptions::default();
    // roomkit.RoomKit.room_strategy(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn room_strategy_is_current_options_defaults_as_python() {
    let defaults = roomkit::RoomStrategyIsCurrentOptions::default();
    // roomkit.RoomKit.room_strategy_is_current(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn conversation_router_options_defaults_as_python() {
    let defaults = orchestration::ConversationRouterOptions::default();
    // roomkit.ConversationRouter.__init__(rules) = None
    assert!(defaults.rules.is_empty());
    // roomkit.ConversationRouter.__init__(default_agent_id) = None
    assert!(defaults.default_agent_id.is_none());
    // roomkit.ConversationRouter.__init__(supervisor_id) = None
    assert!(defaults.supervisor_id.is_none());
}

#[test]
fn loop_options_defaults_as_python() {
    let defaults = orchestration::LoopOptions::default();
    // roomkit.Loop.__init__(reviewers) = None
    assert!(defaults.reviewers.is_empty());
    // roomkit.Loop.__init__(reviewer) = None
    assert!(defaults.reviewer.is_none());
    // roomkit.Loop.__init__(max_iterations) = 3
    assert_eq!(defaults.max_iterations, 3);
    // roomkit.Loop.__init__(async_delivery) = False
    assert!(!defaults.async_delivery);
    // roomkit.Loop.__init__(strategy) = None
    assert!(defaults.strategy.is_none());
}

#[test]
fn supervisor_options_defaults_as_python() {
    let defaults = orchestration::SupervisorOptions::default();
    // roomkit.Supervisor.__init__(strategy) = None
    assert!(defaults.strategy.is_none());
    // roomkit.Supervisor.__init__(share_channels) = None
    assert!(defaults.share_channels.is_none());
    // roomkit.Supervisor.__init__(task_timeout) = 120.0
    assert_eq!(defaults.task_timeout, Duration::from_secs(120));
    // roomkit.Supervisor.__init__(max_revisions) = 3
    assert_eq!(defaults.max_revisions, 3);
    // roomkit.Supervisor.__init__(auto_delegate) = False
    assert!(!defaults.auto_delegate);
    // roomkit.Supervisor.__init__(async_delivery) = False
    assert!(!defaults.async_delivery);
    // roomkit.Supervisor.__init__(refine_task) = True
    assert!(defaults.refine_task);
    // roomkit.Supervisor.__init__(refine_instruction) = None
    assert!(defaults.refine_instruction.is_none());
    // roomkit.Supervisor.__init__(delegation_message) = "I'm dispatching my team to work on this."
    assert_eq!(
        defaults.delegation_message.as_deref(),
        Some("I'm dispatching my team to work on this.")
    );
    // roomkit.Supervisor.__init__(wait_for_result) = True
    assert!(defaults.wait_for_result);
    // roomkit.Supervisor.__init__(media_workers) = ()
    assert_eq!(defaults.media_workers.len(), 0);
}

#[test]
fn transition_options_defaults_as_python() {
    let defaults = orchestration::TransitionOptions::default();
    // roomkit.ConversationState.transition(to_agent) = None
    assert!(defaults.to_agent.is_none());
    // roomkit.ConversationState.transition(reason) = ''
    assert_eq!(defaults.reason, "");
    // roomkit.ConversationState.transition(metadata) = None
    assert!(defaults.metadata.is_empty());
}

#[test]
fn console_tool_auditor_options_defaults_as_python() {
    let defaults = orchestration::ConsoleToolAuditorOptions::default();
    // roomkit.orchestration.ConsoleToolAuditor.__init__(level) = 20
    assert_eq!(defaults.level, tracing::Level::INFO);
}

#[test]
fn console_telemetry_provider_options_defaults_as_python() {
    let defaults = roomkit::telemetry::ConsoleTelemetryProviderOptions::default();
    // roomkit.telemetry.ConsoleTelemetryProvider.__init__(level) = 20
    assert_eq!(defaults.level, tracing::Level::INFO);
}

#[test]
fn start_span_options_defaults_as_python() {
    let defaults = roomkit::telemetry::StartSpanOptions::default();
    // roomkit.telemetry.TelemetryProvider.start_span(parent_id) = None
    assert!(defaults.parent_id.is_none());
    // roomkit.telemetry.TelemetryProvider.start_span(attributes) = None
    assert!(defaults.attributes.is_empty());
    // roomkit.telemetry.TelemetryProvider.start_span(room_id) = None
    assert!(defaults.room_id.is_none());
    // roomkit.telemetry.TelemetryProvider.start_span(session_id) = None
    assert!(defaults.session_id.is_none());
    // roomkit.telemetry.TelemetryProvider.start_span(channel_id) = None
    assert!(defaults.channel_id.is_none());
}

#[test]
fn end_span_options_defaults_as_python() {
    let defaults = roomkit::telemetry::EndSpanOptions::default();
    // roomkit.telemetry.TelemetryProvider.end_span(status) = 'ok'
    assert_eq!(defaults.status, "ok");
    // roomkit.telemetry.TelemetryProvider.end_span(error_message) = None
    assert!(defaults.error_message.is_none());
    // roomkit.telemetry.TelemetryProvider.end_span(attributes) = None
    assert!(defaults.attributes.is_empty());
}

#[test]
fn record_metric_options_defaults_as_python() {
    let defaults = roomkit::telemetry::RecordMetricOptions::default();
    // roomkit.telemetry.TelemetryProvider.record_metric(unit) = ''
    assert_eq!(defaults.unit, "");
    // roomkit.telemetry.TelemetryProvider.record_metric(attributes) = None
    assert!(defaults.attributes.is_empty());
}

#[test]
fn handoff_handler_options_defaults_as_python() {
    let defaults = orchestration::HandoffHandlerOptions::default();
    // roomkit.HandoffHandler.__init__(agent_aliases) = None
    assert!(defaults.agent_aliases.is_none());
    // roomkit.HandoffHandler.__init__(phase_map) = None
    assert!(defaults.phase_map.is_none());
    // roomkit.HandoffHandler.__init__(allowed_transitions) = None
    assert!(defaults.allowed_transitions.is_none());
    // roomkit.HandoffHandler.__init__(known_agents) = None
    assert!(defaults.known_agents.is_none());
    // roomkit.HandoffHandler.__init__(on_handoff_complete) = None
    assert!(defaults.on_handoff_complete.is_none());
    // roomkit.HandoffHandler.__init__(event_channel_id) = None
    assert!(defaults.event_channel_id.is_none());
    let greeting = orchestration::SendGreetingOptions::default();
    // roomkit.HandoffHandler.send_greeting(channel_id) = None
    assert!(greeting.channel_id.is_none());
}

#[test]
fn conversation_pipeline_options_defaults_as_python() {
    let defaults = orchestration::ConversationPipelineOptions::default();
    // roomkit.ConversationPipeline.__init__(default_phase) = None
    assert!(defaults.default_phase.is_none());
    // roomkit.ConversationPipeline.__init__(supervisor_id) = None
    assert!(defaults.supervisor_id.is_none());
}

#[test]
fn conversation_pipeline_install_options_defaults_as_python() {
    let defaults = orchestration::pipeline::InstallOptions::default();
    // roomkit.ConversationPipeline.install(voice_channel_id) = None
    assert!(defaults.voice_channel_id.is_none());
    // roomkit.ConversationPipeline.install(greet_on_handoff) = False
    assert!(!defaults.greet_on_handoff);
    // roomkit.ConversationPipeline.install(greeting_prompt) = None
    assert!(defaults.greeting_prompt.is_none());
    // roomkit.ConversationPipeline.install(farewell_prompt) = None
    assert!(defaults.farewell_prompt.is_none());
    // roomkit.ConversationPipeline.install(agent_aliases) = None
    assert!(defaults.agent_aliases.is_none());
    // roomkit.ConversationPipeline.install(hook_priority) = -100
    assert_eq!(defaults.hook_priority, -100);
}

#[test]
fn discussion_options_defaults_as_python() {
    let defaults = orchestration::DiscussionOptions::default();
    // roomkit.Discussion.__init__(handles) = None
    assert!(defaults.handles.is_none());
    // roomkit.Discussion.__init__(people) = None
    assert!(defaults.people.is_none());
    // roomkit.Discussion.__init__(addressed_only) = False
    assert!(!defaults.addressed_only);
    // roomkit.Discussion.__init__(everyone) = None
    assert!(defaults.everyone.is_none());
    // roomkit.Discussion.__init__(max_turns) = None
    assert!(defaults.max_turns.is_none());
    // roomkit.Discussion.__init__(max_depth) = None
    assert!(defaults.max_depth.is_none());
    // roomkit.Discussion.__init__(done) = None
    assert!(defaults.done.is_none());
    // roomkit.Discussion.__init__(silent_token) = '(silent)'
    assert_eq!(defaults.silent_token, "(silent)");
    // roomkit.Discussion.__init__(dispatch) = None
    assert!(defaults.dispatch.is_none());
    // roomkit.Discussion.__init__(dispatch_timeout) = 5.0
    assert_eq!(defaults.dispatch_timeout, Duration::from_secs(5));
    // roomkit.Discussion.__init__(rules) = None
    assert!(defaults.rules.is_none());
}

#[test]
fn pipeline_options_defaults_as_python() {
    let defaults = orchestration::PipelineOptions::default();
    // roomkit.Pipeline.__init__(voice_channel_id) = None
    assert!(defaults.voice_channel_id.is_none());
    // roomkit.Pipeline.__init__(greet_on_handoff) = False
    assert!(!defaults.greet_on_handoff);
    // roomkit.Pipeline.__init__(greeting_prompt) = None
    assert!(defaults.greeting_prompt.is_none());
    // roomkit.Pipeline.__init__(farewell_prompt) = None
    assert!(defaults.farewell_prompt.is_none());
    // roomkit.Pipeline.__init__(supervisor_id) = None
    assert!(defaults.supervisor_id.is_none());
}

#[test]
fn conversation_router_install_options_defaults_as_python() {
    let defaults = orchestration::InstallOptions::default();
    // roomkit.ConversationRouter.install(agent_aliases) = None
    assert!(defaults.agent_aliases.is_none());
    // roomkit.ConversationRouter.install(phase_map) = None
    assert!(defaults.phase_map.is_none());
    // roomkit.ConversationRouter.install(hook_priority) = -100
    assert_eq!(defaults.hook_priority, -100);
}

#[test]
fn delegate_handler_options_defaults_as_python() {
    let defaults = roomkit::tasks::DelegateHandlerOptions::<InMemoryStore>::default();
    // roomkit.tasks.DelegateHandler.__init__(notify) = None
    assert!(defaults.notify.is_none());
    // roomkit.tasks.DelegateHandler.__init__(default_share_channels) = None
    assert!(defaults.default_share_channels.is_none());
    // roomkit.tasks.DelegateHandler.__init__(delivery_strategy) = None
    assert!(defaults.delivery_strategy.is_none());
    // roomkit.tasks.DelegateHandler.__init__(cache) = None
    assert!(defaults.cache.is_none());
    // roomkit.tasks.DelegateHandler.__init__(serialize_per_room) = False
    assert!(!defaults.serialize_per_room);
    // roomkit.tasks.DelegateHandler.__init__(max_conversation) = 0
    assert_eq!(defaults.max_conversation, 0);
    // roomkit.tasks.DelegateHandler.__init__(max_result_chars) = 4000
    assert_eq!(defaults.max_result_chars.get(), 4_000);
    // roomkit.tasks.DelegateHandler.__init__(wait_in_task_rooms) = False
    assert!(!defaults.wait_in_task_rooms);
}

#[test]
fn completed_task_cache_options_defaults_as_python() {
    let defaults = roomkit::tasks::CompletedTaskCacheOptions::default();
    // roomkit.tasks.CompletedTaskCache.__init__(ttl_seconds) = 300.0
    assert_eq!(defaults.ttl, Duration::from_secs(300));
}

#[test]
fn completed_task_cache_method_options_defaults_as_python() {
    // roomkit.tasks.CompletedTaskCache.put(context) = None
    assert!(roomkit::tasks::PutOptions::default().context.is_none());
    // roomkit.tasks.CompletedTaskCache.get(context) = None
    assert!(roomkit::tasks::GetOptions::default().context.is_none());
    // roomkit.tasks.CompletedTaskCache.recent_context(limit) = 5
    assert_eq!(roomkit::tasks::RecentContextOptions::default().limit, 5);
}

#[test]
fn mock_dispatch_policy_options_defaults_as_python() {
    let defaults = orchestration::MockDispatchPolicyOptions::default();
    // roomkit.MockDispatchPolicy.__init__(decisions) = ()
    assert_eq!(defaults.decisions, Vec::new());
    // roomkit.MockDispatchPolicy.__init__(delay) = 0.0
    assert_eq!(defaults.delay, Duration::ZERO);
    // roomkit.MockDispatchPolicy.__init__(error) = None
    assert!(defaults.error.is_none());
}

#[test]
fn local_executor_options_defaults_as_python() {
    let hook = roomkit::turns::HookOptions::default();
    // roomkit.TurnExecutor.hook(execution) = <HookExecution.SYNC: 'sync'>
    assert_eq!(hook.execution, HookExecution::Sync);
    // roomkit.TurnExecutor.hook(priority) = 0
    assert_eq!(hook.priority, 0);
    // roomkit.TurnExecutor.hook(name) = ''
    assert_eq!(hook.name, "");
    // roomkit.TurnExecutor.hook(timeout) = 30.0
    assert_eq!(hook.timeout, Duration::from_secs(30));
    // roomkit.TurnExecutor.hook(channel_types) = None
    assert!(hook.channel_types.is_none());
    // roomkit.TurnExecutor.hook(channel_ids) = None
    assert!(hook.channel_ids.is_none());
    // roomkit.TurnExecutor.hook(directions) = None
    assert!(hook.directions.is_none());
    // roomkit.TurnExecutor.hook(event_types) = None
    assert!(hook.event_types.is_none());
    // roomkit.TurnExecutor.hook(fail_closed) = False
    assert!(!hook.fail_closed);
    let named = roomkit::turns::RoomHookOptions::default();
    // roomkit.TurnExecutor.room_hook(execution) = <HookExecution.SYNC: 'sync'>
    assert_eq!(named.execution, HookExecution::Sync);
    // roomkit.TurnExecutor.room_hook(priority) = 0
    assert_eq!(named.priority, 0);
    // roomkit.TurnExecutor.room_hook(timeout) = 30.0
    assert_eq!(named.timeout, Duration::from_secs(30));
    // roomkit.TurnExecutor.room_hook(fail_closed) = False
    assert!(!named.fail_closed);
    let takes = roomkit::turns::TakesOptions::default();
    // roomkit.TurnExecutor.takes(room_hooks) = ()
    assert_eq!(takes.room_hooks, Vec::<String>::new());
    // roomkit.TurnExecutor.takes(organization_id) = None
    assert!(takes.organization_id.is_none());
    // roomkit.RoomKit.enable_room_hook(organization_id) = None
    assert!(
        roomkit::EnableRoomHookOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.RoomKit.disable_room_hook(organization_id) = None
    assert!(
        roomkit::DisableRoomHookOptions::default()
            .organization_id
            .is_none()
    );
}

#[test]
fn channel_call_options_defaults() {
    let options = roomkit::ChannelCallOptions::default();
    // roomkit.RoomKit.channel_call(organization_id) = None
    assert_eq!(options.organization_id, None);
    assert!(options.arguments.is_empty());
}

#[test]
fn input_requests_are_not_scoped_to_an_organization_by_default() {
    // roomkit.RoomKit.input_request(organization_id) = None
    assert!(
        roomkit::InputRequestOptions::default()
            .organization_id
            .is_none()
    );
}

#[test]
fn declared_host_verbs_need_their_turn_by_default() {
    let defaults = roomkit::turns::DeclareHostVerbOptions::default();
    // roomkit.RoomKit.declare_host_verb(between_turns) = False
    assert!(!defaults.between_turns);
}

#[test]
fn local_presence_defaults() {
    let info = roomkit::turns::ExecutorInfoOptions::default();
    // roomkit.turns.ExecutorInfo.__init__(node) = None
    assert!(info.node.is_none());
    // roomkit.turns.ExecutorInfo.__init__(hosts) = None
    assert!(info.hosts.is_none());
    // roomkit.turns.ExecutorInfo.__init__(organizations) = None
    assert!(info.organizations.is_none());
    // roomkit.turns.ExecutorInfo.__init__(room_hooks) = frozenset([])
    assert!(info.room_hooks.is_empty());
    // roomkit.turns.ExecutorInfo.__init__(last_beat) = None
    assert!(info.last_beat.is_none());
    // roomkit.turns.ExecutorInfo.__init__(online) = True
    assert!(info.online);
    // roomkit.ExecutorInfo.of(node) = None
    assert!(
        roomkit::turns::ExecutorInfoOfOptions::default()
            .node
            .is_none()
    );
    // roomkit.RoomKit.agent_presence(organization_id) = None
    assert!(
        roomkit::AgentPresenceOptions::default()
            .organization_id
            .is_none()
    );
}

#[test]
fn turn_transport_option_defaults() {
    let kit = RoomKitOptions::<InMemoryStore>::default();
    // roomkit.RoomKit.__init__(turn_backend) = None
    assert!(kit.turn_backend.is_none());
    // roomkit.RoomKit.__init__(error_classes) = ()
    assert_no_app_error(&kit.error_classes);
    let worker = roomkit::TurnExecutorOptions::default();
    // roomkit.TurnExecutor.__init__(error_classes) = ()
    assert_no_app_error(&worker.error_classes);
    // roomkit.TurnExecutor.__init__(media_resolver) = None
    assert!(worker.media_resolver.is_none());
    // roomkit.TurnExecutor.__init__(attached_media) = None
    assert!(worker.attached_media.is_none());
    // roomkit.TurnExecutor.__init__(telemetry) = None
    assert!(worker.telemetry.is_none());
    // roomkit.TurnExecutor.__init__(executor_id) = None
    assert!(worker.executor_id.is_none());
    // roomkit.TurnExecutor.__init__(hosts) = None
    assert!(worker.hosts.is_none());
    // roomkit.TurnExecutor.__init__(organizations) = None
    assert!(worker.organizations.is_none());
    // roomkit.TurnExecutor.__init__(max_channels) = None
    assert!(worker.max_channels.is_none());
    // roomkit.TurnExecutor.__init__(owns_channels) = True
    assert!(worker.owns_channels);
    // roomkit.TurnExecutor.__init__(timeouts) = None, resolving to TurnTimeouts()
    assert_eq!(worker.timeouts, roomkit::TurnTimeouts::default());
    let distributed = roomkit::turns::DistributedTurnBackendOptions::default();
    // roomkit.DistributedTurnBackend.__init__(timeouts) = None, resolving to TurnTimeouts()
    assert_eq!(distributed.timeouts, roomkit::TurnTimeouts::default());
    // roomkit.DistributedTurnBackend.__init__(_loop_back) = False
    assert!(!distributed._loop_back);
}

fn assert_no_app_error(registry: &roomkit::turns::ErrorClasses) {
    let record = roomkit::turns::wire::ErrorRecord::new("example:AppError", "failed");
    assert!(matches!(
        registry.rebuild(&record),
        roomkit::RoomKitError::RemoteTurn { detail: Some(detail), .. }
            if detail.native_error().is_none() && detail.record() == &record
    ));
}

#[test]
fn standalone_turn_owner_defaults() {
    let options = roomkit::turns::TurnClientOptions::default();
    // roomkit.TurnClient.__init__(executor) = None
    assert!(options.executor.is_none());
    // roomkit.TurnClient.__init__(events) = None
    assert!(options.events.is_none());
    // roomkit.TurnClient.__init__(host) = None
    assert!(options.host.is_none());
    // roomkit.TurnClient.__init__(tools) = None
    assert!(options.tools.is_none());
    // roomkit.TurnClient.__init__(telemetry) = None
    assert!(options.telemetry.is_none());
    // roomkit.TurnClient.__init__(timeouts) = None, resolving to TurnTimeouts()
    assert_eq!(options.timeouts, roomkit::TurnTimeouts::default());
    // roomkit.TurnClient.__init__(error_classes) = ()
    assert_no_app_error(&options.error_classes);
    // roomkit.TurnClient.run(strategy_turn) = False
    assert!(!roomkit::turns::TurnRunOptions::default().strategy_turn);
    // roomkit.TurnClient.input_request(organization_id) = None
    assert!(
        roomkit::InputRequestOptions::default()
            .organization_id
            .is_none()
    );
    let steer = roomkit::SteerOptions::default();
    // roomkit.TurnClient.steer(organization_id) = None
    assert!(steer.organization_id.is_none());
    // roomkit.TurnClient.steer(turn_id) = None
    assert!(steer.turn_id.is_none());
}

#[test]
fn wiring_framework_emitter_defaults() {
    let options = roomkit::turns::EmitOptions::default();
    // roomkit.turns._wiring.TurnWiring.emit(room_id) = None
    assert!(options.room_id.is_none());
    // roomkit.turns._wiring.TurnWiring.emit(channel_id) = None
    assert!(options.channel_id.is_none());
    // roomkit.turns._wiring.TurnWiring.emit(event_id) = None
    assert!(options.event_id.is_none());
    // roomkit.turns._wiring.TurnWiring.emit(data) = None
    assert!(options.data.is_none());
}

#[test]
fn capture_defaults() {
    let options = roomkit::voice::CaptureSubscribeOptions::default();
    // roomkit.voice.AudioCaptureSource.subscribe(since) = None
    assert!(options.since.is_none());
    // roomkit.voice.AudioCaptureSource.subscribe(name) = None
    assert!(options.name.is_none());
    // roomkit.voice.MockCaptureSource.feed_blocks(fill) = 0
    assert_eq!(roomkit::voice::FeedBlocksOptions::default().fill, 0);
    let capture = roomkit::voice::CaptureOptions::default();
    assert_eq!(
        (capture.sample_rate, capture.channels, capture.sample_width),
        (16000, 1, 2)
    );
    assert_eq!(capture.block_duration_ms, 20);
    assert_eq!(capture.backlog_seconds.to_bits(), 10.0_f64.to_bits());
    assert!(capture.max_backlog_bytes.is_none());
}

#[test]
fn wake_word_listener_defaults() {
    let options = roomkit::voice::WakeWordListenerOptions::default();
    // roomkit.voice.WakeWordListener.__init__(pre_roll_ms) = 500
    assert_eq!(options.pre_roll_ms, 500);
    // roomkit.voice.WakeWordListener.__init__(name) = 'wake-word'
    assert_eq!(options.name, "wake-word");
    // roomkit.voice.WakeWordDetection.__init__(confidence) = None
    let detection = roomkit::voice::WakeWordDetection::new("salut marcel", 900.0);
    assert!(detection.confidence.is_none());
}

#[test]
fn continuous_voice_channel_defaults() {
    let wait = roomkit::WaitPlaybackDoneOptions::default();
    // roomkit.VoiceChannel.wait_playback_done(timeout) = 15.0
    assert_eq!(wait.timeout, Duration::from_secs(15));
    let options = roomkit::VoiceChannelOptions::default();
    // roomkit.VoiceChannel.__init__(recording) = None
    assert!(options.recording.is_none());
    // roomkit.VoiceChannel.__init__(pipeline) = None
    assert!(options.pipeline.is_none());
    // roomkit.VoiceChannel.__init__(backend) = None
    assert!(options.backend.is_none());
    // roomkit.VoiceChannel.__init__(tts_context) = None
    assert!(options.tts_context.enabled && !options.tts_context.include_audio);
    // roomkit.VoiceChannel.__init__(tts_filter) = None
    assert!(options.tts_filter.is_none());
    // roomkit.VoiceChannel.__init__(stt_mode) = <STTMode.AUTO: 'auto'>
    assert_eq!(options.stt_mode, roomkit::voice::SttMode::Auto);
    // roomkit.VoiceChannel.__init__(tts_mode) = <TTSMode.AUTO: 'auto'>
    assert_eq!(options.tts_mode, roomkit::voice::TtsMode::Auto);
    // roomkit.VoiceChannel.__init__(stt) = None
    assert!(options.stt.is_none());
    // roomkit.VoiceChannel.__init__(tts) = None
    assert!(options.tts.is_none());
    // roomkit.VoiceChannel.__init__(bridge) = None
    assert!(options.bridge.is_none());
    // roomkit.VoiceChannel.__init__(streaming) = True
    assert!(options.streaming);
    // roomkit.VoiceChannel.__init__(max_sentences) = None
    assert!(options.max_sentences.is_none());
    // roomkit.VoiceChannel.__init__(max_audio_frames_per_second) = None
    assert!(options.max_audio_frames_per_second.is_none());
    // roomkit.VoiceChannel.__init__(session_ending) = None
    assert!(options.session_ending.is_none());
    // roomkit.VoiceChannel.__init__(stt_language_lock) = None
    assert!(options.stt_language_lock.is_none());
    // roomkit.VoiceChannel.hang_up(within) = 5.0
    assert_eq!(
        roomkit::HangUpOptions::default().within,
        Duration::from_secs(5)
    );
    // roomkit.VoiceChannel.interrupt(reason) = 'explicit'
    assert_eq!(roomkit::InterruptOptions::default().reason, "explicit");
    // roomkit.VoiceChannel.interrupt_all(reason) = 'task_delivery'
    assert_eq!(
        roomkit::InterruptAllOptions::default().reason,
        "task_delivery"
    );
    // roomkit.VoiceChannel.__init__(batch_mode) = False
    assert!(!options.batch_mode);
    // roomkit.VoiceChannel.flush_stt(route) = False
    assert!(!roomkit::FlushSttOptions::default().route);
    // roomkit.VoiceChannel.__init__(pipeline_speakers) = False
    assert!(!options.pipeline_speakers);
    // roomkit.VoiceChannel.__init__(voice_map) = None
    assert!(options.voice_map.is_empty());
    // roomkit.VoiceChannel.__init__(enable_barge_in) = True
    assert!(options.enable_barge_in);
    // roomkit.VoiceChannel.__init__(barge_in_threshold_ms) = 200
    assert_eq!(options.barge_in_threshold_ms, 200);
    // roomkit.VoiceChannel.__init__(close_providers) = True
    assert!(options.close_providers);
}

#[test]
fn streaming_stt_defaults() {
    let options = roomkit::voice::StreamingSttAdapterOptions::default();
    // roomkit.voice.stt.StreamingSTTAdapter.__init__(preview) = None
    assert!(options.preview.is_none());
    // roomkit.voice.stt.StreamingSTTAdapter.__init__(config) = None
    assert!(options.config.is_none());
    let config = roomkit::voice::StreamingSttConfig::default();
    // roomkit.voice.stt.StreamingSTTConfig.__init__(interval_ms) = 600
    assert_eq!(config.interval_ms, 600);
    // roomkit.voice.stt.StreamingSTTConfig.__init__(max_segment_ms) = 30000
    assert_eq!(config.max_segment_ms, 30_000);
}

#[test]
fn stt_language_defaults() {
    let options = roomkit::SttLanguageLockOptions::default();
    // roomkit.STTLanguageLock.__init__(detect_language) = 'multi'
    assert_eq!(options.detect_language, "multi");
    // roomkit.STTLanguageLock.__init__(prefer) = <factory>
    assert!(options.prefer.is_empty());
    // roomkit.STTLanguageLock.__init__(lock_after) = 1
    assert_eq!(options.lock_after, 1);
    // roomkit.STTLanguageLock.__init__(release_after) = 2
    assert_eq!(options.release_after, 2);
    // roomkit.STTLanguageLock.__init__(min_confidence) = 0.5
    assert_eq!(options.min_confidence.to_bits(), 0.5_f64.to_bits());
}

#[test]
fn automatic_gain_defaults() {
    // roomkit.SimpleAGCProvider.__init__(config) = None
    assert!(
        roomkit::SimpleAgcProviderOptions::default()
            .config
            .is_none()
    );
    let config = roomkit::voice::AgcConfig::default();
    // roomkit.voice.AGCConfig.__init__(target_level_dbfs) = -3.0
    assert_eq!(config.target_level_dbfs.to_bits(), (-3.0_f64).to_bits());
    // roomkit.voice.AGCConfig.__init__(max_gain_db) = 30.0
    assert_eq!(config.max_gain_db.to_bits(), 30.0_f64.to_bits());
    // roomkit.voice.AGCConfig.__init__(attack_ms) = 10.0
    assert_eq!(config.attack_ms.to_bits(), 10.0_f64.to_bits());
    // roomkit.voice.AGCConfig.__init__(release_ms) = 100.0
    assert_eq!(config.release_ms.to_bits(), 100.0_f64.to_bits());
    // roomkit.voice.AGCConfig.__init__(metadata) = <factory>
    assert!(config.metadata.is_empty());
    let pipeline = roomkit::voice::pipeline::AudioPipelineConfig::default();
    // roomkit.voice.AudioPipelineConfig.__init__(telemetry) = None
    assert!(pipeline.telemetry.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(inbound_dsp_threads) = None
    assert!(pipeline.inbound_dsp_threads.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(aec) = None
    assert!(pipeline.aec.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(agc) = None
    assert!(pipeline.agc.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(agc_config) = None
    assert!(pipeline.agc_config.is_none());
}

#[test]
fn local_energy_detector_defaults() {
    let options = roomkit::voice::pipeline::EnergyVadProviderOptions::default();
    // roomkit.voice.EnergyVADProvider.__init__(energy_threshold) = 300.0
    assert_eq!(options.energy_threshold.to_bits(), 300.0_f64.to_bits());
    // roomkit.voice.EnergyVADProvider.__init__(silence_threshold_ms) = 500
    assert_eq!(options.silence_threshold_ms.to_bits(), 500_f64.to_bits());
    // roomkit.voice.EnergyVADProvider.__init__(min_speech_duration_ms) = 200
    assert_eq!(options.min_speech_duration_ms.to_bits(), 200_f64.to_bits());
    // roomkit.voice.EnergyVADProvider.__init__(speech_pad_ms) = 300
    assert_eq!(options.speech_pad_ms.to_bits(), 300_f64.to_bits());
    // roomkit.voice.EnergyVADProvider.__init__(max_speech_duration_ms) = 60000
    assert_eq!(
        options.max_speech_duration_ms.to_bits(),
        60000_f64.to_bits()
    );
}

#[test]
fn voice_pipeline_denoising_is_opt_in() {
    let pipeline = roomkit::voice::pipeline::AudioPipelineConfig::default();
    // roomkit.voice.AudioPipelineConfig.__init__(diarization) = None
    assert!(pipeline.diarization.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(denoiser) = None
    assert!(pipeline.denoiser.is_none());
}

#[test]
fn pipeline_output_has_no_processors_by_default() {
    let pipeline = roomkit::voice::pipeline::AudioPipelineConfig::default();
    // roomkit.voice.AudioPipelineConfig.__init__(postprocessors) = <factory>
    assert!(pipeline.postprocessors.is_empty());
}

#[test]
fn pipeline_debug_wav_defaults() {
    let config = roomkit::voice::pipeline::AudioPipelineConfig::default();
    // roomkit.voice.AudioPipelineConfig.__init__(debug_taps) = None
    assert!(config.debug_taps.is_none());
    let taps = roomkit::voice::pipeline::PipelineDebugTaps::default();
    // roomkit.voice.pipeline.PipelineDebugTaps.__init__(output_dir) = ''
    assert_eq!(taps.output_dir, "");
    // roomkit.voice.pipeline.PipelineDebugTaps.__init__(stages) = <factory>
    assert_eq!(taps.stages, ["all"]);
    // roomkit.voice.pipeline.PipelineDebugTaps.__init__(session_scoped) = True
    assert!(taps.session_scoped);
}

#[test]
fn voice_backchannel_defaults() {
    use roomkit::voice::{
        InterruptionConfig, InterruptionStrategy, PhraseBackchannelDetectorOptions,
        pipeline::{AudioPipelineConfig, ENGLISH_BACKCHANNELS, FRENCH_BACKCHANNELS},
    };
    // roomkit.VoiceChannel.__init__(interruption) = None
    assert!(
        roomkit::VoiceChannelOptions::default()
            .interruption
            .is_none()
    );
    let pipeline = AudioPipelineConfig::default();
    // roomkit.voice.AudioPipelineConfig.__init__(backchannel_detector) = None
    assert!(pipeline.backchannel_detector.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(interruption) = None
    assert!(pipeline.interruption.is_none());
    let policy = InterruptionConfig::default();
    // roomkit.voice.InterruptionConfig.__init__(strategy) = CONFIRMED
    assert_eq!(policy.strategy, InterruptionStrategy::Confirmed);
    // roomkit.voice.InterruptionConfig.__init__(min_speech_ms) = 300
    assert_eq!(policy.min_speech_ms, 300);
    // roomkit.voice.InterruptionConfig.__init__(allow_during_first_ms) = 0
    assert_eq!(policy.allow_during_first_ms, 0);
    // roomkit.voice.InterruptionConfig.__init__(transcript_wait_ms) = 1000
    assert_eq!(policy.transcript_wait_ms, 1000);
    // roomkit.voice.InterruptionConfig.__init__(echo_guard_ms) = 6000
    assert_eq!(policy.echo_guard_ms, 6000);
    // roomkit.voice.InterruptionConfig.__init__(flush_partial_tts) = True
    assert!(policy.flush_partial_tts);
    // roomkit.voice.InterruptionConfig.__init__(keep_partial_transcript) = True
    assert!(policy.keep_partial_transcript);
    // roomkit.voice.InterruptionConfig.__init__(backchannel_detector) = None
    assert!(policy.backchannel_detector.is_none());
    let opts = PhraseBackchannelDetectorOptions::default();
    // roomkit.voice.PhraseBackchannelDetector.__init__(phrases) = English and French vocabularies
    assert!(
        opts.phrases
            .iter()
            .map(String::as_str)
            .eq(ENGLISH_BACKCHANNELS
                .iter()
                .chain(FRENCH_BACKCHANNELS)
                .copied())
    );
    // roomkit.voice.PhraseBackchannelDetector.__init__(max_words) = 4
    assert_eq!(opts.max_words, 4);
    // roomkit.voice.PhraseBackchannelDetector.__init__(cut_without_words) = True
    assert!(opts.cut_without_words);
}

#[test]
fn voice_recording_defaults_match_the_pipeline_contract() {
    use roomkit::voice::pipeline::{
        AudioPipelineConfig, RecordingChannelMode, RecordingConfig, RecordingMode, RecordingTrigger,
    };
    let pipeline = AudioPipelineConfig::default();
    // roomkit.voice.AudioPipelineConfig.__init__(recorder) = None
    assert!(pipeline.recorder.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(recording_config) = None
    assert!(pipeline.recording_config.is_none());
    let config = RecordingConfig::default();
    assert_eq!(config.mode, RecordingMode::Both);
    for legacy in ["always", "Always", "SPEECH_ONLY"] {
        assert_eq!(
            serde_json::from_value::<RecordingMode>(legacy.into()).unwrap(),
            RecordingMode::Both
        );
    }
    assert_eq!(config.trigger, RecordingTrigger::Always);
    assert_eq!(config.channels, RecordingChannelMode::Mixed);
    assert_eq!(config.format, "wav");
    assert!(config.storage.is_empty() && config.metadata.is_empty());
    assert!(config.retention_days.is_none() && config.encryption.is_none());
    assert!(!config.storage_encrypted_at_rest);
}

#[test]
fn pipeline_resampler_defaults_match_python() {
    use roomkit::voice::pipeline::{
        AudioPipelineConfig, AudioPipelineContract, SincResamplerProviderOptions,
    };
    let config = AudioPipelineConfig::default();
    // roomkit.voice.AudioPipelineConfig.__init__(resampler) = None
    assert!(config.resampler.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(contract) = None
    assert!(config.contract.is_none());
    let contract = AudioPipelineContract::default();
    for format in [
        contract.input_format(),
        contract.output_format(),
        &contract.internal_format,
    ] {
        assert_eq!(
            (format.sample_rate, format.channels, format.sample_width),
            (16_000, 1, 2)
        );
        assert_eq!(format.codec, "pcm_s16le");
    }
    // roomkit.voice.pipeline.resampler.SincResamplerProvider.__init__(taps) = 16
    assert_eq!(SincResamplerProviderOptions::default().taps, 16);
}

#[test]
fn standalone_pipeline_transport_defaults_match_python() {
    let options = roomkit::voice::AudioPipelineOptions::default();
    // roomkit.voice.AudioPipeline.__init__(backend_capabilities) = <VoiceCapability.NONE: 0>
    assert_eq!(
        options.backend_capabilities,
        roomkit::voice::VoiceCapability::NONE
    );
    // roomkit.voice.AudioPipeline.__init__(backend_feeds_aec_reference) = False
    assert!(!options.backend_feeds_aec_reference);
}

#[test]
fn dtmf_defaults_match_python() {
    use roomkit::voice::{
        DtmfDetectedEvent, DtmfEvent, VoiceSession, VoiceSessionOptions,
        pipeline::AudioPipelineConfig, pipeline::DtmfRedaction,
    };
    let config = AudioPipelineConfig::default();
    // roomkit.voice.AudioPipelineConfig.__init__(dtmf) = None
    assert!(config.dtmf.is_none());
    // roomkit.voice.AudioPipelineConfig.__init__(dtmf_redaction) = None
    assert!(config.dtmf_redaction.is_none());
    let redaction = DtmfRedaction::default();
    // roomkit.voice.pipeline.DTMFRedaction.__init__(enabled) = True
    assert!(redaction.enabled);
    // roomkit.voice.pipeline.DTMFRedaction.__init__(keep_first) = 0
    assert_eq!(redaction.keep_first, 0);
    // roomkit.voice.pipeline.DTMFRedaction.__init__(keep_last) = 0
    assert_eq!(redaction.keep_last, 0);
    // roomkit.voice.pipeline.DTMFRedaction.__init__(mask_char) = '*'
    assert_eq!(redaction.mask_char, '*');
    let tone = DtmfEvent::new("#", 80.0);
    // roomkit.voice.DTMFEvent.__init__(confidence) = 1.0
    assert_eq!(tone.confidence.to_bits(), 1.0_f64.to_bits());
    let session = VoiceSession::new(
        "stream".into(),
        roomkit::model::RoomId::new("room").unwrap(),
        roomkit::model::ParticipantId::new("caller").unwrap(),
        roomkit::model::ChannelId::new("voice").unwrap(),
        VoiceSessionOptions::default(),
    );
    let event = DtmfDetectedEvent::new(Arc::new(session), tone.digit, tone.duration_ms);
    // roomkit.voice.DTMFDetectedEvent.__init__(confidence) = 1.0
    assert_eq!(event.confidence.to_bits(), 1.0_f64.to_bits());
    // roomkit.voice.DTMFDetectedEvent.__init__(redacted_digit) = ''
    assert_eq!(event.redacted_digit, "");
    // roomkit.voice.DTMFDetectedEvent.__init__(timestamp) = <factory>
    assert!(event.timestamp > roomkit::model::Timestamp::UNIX_EPOCH);
}

#[test]
fn audio_focus_defaults_as_python() {
    let options = roomkit::voice::AudioFocusOptions::default();
    // roomkit.voice.AudioFocus.__init__(config) = None
    assert_eq!(options.config, roomkit::voice::AudioFocusConfig::default());
    // roomkit.voice.AudioFocusConfig.__init__(level_db) = -15.0
    assert_eq!(options.config.level_db().to_bits(), (-15.0_f64).to_bits());
    // roomkit.voice.AudioFocusConfig.__init__(fade_ms) = 300
    assert_eq!(options.config.fade_ms(), 300);
    let mock = roomkit::voice::MockDuckingProviderOptions::default();
    // roomkit.voice.MockDuckingProvider.__init__(fail_lower) = False
    assert!(!mock.fail_lower);
    // roomkit.voice.MockDuckingProvider.__init__(fail_restore) = False
    assert!(!mock.fail_restore);
}

#[test]
fn synthesis_history_is_bounded_and_text_only_by_default() {
    let config = roomkit::TtsContextConfig::default();
    // roomkit.TTSContextConfig.__init__(enabled) = True
    assert!(config.enabled);
    // roomkit.TTSContextConfig.__init__(include_audio) = False
    assert!(!config.include_audio);
    // roomkit.TTSContextConfig.__init__(max_turns) = 20
    assert_eq!(config.max_turns, 20);
    // roomkit.TTSContextConfig.__init__(max_audio_seconds) = 120.0
    assert_eq!(config.max_audio_seconds.to_bits(), 120.0_f64.to_bits());
}

#[test]
fn playback_and_outgoing_tones() {
    // roomkit.VoiceChannel.play(text) = None
    assert!(roomkit::PlayOptions::default().text.is_none());
    // roomkit.VoiceChannel.send_dtmf(duration_ms) = 160
    assert_eq!(roomkit::SendDtmfOptions::default().duration_ms, 160);
    // roomkit.voice.VoiceBackend.send_dtmf(duration_ms) = 160
    assert_eq!(roomkit::voice::SendDtmfOptions::default().duration_ms, 160);
}

#[test]
fn classic_voice_join_defaults() {
    let options = roomkit::voice::JoinOptions::default();
    // roomkit.RoomKit.synthesize(voice) = None
    assert!(roomkit::SynthesizeOptions::default().voice.is_none());
    let legacy = roomkit::ConnectVoiceOptions::default();
    // roomkit.RoomKit.connect_voice(metadata) = None
    assert!(legacy.metadata.is_none());
    // roomkit.RoomKit.connect_voice(auto_greet) = False
    assert!(!legacy.auto_greet);
    // roomkit.RoomKit.join(connection) = None
    assert!(options.connection.is_none());
    // roomkit.RoomKit.join(session) = None
    assert!(options.session.is_none());
    // roomkit.RoomKit.join(participant_id) = None
    assert!(options.participant_id.is_none());
    // roomkit.RoomKit.join(metadata) = None
    assert!(options.metadata.is_none());
    // roomkit.RoomKit.join(backend) = None
    assert!(options.backend.is_none());
    // roomkit.RoomKit.join(organization_id) = None
    assert!(options.organization_id.is_none());
}

#[test]
fn room_recording_defaults_match_python() {
    // roomkit.RoomKit.add_room_recording_track(organization_id) = None
    assert!(
        roomkit::AddRoomRecordingTrackOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.RoomKit.room_recordings(organization_id) = None
    assert!(
        roomkit::RoomRecordingsOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.RoomKit.start_room_recording(organization_id) = None
    assert!(
        roomkit::StartRoomRecordingOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.RoomKit.stop_room_recording(organization_id) = None
    assert!(
        roomkit::StopRoomRecordingOptions::default()
            .organization_id
            .is_none()
    );
    // roomkit.recorder.RoomRecordingFeed.feed(timestamp_ms) = None
    assert!(
        roomkit::recorder::FeedOptions::default()
            .timestamp_ms
            .is_none()
    );
}

#[test]
fn custom_voice_defaults() {
    let made = roomkit::CustomVoice::new(roomkit::voice::VoiceInfo::new("demo"), false);
    // roomkit.CustomVoice.__init__(expires_at) = None
    assert!(made.expires_at.is_none());
    // roomkit.CustomVoice.__init__(sample) = None
    assert!(made.sample.is_none());

    let design = roomkit::DesignVoiceOptions::default();
    // roomkit.VoiceLibrary.design_voice(store) = True
    assert!(design.store);
    // roomkit.VoiceLibrary.design_voice(name) = None
    assert!(design.name.is_none());

    let replicate = roomkit::ReplicateVoiceOptions::default();
    // roomkit.VoiceLibrary.replicate_voice(store) = True
    assert!(replicate.store);
    // roomkit.VoiceLibrary.replicate_voice(name) = None
    assert!(replicate.name.is_none());
}

#[test]
fn conference_vision_defaults_match_python() {
    let options = roomkit::ConferenceChannelOptions::default();
    // roomkit.ConferenceChannel.__init__(vision) = None
    assert!(options.vision.is_none());
    // roomkit.ConferenceChannel.__init__(video_pipeline) = None
    assert!(options.video_pipeline.is_none());
    // roomkit.ConferenceChannel.__init__(vision_kinds) = None
    assert!(options.vision_kinds.is_none());
    // roomkit.ConferenceChannel.__init__(vision_interval_ms) = 2000
    assert_eq!(options.vision_interval_ms, 2_000.0);
    // roomkit.ConferenceChannel.__init__(max_concurrent_analyses) = 2
    assert_eq!(options.max_concurrent_analyses, 2);
}

#[test]
fn conference_defaults_match_python() {
    let options = roomkit::ConferenceChannelOptions::default();
    // roomkit.ConferenceChannel.plug_stt(pipeline) = None
    assert!(
        roomkit::conference::PlugSttOptions::default()
            .pipeline
            .is_none()
    );
    // roomkit.ConferenceChannel.__init__(realtime) = None
    assert!(options.realtime.is_none());
    // roomkit.ConferenceChannel.plug_realtime(pipeline) = None
    assert!(
        roomkit::conference::PlugRealtimeOptions::default()
            .pipeline
            .is_none()
    );
    // roomkit.ConferenceChannel.__init__(interruption) = None
    assert!(options.interruption.is_none());
    let policy = roomkit::ConferenceInterruptionConfig::default();
    // roomkit.ConferenceInterruptionConfig.__init__(strategy) = <InterruptionStrategy.IMMEDIATE: 'immediate'>
    assert_eq!(
        policy.strategy,
        roomkit::voice::InterruptionStrategy::Immediate
    );
    // roomkit.ConferenceInterruptionConfig.__init__(scope) = <ConferenceInterruptionScope.ANY: 'any'>
    assert_eq!(policy.scope, roomkit::ConferenceInterruptionScope::Any);
    // roomkit.ConferenceInterruptionConfig.__init__(allowlist) = <factory>
    assert_eq!(
        policy.allowlist,
        Vec::<roomkit::model::ParticipantId>::new()
    );
    // roomkit.ConferenceChannel.__init__(recording) = None
    assert!(options.recording.is_none());
    // roomkit.ConferenceChannel.__init__(recorder) = None
    assert!(options.recorder.is_none());
    // roomkit.ConferenceChannel.__init__(stt) = None
    assert!(options.stt.is_none());
    // roomkit.ConferenceChannel.__init__(tts) = None
    assert!(options.tts.is_none());
    // roomkit.ConferenceChannel.__init__(pipeline) = None
    assert!(options.pipeline.is_none());
    // roomkit.ConferenceChannel.__init__(speak_text_events) = False
    assert!(!options.speak_text_events);
    // roomkit.ConferenceChannel.__init__(max_queued_frames) = 100
    assert_eq!(options.max_queued_frames, 100);
    // roomkit.ConferenceChannel.__init__(identity_address_keys) = None
    assert!(options.identity_address_keys.is_none());
    // roomkit.ConferenceChannel.__init__(identity_trusts_unasserted_metadata) = False
    assert!(!options.identity_trusts_unasserted_metadata);
    // roomkit.ConferenceChannel.__init__(bot_identity) = 'roomkit'
    assert_eq!(options.bot_identity, "roomkit");
    // roomkit.ConferenceChannel.__init__(bot_grants) = None
    assert!(options.bot_grants.is_none());
    // roomkit.ConferenceChannel.__init__(default_grants) = None
    assert!(options.default_grants.is_none());
    // roomkit.ConferenceChannel.__init__(e2ee) = False
    assert!(!options.e2ee);
    // roomkit.ConferenceChannel.__init__(close_room_on_detach) = False
    assert!(!options.close_room_on_detach);
    // roomkit.ConferenceChannel.__init__(close_providers) = True
    assert!(options.close_providers);

    let request = roomkit::conference::MintAccessOptions::default();
    // roomkit.ConferenceChannel.mint_access(grants) = None
    assert!(request.grants.is_none());
    // roomkit.ConferenceChannel.mint_access(attributes) = None
    assert!(request.attributes.is_none());
    // roomkit.ConferenceChannel.mint_access(organization_id) = None
    assert!(request.organization_id.is_none());

    let bot = roomkit::conference::ForBotOptions::default();
    // roomkit.ConferenceGrants.for_bot(speaks) = False
    assert!(!bot.speaks);
    // roomkit.ConferenceGrants.for_bot(listens) = True
    assert!(bot.listens);

    let room = roomkit::conference::EnsureRoomOptions::default();
    // roomkit.ConferenceBackend.ensure_room(e2ee) = False
    assert!(!room.e2ee);
    // roomkit.ConferenceBackend.ensure_room(metadata) = None
    assert!(room.metadata.is_none());
    let access = roomkit::conference::BackendMintAccessOptions::default();
    // roomkit.ConferenceBackend.mint_access(attributes) = None
    assert!(access.attributes.is_none());
    // roomkit.ConferenceBackend.mint_access(display_name) = None
    assert!(access.display_name.is_none());
}
#[test]
fn conference_video_frame_defaults_match_python() {
    let frame = roomkit::video::VideoFrame::new(
        bytes::Bytes::new(),
        roomkit::video::VideoFrameOptions::default(),
    )
    .unwrap();
    // roomkit.video.VideoFrame.__init__(codec) = 'h264'
    assert_eq!(frame.codec, "h264");
    // roomkit.video.VideoFrame.__init__(width) = 640
    assert_eq!(frame.width, 640);
    // roomkit.video.VideoFrame.__init__(height) = 480
    assert_eq!(frame.height, 480);
    // roomkit.video.VideoFrame.__init__(timestamp_ms) = None
    assert!(frame.timestamp_ms.is_none());
    // roomkit.video.VideoFrame.__init__(keyframe) = False
    assert!(!frame.keyframe);
    // roomkit.video.VideoFrame.__init__(sequence) = 0
    assert_eq!(frame.sequence, 0);
    // roomkit.video.VideoFrame.__init__(metadata) = <factory>
    assert!(frame.metadata.is_empty());
    assert!(frame.is_encoded());
    assert!(!frame.is_raw());
}
#[test]
fn conference_recording_defaults_match_python() {
    let event = roomkit::ConferenceRecordingStarted::new(
        roomkit::model::RoomId::new("r").unwrap(),
        "mic".into(),
        roomkit::model::ParticipantId::new("alice").unwrap(),
        "rec".into(),
        "audio".into(),
        Some(16000),
    );
    // roomkit.ConferenceRecordingStarted.__init__(channels) = None
    assert!(event.channels.is_none());
    // roomkit.ConferenceRecordingStarted.__init__(codec) = ''
    assert_eq!(event.codec, "");
    let options = roomkit::ConferenceRecordingConfig::default();
    // roomkit.ConferenceRecordingConfig.__init__(storage) = 'local'
    assert_eq!(options.storage, "local");
    // roomkit.ConferenceRecordingConfig.__init__(format) = 'wav'
    assert_eq!(options.format, "wav");
    // roomkit.ConferenceRecordingConfig.__init__(metadata) = <factory>
    assert!(options.metadata.is_empty());
    // roomkit.ConferenceRecordingConfig.__init__(encryption) = None
    assert!(options.encryption.is_none());
    // roomkit.ConferenceRecordingConfig.__init__(storage_encrypted_at_rest) = False
    assert!(!options.storage_encrypted_at_rest);
}

#[test]
fn standalone_video_defaults() {
    let channel = roomkit::VideoChannelOptions::default();
    // roomkit.VideoChannel.__init__(bridge) = None
    assert!(channel.bridge.is_none());
    // roomkit.VideoChannel.__init__(pipeline) = None
    assert!(channel.pipeline.is_none());
    // roomkit.VideoChannel.__init__(recording) = None
    assert!(channel.recording.is_none());
    // roomkit.VideoChannel.__init__(vision) = None
    assert!(channel.vision.is_none());
    // roomkit.VideoChannel.__init__(vision_interval_ms) = 2000
    assert_eq!(channel.vision_interval_ms, 2000);
    let sampling = roomkit::video::VisionAnalyzeStreamOptions::default();
    // roomkit.video.VisionProvider.analyze_stream(assumed_fps) = 30.0
    assert_eq!(sampling.assumed_fps.to_bits(), 30_f64.to_bits());
    // roomkit.video.VisionProvider.analyze_stream(interval_ms) = 2000
    assert_eq!(sampling.interval_ms, 2000);
    let options = roomkit::video::VideoJoinOptions::default();
    assert!(options.session.is_none());
    assert!(options.participant_id.is_none());
    assert!(options.metadata.is_none());
    assert!(options.organization_id.is_none());
}

#[test]
fn audio_video_defaults() {
    let options = roomkit::AudioVideoChannelOptions::default();
    // roomkit.AudioVideoChannel.__init__(avatar) = None
    assert!(options.avatar.is_none());
    // roomkit.AudioVideoChannel.__init__(avatar_encoder) = None
    assert!(options.avatar_encoder.is_none());
    // roomkit.AudioVideoChannel.__init__(video_bridge) = None
    assert!(options.video_bridge.is_none());
    // roomkit.AudioVideoChannel.__init__(video_pipeline) = None
    assert!(options.video_pipeline.is_none());
    // roomkit.AudioVideoChannel.__init__(vision) = None
    assert!(options.vision.is_none());
    // roomkit.AudioVideoChannel.__init__(vision_interval_ms) = 2000
    assert_eq!(options.vision_interval_ms, 2000);
    let wait = roomkit::WaitPlaybackDoneOptions::default();
    // roomkit.AudioVideoChannel.wait_playback_done(timeout) = 15.0
    assert_eq!(wait.timeout, Duration::from_secs(15));
    // roomkit.AudioVideoChannel.hang_up(within) = 5.0
    assert_eq!(
        roomkit::HangUpOptions::default().within,
        Duration::from_secs(5)
    );
    // roomkit.AudioVideoChannel.interrupt(reason) = 'explicit'
    assert_eq!(roomkit::InterruptOptions::default().reason, "explicit");
    // roomkit.AudioVideoChannel.interrupt_all(reason) = 'task_delivery'
    assert_eq!(
        roomkit::InterruptAllOptions::default().reason,
        "task_delivery"
    );
    // roomkit.AudioVideoChannel.flush_stt(route) = False
    assert!(!roomkit::FlushSttOptions::default().route);
    // roomkit.AudioVideoChannel.play(text) = None
    assert!(roomkit::PlayOptions::default().text.is_none());
    // roomkit.AudioVideoChannel.send_dtmf(duration_ms) = 160
    assert_eq!(roomkit::SendDtmfOptions::default().duration_ms, 160);
}

#[test]
fn avatar_and_realtime_vision_defaults() {
    use roomkit::video::{AvatarStartOptions, FeedAudioOptions, SetupRealtimeVisionOptions};
    let start = AvatarStartOptions::default();
    // roomkit.video.AvatarProvider.start(width) = 512
    assert_eq!(start.width, 512);
    // roomkit.video.AvatarProvider.start(height) = 512
    assert_eq!(start.height, 512);
    // roomkit.video.AvatarProvider.feed_audio(sample_rate) = 16000
    assert_eq!(FeedAudioOptions::default().sample_rate, 16000);
    // roomkit.video.setup_realtime_vision(context_prefix) = 'You can see the screen. Current view:'
    assert_eq!(
        SetupRealtimeVisionOptions::default().context_prefix,
        "You can see the screen. Current view:"
    );
}

#[test]
fn mock_avatar_defaults() {
    let options = roomkit::video::MockAvatarProviderOptions::default();
    // roomkit.video.MockAvatarProvider.__init__(fps) = 30
    assert_eq!(options.fps, 30);
    // roomkit.video.MockAvatarProvider.__init__(color) = (0, 200, 0)
    assert_eq!(options.color, (0, 200, 0));
    // roomkit.video.MockAvatarProvider.__init__(idle_color) = (128, 128, 128)
    assert_eq!(options.idle_color, Some((128, 128, 128)));
}

#[test]
fn session_metadata_is_optional() {
    // roomkit.voice.parse_voice_session(metadata) = None
    assert!(
        roomkit::voice::ParseVoiceSessionOptions::default()
            .metadata
            .is_none()
    );
    // roomkit.InboundMessage.__init__(session) = None
    let message = roomkit::model::InboundMessage::new(
        roomkit::model::ChannelId::host(),
        "alice",
        roomkit::model::TextContent::new("hi"),
    );
    assert!(message.session.is_none());
}

#[test]
fn protocol_trace_defaults() {
    use roomkit::model::{ChannelId, EventDirection, ProtocolTrace};
    let trace = ProtocolTrace::new(ChannelId::host(), EventDirection::Outbound, "ws", "text");
    // roomkit.models.ProtocolTrace.__init__(raw) = None
    assert!(trace.raw.is_none());
    // roomkit.models.ProtocolTrace.__init__(metadata) = <factory>
    assert!(trace.metadata.is_empty());
    // roomkit.models.ProtocolTrace.__init__(timestamp) = <factory>
    assert!(trace.timestamp.as_unix_millis() > 0);
    // roomkit.models.ProtocolTrace.__init__(session_id) = None
    assert!(trace.session_id.is_none());
    // roomkit.models.ProtocolTrace.__init__(room_id) = None
    assert!(trace.room_id.is_none());
}

#[test]
fn trace_observers_start_unfiltered() {
    // roomkit.Channel.on_trace(protocols) = None
    assert!(roomkit::OnTraceOptions::default().protocols.is_none());
}

#[test]
fn websocket_defaults() {
    let defaults = roomkit::WebSocketChannelOptions::default();
    // roomkit.WebSocketChannel.__init__(send_timeout) = 5.0
    assert_eq!(defaults.send_timeout, Duration::from_secs(5));
    let defaults = roomkit::ConnectWebsocketOptions::default();
    // roomkit.RoomKit.connect_websocket(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.RoomKit.connect_websocket(stream_send_fn) = None
    assert!(defaults.stream_send_fn.is_none());
    let defaults = roomkit::DisconnectWebsocketOptions::default();
    // roomkit.RoomKit.disconnect_websocket(organization_id) = None
    assert!(defaults.organization_id.is_none());
    let defaults = roomkit::SubscribeWebsocketOptions::default();
    // roomkit.RoomKit.subscribe_websocket(organization_id) = None
    assert!(defaults.organization_id.is_none());
    let defaults = roomkit::UnsubscribeWebsocketOptions::default();
    // roomkit.RoomKit.unsubscribe_websocket(organization_id) = None
    assert!(defaults.organization_id.is_none());
    let defaults = roomkit::RegisterConnectionOptions::default();
    // roomkit.WebSocketChannel.register_connection(organization_id) = None
    assert!(defaults.organization_id.is_none());
    // roomkit.WebSocketChannel.register_connection(stream_send_fn) = None
    assert!(defaults.stream_send_fn.is_none());
    let defaults = roomkit::UnregisterConnectionOptions::default();
    // roomkit.WebSocketChannel.unregister_connection(organization_id) = None
    assert!(defaults.organization_id.is_none());
    let defaults = roomkit::SubscribeOptions::default();
    // roomkit.WebSocketChannel.subscribe(organization_id) = None
    assert!(defaults.organization_id.is_none());
    let defaults = roomkit::UnsubscribeOptions::default();
    // roomkit.WebSocketChannel.unsubscribe(organization_id) = None
    assert!(defaults.organization_id.is_none());
}

#[test]
fn local_playback_defaults() {
    let playback = roomkit::voice::pipeline::PlaybackDenoiserProviderOptions::default();
    // roomkit.voice.PlaybackDenoiserProvider.__init__(gain_db) = 12.0
    assert_eq!(playback.gain_db.to_bits(), 12.0_f64.to_bits());
    let detection = roomkit::voice::pipeline::DenoisedVadProviderOptions::default();
    // roomkit.voice.DenoisedVADProvider.__init__(delay_ms) = 0
    assert_eq!(detection.delay_ms, 0);
}

#[test]
fn subtitle_defaults() {
    let options = roomkit::video::SubtitleManagerOptions::default();
    // roomkit.video.pipeline.overlay.SubtitleManager.__init__(position) = <OverlayPosition.BOTTOM_CENTER: 'bottom-center'>
    assert_eq!(
        options.position,
        roomkit::video::OverlayPosition::BottomCenter
    );
    // roomkit.video.pipeline.overlay.SubtitleManager.__init__(translate_fn) = None
    assert!(options.translate_fn.is_none());
    // roomkit.video.pipeline.overlay.SubtitleManager.__init__(max_lines) = 2
    assert_eq!(options.max_lines, 2);
    // roomkit.video.pipeline.overlay.SubtitleManager.__init__(style) = None
    assert!(options.style.is_none());
    // roomkit.video.pipeline.overlay.SubtitleManager.__init__(room_id) = None
    assert!(options.room_id.is_none());
}

#[test]
fn mock_video_defaults() {
    // roomkit.video.MockVideoBackend.__init__(capabilities) = <VideoCapability.NONE: 0>
    assert_eq!(
        roomkit::video::MockVideoBackendOptions::default().capabilities,
        roomkit::video::VideoCapability::NONE
    );
    // roomkit.video.pipeline.overlay.MockOverlayRenderer.__init__(overlay_type) = 'text'
    assert_eq!(
        roomkit::video::MockOverlayRendererOptions::default().overlay_type,
        "text"
    );
    // roomkit.video.MockVideoCall.__init__(args) = <factory>
    assert!(
        roomkit::video::MockVideoCall::new("close".into())
            .args
            .is_empty()
    );
}

#[test]
fn mock_conference_defaults() {
    use roomkit::conference::*;
    // roomkit.MockConferenceBackend.__init__(capabilities) = <ConferenceCapability.NONE: 0>
    assert_eq!(
        MockConferenceBackendOptions::default().capabilities,
        ConferenceCapability::NONE
    );
    let frame = FrameForOptions::default();
    // roomkit.MockConferenceBackend.frame_for(amplitude) = 0.25
    assert!((frame.amplitude - 0.25).abs() < f64::EPSILON);
    // roomkit.MockConferenceBackend.frame_for(ms) = 20
    assert_eq!(frame.ms, 20);
    let joined = SimulateParticipantJoinedOptions::default();
    // roomkit.MockConferenceBackend.simulate_participant_joined(asserts_provenance) = True
    assert!(joined.asserts_provenance);
    // roomkit.MockConferenceBackend.simulate_participant_joined(client_metadata) = None
    assert!(joined.client_metadata.is_none());
    // roomkit.MockConferenceBackend.simulate_participant_joined(display_name) = None
    assert!(joined.display_name.is_none());
    // roomkit.MockConferenceBackend.simulate_participant_joined(metadata) = None
    assert!(joined.metadata.is_none());
    let track = SimulateTrackPublishedOptions::default();
    // roomkit.MockConferenceBackend.simulate_track_published(audio_format) = None
    assert!(track.audio_format.is_none());
    // roomkit.MockConferenceBackend.simulate_track_published(kind) = <TrackKind.AUDIO: 'audio'>
    assert_eq!(track.kind, TrackKind::Audio);
    // roomkit.MockConferenceBackend.simulate_track_published(track_id) = None
    assert!(track.track_id.is_none());
    // roomkit.MockConferenceBackend.simulate_bot_disconnected(reason) = 'connection lost'
    assert_eq!(
        SimulateBotDisconnectedOptions::default().reason,
        "connection lost"
    );
    // roomkit.MockConferenceBackend.fail(error) = None
    assert!(FailOptions::default().error.is_none());
    // roomkit.MockConferenceBackend.fail(times) = None
    assert!(FailOptions::default().times.is_none());
    // roomkit.MockFaults.fail(error) = None
    assert!(FailOptions::default().error.is_none());
    // roomkit.MockFaults.fail(times) = None
    assert!(FailOptions::default().times.is_none());
    // roomkit.MockFaults.clear(operation) = None
    assert!(ClearOptions::default().operation.is_none());
    // roomkit.conference.MockConferenceCall.__init__(args) = <factory>
    assert!(MockConferenceCall::new("close".into()).args.is_empty());
}
