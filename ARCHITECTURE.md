# Architecture

RoomKit separates conversation decisions from the I/O that carries them out.
Applications compose the runtime with channels, providers and stores; external
services are explicit dependencies owned by the host.

## Core and runtime

`roomkit-core` contains the models, validation rules and operation state machines.
Operations perform no I/O: no clock reads, sockets, files, threads or locks. They
receive their environment and describe effects for a driver to execute.
The dependency allowlist is enforced by `scripts/check-core-deps.sh`.

The optional `system-environment` feature supplies model convenience constructors
with system timestamps and random identifiers. It is off by default in the core
and enabled by the runtime; operations still use their supplied environment.

`roomkit` drives those operations on Tokio, manages rooms and registered channels,
and supplies hooks, permissions, routing, lifecycle and orchestration. Its store
and channel traits are the application's integration boundaries. The core's
effect protocol is an implementation interface, not a replacement for this API.

## Adapters

`roomkit-ai` implements the provider-independent AI channel and tool loop.
The model providers implement its provider contract outside this repository, in
[roomkit-providers](https://github.com/roomkit-live/roomkit-providers), which
depends on these crates. `roomkit-mcp` exposes MCP tools and
`roomkit-acp` connects external agents. SQLite and PostgreSQL adapters implement
the storage boundaries.

Hosts supply credentials and decide which providers, tools, transports and stores
to expose. The framework does not read an application's secret files implicitly.
Closing the kit and adapters is part of the host's resource lifecycle.

## Cascaded voice

The voice channel owns session lifetimes and chooses a transport for each
participant. The audio bridge excludes the source from each mix and uses the
listener's output rate. STT, TTS, transport and mixer implementations live
behind traits.

| Python call | Rust equivalent |
| --- | --- |
| `bind_session(..., backend=...)` | `bind_session_with_backend` selects a transport explicitly. The three-argument `bind_session` keeps its original signature. |
| Optional transport callbacks | `VoiceBackend::start_listening` and `on_dtmf_received` have defaults so transports can opt in without dynamic lookup. |

Room-wide recording (§12.11) has its own consent and lifetime. Supply
`RoomRecorderBinding` values to `create_room` or `start_room_recording`.
After the start hooks return, new recorders receive declarations for open
tracks and then live media. A refused group is discarded together. Closing
a track flushes it once. Stopping a recording returns its results, and
closing the room or the kit also finalizes the remaining handles.

Each handle has a dedicated worker. Live audio enters a bounded queue
of 256 operations without waiting for the codec or storage. Each declared
track reserves its own removal outside that limit. A full queue
drops the incoming block with a warning. A synchronous feed waits for
its write result. Each wait has a one-second limit. If finalization times
out, the kit reports the loss of confirmation and omits that result.
A provider still in use is released only after its last worker exits.

Classic voice sessions that join a recording room publish one mono 16 kHz
track each. Set `VoiceChannelOptions.recording` to
`Some(ChannelRecordingConfig::default())` to opt out. Playback mixes into
the participant's microphone clock, with a separate queue per recorder.
Realtime voice opts in with `audio: true` and sends both directions at
the configured output rate. Other publishers can use
`add_room_recording_track` directly. The application implements
`MediaRecorder` and owns storage and protection (§17.6). Session recording
and diagnostic WAV taps have separate lifetimes.

## Realtime voice

`roomkit::voice` defines the shared session, PCM formats and transport interface.
`roomkit-realtime` implements `RealtimeVoiceChannel` as a registered channel.
One session owns the lifetime of a provider connection and a transport connection.
A scoped start checks the room before opening either connection. Ending or
cancelling a start releases both. The channel closes its transport when
`owns_transport` is set. The runtime delivers session notifications and provider
errors through the kit's existing event and hook mechanisms. Audio stays between
the provider and the transport, outside the core's operation driver.

`RealtimeAudioVideoChannel` uses the same voice session and options. A provider
opts into `RealtimeAudioVideoProvider` and sends frames with the original
session. The channel routes those frames through the video pipeline and
retires the track before disconnecting the provider. `setup_realtime_vision`
sends changed descriptions as silent context to live sessions of one room.

A classic call keeps its original `VoiceSession` when `RoomKit::join` moves it
between rooms. The public `room_id` and `channel_id` describe the transport at
connection time. Routing, recording, replies and hangup use the admitted binding.
An incoming call answered on another channel can join an `AudioVideoChannel`
only when its video transport confirms the same session by reference.

On a combined `AudioVideoChannel`, avatar generation runs outside audio
delivery. Each negotiated video track has its own clock. A synchronous
avatar returns the frames for each call directly. Since an asynchronous
callback carries no session, its provider instance belongs to the first
video call even after hangup. Use a fresh instance for another call.

An optional `RealtimeVoiceChannelOptions::pipeline` shares one audio engine
across the channel, with separate capture, playback and recorder state per
session. A transport can subscribe to an `AudioCaptureSource` at a mark
(§12.12). Replay and live frames enter the same ordered worker path.
The channel converts the processed frame from its working rate to the model
rate. With a local VAD, a turn-based model receives activity boundaries and
relinquishes server VAD. A full-duplex model retains control of interruption
and endpointing. Its local VAD only reports speech to observers (§12.4.1).

Each session holds up to 1 MiB of microphone input during the handshake. It
drains the frames in order before the session-start hook. Deferred connections
also retain provider callbacks until the client is ready. A full-duplex model
can send continuous silence before the transport connects. The channel skips
only this leading silence and preserves all frames once the transport is
ready or the first audible provider frame arrives. Each direction owns
its streaming sinc filter. Rate conversion runs on the blocking pool. Outbound
PCM and response-end markers share a queue so a slow transport finishes the
audio before acknowledging its end. A room's idle wait observes playback and
speech independently for each selected session.

Transcriptions use the kit's typed hooks and final words enter the ordinary
room event pipeline. Input and output levels use the kit's monotonic clock with
a separate 100 ms interval for each direction and session. Each usage report
replaces the session snapshot before invoking the provider's subscribers.

## Speaking and thinking

AI channels and agents can ask a `SpeakPolicy` before ingesting an ordinary
message. A silent decision still feeds memory and can schedule a `Thinker` for
that room. The worker retains its previous thought, coalesces waiting inputs to
the latest one, and reports completions through the turn's tracked hooks. A
thought completed within `think_wait` can ask the policy again; a later thought
does not start a response by itself. Instructions and discussion strategy turns
keep their existing admission path. Closing the channel cancels its room workers;
the host continues to own the supplied policy, thinker and provider.

Classifier mappings and mock inputs use local shared handles to preserve Python's
observable order and aliases. `AiGenerationEvent::ai_context` is a
`SharedAiContext`: hooks use `snapshot()` to read a value and `update()` to edit the
context retained by a thinker. Provider requests still receive an owned snapshot.

## External tool handlers

`AiChannelOptions::external_tool_handler` and
`AcpChannelOptions::external_tool_handler` accept an `Arc<dyn ExternalToolHandler>`.
`PolicyExternalToolHandler` checks the tool policy before the registered
`BEFORE_TOOL_USE` hooks. Applications can implement a handler to wait for approval
and delegate reporting through its embedded `ExternalToolHandlerState`.
AI routes undeclared provider calls to this handler and keeps local or withdrawn
tools on its own execution path. A call already served by the provider keeps its
original outcome. Pending calls can be denied, rewritten, or given a replacement
result; reports retain the full result before the model's result is bounded.
Cancellation reports each occurrence once, preserving an already known outcome.
Kit-owned recovery is tracked observer work; standalone recovery is joined by the
channel's existing close grace and does not become an addressable AI turn.
AI neither starts nor stops the handler's service.

For ACP, the service starts after the connection handshake and stops once after
transport closure. A reconnect retains the running service.

ACP only accepts approval or refusal: replacement arguments or a replacement
result are refused because the protocol cannot apply them. A result the agent
produces despite refusal remains observable as `refused_but_ran`. Reports preserve
their turn's context and reach observers once even when the handler raises after
delegation. The runtime supplies the hook bridge; it does not depend on the AI or
ACP crates.

## Host sandbox executors

`AiChannelOptions::sandbox` accepts a shared `SandboxExecutor`. The host chooses
its execution environment; RoomKit provides no process runner and promises no
isolation. The channel re-reads the declared catalogue each turn and at call
boundaries.
A removed command can reach the host handler; a catalogue failure at a call
gate ends the turn and cuts its pending sibling calls. Exact prefixed names
retain ordinary policy, schema checks and Tool Search. Active served skills
require their host's execution approval before a
sandbox command runs. Only `sandbox_bash` carries its own default bound; an
explicit timeout for that name still wins. Channel close ends running calls
before closing the sandbox, including one with an empty catalogue. Providers
and routers remain owned by their callers.

Standalone audio capture accepts a borrowed `VoiceSession` for synchronous use.
For worker capture, `process_inbound_from_worker` accepts an `Arc<VoiceSession>` so
deferred listeners can access the same session. DSP workers enqueue notifications
in stream order on the activation runtime (or the pipeline's construction runtime).
The borrowed entry points remain synchronous on any caller. The explicit worker
entry point distinguishes blocking work from an async task on the same Tokio
runtime. Without a home runtime it also delivers callbacks on the caller.

## Contracts and verification

The [RoomKit specification](https://github.com/roomkit-live/roomkit-specs) defines
shared behavior. The Python implementation is the API reference; names and
language-specific forms are tracked in [api/PYTHON_API.md](api/PYTHON_API.md) and
`api/mapping.toml`, against a pinned Python API snapshot.

Tests exercise deterministic operation traces, runtime integration and shared
conformance scenarios. Native Rust API documentation and examples show the
current supported interfaces. See [CONTRIBUTING.md](CONTRIBUTING.md) for the
required gates. Internal planning documents are not required to build or test
a public checkout.
