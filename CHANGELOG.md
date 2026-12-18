# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the project
follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added

- Add ordered video overlays and live subtitles with optional room selection. Renderers plug into the RGB24 video filter.

- `PlaybackDenoiserProvider` suppresses stereo playback in local microphone audio. `DenoisedVadProvider` can run detection on a copy while keeping the recognition audio aligned.
- `TtsProvider` can opt into streaming dialogue from complete scripts and incoming lines. The sentence adapter forwards both methods. `check_dialogue` and `dialogue_transcript` share validation and transcript formatting with providers.

- `RealtimeVoiceChannelOptions` accepts `tool_concurrency` and `tool_invalidation` for local session calls. Voice and AI share exclusive groups. Delegated agents inherit the session's scheduling defaults and invalidation rules and keep the tool's `changes_state` flag.
- `AiChannelOptions::tool_invalidation` maps each local writer to the reads it invalidates on success. Subsequent requests in the same turn see a stale notice, while hooks and stored events keep the real results.
- `AiChannelOptions::early_tools` lets selected read-only tools run during structured generation. It defaults to an empty set. Tool declarations in binding metadata now retain `changes_state`.
- `AiChannelOptions::tool_concurrency` schedules local tools by name. Independent calls run in parallel by default. `ToolConcurrency::Sequential` separates calls within a round, and clones of `ToolConcurrency::exclusive()` serialize access to a resource across rooms.
- Video filters can call `FilterContext::report_objects` to report the strongest box for each newly visible object category per session.

- Voice channels select synthesis with `tts_mode` (auto, native, adapted or batch). Providers can opt into sentence synthesis with `supports_sentence_synthesis`. Opted-in clip providers can return inline mono PCM16 WAV.
- Voice channels select recognition with `stt_mode` (auto, batch, native or adapted). Auto keeps native streams and enables local VAD previews only for batch providers declaring `supports_batch_previews`.

- `StreamingSttAdapter` gives batch speech recognizers live previews from growing audio prefixes or a second streaming recognizer. A full pass at the end of each utterance supplies the final transcript.
- Read interactive lines and render streamed replies and tool activity through the classic CLI channel (RMK-2240).
- Build WhatsApp Business and Personal channels over a shared provider contract and inspect sends with the public mock (RMK-2240).
- Register WebSocket connections, scope subscriptions by organization and deliver streamed replies and cuts (RMK-2020).
- Observe protocol traffic on a channel or through room hooks, including traces received before attachment (RMK-2020).
- Pick discussion participants in one classifier call with `ClassifierDispatchPolicy` (§19.7.5).
- Score replies on the executor and record their observations with the room owner (RMK-2020).
- Connect an inbound session to its channel after admission, including deferred admission (RMK-2020).
- Let standalone turn executors supply their own attachment reader and media resolver (RMK-2020).

- Use provider video in realtime calls, inject vision silently and send encoded
  avatar frames on combined calls. Async avatars stay with one call (RMK-2675).
- Expose the two planned video track hook names for Python parity. Neither
  SDK emits them yet (§9.2, RMK-2675).

- Give agents the latest view of their room as a fenced turn note. Session
  auditors can also record accepted video descriptions (RMK-2674).
- Join a voice call with optional video through `AudioVideoChannel`. The two
  tracks share one call and one hangup (RMK-2673).
- Use `JoinOptions::default()` for voice and `VideoJoinOptions::default()` for
  video. A bare `Default::default()` in `kit.join` is ambiguous.
- Join standalone video sessions with a custom backend. Process, capture, relay
  and analyze frames with per-session context and typed hooks (RMK-2671).
- Plug a shared realtime speech model into a live conference. Mix microphone
  audio for one session per room, publish its replies on the bot track and
  run tools under the channel policy.
- Record subscribed conference tracks and bot audio separately. Drain pending
  writes on departure and report incomplete recordings.
- Let a conference bot subscribe to audio tracks, transcribe each participant,
  speak and accept interruptions. Inspect grants and unfinished departures.
- Exchange typed audio and video frames with a conference backend.
- Resolve conference arrivals from caller addresses asserted by the backend.
  Trust client-supplied addresses only when explicitly configured.
- Admit participants to a human-only conference through an external
  `ConferenceBackend` and observe arrivals and departures on the room roster.

- Manage custom voices through `VoiceLibrary` with separate sample and consent recordings.
- Discover realtime models and voices, open audio input before a greeting,
  and let realtime providers accept protocol events.
- Join and leave realtime calls through `RoomKit` with a ready or deferred
  transport. The legacy voice connection helpers delegate to the same API.
- Configure STT, TTS and a voice backend on `RoomKit`, transcribe a file or
  synthesize a complete audio file without opening a session.
- Realtime voice sessions accept an audio pipeline for marked replay, live
  processing, local speech boundaries, speaker changes and recording. Full-duplex
  models keep their own turn control (RFC §12.4, §12.12).

- Record a room through application-supplied media recorders. Voice sessions publish participant tracks after the recording start hooks return (RFC §12.11).

- A voice channel can bridge sessions from several transports, forward or mix audio in 20 ms windows, and apply per-listener output processing. Use `bind_session_with_backend` to select the transport explicitly.
- Cascaded speech now supports language locking, a sentence budget, session timeouts, audio levels, voice selection per agent and a spoken farewell before the next agent introduces itself. Speaking policies receive the latest interrupted answer.

- Audio pipelines report speech segments, stage timings and per-stream counters to the configured telemetry provider. Resetting or closing a pipeline ends unfinished speech segments as `cancelled` without reporting partial measurements. Voice channels can limit concurrent inbound processing with `inbound_dsp_threads`.
- A voice channel can send DTMF digits and play mono PCM16 WAV audio. Pass a path, `Bytes`, `Vec<u8>` or `WavSource` directly to `VoiceChannel::play`. Session start and speaker changes are observable through the room hooks.
- Cascaded voice sessions measure sustained speech from captured samples and suppress playback echo for the configured amount of rendered audio. The interruption policy controls whether a cut flushes queued audio and whether the timeline records the partial transcript. A streaming reply passes through the configured sentence hooks once before distribution. Synthesizers without streaming input receive the complete reply.
- Context-aware synthesizers can receive recent turns and playback timing. Audio retention requires explicit opt-in and is bounded per session.

- A local voice session lowers the other applications while it lasts, as in Python (RFC §12.13). `AudioFocus::new(provider, AudioFocusOptions::default())` lowers them through a `DuckingProvider` while one holder at least holds it (`request`, `abandon`, `holders`, `lowered`, `error`, `close`), one provider call at a time; a provider's failure fails no holder, and a request dropped before it returned leaves no hold. `AudioFocusConfig::new` refuses a level outside -60 to 0 dB or a fade above 5000 ms (`RoomKitError::Value`). `MockDuckingProvider::new(MockDuckingProviderOptions)` records its calls and fails where it is told to.

- A source decides its reports outside the futures crate's macros, so roomkit builds in a host that does not enable them.

- Attach asynchronous event sources to the inbound pipeline or route their observations as reports to selected room agents (RFC §6.5).

- Voice transports can report speech through `VoiceBackend::on_barge_in`. An immediate interruption targets the active utterance once it reaches the configured played duration. The legacy threshold defaults to 200 ms (RFC §12.6, Appendix A.10).

- A provider states the most tools it accepts in one request, and an AI channel holds to it, as in Python (RFC §6.4, §6.7). `AiProvider::max_tools` (`DynAiProvider::dyn_max_tools`) is `None` by default: no maximum known, none enforced. A turn whose tools pass the maximum of the provider it starts on (those its tool policy admits, a skill-gated one included, and `read_stored_result`) runs under Tool Search whatever `tool_search` says, with a warning when nothing else turned it on; a channel whose `tool_search` is `Some(false)` serves `find_tools` and `list_tools` for that turn, and a tool of the turn under one of their names fails it before any request. A request that would declare more tools than its provider's maximum, on the turn's provider or one its router hands the generation to, is never sent: the generation fails with a `ProviderError` (`before_request`, not retryable) naming the provider, the maximum and the count.

- When caller speech interrupts a bound voice channel’s `say()`, the room observes `OnBargeIn` and `OnTtsCancelled` and keeps the direct utterance’s text and played position in its internal timeline.

- Configure a voice channel with `batch_mode: true` to transcribe processed microphone audio on demand. `flush_stt` returns the result and optionally routes it to the room. `stt_buffer_size` and `clear_stt_buffer` inspect or discard each session’s pending audio.

- The application reports events that happened outside the conversation, as in Python (RFC §10.1.2, §22.1). An `InboundMessage` or a delivery carrying an `EventReport` (its source, its kind and its priority) is committed as a `report` event: stored, shown to the room, and read by the agents it addresses, whose speak policy judges it and who may answer with nothing, which is not tried again. The model reads it marked as text from outside, its words in a `<reported_event>` block, never as the application's direction. `silent` shows it to the room's transports alone; a hook may make a report silent, never the reverse. A report that is not silent and addresses no agent is refused (`report_unaddressed`); a hook or a channel never issues one, and `send_event` refuses one. A voice transport never speaks a report. A delivery into a realtime session records the report in the room, then injects it with the new `EVENT_INTENT`, which each provider places through `RealtimeVoiceProvider::event_role` (`placed_intent`); a silent one is recorded and not injected. `current_tool_report` lets a gate tell a turn an event opened from one a person did. `Queued` never batches two reports.

- A realtime model that reads images reads the screenshot a tool returns, as in Python (RFC §12.4, §21.5). A provider declares `RealtimeVoiceProvider::supports_tool_result_images` and receives a result of text and images through `submit_tool_parts`. The text is bounded by `tool_result_max_length` and the images are kept. `ON_TOOL_CALL` hooks read the same parts. By default a provider receives the text, each image an `[image]` mark, through `submit_tool_result`. `MockRealtimeProviderOptions::tool_result_images` and `MockRealtimeProvider::tool_parts` let a test check it. `ToolResult::image_parts`, `ToolResult::into_value` and `texts::bounded_parts` are public in `roomkit-ai`.

- Voice playback can capture WAVs before and after postprocessing at the source rate, including on bound channels.

- A local VAD can record each completed speech segment to its own numbered WAV through the `post_vad_speech` debug tap.

- Voice channels can record the microphone before transport echo cancellation and its matching playback reference through `VoiceBackend::on_aec_tap`.

- `AudioPipeline::reset` releases live stream state, returns finalized recordings through the stop callback and keeps providers available for reuse.

- Standalone audio pipelines can observe a session's recording handle at start and its final artifacts at stop. Capture waits for successful start callbacks.

- Standalone audio pipelines notify listeners when a session first identifies a speaker or switches to another speaker.

- Standalone audio pipelines can observe session VAD events, speech frames and accumulated speech audio.

- `AudioCaptureSource::backlog_seconds`, `WakeWord::new` and `WakeWordDetection::new`, as in Python.

- A realtime voice channel ends a session nobody uses any more with
  `RealtimeVoiceChannelOptions::session_ending` (RFC §12.2): after a silence,
  after speech the assistant does not answer, or at a longest duration. Silence
  is not counted while the assistant speaks or works. `hang_up`, for a hang-up
  tool, ends a session once the model has said goodbye. `VoiceSession::end_reason`
  and the `reason` of `voice_session_ended` tell why. Example:
  `voice_session_ending`.

- Voice pipelines reset frame stages before first use and track each playback source for global and per-stream echo cancellers.

- Standalone voice transports can submit microphone and echo-reference frames to session WAVs with `AudioPipeline::debug_tap`.

- Standalone voice pipelines can deliver each processed session frame to registered listeners, including silence.

- Voice pipelines can detect in-band DTMF before echo cancellation and mask keypad digits in frame metadata. The session hook receives the original and masked digit.

- Voice pipelines can cancel echo per audio stream and feed the canceller its reference at playback time in the capture format.

- Cascaded voice channels convert capture to the pipeline format and each reply to the transport PCM format. A channel requires a 16-bit output at construction and logs an incompatible postprocessor when it keeps the preceding PCM16 frame. The standalone pipeline also supports 8- and 32-bit output.

- `WakeWordListener` waits for a phrase on a shared capture source with a local
  `WakeWordDetector`, then detaches it (RFC §12.12). It returns a `WakeWord` whose
  `session_metadata()` makes the session replay the microphone from just before
  the phrase, so a request said in the same breath is whole.

- Voice session recorders receive microphone input and processed outgoing audio. The start hook can hold capture, and a playback interruption preserves audio already supplied to the transport.

- Voice channels can apply ordered audio postprocessors to synthesized PCM before playback.

- Voice channels can apply automatic microphone gain before denoising. Set `agc_config` for the built-in PCM16 controller or supply an `agc` provider. Backends with native AGC skip this stage.

- An MCP server of 2026-07-28 that needs something before it answers a tool
  call or a resource read gets it (RFC §21.2, RMK-2621). `question_handler`, on
  the three option structs of `McpToolProvider`, is asked each form or page
  (`McpQuestion`) and returns an `McpAnswer`: `accept`, `decline` or `cancel`.
  A call whose server only gives a `requestState` is made again by every
  provider, where it failed with `Unexpected response type`. Example:
  `mcp_question_handler`.
- A tool call an MCP server of 2026-07-28 answers with a task is followed to its
  result, where it failed with `Unexpected response type`; a call that ends
  first has the server told to cancel it (RFC §21.2, RMK-2624). Example:
  `mcp_tasks`.

- Voice channels can identify speakers with a local diarization stage and attribute plain STT transcripts to the dominant speaker.
- Continuous voice channels carry STT speaker labels and stream epochs into transcription hooks and room messages, and emit speaker changes.

- Voice channels support semantic interruption with a configurable English and French backchannel detector. Acknowledgements during playback raise `OnBackchannel` and ordinary caller turns can still interrupt.

- Voice channels can use a semantic turn detector after recognition to hold incomplete utterances across pauses. The local VAD continues to detect interruptions during inference.

- A voice channel can apply a stateful `tts_filter` to a spoken reply, including streamed text and direct speech.

- Voice pipeline debug taps can save synchronized microphone WAV files before and after denoising.

- Voice channels can denoise microphone frames before local VAD or continuous STT through a per-stream `DenoiserProvider`.

- A voice channel can use a local energy VAD to detect utterances and send them to streaming or whole-utterance STT.

- Speak directly to one voice session with `VoiceChannel::say`, optionally overriding the TTS voice for that utterance.

- `WaitForIdle` and `Queued` wait for ongoing classic voice playback in the destination room before delivering. Applications can also wait directly with `VoiceChannel::wait_playback_done`.

- `VoiceChannel` binds a continuous recognizer, a speech synthesizer and a voice transport to a room. It delivers each completed utterance once, streams model text to synthesis, and keeps listening during playback for interruptions.

- `TelegramProvider` and `TeamsProvider` gain `changes_by_provider_message_id`,
  false by default; `telegram_channel` and `teams_channel` declare edits,
  deletes and `changes_by_provider_message_id` when their provider's is true,
  as Python does (RMK-2456).

- A channel whose capabilities set `changes_by_provider_message_id` keeps the
  platform's ids of its deliveries, a success included, and receives an edit
  or a delete natively with them in `target_provider_message_ids`, or its
  text form when they are missing, as Python does (RMK-2456). The ids are
  recorded before the room's next delivery set on a store whose
  `records_delivery_results_alone` is true, as `InMemoryStore`'s; on any
  other store, false by default, under the room lock once the set is over.

- Cascaded voice sessions can keep listening through playback. On the next turn, the assistant sees where the listener interrupted its answer.

- A speech recognizer can mark the end of an utterance on `TranscriptionResult.is_speech_end`, independently of whether a transcript segment is final.

- Applications can synthesize text into an audio clip or a stream of audio chunks through a standalone TTS provider.

- Speech recognizers can transcribe audio directly or as a stream. Batch-only
  recognizers inherit a streaming fallback.

- Voice transports can supply a stream-specific acoustic echo reference. Realtime channels can inject images into providers that accept them.

- Voice applications can share a capture source across consumers and replay a
  marked utterance before a realtime session starts receiving live audio.

- The `realtime_mock` example checks a complete PCM exchange and hangup. The
  conformance runner advertises realtime and identifies cases that require an
  optional audio pipeline. The GPT-Live example in roomkit-providers supports
  headset and browser conversations.

- Realtime voice sessions can delegate a task or start a background review loop
  or supervisor team. The result returns to the calling session as a system
  instruction. A second caller in the same room can hear that work is already
  running.

- A realtime voice session follows its room’s active pipeline agent. Handoffs
  update its voice, prompt and tools, and can ask the new agent to introduce
  itself. Use `set_language_on` to update a specific voice channel.

- Realtime voice channels can recover an application tool call spoken at the end
  of an assistant transcript. The result returns to the model as silent context.
  Set `tool_recovery` to false to keep the entire transcript as speech (RMK-2361).

- A realtime voice session can delegate reasoning to a RoomKit AI agent or text
  provider. The agent uses the session’s tools and keeps its conversation across
  delegations (RMK-2359).

- Realtime voice channels filter and discover tools in each participant’s
  session. The current room role also restricts which MCP server can serve a call.
  Sessions can activate local or MCP skills and receive their instructions in the system
  prompt or the activation result, according to provider capabilities (RMK-2356).

- Voice transports can retain the shared session for audio and disconnect
  callbacks by implementing `VoiceBackend::accept_shared` (RMK-2355).

- Realtime sessions now report interrupted tool calls once, release abandoned
  call IDs for reuse, and let handlers finish a shutdown they initiated.
  Input muting lasts until the last muting call ends (RMK-2346).

- Full-duplex realtime sessions recognize an answer from audible provider audio
  or a partial assistant transcript. Providers can announce reasoning delegations
  to room hooks with the session and execution target (RMK-2343).

- Proactive deliveries can target a live model session, wait for it to become
  idle, and submit instructions with the system role. Keyed voice injections
  retain a separate outcome per session in the memory store (RMK-2342).

- Realtime voice channels serve provider tool calls through room hooks and the
  application handler, retain each session's declarations, and wait for the
  model to answer a submitted result (RMK-2341).

- Realtime voice sessions receive room text with its author's label, keep
  corrections and hook-injected messages silent, and record final speech in
  the session audit. Drivers constructing `Effect` directly set
  `hook_injected` for deliveries of a hook's injected events (RMK-2338).
- The Buzz channel over its provider (RFC §5.7, §6.2, RMK-2360):
  `roomkit::providers::buzz`, Python's `roomkit.providers.buzz`, holds
  `BuzzRelayProvider` (`name`, `send(event, to)`, `send_reaction` and
  `remove_reaction` refused by default as Python's `NotImplementedError`,
  `close`) and its public mock `MockBuzzProvider`; `buzz_channel` and
  `BuzzChannelOptions` are Python's `BuzzChannel` factory: text, 16,384
  characters, threading and reactions, addressed by chat, the Buzz channel
  a message was posted in and its recipient both read under
  `buzz_channel_id`. `TransportProvider::buzz` hands a transport channel's
  deliveries to it, any keyword refused as Python's `TypeError`. The
  conformance runner builds the buzz platform channel.
- The Discord channel over its provider (RFC §5.7, §6.2, RMK-2347):
  `roomkit::providers::discord`, Python's `roomkit.providers.discord`,
  holds `DiscordProvider` (`name`, `send(event, to)`, `send_reaction`
  refused by default as Python's `NotImplementedError`, `close`) and its
  public mock `MockDiscordProvider`; `discord_channel` and
  `DiscordChannelOptions` are Python's `DiscordChannel` factory: text, rich
  and media, 2,000 characters, threading, reactions, rich text and media,
  addressed by chat, the Discord channel a message was posted in read under
  `channel_id` and its recipient a binding's `discord_channel_id`.
  `TransportProvider::discord` hands a transport channel's deliveries to
  it, any keyword refused as Python's `TypeError`. The conformance runner
  builds the discord platform channel.
- An MCP tool's output schema is kept from the listing and checks each
  successful result, as Python does (RFC §21.2, RK-21.2-022, RK-21.2-030,
  RK-21.2-062; RMK-2255, RMK-1732): `call_tool`, the tool handler and the new
  `McpToolProvider::call_tool_result`, Python's, which answers the SDK's
  `CallToolResult` as JSON, fail a result without structured content, one
  that breaks the schema, or every result of an invalid schema, with
  `McpError::OutputSchema` in the MCP SDK's words (a `RuntimeError` to the
  handler). The schema is read by the rule both implementations keep, with
  the `jsonschema` crate: its dialect by the exact URI `$schema` names (an
  unknown one read as 2020-12, with a warning; Draft 3 refused), formats
  unchecked, nothing fetched, a reference naming nothing or reaching a value
  that is no schema (`"#/x-data"` naming `[1]`) invalid where the root's
  dialect applies it, a 2019-09 `$recursiveRef` other than `#` reaching both
  what it names and its resource's root, which the engine applies in its
  place, a relative identifier or reference under a base that resolves none
  (`"x"` under `"$id": "urn:example:root"`), or one that is no URI
  reference, invalid wherever a subschema writes it, a 2019-09 or 2020-12
  `dependencies` member included, a whole document not held failing only
  the result that reaches it; once per listing, at the tool's first result.
  An invalid schema is named in Python's words, by the reference as written
  (`a reference names nothing ('#/$defs/x')`,
  `a reference names no schema ('#/x-data')`,
  `a URI reference cannot be resolved against its base ('x')`,
  `a reference is no URI reference ('http://[x/')`), a document not held by
  the URI its reference resolves to, or as written where the schema names
  no base URI (RMK-2554, RMK-2569, RMK-2593, RMK-2597). The
  schema is built once, concurrent first calls sharing the build, and each
  result checked, on threads of their own that the call awaits, at most as
  many at once in the process as the host runs threads (a call dropped
  while it waits starts none): a schema that would take more than 256 MiB
  of stack there nests too deep and is invalid, and a check that goes
  round a cycle of references at one place of the result fails, in every
  dialect.

- An output schema too costly to read fails the call, as in Python
  (RMK-2336, RMK-2593, RMK-2596; the conformance scenario
  mcp/an-output-schema-check-past-its-cost-fails-the-call reads it): the
  reading counts the subschemas `unevaluatedProperties` and
  `unevaluatedItems` reach in place, path by path, and the compiles the
  engine repeats: a reference's target once for each dynamic scope reaching
  it and each way the schema names it (an empty reference as `#`, and what a
  2019-09 `$recursiveRef` other than `#` or empty, or a 2020-12 `$dynamicRef`
  naming a document (its value not starting with `#`), names as a `$ref` to it
  too, as the engine is given them; a meta-schema a `$recursiveRef` or a
  2020-12 `$dynamicRef` names counts as one a `$ref` names), each compile
  weighing what the subschema holds, and a meta-schema at each compile; every
  compile, the first too, also weighs the locations the engine writes for the
  subschema (a name of 100,000 characters above 4,000 subschemas would take
  the engine 800 MB to build). Python and Rust count the same. Past 10,000
  plus 10 per subschema read, or on a cycle in place, the call fails with
  `Invalid schema for tool X: it is too costly to check (more than N
  subschema applications)`; a schema also invalid otherwise says why it is
  invalid, as in Python. Resources referencing one another two by two over
  twelve levels, compiled 16,382 times, are refused; related resources
  referencing one another, as customers, their orders and the orders'
  products, compile each once. `unevaluatedProperties` or `unevaluatedItems`
  nested through `allOf`, `anyOf`, `oneOf` or `if`, which multiply a check by
  about 2.6 at each level, are refused the same way past what one applies
  again of those that gather in their turn, 1,000 plus 10 per subschema read:
  six levels of `{"allOf": [{"$ref": …}], "unevaluatedProperties": false}`
  above an object of a few properties pass, seven do not (RMK-2599).
  roomkit-rs builds on jsonschema 0.66, which carries the compiler fix
  (Stranger6667/jsonschema#2084): no `[patch.crates-io]` entry is needed
  (RMK-2591). Its engine checks a chain of references each applying the
  next twice to one value once per level, where Python's runs past its
  budget.

- A result too costly to check fails the call, as in Python (RMK-2336):
  the check counts its own work and fails past 50,000 steps plus 100 per
  value the result holds, never past 5,000,000 (`Invalid schema for tool
  X: checking this result is too costly (more than N validation steps)`),
  so a server's schema cannot keep it running for seconds.

- An output schema whose references two engines would resolve apart fails
  the call, as in Python (RMK-2336; the conformance scenario
  mcp/an-output-schema-whose-references-engines-would-resolve-apart-fails-the-call
  reads it): an identifier (`$id`, `id` in Draft 4) written where the
  dialect writes no subschema, such as under an unknown keyword, in a
  subschema a reference's JSON pointer reaches or one that subschema
  applies, to the result or to its members, and one anchor name two
  subschemas of one resource declare, make the schema invalid
  (`a reference reaches an identifier outside the subschemas (…)`,
  `an anchor is declared twice in one resource (…)`), as engines would
  resolve them to different subschemas and check a result apart. An
  identifier or an anchor where Python's crawl reads no subschema and the
  engine's does (Draft 4's `$defs`, `if`, `then` and `else`, 2019-09's
  `dependencies`) declares nothing either: a reference naming it reaches a
  document not held, or names nothing, as in Python.

- The webhook channel over its provider (RFC §6.3, RMK-2326):
  `roomkit::providers::http`, Python's `roomkit.providers.http`, holds
  `HttpProvider` (`name`, `send(event, to)`, `close`) and its public mock
  `MockHttpProvider`; `http_channel` and `HttpChannelOptions` are Python's
  `HTTPChannel` factory: text and rich, no length limit, and a recipient
  forwarded from a binding's `recipient_id`, as written, empty when the
  binding names none. `TransportProvider::http` hands a transport
  channel's deliveries to it, any keyword refused as Python's
  `TypeError`. The conformance runner builds the webhook platform channel.
- Bidirectional realtime PCM with streaming sample-rate conversion, speech and transcript hooks, per-session usage reports and playback drain (RFC §12.4–12.5, RMK-2335).
- Realtime voice session startup, scoped admission, reconfiguration and teardown with public provider and transport mocks (RFC §12.4, RMK-2332).
- A channel reads an MCP server's tools again at each turn (RFC §21.2,
  RK-21.2-060, RK-21.2-061; RMK-2318): `roomkit_ai::ToolSource`, Python's
  `roomkit.ToolSource`, given among a channel's tools as
  `ToolEntry::Source`, is read as each turn starts, its tools declared where
  it stands and served by its own handler; `McpToolProvider` is one, and
  `McpToolProvider::current_tools` lists the server's tools again when the
  listing held is stale (an announced `notifications/tools/list_changed`,
  on a `subscriptions/listen` stream on MCP 2026-07-28, or its `ttlMs`
  elapsed).
- The Teams channel over its provider (RFC Appendix A.6, RMK-2310):
  `roomkit::providers::teams`, Python's `roomkit.providers.teams`, holds
  `TeamsProvider` (`name`, `send(event, to)`, `verify_signature` refused by
  default as Python's `NotImplementedError`, `close`) and its public mock
  `MockTeamsProvider`; `teams_channel` and `TeamsChannelOptions` are
  Python's `TeamsChannel` factory: Teams capabilities (text and rich,
  20,000 characters, which fit Teams' UTF-16 budget whatever they are,
  RMK-2393; threading, reactions, edits, deletes, read receipts, rich
  text) and the recipient a binding's `teams_conversation_id`.
  `TransportProvider::teams` hands a transport channel's deliveries to it,
  any keyword refused as Python's `TypeError`. The conformance runner
  builds the teams platform channel. The interface is Python's after
  roomkit a4c87148b, which took the vendor's inbound dispatch and roster
  out of it (RFC RK-A.6-004 amended).
- The Telegram channel over its provider (RFC Appendix A.13, RMK-2304):
  `roomkit::providers::telegram`, Python's `roomkit.providers.telegram`,
  holds `TelegramProvider` (`name`, `send(event, to)`, `verify_signature`
  refused by default as Python's `NotImplementedError`, `close`) and its
  public mock `MockTelegramProvider`; `telegram_channel` and
  `TelegramChannelOptions` are Python's `TelegramChannel` factory:
  Telegram capabilities (text, rich, media, audio, video and location,
  4096 characters, buttons, rich text, typing, edits, deletes, reactions,
  media) and the recipient a binding's `telegram_chat_id`.
  `TransportProvider::telegram` hands a transport channel's deliveries to
  it, any keyword refused as Python's `TypeError`. The conformance runner
  builds the telegram platform channel.
- The Messenger channel over its provider (RFC Appendix A.5, RMK-2303):
  `roomkit::providers::messenger`, Python's `roomkit.providers.messenger`,
  holds `MessengerProvider` (`name`, `send(event, to)`, `verify_signature`
  refused by default as Python's `NotImplementedError`, `close`) and its
  public mock `MockMessengerProvider`; `messenger_channel` and
  `MessengerChannelOptions` are Python's `MessengerChannel` factory:
  Messenger capabilities (text, rich, media and template, 2000
  characters, read receipts, deletion, at most three buttons, quick
  replies, media) and the recipient a binding's `facebook_user_id`.
  `TransportProvider::messenger` hands a transport channel's deliveries to
  it, any keyword refused as Python's `TypeError`. The conformance runner
  builds the messenger platform channel.
- The RCS channel over its provider (RFC Appendix A.7, RMK-2301):
  `roomkit::providers::rcs`, Python's `roomkit.providers.rcs`, holds
  `RcsProvider` (`name`, `sender_id`, `supports_fallback`, `send` with its
  `SendOptions` `fallback`, `check_capability`, `parse_webhook` and
  `verify_signature` refused by default as Python's
  `NotImplementedError`, `close`), its `RcsDeliveryResult` (the
  `ProviderResult` fields with `channel_used` and `fallback`) and its
  public mock `MockRcsProvider`; `rcs_channel` and `RcsChannelOptions` are
  Python's `RCSChannel` factory: RCS capabilities (text, rich and media,
  8000 characters, read receipts, typing, rich text, buttons, quick
  replies, cards and media), the recipient a binding's `phone_number`,
  the `fallback` setting handed with each send, and
  `default_country_code`. `TransportProvider::rcs` hands a transport
  channel's deliveries to it, the delivery's result the `ProviderResult`
  part of the provider's. The conformance runner builds the rcs platform
  channel.
- `McpToolProviderOptions`, `FromCommandOptions` and `FromUrlOptions` take
  `client_extensions` (RFC §21.2, RMK-2298), the MCP extensions the client
  declares in its capabilities, as Python's `client_extensions`: a host that
  renders MCP Apps passes `{"io.modelcontextprotocol/ui": {"mimeTypes":
  ["text/html;profile=mcp-app"]}}`, which a server reads before it offers
  its tools with a view. An identifier that is not `<prefix>/<name>`
  (SEP-2133), or settings that are no object, are refused at construction.
- The SMS channel over its provider (RFC Appendix A.1, RMK-2282):
  `roomkit::providers::sms`, Python's `roomkit.providers.sms`, holds
  `SmsProvider` (`name`, `from_number`, `send` with its `SendOptions`
  `from_`, `parse_webhook` and `verify_signature` refused by default as
  Python's `NotImplementedError`, `close`) and its public mock
  `MockSmsProvider`; `sms_channel` and `SmsChannelOptions` are Python's
  `SMSChannel` factory: SMS capabilities (text and media, 1600
  characters, read receipts, JPEG, PNG and GIF images), the recipient a
  binding's `phone_number`, the sender the channel's `from_number` else
  the binding's `from_`, and `default_country_code`.
  `TransportProvider::sms` hands a transport channel's deliveries to it.
  The conformance runner builds the sms platform channel.
- The email channel over its provider (RFC Appendix A.2, RMK-2265):
  `roomkit::providers::email`, Python's `roomkit.providers.email`, holds
  `EmailProvider` (`name`, `send` with its `SendOptions` `from_` and
  `subject`, `parse_inbound`, `close`) and its public mock
  `MockEmailProvider`; `email_channel` and `EmailChannelOptions` are
  Python's `EmailChannel` factory. `TransportChannelOptions::provider`
  takes a `TransportProvider`, built from a provider of a kind
  (`TransportProvider::email`): a transport channel hands it each event,
  the recipient its binding holds and its defaults as the send's
  options, a `null` default read from the binding's metadata; a binding
  with no recipient is refused before the provider is called
  (`RoomKitError::NoRecipient`), a result that is no success fails the
  delivery (`RoomKitError::ProviderDelivery`), and the send is the
  `framework.delivery` span and the `roomkit.delivery.duration_ms`
  metric, as Python's `TransportChannel` delivers. The conformance runner
  checks every platform channel through `transport_provider` (RMK-2240).
  `telemetry::current_telemetry` is documented. A provider
  outside the crate records its metrics on it.
- `Agent::config_only`, `Agent::is_config_only` and `roomkit_ai::ConfigOnly`:
  the configuration-only agent (RFC §19.1), Python's `Agent(channel_id)`
  given neither `provider` nor `router`. It holds its identity and its
  prompt; a turn of its own asks no model and fails as Python's does.
  `Channel::is_config_only` (false by default) is what a strategy reads of
  an agent it holds: a `Supervisor` whose supervisor is configuration-only
  runs its sequential team unsupervised, each worker given the task and
  the work done before it, as Python's does (RFC §19.7.3, RMK-2249).
- `roomkit_ai::image`: the image generation contract (RFC §25), Python's
  `roomkit.providers.image` (RMK-2218). `ImageProvider` (`generate`,
  `generate_with_options`, `available_models`, `catalog_entry`,
  `supports_editing`, `close`) and `MockImageProvider`; `ImageResult`,
  always a `data:` URI, `ImageAttempt` and `ImageGenerationError`, which
  keeps every attempt and image of a failed generation; `ImageOptions`
  and `ImageCapabilities`, whose `validate_request` refuses a request
  before any billed call as Python does, on every model of Python's
  OpenAI, Gemini and Meta catalogs; `ImageModelInfo`; `parse_size`,
  `sniff_mime_type`, `payload_mime_type`, `parse_data_uri`,
  `to_data_uri`. A generation fails with `ImageError::Value`, Python's
  `ValueError`, or `ImageError::Provider`; a catalogue entry is an
  `ImageCatalogEntry`, Python's `ModelInfo` or `ImageModelInfo`.
- `testing::check_conversation_store(open)`: the store contract (RFC §14)
  as one check a store written outside this crate runs from its own tests
  (RMK-2011). `open` opens an empty store at each call, and gives the
  store or what holds it while a check runs (a `Box` of an in-memory
  store, a store on a file of its own); each check opens its own. The
  checks are the core's store suite, which the in-memory store, the
  SQLite store and the Postgres store pass. Python's same name comes with
  RMK-2155.
- `track_host_room_lock` and `written` are public, for a room lock manager
  and a conversation store written outside this crate (RMK-2011). A lock
  manager wraps its acquisition in `track_host_room_lock(manager, room,
  acquire)`, so that a host holding its guard can call the kit for that
  room, as with the built-in manager (RFC §13.5); a store calls
  `written::event` and `written::binding` where it writes one, which refuse
  a value its model refuses (`StoreError::Value`), and reads its clock from
  `written::now`. Python's managers mark a room held through private
  functions of `roomkit.core.locks`; its models refuse such a value when
  they are built.
- `telemetry::get_current_telemetry_ctx()`: the current span's context as
  its provider gave it, under which a telemetry provider written outside
  this crate starts its spans in the current span's trace (RMK-2011),
  Python's `roomkit.telemetry.get_current_telemetry_ctx`. It is compiled
  with or without the `opentelemetry` feature, whose provider reads it.
- `testing::check_turn_broker` and `testing::check_turn_registry`: the
  contract of the distributed turn backend's two ports, as checks a service
  that implements them calls from its own tests (RMK-2012). The core runs
  them on its in-memory broker and registry.
- `DistributedTurnBackend`: the turn backend across processes, over two
  ports a service implements (RFC §10.6.7, §10.6.8, RMK-2012). `TurnBroker`
  carries the messages between processes, an inbox a node and one or several
  messages a post (`TurnInbox`, `InboxEntry`, `BrokerMessage`); `TurnRegistry`
  keeps what they share, their beats, a room's holder and the presence last
  published (`BeatWriter`, `Beat`, `RegistryView`, `Beats`). A service that
  gives both, as Redis or NATS, runs the backend alone; a message broker, as
  Kafka or RabbitMQ, gives the first and takes its registry elsewhere.
  `InMemoryTurnBroker` and `InMemoryTurnRegistry` keep both in one process,
  for tests and for nodes that share a process. The backend's logic builds
  and is tested with no service: the conformance plays the scenarios with
  executors on the in-memory pair. The same names as RoomKit's Python, whose
  defaults `BrokerMessage::new(kind, sender, body)` and `Beat::new(node,
  generation)` take, the rest set by struct update.
- `ExecutorInfo::of(executor, options)` and `ServedExecutor::same_as(other)`: a
  turn backend lists an executor it serves, and tells the owner's own
  executor from the others, by public names (RFC §10.6.7, RMK-2012). `of`
  is Python's `ExecutorInfo.of`: the entry covers what the executor hosts,
  one that chooses its channels by a predicate included, where a backend
  written outside the crate could only fill the entry's fields and listed
  such an executor as covering nothing. `same_as` is Python's
  `executor is other`: two handles of one executor are the same. The
  in-memory backend goes by both.
- `TurnExecutor::watch_closed(listener)` and `ServedExecutor::watch_closed`: an
  executor tells the backends serving it that it closed by a public
  operation, as Python's `TurnExecutor.watch_closed` (RFC §10.6.7,
  RMK-2012). A backend written outside the crate could tell its room owner
  that an executor was served, not that one closed by itself: the in-memory
  and the Redis backend learned it through private lists of the executor,
  which are gone. Both now give the executor one listener of their own.
- `TurnBackend::watch_executors(listener)` and `ExecutorWatchers`: a turn
  backend tells its room owner of the executors it serves by the contract,
  as Python's `watch_executors` and `executors_changed` (RFC §10.6.7,
  RK-10.6.7-031, RMK-2012). The kit gives its listener to any backend,
  where it knew the in-memory and the Redis backend by their type, and
  starts its watch as it first uses its backend: an agent's presence is
  published as an executor is served or closes behind a backend written
  outside the crate too, where it waited for the kit's next look. A backend
  keeps its listeners in an `ExecutorWatchers` and runs them by `changed`;
  one that wraps another hands the listener on.
- `TurnBackend::submit_to(request, executor)` submits a turn to the one
  executor a host chose, where `submit` places it, as in Python (RFC §10.6.7,
  RMK-2098): the executor is named by an `ExecutorInfo`, its `executor_id`
  and, when several processes serve that id, its `node`. It takes the turn as
  it would take one placed, then holds the room; no other is tried. One that
  does not take it fails `no_executor` before anything is handed
  (`TurnRequest::handed` stays false, read on a clone of the request); any
  other reason comes after the hand-over, the turn never handed elsewhere.
  `InMemoryTurnBackend` and `DistributedTurnBackend` take it; a transport that keeps
  the trait's default refuses (`examples/turns_submit_to_executor.rs`).

- A streamed text names the row it follows, `metadata["follows_index"]`, as
  in Python (RFC §6.4, RMK-2096): the index of the row the turn stored
  before it, else of the room's latest row as the kit begins to read the
  response, which the event `deliver_stream` is handed carries too, before
  the first word. The timeline stays in index order; a reader that
  orders by `follows_index`, else `index`, then `index`, shows a text above a
  record the room received while its generation was under way
  (`examples/conversation_order.rs`).
- `protocol: "auto"` on `McpToolProviderOptions`, `FromCommandOptions` and
  `FromUrlOptions` (RFC §21.2, RMK-2211), Python's: `"auto"` probes
  `server/discover` and falls back to the `initialize` handshake;
  `"legacy"` goes straight to the handshake, for a server that fails on the
  probe or leaves it unanswered; any other value is refused at construction.
- `propagate_trace_context: false` on the same three (RFC §21.2,
  RK-21.2-057, RMK-2211), Python's: `true` carries the kit's current span
  (`traceparent`, `tracestate`, `baggage`, as its telemetry provider names
  it to another process) in each request's `_meta`, unless a `request`'s
  caller wrote a trace context of its own there, which goes whole instead.

### Changed

- Cascaded voice channels measure semantic turn silence on the kit clock (§12.3.12). `AudioPipelineConfig::turn_incomplete_wait_ms` now accepts fractional milliseconds as in Python. Rust callers setting it explicitly use an `f64`, for example `50.0`.

- A model's call of an MCP tool has its channel's bound and no other, longer
  than 30 seconds where `tool_timeouts` says so: the provider's handler ended
  each call after 30 (RFC §21.2, RMK-2623).

- A supervisor review that holds no verdict is logged at WARN with its
  length only, its words at DEBUG and only with content logging enabled,
  as Python does (RMK-2589).

- The Telegram and Teams channels declare no edit or delete, and the
  Messenger channel no delete (RMK-2382): their providers send neither, so
  an edit reaches them as its text form, `Correction: …`, and a delete as
  `[Message deleted]`, each a new message, as Python's channels do. A
  binding stored before keeps its declaration until its channel is
  attached again; the attach builds the binding anew from its options, so
  pass the stored access, visibility, mute and metadata again.

- **BREAKING — `RoomEvent::channel_data` is a `ChannelData`, Python's
  `roomkit.models.ChannelData`**, where it was a `Metadata` map (RMK-2424):
  `provider`, `external_id` and `thread_id` as `Option<String>`, `extra`,
  and the other keys in `extra_data`, flattened. An event now writes its
  channel data as Python does, the four members always, one not set as
  `null`, then the other keys in their order:
  `{"provider":null,"external_id":null,"thread_id":null,"extra":{}}` where
  it wrote `{}`. It reads `{}`, a partial form, unknown keys and a key
  given twice (its last value) as Python does. Migration: read a
  transport's `provider`, `external_id` or `thread_id` from their fields,
  and a channel's own keys from `channel_data.extra_data`
  (`event.channel_data.extra_data.get("segments")` for
  `event.channel_data.get("segments")`). Set the three members, and
  `extra`, through their fields: a key of `extra_data` named as one is that
  member's, written once in its place over the field's value, and a value
  the member does not take (a text or `null`, an object for `extra`) fails
  the write.

- **BREAKING — `ToolCallContent` has a new public field, `references`** (RFC
  §6.4, RMK-2630): the held tools an end row's result made callable, written
  only when there are any. A literal without `..ToolCallContent::new(…)` names
  it. The wire types `turns::wire::ToolEnd` and `Item::ToolEnd` have it too.

- **BREAKING — `ChannelCapabilities` has a new public field,
  `caption_max_length`**: a media's caption is cut to the smaller of it and
  `max_length`, as in Python (RFC §5.8, §6.6, RMK-2383). The Telegram
  channel declares 1024, since the Bot API takes a text of 4096 characters
  but a caption of 1024 and refused a longer one; `None`, the default,
  leaves a caption to `max_length`. An AI channel's target capabilities take
  the smallest caption limit of its targets. Migration: add
  `caption_max_length: None` to a `ChannelCapabilities` literal that names
  every field, or end it with `..ChannelCapabilities::default()`.

- An ACP agent's `TOOL_CALL_END` row keeps the call's output once, and
  about 10,000 characters of its text (RFC §21.5, Appendix A.9.1), as
  Python's does: its `result` is the agent's raw output alone, so a call
  that sent none keeps its display content once, as
  `structured_content["acp_content"]`, where `result` carried a second
  copy; the call's `ON_TOOL_CALL` report and the room's tool-call end still
  read the display as its result, and the error whole. The display, the
  raw output and a failed call's error share 10,000 characters of text, in
  that order (`tools::row_text`); a text past what is left is shown within
  it, or within 256 characters once it is spent, as its first and last
  lines or the start of a single line, the lines and characters left out
  stated (the eviction preview, which takes as many lines as the budget
  holds there). A diff block keeps the lines around its change while
  what remains fits; an error that is the output as text is written again
  from the output the row keeps, so it stays the text of a value (JSON for
  a structured output); values of 256 characters or fewer are kept
  whole. Images keep their own bound, and an image or audio block whose
  payload is empty is a block, as Python's `or` reads it.

- **BREAKING — the in-memory store refuses an event `add_event` brings
  at an index another event holds in its room, with the new
  `StoreError::EventIndexTaken`**, nothing written, as Python's stores raise
  `EventIndexTakenError` (RFC §8.1, RMK-2190): it stored both, two events at
  one index. An index an `update_event` writes is held too. Migration:
  `testing::check_conversation_store` checks the refusal, so a store
  written outside this crate refuses a held index with
  `StoreError::EventIndexTaken` to keep passing it.
- A delegated task that did not complete tells its requester why, as in
  Python (RFC §23.3 step 6 and step 8, §23.4, RMK-2125), where it said only
  that it failed: one code of a closed list, with the runtime's words for it.
  A worker whose turn was cut short names how (`max_rounds`, `timeout`,
  `budget_exceeded`, `truncated`, `empty_response`, `unfinished`,
  `force_stopped`, `cancelled`, an ACP agent's `max_tokens`,
  `max_turn_requests`, `refusal` or `interrupted`), a task cancelled from
  outside `cancelled`, one that failed with no error (its worker answered
  nothing) `empty_response`, and any other failure `error`, whose detail
  stays on the task's result and on `ON_TASK_COMPLETED`: no provider's
  message and no reason off the list reaches a model. A relayed hand-back
  reads `failed: it reached its limit of tool rounds before giving an answer
  (max_rounds)`, a posted one says it in words; the hand-back's metadata,
  `ON_TASK_COMPLETED` and the task's status entry carry `task_end_reason`
  (the entry's detail is unchanged); `task_status`, `room_tasks` and a
  `delegate_task` call that ran its task inline answer with `end_reason` and
  `end_reason_text`, read from the entry only when the list names the reason,
  and the tasks of a turn's notes say it too. A strategy reads the same of a
  worker's task that failed, a Loop included, which gave the turn's reason as
  recorded; a worker past the strategy's own bound still reads `The task
  timed out after 30s.`, and a run's failed entry names `task_end_reason`
  too: its task's, `timeout`, `cancelled` or `error`. See
  `examples/task_end_reason.rs`.
- **BREAKING — a generation ends in one closed vocabulary, `FinishReason`**, where `finish_reason` was the provider's own word, as in Python (RFC §6.7, RMK-1987): `Stop`, `ToolCalls`, `Length`, `ContentFilter`, `Refusal`, `MalformedCall`, `UnexpectedCall` and `Error`, written as `stop`, `tool_calls`, `length`, `content_filter`, `refusal`, `malformed_call`, `unexpected_call` and `error`. `AiResponse::finish_reason` and `StreamDone::finish_reason` are `Option<FinishReason>`, as are the `finish_reason` of `is_truncation`, `call_cut`, `call_partial`, `call_garbled`, `AiToolCall::read`, `read_tool_calls` and `check_schema_answer`, and `ScriptedRound::with_finish_reason` takes one. The tool loop and the response-schema check read these words only: no vendor's word (`end_turn`, `MAX_TOKENS`, `MALFORMED_FUNCTION_CALL`...) is a truncation, a natural stop or a call that could not be parsed anymore. Migration: a provider maps its vendor's words onto `FinishReason` before it builds an `AiResponse` or a `StreamDone`, and a word it does not know onto `None`, which reads as a stream that ended without a reason: the response's last call, if its arguments did not arrive whole, is cut.
- An executor reads a turn that came by Redis through the public
  `ExecutorLink`, as it reads any transport's (RFC §10.6.3, RMK-2012): a
  control it cannot read cuts the turn `owner_lost`, where the Redis path
  cut it `frame_invalid`.
- Work begun by a turn that came by Redis keeps its way to its owner once
  its executor is gone, as through any backend's port (RFC §10.6.3,
  RMK-2012): `TurnHost::reachable` stays true and a verb asks the owner,
  where it failed `KitClosed`.
- A kit on the Redis turn backend submits every turn by the backend's
  public `submit`, a channel it holds live too, as in Python (RFC §10.6.7,
  RMK-2012): the turn of a live channel records its executor as the room's
  holder in Redis, where it ran without touching Redis, and it fails when
  Redis cannot be reached, where it answered.
- The Redis turn backend writes its beat at its first use, then from its
  beat thread every `heartbeat_interval`, as in Python (RFC §10.6.8,
  RMK-2012), where each `submit` and each `control` wrote one more: a turn
  of a kit's live channel costs one Redis command, where it cost two.
- A kit on the Redis turn backend sends every channel control by the
  backend's public `control`, a live channel's too, and joins the room's
  rows to a turn for a declaration alone, as on any backend and as in
  Python (RFC §10.6.3, §10.6.7, RMK-2012): detaching a live channel
  forgets the room's holder in Redis and fails when Redis cannot be
  reached, and a kit sharing another kit's backend no longer joins its
  room's rows to a turn the other kit's executor takes.
- The supervisor's default first-pass instruction gives a neutral example,
  `'analyse electric cars' → 'Electric cars'`, where it named a vendor, as
  in Python (RFC §19.7.3, RMK-1982).
- The conformance runner reads a scripted model's `chat_dialect` as the
  `ChatDialectOptions` the scenario states, and names no vendor; the two
  scenarios that read a vendor's own rendering left the shared corpus, so
  the runners have no known failure left (RMK-1982).
- **`rmcp` 3.12**, where 3.9 was required (RMK-2201): the MCP protocol on
  the wire is unchanged, the handshake still `initialize` at 2025-11-25.
  rmcp no longer brings chrono, so `cargo deny` no longer ignores its
  unmaintained advisory (RUSTSEC-2026-0543, RMK-1751).
- `McpToolProvider::request()` sends no `params` member for no parameters
  or an empty set, nor for a `null` or empty `_meta`, and refuses a `_meta`
  that is not an object with `McpError::Validation`, nothing sent, as in
  Python (RFC §21.2, RK-21.2-046, RMK-2202), where it sent `"params": {}`
  and any `_meta` as given; the first `tools/list` page of a connection's
  listing goes with no `params` member either, where it carried rmcp's
  progress token.
- The legacy HTTP+SSE MCP transport (`transport: "sse"`) behaves as Python's
  on the MCP Python SDK 2.3 (RMK-2203): building a provider on it warns that
  MCP 2026-07-28 deprecates it (`tracing::warn!`, Python's
  `DeprecationWarning`); an event of its SSE stream is bounded at 1 MiB, past
  which the connection ends, where it was 4 MiB; its `Content-Type` is read as
  a media type (`Text/Event-Stream` accepted, `prefix-text/event-stream-suffix`
  refused); and a request given up past its deadline or dropped tells the
  server with `notifications/cancelled`. A call given a zero timeout sends
  nothing, on every transport.
- An MCP provider speaks MCP 2026-07-28 with a server that does, as Python's
  (RFC §21.2, RK-21.2-056, RMK-2211): over stdio and Streamable HTTP it
  probes `server/discover` when it connects, reads `instructions`,
  `server_info` (its `_meta`) and the extensions from that result, and
  sends each request with the protocol's own `_meta` entries, which a
  caller's do not replace, and over HTTP with `Mcp-Method`, `Mcp-Name` and
  the `Mcp-Param-*` headers of the arguments a tool's listing annotates
  with `x-mcp-header`; a tool whose annotations are invalid is left out. A
  server that refuses the probe (over HTTP, any status of 400 or more),
  answers it with no revision both speak, or leaves it unanswered for 10
  seconds is reached through the `initialize` handshake, and a handshake
  refused with `-32022` naming 2026-07-28 probes again, each probe bounded
  on its own, as Python's SDK negotiates, all within `connect_timeout`;
  legacy SSE always takes the handshake. A listing is read off the wire,
  its cache hints ignored, where rmcp's model refused a page whose
  `cacheScope` it did not know.

### Removed

- **BREAKING — the SQLite store left this repository**: the crate
  `roomkit-sqlite`, its conformance runner and the SQLite library
  (RMK-2011). `SqliteStore` and its options are in
  [roomkit-providers](https://github.com/roomkit-live/roomkit-providers),
  in the crate `roomkit-providers-sqlite`, with the file and the
  behaviour they had; the store passes `testing::check_conversation_store`.
  The engine keeps its in-memory store only. Migration: depend on
  `roomkit-providers-sqlite` instead of `roomkit-sqlite`, and import the
  same names from `roomkit_providers_sqlite`.
- **BREAKING — the Postgres store left this repository**: the crate
  `roomkit-postgres`, its conformance runner, the Postgres driver and the
  root patch of its fork (RMK-2011). `PostgresStore`,
  `PostgresAdvisoryLockManager`, `PostgresKnowledgeSource` and their
  options are in
  [roomkit-providers](https://github.com/roomkit-live/roomkit-providers),
  in the crate `roomkit-providers-postgres`, with the schema, the keys and
  the behaviour they had; its README holds the root patch an application
  repeats. The store passes `testing::check_conversation_store`, the
  store contract this crate exports. Migration: depend on
  `roomkit-providers-postgres` instead of `roomkit-postgres`, and import
  the same names from `roomkit_providers_postgres`.
- **BREAKING — the OpenTelemetry provider left this repository**, with the
  `opentelemetry` feature and the `opentelemetry` and `opentelemetry_sdk`
  dependencies (RMK-2011): no feature of the engine is tied to a vendor.
  `OpenTelemetryProvider` and `OpenTelemetryProviderOptions` are in
  [roomkit-providers](https://github.com/roomkit-live/roomkit-providers), in
  the crate `roomkit-providers-opentelemetry`, with the options and the
  behaviour they had. The engine keeps the telemetry interface
  (`TelemetryProvider`) and gives a provider written outside it the current
  span's context (`telemetry::get_current_telemetry_ctx`). Migration:
  depend on `roomkit-providers-opentelemetry`, import
  `OpenTelemetryProvider` and `OpenTelemetryProviderOptions` from it, and
  drop the `opentelemetry` feature of `roomkit`.
- **BREAKING — the turn backend on Redis left this repository**, with the
  `redis` feature and the `redis` dependency (RMK-2012): no feature of the
  engine is tied to a service. `RedisTurnBackend` and
  `RedisTurnBackendOptions` are in
  [roomkit-providers](https://github.com/roomkit-live/roomkit-providers), in
  the crate `roomkit-providers-redis`, with the constructor, the operations,
  the keys and the messages they had; `RedisTurnBroker` and
  `RedisTurnRegistry` there are the two ports on Redis. The engine keeps the
  backend's logic (`DistributedTurnBackend`) and its ports, and proves them
  on its in-memory broker and registry. Migration: depend on
  `roomkit-providers-redis`, import `RedisTurnBackend` and
  `RedisTurnBackendOptions` from it, and drop the `redis` feature of
  `roomkit`.

### Fixed

- Conference WAV recordings now use 16-bit PCM for each participant. MP4 recordings keep AAC.
- Confirm adapted speech once on the exact VAD segment. Pending previews end first, and neither the preview buffer limit nor the native stream timeout cuts off confirmation.
- Group streamed model tokens into sentences even without a TTS hook or sentence limit. This prevents a separate synthesis request for each word or word fragment.
- Keep the caller's words after an immediate VAD interruption even when they match audio still draining from the interrupted reply (RMK-2113).
- Report cancellation if an ACP channel closes while a failed session setup is still releasing its session (RMK-2504).
- With local VAD, a blank STT final now withdraws the last provisional text before the channel chooses a transcript.
- Filter terminal controls in CLI messages, streamed text and tool activity without changing room history (RMK-2240).
- Keep a replacement camera’s pending start when its predecessor reports ready
  with the same transport ID (RMK-2691).
- Route a call’s video through the room and video channel that admitted it,
  including vision results, recording and hangup (RMK-2690).
- An MCP output schema's pattern that ECMA-262 refuses invalidates the
  schema as it is read, as Python reads it: an inline flag (`(?i)a`), a
  named group written `(?P<n>a)`, `\A`, a possessive quantifier (`a++`) or
  `\-` outside a class, which the engine read, and one past the limits
  Python keeps (more than 32 groups nested, 256 `|` or 64 property
  escapes), where the dialect applies it (RFC §21.2, RMK-2327).
- An MCP output schema's `additionalItems` beside no array of `items`
  refuses nothing, as Python reads it: its reference reaching what is no
  schema invalidated the schema (RFC §21.2, RMK-2327).
- An MCP tool's result the model sees no image of, and a failed call's
  words, reach the model whole past 100,000 characters, as Python hands
  them: only a result the model sees an image of is bounded (RFC §21.2,
  RMK-1731).

- An MCP request, resource read or tool call given up at its deadline, or
  dropped, tells the server with `notifications/cancelled` over stdio and
  Streamable HTTP too (a 2026-07-28 Streamable HTTP connection closes the
  request's stream instead), with Python's reason `caller cancelled`. The
  connection's next request, and its close, wait for that cancellation to be
  written, five seconds at most (RFC §21.2, RMK-2210).

- An MCP output schema's check keeps, for the check, the result of a
  subschema applied to an object or an array: a model closed at each level by an
  `anyOf`, a `oneOf`, an `if` or `unevaluatedItems` is checked however deep
  it nests, as Python checks it, where it was refused as too costly past 10
  to 12 levels (RFC §21.2, RMK-2615).

- Once kit shutdown starts, new voice calls are refused and `leave()` lets
  the kit handle teardown.
- Give background results their own discussion turn and recover pending posts on uninstall, keyed for replay (RMK-2193).

- Keep speaker names outside quotes when compacting a turn, including after a memory summary (RMK-1229).

- Run streamed rows' broadcast hooks outside the room lock, then recheck the room and commit under the lock (RMK-2172).

- Honor a verification reply's own delivery mode when a hook submits it under the room lock (RMK-2183).

- Closing the kit gives a delegated task's final status the same grace as its room hooks on multi-thread runtimes (RFC §19.8).

- A full-duplex provider can connect while a call rings without filling the
  startup queue with silence. Pauses are preserved from the first audible
  frame or transport readiness, whichever comes first (RFC §12.4.1).

- With local VAD, speech resumed before the first reply audio holds the reply until transcription. An admitted continuation lasting at least `min_speech_ms` supersedes the unheard answer without a barge-in or a replay in model history. A short, empty or blocked segment releases it (RFC §12.3.12).

- With local VAD, the silence wait after resumed speech counts from the captured speech end, including time queued for turn processing. A complete verdict held during renewed speech uses the configured wait (RFC §12.3.12).

- With local VAD, semantic interruption considers a final STT transcript as soon as it arrives. A pending detector verdict on those final words can interrupt playback (RFC §12.3.13).

- Diagnostic WAV files encode signed 8-bit audio with silence at 128, preserving microphone, VAD and playback levels.

- Closing a voice session from a capture listener discards its remaining frame and DTMF notifications, including when the same session ID immediately reopens.

- On a provider that holds tools unseen, a room's later turns add no call the
  model did not make (RFC §6.4, RMK-2630): they wrote a `find_tools` call of
  their own before the person's message, to open again the tools an earlier turn
  had found, and a model could answer about it. They replay the call the model
  made, with the tools its result opened, and send the same tool list after a
  restart or on another executor.

- On a provider that holds hidden tools, one a model calls by its name is
  referenced by its result when the tool fails or an ON_TOOL_CALL hook
  withholds the result: the model sees the schema and can correct its call (RFC
  §6.4, RMK-2627).
- A tool a hook withdraws is no longer referenced by the results of the turn,
  which made the provider refuse the next request (RFC §6.4, RMK-2627).

- The AI tool loop records `truncated` when the provider reaches its output or
  context limit while answering. Any text already delivered stays in the room.

- The in-memory store refuses every record holding the character U+0000 in
  one of its texts, as Python's stores refuse it (RMK-2564): a room, its
  metadata and its private state, a participant, a binding, an identity
  and its address, a verification and its request, a task, an
  observation, a read marker and a voice delivery were kept. Each write
  now fails with `StoreError::Value` naming the record and its member,
  never the value (`a participant's display_name holds the character
  U+0000, which a store cannot keep`), nothing written. A store outside
  this crate checks a record with `store::written::record` and the texts a
  door takes beside one with `store::written::texts`, a room's private
  state with `store::written::private_state` and a room's metadata patch
  with `store::written::room_metadata`;
  `store::written::binding` refuses one in a binding too. `update_room_if`
  refuses the room before it compares it, and `patch_room_metadata` the
  patch whether the room is held or not, the provided methods included;
  the keys a patch's `unset` removes are never written, so not read.

- Every store refuses an event holding the character U+0000 in one of its
  texts, a key of one of its maps included, as Python's stores refuse it
  (RMK-2543): Postgres keeps no U+0000 in a text column or a JSON
  document, and the in-memory store kept it. Each write of an event and
  `record_delivery_results` now fail with `StoreError::Value` naming the
  event's member, never the value (`an event's metadata holds the
  character U+0000, which a store cannot keep`), nothing written. A store
  outside this crate checks the results it records with
  `store::written::delivery_results`, as it checks an event with
  `store::written::event`.

- A channel's parse or answer holding what its model refuses fails in
  Python's class, as Python's pipeline refuses it (RMK-2531): the event a
  channel's `handle_inbound()` built with a content its constructor refuses
  or a channel data member of another type than it takes, past its model's
  check, made `process_inbound` fail as `RoomKitError::Channel`, its record
  `ChannelError`; it is now `RoomKitError::Value`, Python's `ValueError`, in
  the model's words, refused by the core before any resolver or hook reads
  it (`InboundError::ParseRefused`). A response such a channel's `on_event()`
  or `deliver()` returned failed that channel's delivery as `ChannelError`;
  it is now `ValueError`. A turn's frame that cannot cross the turn backend
  failed the turn as `ChannelError` "the turn's …"; it is now Python's
  `TypeError` "The turn's … cannot cross the turn backend: …", and so is
  a turn's request. A call's arguments that cannot cross read Python's
  "The arguments of tool 'x' cannot cross the turn backend" (or "verb"),
  without the reason, and its result "The result of a call cannot cross
  the turn backend: …", capitalized; an owner tool's result that cannot
  cross fails the call that way, where it was dropped and the call never
  answered.

- The in-memory store refuses a rewrite of an event onto an index or an
  idempotency key another event of its room holds, as an insert is
  refused and as Python's stores refuse it (RMK-2555): `update_event`, a
  change's commit writing its target and `write_change_target` wrote it,
  two events then at one index or under one key. Each now fails with
  `StoreError::EventIndexTaken` or `StoreError::IdempotencyKeyTaken`,
  nothing written, a change's commit failing whole. A change whose own key
  is the one its commit gives its target is refused the same way. An index
  a change's target or a target written alone moves to now keeps the
  room's next index past it, as `update_event` already did.
  `roomkit::testing::check_conversation_store` checks the four rows on any
  store.

- A change takes the key its target gives up in the same commit, in the
  in-memory store as in Python's stores (RMK-2557): `commit_event` of a
  change under the key its target held and moved off in that commit
  failed with `StoreError::IdempotencyKeyTaken`. The commit is one write:
  at its end the change holds the key and the target its new one.
  When the change's target is refused too, gone from the room or
  rewritten onto an index or a key another event holds, the in-memory
  store now refuses the target first, as Python's stores do: it
  refused the change's key with `StoreError::IdempotencyKeyTaken`
  where they give `StoreError::EventNotFound`,
  `StoreError::EventIndexTaken`, or `StoreError::IdempotencyKeyTaken`
  naming the target's key.
  `roomkit::testing::check_conversation_store` checks both on any
  store, and that a rewrite onto an index and a key both held by other
  events is refused for its key, as every Python store refuses it, and
  so is an event added there (RMK-2560).

- A room whose `ON_ROOM_CREATED` hook closes the kit is refused once its
  hooks return, as Python's `create_room` (RMK-2535; RFC §12.10.4
  RK-12.10.4-033; the conformance scenarios
  kit-close/a-room-whose-created-hook-closes-the-kit-is-refused-with-kit-closed
  and
  kit-close/a-room-whose-created-hook-closes-the-kit-and-its-store-is-refused-with-kit-closed
  read it). The creation awaits those hooks, and the close spares it and
  runs to its end. The creation then returned the room. It now answers
  `RoomKitError::KitClosed`. The room is stored, and `room_created` is
  never emitted.

- A detach whose channel's `on_room_detached` closes the kit is refused
  once that callback returns, as Python's `detach_channel` (RMK-2535;
  RFC §12.10.4 RK-12.10.4-033; the conformance scenarios
  kit-close/a-detach-whose-channel-closes-the-kit-is-refused-with-kit-closed,
  kit-close/a-detach-whose-channel-closes-the-kit-and-its-store-is-refused-with-kit-closed
  and
  kit-close/a-detach-whose-channel-closes-the-kit-then-raises-fails-with-the-channel-s-error
  read it): the close spares the detach and runs to its end, and the
  detach then answered `Ok(true)`. It now answers `RoomKitError::KitClosed`,
  or the channel's own error when the callback raised too. Its binding is
  removed and its revocation recorded, as before. It neither reads the
  room again nor announces the detach: no `ON_CHANNEL_DETACHED`, no
  `room_channel_detached`.

- A store failure reads in the words of the error the store met, as
  Python propagates that error itself (RMK-2545): `RoomKitError::Store`
  and `StoreError::Unavailable` showed `the store failed`, the record a
  failed call or delivery keeps and an `InboundResult`'s `error` read
  `the store failed: store down`, a tool that raised the failure
  (`ToolError::raised`) said the same, and roomkit-core's
  `LifecycleError`, `MutationError`, `MemberError` and `InboundError`
  showed `the store failed: ErrorRecord { .. }`, where Python's error and
  its message read `store down`. Each now shows the store's words; the
  error the store met stays the source, and a message that follows an
  error with its causes shows those words once.

- A store's or a realtime backend's failure crosses the turn backend as
  the error it met, as Python's `error_record` gives the exception it
  propagates (RMK-2552, HITL bdb03ba5): its class, its words and its
  attributes, its own sources its causes, and a `variant` attribute
  (`Store`, `Realtime`) only a Rust receiver reads. It crossed in a
  `RoomKitError` envelope with that error as its first cause, which a
  Python receiver rebuilt as a `RoomKitError` caused by the error; it now
  rebuilds the error itself (an `OSError` in its words). A Rust receiver,
  local or remote, still rebuilds `RoomKitError::Store` or `Realtime`,
  whatever the kind, and an envelope an earlier version sends is still
  read. What this shape carries with it, as the decision accepted:
  - a Python receiver keeps `variant` on the exception it rebuilds
    (`exc.variant`) and writes it back into the records it sends on:
    executor results, host results, a turn's exceptions;
  - during a rolling upgrade, an earlier Rust receiver reads the new
    records as `RoomKitError::RemoteTurn { kind }`, not `Store` or
    `Realtime`, and keeps `variant` in its core records;
  - `variant` is honoured whatever the kind: a foreign error carrying its
    own `variant` attribute of `Store` or `Realtime` is read as the kit's
    store or realtime failure.

- A failure of the room lock, its admission ticket, a channel, the router
  or the identity resolver reads in the words of the error it met, as
  Python propagates that exception (RMK-2552): `RoomKitError::Lock`,
  `Channel`, `Router` and `Identity` read `the room lock failed: …`,
  `channel sms failed: …`, `the router failed: …` and `the identity
  resolver failed: …`, and roomkit-core's errors showed the record's
  `{:?}` after the same prefixes. The record the core keeps of a store
  failure holds the error the store met as Python's `error_record` does:
  its words alone, that error's sources among its `causes`, where its
  message followed them; crossing the turn backend, they follow it as
  causes of their own, as those of a failure the kit met directly do.
  The records of a lock's, a channel's, the router's and the resolver's
  failure keep the causes of the error they met the same way (`["dns
  failed"]`), where they kept none, and the log lines that name a failed
  call nobody waits for, a timer check and a strategy's uninstall carry
  its class (`error_type`) and, for a channel's, the channel's id, its
  words followed by those causes, as Python's `logger.exception` shows
  the `__cause__` chain.

- A channel data read from JSON whose member holds a value of another
  type (`thread_id: 5`, an `extra` that is no object) is refused naming
  the member, as Python's `ValidationError` names it (RMK-2518): the
  error is `ModelError::InvalidChannelDataMember`, as when such an event
  is written, where it was serde's words, which named no member and
  repeated the value.

- A turn's request, frames and controls, a channel or room call and its
  answer, and an executor's declaration that give a key twice in an
  object are read as Python reads them, the last value at the key's
  first place: roomkit-rs refused them (`duplicate field`), and the
  turn failed with `no_executor` (RMK-2470). A direct
  `serde_json::from_str` of a model stays strict.

- A send whose error is a `ClassedError` carrying `retryable` among its
  attributes, an integrator's or a provider's own error class, is believed
  as Python believes any exception's `retryable` (RMK-2461; the
  conformance scenario
  delivery/an-error-that-says-whether-it-may-be-retried-is-believed-by-the-retries-and-the-breaker
  reads it): `false` is sent once and counts for no circuit breaker,
  `true` is retried whatever the binding's `retryable_errors` names. Only
  a kit error's own word was read, so such an error was retried and
  counted, where Python neither retries nor counts it.

- A send's `retryable` is read through what holds the error, as its class
  is (RMK-2489): a `RoomKitError::Realtime` cause, a `RemoteTurn` error's
  record, the record a `Channel`, `Lock`, `Router` or `Identity` error
  holds, and the error a `ClassedError` classes when it carries no
  `retryable` of its own (a missing recipient under the integrator's class
  says `false`, as Python's subclass of `NoRecipientError` inherits). Such
  an error that said `false` was retried, counted by the circuit breaker
  and reported retryable.

- A failed send's delivery result reads its `code` and `provider_result`
  through what holds the error, as Python reads them off the exception
  (RMK-2496): a missing recipient or a closed kit under the integrator's
  class reads `no_recipient` or `kit_closed`, not the class's name, and a
  provider's refusal under that class or in a realtime failure keeps its
  `provider_result` and message id. A record a `Channel`, `Lock`, `Router`
  or `Identity` error holds is read for the `code` it declares, as for
  its `retryable` (RMK-2489): the record a lock manager raises carries
  what it declares; the records the kit writes of what its router,
  identity resolver or a channel raised carry nothing of it yet. A
  `RemoteTurn` record whose class derives from `KitClosedError` inherits
  its `kit_closed` and `retryable` when it declares neither, and one
  deriving from `NoRecipientError` logs the missing-recipient warning, as
  the integrator's class does.

- A send into another kit fails with what that kit's channel (its parse,
  its attach or its binding's update), router, identity resolver or room
  lock raised, as Python propagates the error itself (RMK-2500): the
  record a `Channel`, `Router`, `Identity` or `Lock` error holds now keeps
  the error's class, its `code`, `retryable`, provider, status, missing
  recipient and provider's answer, where it read `ChannelError`,
  `RouterError` or `IdentityError` and nothing else. A delivery's message
  is the error's own, `rejected`, where it read `channel ws failed:
  rejected`, `the router failed: rejected`, `the identity resolver
  failed: rejected` or `the room lock failed: rejected`. A `RemoteTurn`
  error is retried by the classes of Python's `RemoteTurnError`:
  `RemoteTurnError`, `RoomKitError` and its nearest class Python rebuilds
  with that class's bases, never its own unloaded class; every error
  derives from `object`. A send that failed for good logs `Delivery to
  <channel> failed` once, at the level a provider's status calls for.

- A failed send's delivery result believes only a boolean `retryable`, as
  the retry loop and the breaker do (RMK-2489): an error declaring `0`,
  `""` or `null` reported `retryable: false` after the loop had sent it
  again. Any other value now says nothing, and the result reads
  `retryable: true`, as for an error that declares none.

- A delivery set the kit's close cuts past its grace leaves the room's
  delivery cursor below its index, as Python's does (RMK-2466; the
  conformance scenario
  kit-close/a-set-the-close-cut-holds-the-cursor-until-the-next-process-skips-it
  reads it): another process's lane waits on it for
  `delivery_gap_timeout` (30 s by default), logs the index as declared
  lost, then skips it with `delivery_skipped`. Before, the cursor moved
  past a set that never ended, and nothing outside its caller told it
  was cut.

- A call that commits once the kit's close started, its delivery dropped,
  leaves the room's delivery cursor below its index too, as Python's does
  (RMK-2506; the conformance scenario
  kit-close/a-set-the-close-refused-its-lane-holds-the-cursor-until-the-next-process-skips-it
  reads it). Before, letting the room's lock go moved the cursor past a
  set that never ran, as if it had no delivery.

- A close called from a delivery's own work, a transport's send or a turn
  the delivery runs, leaves the next process no hole, as Python's now does
  (RMK-2422): the delivery set it spares wrote the room's delivery cursor
  once the store was released, so a SQL store refused the write, and a
  process started again on the same store waited `delivery_gap_timeout`
  on that index, then skipped it as lost (`delivery_skipped`). The close
  now moves the cursor past each set it spares, after the indexes the
  room owes, from the start of its last unwind and within it, before it
  releases the store; the set's own write is skipped. A close from outside
  is unchanged.

- A delegation the kit's close finds inside one of the calls that set its
  task up is held by the close, within its grace, until its task,
  announced, has ended cancelled, its `ON_TASK_DELEGATED` and
  `ON_TASK_COMPLETED` observers fired, as in Python (RMK-2223, RFC §23.3
  RK-23.3-087 and RK-23.3-124; the conformance scenarios
  tasks/a-task-announced-as-the-kit-s-close-began-ends-cancelled-before-it-runs
  and the three tasks/a-delegation-the-close-holds-* read it). Once that
  call returned, the close left its grace before the task was announced
  and refused both observers; the scenario passed only when the delegation
  won the race. The hold ends at the close's cut, so the close's bound
  stays its grace. A `delegate` future kept but no longer polled after
  such a call holds the close for its whole grace, a case Python's tasks,
  always driven, do not have.

- A delegation that resumes once the kit's close sealed it is refused with
  `RoomKitError::KitClosed`, as Python's `KitClosedError` (RMK-2491,
  RMK-2492; RFC §12.10.4 RK-12.10.4-033; the conformance scenarios
  tasks/a-delegation-whose-shared-channel-s-attach-closes-the-kit-is-refused-with-kit-closed
  and
  tasks/a-delegation-resuming-before-its-announcement-once-the-close-sealed-the-kit-is-refused
  read it). A close called from one of its setup calls, which spares it,
  left its next write refused, and the call answered the store's failure
  (`RoomKitError::Store`); any kit call whose write the sealed kit refuses
  now answers `KitClosed`. One past its last setup call as the close ran
  to its end was announced after the close, its task ended cancelled, and
  `delegate` returned it; its announcement is now refused, the task never
  announced, and its child room marked failed, as a preparation that
  fails, where the store still takes the write.

- The kit's close waits for a delegation's announcement reading its parent
  room's context, in flight as the close goes to release the store, until
  its last unwind ran out, as Python's resource lease (RMK-2528; RFC
  §12.10.4 RK-12.10.4-031): it released the store under the read, which a
  SQL store then failed. A read still in flight once the unwind ran out is
  named in a warning, the store released under it; one asked once the kit
  is sealed is refused with `RoomKitError::KitClosed`. A close that finds
  such a read takes up to its last unwind's second more.

- A call that resumes once its own work closed the kit, whose store the
  kit owns, is refused with the close's error, not the released store's,
  as in Python (RMK-2534; RFC §12.10.4 RK-12.10.4-033; the conformance
  scenarios
  kit-close/a-send-whose-hook-closed-the-kit-is-refused-with-kit-closed-not-the-released-store-s-error
  and
  kit-close/an-inbound-message-whose-hook-closed-the-kit-is-cut-not-failed-by-the-released-store
  read it): a run's store read once the kit is sealed is refused, so
  `send_event` fails `RoomKitError::KitClosed` and `process_inbound`
  returns blocked `kit_closed`, where both failed with the store's error.
  The close also waits for a run's store read in flight, within its last
  unwind, as for a delegation's announcement.

- A delegation whose announcement's read of its parent room returns once
  the kit's close sealed it, the store released under the read, is
  refused with `RoomKitError::KitClosed`, as in Python (RMK-2524; RFC
  §12.10.4 RK-12.10.4-228; the conformance scenario
  tasks/a-delegation-whose-announcement-read-returns-once-the-close-sealed-the-kit-is-refused
  reads it): its task was announced past the seal, then ended cancelled
  and its child room written. It is now refused as a delegation resuming
  after the close before its read: its task is never announced, and its
  child room is marked failed where the store still takes the write.

- A refusal its provider declares final (`retryable: false`) no longer
  counts for its channel's circuit breaker, as in Python (RMK-2413; the
  conformance scenario
  delivery/a-refusal-its-provider-declares-final-neither-opens-nor-resets-its-channel-s-breaker
  reads it): the breaker is shared by every room on the channel, and five
  wrong numbers in five rooms opened it, every other room's send then
  failing `circuit_breaker_open`. Such a refusal now neither opens the
  breaker nor resets its count, and gives back a half-open breaker's
  probe, as a missing recipient's already did: the breaker stays half-open
  and the next send is its probe (the scenario
  delivery/a-probe-refused-as-final-leaves-the-breaker-half-open-for-the-next-delivery).
  A failure that may be retried, a timeout, a 5xx or a refusal that
  declares nothing, still counts. A provider that marks a revoked
  credential (401, 403) final no longer opens the breaker either: each
  send is tried and refused.

- Every store refuses an event whose `channel_data.extra_data` holds a
  member's key with a value the member does not take (`thread_id: 5`, an
  `extra` that is no object), nothing written and no index taken, at each
  write: an add, a commit, a commit's target, an update, a change's target
  written alone (RMK-2471). Before, the in-memory store kept it and only a
  later write of the event as JSON failed. Python's `ChannelData` refuses
  that value when built. The refusal is a new public variant,
  `ModelError::InvalidChannelDataMember { name, takes, got }`, carried as
  `StoreError::Value`; `ModelError` is `#[non_exhaustive]`. It names the
  member, what it takes and the JSON type it got (`a number`), never the
  value, which may be a provider's payload or a secret; the event's write
  as JSON fails with the same message.

- An AI channel sizes an author's `data:` URI image without `;base64` by
  the octets it percent-encodes (RFC 2397), and `ImageResult::new` reads
  its base64 marker as `parse_data_uri` does, as Python's now do
  (RMK-2419). The 5 MiB bound read every payload's length as base64: a
  5 MiB image with a sixth of it escaped read as unavailable, and a 6 MiB
  one written plain was sent. `ImageResult::new` looked for `;base64`
  anywhere in the header, in lower case: it refused `;BASE64` and took
  `;base64;x=y`, which `decoded()` reads as text.

- A room's ACP session whose setup a cancel or a steering `Cancel` cut is
  closed before the room's next session opens, as in Python (RMK-2417;
  the conformance scenarios acp/steer-during-configuration,
  acp/steer-during-rebuild-configuration and
  acp/cancel-during-rebuild-configuration read that order): the opening
  that set it up keeps the room's opening lock until the agent answered
  the close. Before, the close was sent in the background and the next
  turn could open a session first.

- A room's ACP session whose setup the agent refused is also closed before
  the room's next session opens when a cancel lands while that close
  waits, as in Python (RMK-2472): the close runs in a task of its own,
  which keeps the room's opening lock until the agent answered it, and
  the cancel ends only the turn's wait. Before, the cancel let the lock
  go, and the next turn could open a session before the close was
  answered.

- Closing a room's ACP session no longer waits for the close of a session
  whose setup a cancel cut or the agent refused, and closing the channel
  stops that close, as in Python (RMK-2472): the close runs in a task kept
  as the room's release, which the room's next opening waits for, and no
  longer holds the room's opening lock. Before, `close_session` waited for
  the agent's answer, without bound if it never came, and the close
  outlived the channel's with a connection that never ended its requests.

- A second cancel ends a standalone ACP turn that waits for the close of
  the session its cancelled setup cut, as in Python (RMK-2481): the close
  is sent, and the turn no longer waits for the agent's answer. Before,
  the turn waited for that answer, without bound if it never came, and a
  second cancel did not reach it.

- Two cancels in a row while a standalone ACP turn's session is set up
  end the turn as one cancel after the other does, as in Python
  (RMK-2503): the second ends its wait for the cut session's close, which
  is still sent. Before, the turn's preparation cleared the second before
  waiting, and the turn waited for the agent's answer to that close,
  without bound if it never came.

- A turn that reaches an ACP channel once it is closed fails with
  `RuntimeError` "ACPChannel is closed", as in Python (RMK-2504). It
  ended as cut, "The turn ended in the middle of its stream"
  (`TurnLinkError`). A turn the close cuts while it waits for a held
  release of its Room's session still ends that way, in both.

- An ACP channel's close sends a standalone turn's own session/close
  first and no longer waits for its answer, as in Python (RMK-2515): the
  transport's close ends it. A close that cut a standalone turn's held
  setup, the agent holding that session/close, waited the shutdown grace
  (5 s) for it.

- `parse_data_uri` reads a payload as base64 only where the header's last
  parameter is `base64`, and percent-decodes any other, as RFC 2397 has it
  and as Python's now does (RMK-2407). Every payload was read as base64:
  `data:text/plain,abcd` gave three other bytes, and
  `data:text/plain,caf%C3%A9` or `data:image/png,%89PNG...` was refused, so
  an AI provider failed the turn of such an image. Base64 payloads read as
  before; base64 written without the marker no longer is:
  `data:image/png,iVBORw0KGgo=` gives its 12 ASCII bytes, where it gave the
  8 of a PNG signature.

- A turn tap records a request as its executor elsewhere is handed it
  (RMK-2424): a turn cut once its rows were read and before its submit
  was recorded, though never submitted. Such a turn now records nothing,
  as one cut while its rows are read does.

- The request a turn tap records carries `channel_rows`: empty for a turn
  the kit's own executor runs, the rows the owner read for an executor
  elsewhere (RFC §1.4, §10.6.3, RMK-2409).

- A realtime call that muted the input unmutes it before the channel counts
  the call done (RFC §12.4, RMK-2423), as Python does. Before, a drain of the
  session's calls on several workers could return with the input still muted.

- A `TurnRequest` written with serde carries `channel_rows` when it is
  empty, as Python writes it (RFC §1.4, §10.6.3, RMK-2400). Before, the
  member was left out of the request of a turn that reads no rows of its
  own; a reader took it as empty.

- A rich text, a media's caption and a native edit's new content are cut to
  the channel's `max_length` as a text is (RFC §6.6, RMK-2379), as in
  Python: a rich text's body, with no regard for its markup, and its plain
  text, its buttons, cards and quick replies kept; a caption; an edit's new
  content by the same rules, a composite's parts included. Before, each
  reached the channel whole. A template is still never cut.

- A system notice's body is cut to the channel's `max_length` as a text is
  (RFC §6.6, RMK-2375), as in Python: alone or as a part of a composite,
  ending with `...` from four code points, its code and data kept.
  Before, it reached every channel whole, past the limit a transport
  sending its body declares.

- When a realtime tool closes the kit, asynchronous tool hooks receive the
  cancellation of other active calls before shutdown cuts those hooks. They
  also receive the result of a spared handler the close waited for (RMK-2423).

- A skill an MCP server points to by its URI is reached with nothing listed
  (RFC §24.7, RMK-2312), as in Python: a registry that registered a server
  keeps `activate_skill` on its channels when the server lists no skill
  (`has_entries`), and `load_skill`, `read_file`, `activate_skill` and
  `read_skill_reference` take the skill named by the URI the server's
  instructions give, after the label (`hf:skill://refunds/SKILL.md` loads
  `hf:refunds`); the served-skills preamble says so where the registry can
  ask the server for it, not in a copy narrowed to some names. Before, an
  empty listing left the model no skill tool, and that URI sent `skills/get`
  for `.../SKILL.md/SKILL.md`. A name that is no skill's
  (`hf:refunds/SKILL.md`, `hf:a/../refunds`, `hf:skill://refunds`) is now
  refused without asking the server.
- An MCP tool listed for its app alone no longer reaches the model (RFC
  §21.2, RMK-2298): a tool whose `_meta.ui.visibility` is a list naming no
  `"model"` is left out of `get_tools()` and `tool_names()`, and no tool
  handler runs it, `gate_discovery: false` included, as MCP Apps requires;
  the model was offered it, and its calls ran. `tool_meta()` still holds it,
  so the host can check the app may call it, and `call_tool` relays the
  app's calls. It counts toward the 512 tools a listing keeps.
- A host holding a room's lock (`lock_manager().locked`) that delivers
  into that room gets its outcome at once, `sent` with `turn_complete`
  false, as Python's (RFC §10.1 step 18, §13.5, §22.2, RMK-2262): the
  publication was stored, then `deliver` waited for good, its delivery
  waiting in the room's lane for the host's release. A delivery handle's
  wait from such a host returns unwaited, and its cancel is refused with
  `RoomKitError::Runtime`, as from a hook under the room's lock.
- What a host holding a room's lock delivers or sends into that room
  reaches the room's other channels while the host still holds the lock,
  as Python's (RFC §22.1, §13.5, RMK-2295): its delivery waited in the
  room's lane for the host's release. The room's agents start their turns
  on it there too; their answers commit once the host released the lock.
  A release's answer made under a host's lock still waits for it (RFC
  §11.7.6).
- A host holding a room's lock that regenerates its last answer
  (`regenerate_response`) has the agent's turn start while it still holds
  the lock, as Python's (RFC §13.5, RMK-2311): the turn waited in the
  room's lane for the host's release. Its answer commits once the host
  released the lock. A release's answer made under a host's lock still
  waits for the release, then takes the room's lock to commit, as every
  answer does: it committed with no lock taken.
- A locked hook's body that regenerates its room's last answer
  (`regenerate_response` from a `SYNC` `BEFORE_BROADCAST` hook) has the
  agent's turn start while the body still runs, as Python's (RFC §13.5,
  RMK-2322, RMK-2330): the turn waited in the room's lane for the hook's
  section to end. Its answer takes the room's lock and commits after the
  hook's event, as before. A hook on a pass in the round of a set the
  room's lane ran (the set's buffered answer, or an event that answer's
  work sent or injected) still has the turn wait for its section, where
  Python's waits for the whole round; a hook on an event a message's own
  pass injected, on a delegated task's answer or on a streamed answer's
  row does not, whatever the event responds to. A release's answer made from a hook still waits for the
  hook's work (RFC §11.7.6).

- An ACP channel's `context_contributor` is handed the room whole, as host
  code reads it and as Python's is (RFC §7.5 rule 8, RMK-2271): a row the
  room refused and one hidden from the agent are in its `RoomContext`,
  which held the agent's view. The catch-up the agent is sent still leaves
  both out. A turn's request now carries the room whole, and its executor
  hands the channel the room as it may know it, unless the channel filters
  the room for itself, as the ACP channel does.

- A hook on a host-built executor that reads the context its turn was
  handed reads it whole, as host code reads it and as Python's does (RFC
  §7.5 rule 8, RMK-2271): one fired outside a turn, between two of an ACP
  agent's prompts, reads the last turn's context with a row the room
  refused and one hidden from the agent in it, where it read the agent's
  view, and so does a tool hook that such an executor's turn fires with
  the context it started on.

- A request over MCP stdio whose answer passes the 4 MiB bound fails at
  once with `McpError::Call` (`exceeded the 4194304 byte limit`), the
  connection going on, as Python's (RFC §21.2, RMK-2261): the line was
  dropped unread and the request waited for its call's bound, 30 s by
  default. A line past the bound that answers no request is still dropped,
  with a warning now, and a message of exactly 4194304 bytes, dropped
  before, passes.

- A host holding a room's lock, taken from the kit's manager
  (`RoomLockManager::locked`), that delivers into another room through a
  `Queued` strategy while another caller drains it delivers at once,
  unbatched, as Python does (RFC §22.2, RMK-2259): it waited behind the
  drain, for good when a request queued ahead of it was for the room it
  holds.

- The ASYNC hooks of `OnSpeakDecision` observe the event decided on, the
  room and the channel as the channel holds them, with the decision that
  stands (RFC §6.4, RMK-2246): a SYNC hook's MODIFY whose payload named
  another event, room or channel had those reach them. Only the decision is
  read off a MODIFY, as Python does.

- A binding's retry policy reads a failed send's Python class chain as
  Python does (RFC §13.2, RMK-2243): an error a channel raises under a
  class (`ClassedError`) is matched by that class, where it read as
  `ChannelError`, and a class Python knows by the bases Python gives it.
  A built-in class, raised by the kit or recorded from a channel
  (`TimeoutError`, `RuntimeError`, `TypeError`, `AssertionError`,
  `OSError` and its subclasses, `KeyError`, `LookupError`,
  `CancelledError`, and a `ValueError` recorded from a channel), no
  longer matches `RoomKitError`; `TimeoutError`,
  `PermissionError`, `ConnectionError` and `FileNotFoundError` now match
  `OSError`, and `KeyError` matches `LookupError`.

- A memory's summary reads every content by its text form (RFC §6.6,
  RMK-2241), as Python's now does: the summarizer read a location as
  Python's `str()` of it (`type='location' latitude=45.5 …`), a template
  without a body likewise, and a rich text as its markup; it now reads
  `[Location: Office (45.5, -73.6)]`, a template's body or `[Template:
  <id>]`, a rich text's plain text, an edit as `Correction: …` and a
  delete as `[Message deleted]`, while a tool call's row keeps its
  arguments and result.

- A background task whose worker answered only blanks no longer wakes the
  notified agent (RFC §23.3 step 8, RMK-2219): it completed with nothing to
  say, which a relayed hand-back read as something to say, so the agent was
  handed a blank result and opened a turn on it, while a posted one already
  posted nothing. Both now skip it, as Python does.

- A discussion turn whose end is recorded as its driver stops still tells
  `TurnEnded`, once (RFC §19.7.5 rules 6 and 17, RMK-2191), where a stop
  (an uninstall, the kit closing) that landed while the driver recorded the
  turn's end dropped the announcement: a hook following `OnSpeakQueue` never
  saw the turn end. As in Python.

- A steering `Cancel` aborts a generation whose provider has not handed its
  next event yet (RFC §21.3, RMK-1764), where the turn waited for that
  event: a Stop pressed while a model was still reasoning before its first
  word, or while a provider was slow, held `process_inbound` until the
  provider spoke. The read is cut at once, a retry's backoff and the
  router's choice of another provider included, and the turn ends
  `cancelled`, nothing more of its answer stored, as in Python.

- An event `send_event` injects names the provider its call names, none when
  it names none (RFC §5.2, §10.5, RMK-2191), where it took its channel's
  `provider_name`: an agent's injected reminder carried its model's
  provider, an SMS channel's its vendor's, as no event Python injects does.
  `SendEventOptions::provider` and `DirectEvent::provider` say so.

- A turn's history replays an oversized result's placeholder whose result
  the room no longer stores as the result's size alone (RFC §6.4, §21.5,
  RMK-2191),
  where it offered the stored id, which nothing then reads: an agent that
  left the room and joined it again, or a kit started again, spent a round
  on a `read_stored_result` that found nothing. The turn's footprint
  measures it the same way, as in Python.

- A message that expired while step 2 created its room starts no session
  (RFC §10.1 step 2, §13.6, RMK-2175), its caller gone or its
  `process_timeout` passed while the creation's hooks ran: no
  `session_started`, no `ON_SESSION_STARTED` hook, as in Python. The room is
  still completed and attached. Both emitted `session_started` and fired the
  hooks: a dropped call by an earlier decision (gap G-068), reversed on
  2026-11-27, and a call past its deadline before it was refused
  `process_timeout`.

- A message `WebhookMeta::to_inbound` builds keeps the provider's id as
  its `provider_message_id` and the webhook's payload, unmodified, as its
  `raw_payload`, as in Python (RFC §5.2, §8.1, RMK-2190): `process_webhook`
  stored the message with neither, its source's `raw_payload` empty, the
  provider's id only in `external_id` and the idempotency key, which keep it.
- `read_skill_reference` reads a reference's name as Python does (RFC
  §24.6, RMK-2197): normalized (NFKC) before it is checked and opened, so a
  full-width separator, root or drive is refused as the one it normalizes to,
  and a name of other characters (a space, a letter outside ASCII) is read,
  and named among an activation's references, where it was refused unless
  it held only `[A-Za-z0-9._-]`.
- An ASYNC hook a turn executor fires on one of the turn's triggers
  (`ON_AI_RESPONSE` among them) calls at least as deep as the turn's
  response, and an event it sends through the turn's host is that deep, as
  in Python (RFC §8.3, RMK-2169). On an executor apart from the room's
  owner, such a hook's send was at depth 0.
- An instruction of the application that comes while the turn another
  instruction opened runs waits a turn of its own (RFC §6.4, §10.1.1 rule 6,
  RMK-2146). With `steer_room_turns` it was handed to the running turn as a
  message under a speaker's label, its runtime mark read as a copy: a
  delegated task's result that came while the agent told another's read as a
  participant's words.
- Each row of an agent's response carries the instant it was written, as in
  Python (RFC §5.2, RMK-2096), where every row carried the `created_at` of
  the event the response answers: a streamed response's rows, and the rows a
  turn run outside a kit returns.
- Two voices a channel's diarization labels on one sender's stream
  (`metadata.speaker_label` in its `speaker_epoch`) are two speakers, as in
  Python (RFC §6.4, §12.2.3, RMK-2026): the model reads each of their turns
  under its name, where they counted as one speaker and read unlabelled
  unless a participant record named them.
- A local skill's unquoted `allowed_tools` or `requires` name that YAML
  keeps as a text gates that name, and one YAML types refuses the skill, as
  in Python (RFC §24.1, RMK-2194): the reader refused any spelling close to
  a number, a date or a boolean, so `yEs`, `08`, `1e5`, `0:30`, `10-20` and
  `2026-1-5` refused the skill, and it gated `0b_`, which YAML reads as a
  number. A tag on a name still refuses the skill.

### Security

- `serde_json` 1.0.157 at least: an earlier one could overflow the stack on
  JSON a peer wrote, an MCP server's message included (RUSTSEC-2026-0650,
  RUSTSEC-2026-0649, RMK-2622).

- **BREAKING — a local skill's `allowed_tools` or `requires` value or item
  that YAML reads as a key refuses the skill**, as in Python (RFC §24.1,
  RMK-2194): `Parsing failed for <skill>: the frontmatter's allowed_tools
  cannot be read line by line`. An unquoted text holding a colon before a
  space or a tab, or ending with one, was gated as one name: an item
  `- issue_refund: money` gated a tool named `issue_refund: money`, and left
  the tool named `issue_refund` open to the model before any activation.
  An unquoted entry of a `[a, b]` list starting with `?`, which YAML reads
  as an explicit key (`[lookup, ?admin]`), is refused alike, where it was
  gated as `?admin`. Migration: quote a tool name that holds a colon,
  `allowed_tools: ["issue_refund: money"]`, or put the note in a comment,
  `- issue_refund  # money`; quote an entry starting with `?`,
  `['?admin']`, or write it as a block item, `- ?admin`.

## [0.3.0] — 2026-11-22

### Added

- `RoomKitOptions::close_grace`, Python's `close_grace=5.0`: the one grace
  the kit's close gives its running work before it cuts it, where it was a
  fixed 5 s (RFC §12.10.4).

### Changed

- **BREAKING — a sender whose name reads like an earlier sender's is labelled `Alice (2, not Alice)`**, where the label was `Alice (2)`, as in Python (RFC §6.4, RMK-1835): under the rank alone a model took the later sender for the first more than one time in two. The name after `not` is the label's own, cut within 24 characters. The second nameless sender of a channel keeps `@sms1 (2)`, and the speaker note is unchanged.
- **BREAKING — with `steer_room_turns`, a running turn reads only its own author's next messages**, where it read anyone's, as in Python (RFC §6.4, RMK-1840): someone else's message, read inside a turn that runs in its author's name and role, had its request served under them. It now waits a turn of its own. Someone else is another sender, or the same sender id under another name.
- A tool call whose arguments do not fit its schema is refused naming every
  one of them, where it named the first, as in Python: the required
  arguments missing, the ones a closed schema does not declare, then each
  argument of another type, joined by `; `, several of a kind in one reason
  (`missing required arguments 'title', 'steps'`). A call with one argument
  that does not fit reads as before (RFC §21.1, RMK-1848).
- **BREAKING — a local skill's frontmatter value written as a plain YAML
  scalar is kept as Python keeps it**, the text Python's `str()` writes of
  the value YAML 1.1 types it to, where it was kept as written (RFC §24.1,
  RMK-1579): `true`, `yes` or `on` as `True`, `0x10` as `16`, `012` as
  `10`, `1.` as `1.0`, `3.10` as `3.1`, a time as Python writes it, in
  `extra_metadata` as in the four fields `SkillMetadata` reads, list items
  too. A quoted value and a block scalar keep their text, and a
  frontmatter YAML does not read (such as one holding `Use when: asked` or
  a leading glob), which Python reads line by line, is read untyped as
  before. Migration: quote a value whose text matters (`version: "3.10"`).

### Removed

- **BREAKING — the model providers left this repository.** `roomkit-openai`
  (with its DeepSeek, MiniMax and Kimi providers), `roomkit-anthropic` and
  `roomkit-provider-http` are no longer crates of the engine. The providers
  are in [roomkit-providers](https://github.com/roomkit-live/roomkit-providers),
  built on the engine's provider contract (`roomkit_ai::AiProvider`):
  `roomkit-providers-openai` holds `OpenAi`, `DeepSeek`, `Kimi` and `MiniMax`,
  `roomkit-providers-anthropic` holds `Anthropic`. The engine keeps the
  contract, `MockAiProvider`, and the Chat Completions renderer with its
  dialects (`chat_messages`, `ChatDialect`).
- The fourteen examples that ran an agent on a provider moved to
  roomkit-providers (`rust-examples/`) with what they shared, the WebSocket
  service and its browser page among them.
- The conformance runner writes a scripted model's `chat_dialect` with the
  engine's own renderer, for the Chat Completions dialects (`openai`,
  `openai_thinking_field`, `deepseek`, `minimax`, `kimi`). The two shared
  scenarios that read Anthropic's rendering
  (`reasoning/signed-blocks-and-tool-results-replay-in-order`,
  `reasoning/a-block-without-a-signature-is-not-replayed`) are known
  failures here: roomkit-providers holds that rendering and tests it.

### Fixed

- `ErrorClasses::record` preserves the original class, attributes and causes
  of an error read from a delivery stream.
- An ACP turn cancelled while the agent's permission request waits on its
  decision answers that request `cancelled`, as ACP requires of a client
  that cancels a prompt, and as in Python (RFC §6.4, RMK-423): the external
  tool handler's decision is dropped, even one made as `session/cancel`
  goes out or when the turn's caller is dropped, where the agent got the
  reject option once the handler withdrew, or the handler's answer whenever
  it came. A handler's pending `process_tool_call` future is now dropped. The
  call is reported once, cancelled, and the handler hears of it through
  `on_tool_cancelled`, a call the agent never announced included, which was
  reported nowhere (RFC §9.3).

- A turn on another executor reads its channel's private history once.
  If that read fails, the turn runs with the room conversation and an empty
  set of private rows (RFC §10.6.5, RMK-1887).

- Email senders accept a case-insensitive `mailto:` prefix and preserve
  unrecognized addresses verbatim. Phone numbers accept Python's whitespace
  separators, including tabs and non-breaking spaces (RMK-1825).

- A declared agent reports going offline when the room saw its remote worker
  come online and leave between registry polls (RMK-1796).

- `validate_public_url` refuses an address of the shared address space
  (`100.64.0.0/10`, RFC 6598: carrier-grade NAT and overlay networks) and a
  site-local IPv6 address (`fec0::/10`), written or resolved, as
  `non-public`, as in Python (RMK-1876). It refused loopback, private,
  reserved and multicast addresses and let these through:
  `https://100.64.0.1/` was accepted.

- A `deliver` is no longer put to the identity resolver, as in Python (RFC
  §11.6, RMK-1874). The framework's own message was resolved like a
  stranger's: with an `ON_IDENTITY_UNKNOWN` or `ON_IDENTITY_AMBIGUOUS` hook
  that challenges such senders, the host's own delivery was challenged and
  blocked, and the agent it addressed never ran; under a resolver answering
  PENDING it was stored under a `pending-…` id, with a participant record
  for the framework's sender. The framework knows its own message by where
  it comes from, not by the sender `system`: a message a caller writes under
  that name is resolved as before, an instruction sent through
  `process_inbound` included. An application whose kit runs identity hooks
  sends its own instructions with `deliver` and its `instruction` option.

- A phone channel writes a number dialled with `00` and the trunk prefix
  `(0)` after its country code, `0033 (0)6 12 34 56 78`, as `+33612345678`,
  and an international number of six digits or fewer, `+12 34 56`, as
  `+123456`, as in Python: the first kept its `0`, the second was kept as
  written (RFC §5.7).

- A file outside a channel's `supported_media_types`, or over its
  `max_media_size_bytes`, reaches it as its text form, alone, in a composite
  or as a native edit's new content, as in Python (RFC §5.8).
- A first post made from the room's work past its cascade's reentry budget (from a delivery, a turn or an ASYNC hook's body, under the room lock, or in an off-lock hook's body) is stored `BLOCKED` with `reentry_loop_cap` and binds nothing: its pass is drawn before the host channel's attach, as in Python (RFC §10.5). A replay of its key binds nothing either.
- A post into a closed room the host channel was detached from raises `ChannelNotFound`, the revocation read before the room's status, as in Python.
- A post into a closed room that never bound the host channel emits `room_refused_event`, as the refusal of a later post does (RFC §5.1, §10.5).
- A room a first message opens takes the kit's default strategy before its `ON_ROOM_CREATED` hooks, whose context holds the agents it attached, as in Python (RFC §9.2, §10.1 step 2, §19.7). A set-up that fails fails the message, with a store error where Python raises the set-up's own (RMK-1811).
- The rows of a streamed answer take the thread parent of the message they answer, rooted as each row commits, as in Python: they were posted at the top level (RFC §10.1 step 8).
- An edit or a delete whose target the store no longer holds at its commit fails whole with `RoomKitError::EventNotFound`, as in Python: it failed with `RoomKitError::Store` (RFC §10.3, §14.3).
- A local skill whose `SKILL.md` declares one of the Agent Skills
  invocation keys RoomKit does not read (`disable-model-invocation`,
  `user-invocable`, `context`, `agent`) is discovered, the key kept in
  `extra_metadata`, where discovery refused it, as in Python (RFC §24.2,
  RMK-1579).
- An AI or ACP turn returns once its `ON_AI_RESPONSE` hooks have their room
  context and have started, as in Python: on a store whose reads suspend
  (PostgreSQL), they read it in a task of their own after the turn, and a
  later turn's hooks could start first (RFC §9.3, RMK-1914).

- A call made to the kit under a room lock the host holds returns, as in
  Python (RFC §9.5.1, §13.5, RMK-1828): with a built-in lock manager,
  `manager.locked(&room_id)` then `kit.send_event` for that room waited for
  the lock its own caller held, and only a `process_timeout` ended it. The
  call now runs on a budget of its own, and the events its hooks inject
  commit once the host has released the lock.
- A turn's `ON_TOOL_CALL` hooks and its tool observers read the room when
  they fire, as in Python, where they read the context their turn started
  with (RFC §9.3, RMK-1837): a hook saw none of the metadata written during
  the turn. When that read fails, the hooks and the observers do not run,
  the call keeps its handler's outcome, and its `tool_call` framework event
  still reports it once.
- An executor in a process of its own sends `accepted` before the turn's
  work starts, as in Python, where it sent it once that work first yielded
  (RFC §10.6.8, RMK-1873): a turn busy with its CPU from its start for
  longer than `TurnTimeouts::accept` was failed `executor_lost` by its
  owner.

### Security

- `Skill::read_reference`, `LoadedSkill::read_reference` and the local
  skills of `SkillRegistry::read_file` read a reference through the handle
  their check opened, as the model's reader and the loading of `SKILL.md`
  already did, where they read the path again by its name: someone able to
  write into the skill could swap the file for a link out between the two
  and have a file outside the skill read (RFC §24.6, §17.8, RMK-1008). A
  file that changed while it was read, or whose place `/proc/self/fd`
  cannot give on Linux, is refused as a `SkillFileError::Path`.
- A delegated task's `context` no longer writes how its worker's turn
  ended, as in Python (RFC §23.3, RMK-1418): the result's metadata started
  from the context, so a `delegate_task` call whose model put
  `loop_end_reason`, `error_reported` or `turns` in it had a completed task
  read as cut short, a failure read as already reported, or a turn record
  its worker never had, on the result and on `ON_TASK_COMPLETED`. Those
  three keys are the framework's: a context's are dropped, and the
  framework writes its own.
- **`url` 2.5.9** fixes RUSTSEC-2026-0592: the workspace requires it, where
  `url = "2.5"` admitted 2.5.8, which `cargo deny` now refuses (RMK-1958).

## [0.2.0] — 2026-11-18

The second release of roomkit-rs brings most of the Python implementation's
text side to Rust: a PostgreSQL store, the native Anthropic provider and three
more OpenAI-compatible vendors, the Agent Client Protocol channel,
orchestration strategies, delegation and background tasks, identity
verification, human input, memories, Tool Search, and turns run by separate
workers over Redis. Its public API still mirrors Python's, now checked against
roomkit 2eff9ec3 (after 0.115.0). Read the **BREAKING** entries under Changed,
Removed and Security before upgrading from 0.1.0. Applications that use
`roomkit-postgres` must patch the PostgreSQL driver in their workspace's root
`Cargo.toml`, as the README's [PostgreSQL driver](README.md#postgresql-driver)
section shows. A SQLite file opened by 0.2.0 moves to schema version 14, which
0.1.0 refuses to open: back it up before upgrading.

### Added

- **`roomkit-postgres`: a PostgreSQL store, a lock manager across processes
  and a knowledge source**, on Python's tables and advisory-lock keys, so
  processes of both implementations share one database: `PostgresStore`
  (`init`, `migrate`, `POSTGRES_SCHEMA`, `POSTGRES_SCHEMA_VERSION`),
  `PostgresAdvisoryLockManager` and `PostgresKnowledgeSource` for
  `RetrievalMemory`. A call its caller drops cancels its statement on the
  server, and `ConversationStore::connection(work)` keeps one connection for a
  sequence of store calls; a pool you supply must provide
  `PostgresStoreOptions::cancel_query`. **Applications must [pin the patched
  driver in their root manifest](README.md#postgresql-driver)** until the
  cancellation fix ships upstream. `init` refuses a database still on Python's
  legacy v1 (JSONB-blob) schema; `migrate` moves it to the current schema only
  with `MigrateOptions::confirm` set, and drops every v1 table: back that
  database up first.
- **PostgreSQL connection strings read as Python's asyncpg reads them**: Unix
  sockets before `localhost`, host lists, `PGHOST`/`PGPORT`, `~/.pgpass` and
  `PGPASSFILE`, and a 60-second bound per connection. Parameters asyncpg does
  not read (`hostaddr`, `connect_timeout`, `keepalives*`, `channel_binding`,
  `load_balance_hosts`) go to the server as settings, which refuses them, and
  `tcp_user_timeout` is the server's setting, in milliseconds.
- **`roomkit-anthropic`: the native Anthropic Messages provider**, with
  streamed text, images, signed reasoning, tools, structured answers, prompt
  caching, model discovery, per-turn credentials and deferred tools that keep
  their declarations stable across rounds.
- **DeepSeek, MiniMax and Kimi providers** in `roomkit-openai`
  (`DeepSeekAiProvider`, `MiniMaxAiProvider`, `KimiAiProvider`), on the
  vendor's API or behind a base URL, with their catalogues, reasoning replay
  and usage counters; a counter the server leaves out stays unknown instead of
  reading 0.
- **`OpenAiConfig` options**: `max_retries` (0 by default) for retries on
  connection failures, timeouts and retryable statuses; `thinking_field` for
  servers that read earlier reasoning from a named field
  (`reasoning_content`); `supports_reasoning_effort_with_tools` for servers
  behind a `base_url`. `AiProvider::list_models` lists the models an endpoint
  reports.
- **`roomkit-acp`: an Agent Client Protocol agent as a room's intelligence
  channel.** `AcpChannel` spawns an external coding agent
  (`StdioAcpTransport`) or reaches it through your `AcpTransport`, with one
  session per room; it streams the agent's text, thoughts, plans, tool updates
  and usage to the room, prompts it with host context and the conversation it
  missed, and records each turn. It takes the agent's name, role and
  description, used by discussions.
- **ACP session lifecycle, permissions and detach**: initial and host
  configuration through `channel_call`, fixed or per-room MCP servers and
  additional directories on every session, steering and cancellation by turn,
  external tool handlers with approval hooks, rejected permissions kept in
  tool outcomes, one rebuild after an authorized transport refusal, and
  sessions closed on detach without waiting for the agent. Tool arguments,
  results and progress reach room subscribers only with
  `publish_tool_call_text`.
- **Outbound URL validation in `roomkit-provider-http`**, with configurable
  schemes and DNS checks: one unambiguous authority, an ASCII host name
  (Punycode for internationalized domains) and no IPv6 zone identifier.
- **Memories for AI channels**: `AiChannelOptions::memory` takes a
  `MemoryProvider` (`SlidingWindowMemory` by default); `BudgetAwareMemory`,
  `SummarizingMemory` and `CompactingMemory` fit the history to the model's
  window, summarizing what they drop and counting the turn's footprint,
  replayed tool rounds included; `RetrievalMemory` searches
  `KnowledgeSource`s. `MemoryProvider::compact` lets a memory shorten history
  after each tool round; `MockMemoryProvider` and `MockKnowledgeSource` serve
  tests.
- **Model reasoning**: `thinking_budget`, `enable_thinking` and
  `reasoning_effort` per channel, per turn or per binding; reasoning in the
  stream (`StreamItem::Thinking`), in `ON_AI_THINKING` once per closed block
  with its text, and as `THINKING_*` ephemeral events (text only with
  `publish_thinking_text`). A round's reasoning goes back to the model within
  the turn on providers that replay it, but never in a Chat Completions
  request, and on Chat Completions a `<think>` tag is reasoning only when it
  opens a generation.
- **Tool Search**: past `AiChannelOptions::tool_search` thresholds, a turn
  declares its pinned tools plus `find_tools` and `list_tools`, and a tool
  found or used stays declared for the room's next turns. `AiTool::tags` feeds
  the search.
- **Response schemas**: `response_schema` on a channel, a turn or a binding
  holds the answer until it checks against the schema, as a strict
  `json_schema` on Chat Completions or `text.format` on Responses; a provider
  without support refuses before the request (`ResponseSchemaError`).
- **Model catalogue and turn budgets**: `ModelInfo`, `ModelPricing`,
  `AiProvider::available_models`, `catalog_entry` and `context_window`;
  `AiChannelOptions::turn_budget_tokens` and `turn_budget_usd` end a turn past
  its budget, and a priced budget refuses a model with no price
  (`AiError::UnpricedModel`).
- **Provider routing, retries and fallback**: `AiChannel::routed` and
  `Agent::routed` take an `AiRouter`, such as `FallbackRouter`, asked at each
  turn's start and again once a generation's retries under `retry_policy` are
  spent; a turn's later rounds stay on the provider that served it.
- **Per-turn and per-binding settings**: `AiChannelOptions::config_provider`
  returns an `AiChannelTurnConfig` for each turn (system prompt, temperature,
  max tokens, reasoning, tools and their handler, skills, `tool_timeouts`); a
  binding's metadata sets `system_prompt`, `temperature`, `max_tokens`,
  `turn_budget_tokens` and `tools` over the channel's.
  `AiChannelOptions::tool_timeouts` bounds each tool by name.
- **Tool results with images and long results kept out of the window**: a tool
  returns `ToolResult::Parts` (text and images, also from MCP), which a seeing
  model reads as images; an outcome past `evict_threshold_tokens` reaches the
  model as a preview, stored whole for `read_stored_result`. A turn refused as
  too long for the model compacts once and retries.
- **Media authors send**: `RoomKitOptions::media_resolver` and
  `attached_media` give AI channels the bytes of images authors send, placed
  after their captions; `max_author_images` bounds how many a turn sends,
  `describe_empty_event` says what an empty event reads as, and images a
  provider refused are remembered per room.
- **AI loop hooks**: `BEFORE_AI_GENERATION` (can change the turn's context and
  tools), `AFTER_TOOL_ROUND` and `ON_AI_RESPONSE` with `AiGenerationEvent`,
  `ToolRoundEvent` and `AiResponseEvent`, which reports the turn's segments,
  calls, rounds, end reason as text, usage and declared tools.
- **Live tool calls and text for room subscribers**: each round publishes
  `TOOL_CALL_START` and `TOOL_CALL_END` with ids, tools, intents, status and
  duration, and with arguments and a 500-character result preview only when
  `AiChannelOptions::publish_tool_call_text` is set. `publish_text_deltas`
  publishes coalesced `TEXT_DELTA` events for a delegated task's trace.
- **Steering and serialized turns**: `RoomKit::steer(room_id, channel_id,
  directive, SteerOptions)` and `AiChannel::steer` send `InjectMessage`,
  `Cancel` or `UpdateSystemPrompt` into a running turn; `serialize_room_turns`
  runs an agent's turns in a room one after the other, and `steer_room_turns`
  steers a new message into the running turn instead of starting another.
- **Anti-loop guard**: a call repeated with identical arguments is refused at
  its third time, a model that insists ends `force_stopped`, and a tool
  declared with `AiTool::changes_state` resets the counts once it runs.
- **`Agent`, an AI channel with an identity** (`AgentIdentity`: role,
  description, scope, language) written into its system prompt, with
  `greeting` and `auto_greet`; `RoomKit::send_greeting` lets an agent speak
  first. `extra_tools` updates an agent's or channel's host tools for later
  turns.
- **Skills**: served MCP skills (`McpSkillServer`) with verified loading and
  host approvals, skill scripts through a host `ScriptExecutor`
  (`RunSkillScriptTool`), tool gating until a skill is activated
  (`allowed_tools`), per-turn skill registries, in-memory registration with
  `SkillRegistry::add`, and file helpers.
- **MCP**: host requests, resource reads, server metadata and optional
  discovery over stdio and HTTP; the legacy SSE transport
  (`FromUrlOptions::transport`); `FromUrlOptions::connect_timeout` (60 s by
  default); headers and environment as shared handles a host can change
  between connections; `get_tools_as_dicts`. A text-and-image result reaches
  the model as parts.
- **More for AI channels**: opt-in task planning (`plan_tasks`), host-supplied
  sandbox executors, speaking policies, classifiers and thinkers, turn notes
  (`add_turn_note`), host continuation policies, external tool handlers,
  `tool_call_intents_only`, `set_tool_handler`, and `AiChannel::active_turns`.
- **What a turn asks its room's owner**: `TurnHost` posts statuses, updates
  room metadata, adds observations, reads a fresh room context, delegates and
  waits for tasks, and calls host verbs declared with
  `RoomKit::declare_host_verb`. `current_turn_id()`, `tool_turn_context` and
  `turn_report_claim` serve tool code.
- **Participants and identity resolution**:
  `RoomKitOptions::identity_resolver`, the `IdentityResolver` trait and
  identity hooks resolve each sender at step 5 of the inbound pipeline;
  `ensure_participant`, `resolve_participant`, `add_member`, `remove_member`,
  `rename_member` and `is_member` manage members, with the `ON_PARTICIPANT_*`
  triggers.
- **Identity verification**: `request_verification`, `complete_verification`,
  `revoke_verification` and the other verification calls, with
  `VerificationPolicy`, verification records in the stores (secrets hashed
  with scrypt as Python's), `ON_VERIFICATION_REQUIRED` in the inbound
  pipeline, and the release of messages held while a request was open
  (`release_on_verify`).
- **Human input**: `HumanInputHandler` and `HumanInputToolHandler` let an
  agent ask a person mid-turn; `answer_input`, `reject_input` and
  `input_request` answer and read requests, and `ON_USER_INPUT_REQUIRED` can
  refuse them.
- **Content from outside a room**: `RoomKit::deliver` with `BEFORE_DELIVER`
  and `AFTER_DELIVER` hooks, delivery strategies (`Immediate`, `WaitForIdle`,
  `Queued`) and a delivery queue with retries and dead letters;
  `process_delivery_status`, `on_delivery_status` and `process_webhook` route
  a provider's delivery statuses to their room.
- **Cancelling deliveries**: `RoomKit::cancel_delivery` cuts the turns of the
  messages sent under an `InboundMessage::delivery_key`, and
  `DeliveryHandle::cancel(CancelOptions)` cuts a deferred call's turns and
  returns once they are over, or `RoomKitError::Timeout` past its timeout. A
  response cancelled with the reason `SUPERSEDED` stays out of later turns'
  history.
- **Room and kit controls**: `RoomKitOptions::persistence_policy` (event types
  never stored), `inbound_rate_limit`, `set_room_timers`,
  `set_agent_response_policy`, `regenerate_response` and `regenerate_target`,
  `update_room_metadata`, `list_observations`, `submit_feedback`,
  `list_tasks`, `release_channel`, and `report_cascade` on an inbound result.
- **Channel callbacks**: `Channel::on_room_attached`, `on_room_detached`,
  `on_room_event`, `update_binding` (called after mute and access updates; an
  error keeps the stored binding) and `deliver_cut`, which hands a stream cut
  from outside its stored row; a stream ends with `StreamItem::LoopEnd` and
  carries `StreamItem::Usage`. A channel can refuse a missing recipient before
  sending (`RoomKitError::no_recipient`), and `framework_aware(channel)` gives
  a channel a weak handle to its kit.
- **Local channel calls**: `Channel::channel_call` with per-room state
  (`room_state`, `restore_room_state`) that persists across restarts and is
  cleared on detach.
- **Orchestration strategies**: `install_strategy`, `uninstall_strategy` and
  `CreateRoomOptions::orchestration`, with the conversation router and room
  conversation state, handoff and `Swarm`, `Pipeline`, a hold for a human
  (`human_hold`), and greetings on handoff. A room holds one strategy at a
  time; closing or archiving the room uninstalls it.
- **`Supervisor` and `Loop`**: per-worker tools or a `delegate_workers` team,
  sequential or parallel, framework-driven delegation (`auto_delegate`),
  `wait_for_result` and `async_delivery` for background teams; a loop reviewer
  approves only through its `submit_review` verdict.
- **`Discussion`**: several agents taking turns in one room, one at a time,
  with handles, `max_turns`, a dispatch policy (`DispatchPolicy`),
  `listen_only` and `talk_again`, `speak_queue`, regeneration, and processes
  that share one discussion through the store.
- **Delegation to a child room**: `RoomKit::delegate` runs a task inline or on
  the kit's `TaskRunner`, with structured results (`submit_result`,
  `ResultTool`), the task set apart in a `<task>` block and the parent's
  conversation quoted as data, and `ON_TASK_DELEGATED`/`ON_TASK_COMPLETED`;
  agents get the `delegate_task` tool, which can wait for its task from a
  task's room (`wait_in_task_rooms`).
- **Background tasks**: `setup_background` and `setup_task_tools` give an
  agent `work_in_background`, `task_status` and `cancel_task`; `start_task`
  and `cancel_task` act from the host, and a turn's notes list the room's
  recent tasks with their progress (`post_task_progress`).
- **Status bus**: `StatusBus` with its in-memory backend,
  `RoomKit::status_bus()`, `recent_text` for an agent's context, and
  `ON_STATUS_POSTED`.
- **Several processes over one store**: `RoomKitOptions::lock_manager` takes
  any `RoomLockManager` (`InMemoryLockManager` by default, with a warning when
  the store may be shared), and delivery lanes wait for other processes'
  indexes, skipping a gap after `delivery_gap_timeout`.
- **Turn backends and executors**: `TurnBackendHandle` shares a turn transport
  between a kit and standalone workers, with `ExecutorInfo`, executor
  organizations and `TurnExecutor::close()`; workers report application errors
  with their cause chain.
- **`RedisTurnBackend`** (cargo feature `redis`): text turns run on separately
  hosted Python or Rust workers, the room's owner keeping the history and
  resuming a later turn when a worker is lost.
- **Telemetry**: `roomkit::telemetry` with Noop, Mock and Console providers,
  `OpenTelemetryProvider` behind the `opentelemetry` feature, and spans under
  Python's names for inbound, routing, hooks, broadcasts, delegation,
  generations, tool calls and PostgreSQL store operations. Addresses and error
  text stay out unless `record_sensitive_data` is set.
- **Auditing and logging**: tool and session auditors (`JsonlToolAuditor`,
  `JsonlSessionAuditor`) writing Python's JSONL; process-wide content logging
  controls with opt-in DEBUG tool payloads; a failed turn logs one line naming
  its provider and status.
- **Python helpers now public**: the tool-schema, tool-name and Chat
  Completions rendering helpers in `roomkit_ai` (`ToolNameRule`,
  `ChatDialect`, `call_cut`, `stream_call_of`, `tool_call_of`,
  `extract_tools`, `dumps`, `current_tool_actor_id`), `parse_frontmatter`,
  `ToolCallVerdict`, `named_blocks` and `FENCED_TAGS`, `received_events`,
  `RESPONSE_SEGMENT_SEPARATOR`, and the task and orchestration names
  (`BackgroundSetup`, `room_tasks`, `SUBMIT_RESULT`, `BACKGROUND_TOOL`,
  `MissingResult`, `StatusCallback`). So are the text error types
  (`ChannelRefusalError`, `ToolTimeoutError`, `TurnCutShortError`,
  `TaskCutShortError`, `TaskTurnFailedError`) and `RoomKitError::Runtime` and
  `ToolNameCollision`.

### Changed

- **BREAKING — closing an AI channel leaves its provider open.** `AiChannel`'s
  close closed its provider, so a provider shared by several agents was lost
  at the first close; a provider is now its owner's, and neither the channel's
  nor the kit's close touches it. Migration: close your providers
  (`provider.close().await`) once nothing uses them.
- **BREAKING — `AiChannel::provider()` returns an `Option`**, `None` for a
  channel built with `AiChannel::routed`. Migration: unwrap it for a channel
  built with `AiChannel::new`.
- **BREAKING — `AiChannelOptions::temperature` and `AiContext::temperature`
  are an `f64`, 0.7 by default**, where they were an `Option<f64>`; whether a
  model takes a temperature is the provider's to know
  (`OpenAiConfig::supports_custom_temperature`). Migration: write
  `temperature: 0.3` where `temperature: Some(0.3)` was; for a model that
  takes no temperature, where `None` was, set
  `OpenAiConfig::supports_custom_temperature` to `Some(false)`.
- **BREAKING — `OpenAiConfig::max_tokens` is an `Option<u32>`, `Some(1024)` by
  default**; `None` sends no output bound and lets the endpoint decide.
  Migration: write `max_tokens: Some(n)` where `max_tokens: n` was.
- **BREAKING — `AiTool` has three new public fields: `tags` (for Tool Search),
  `changes_state`** (a call that changes what later calls read resets the
  repeat counts) **and `defer_loading`** (Anthropic's deferred tools). A host
  tool may no longer be named `find_tools` or `list_tools` unless
  `tool_search` is `Some(false)`. Migration: name the three fields in an
  `AiTool` literal, or end it with `..AiTool::new(..)?`.
- **BREAKING — a tool can answer text and images**: `ToolResult` has a third
  variant, `Parts`, and `AiToolResultPart::result` is a `ToolResult`.
  Migration: name `ToolResult::Parts` in an exhaustive match; read a result
  part's text with `AiToolResultPart::as_text()`.
- **BREAKING — two enums gained a variant**: `ToolEntry::Schema`, a raw schema
  `extract_tools` reads beside definitions and tool objects, and
  `AiContentPart::Thinking`, a round's reasoning that a provider replays.
  Migration: name the new variants in an exhaustive match; a custom provider
  that renders message parts skips or replays `Thinking`.
- **BREAKING — a `ToolPolicy` is built with
  `ToolPolicy::new(ToolPolicyOptions)`**, which validates it and resolves role
  overrides (`role_overrides`); a policy now applies the waking participant's
  role across tools, search, MCP aliases and skill scripts. Migration: replace
  a `ToolPolicy { allow, deny }` literal with
  `ToolPolicy::new(ToolPolicyOptions { allow, deny, ..Default::default() })?`.
- **BREAKING — a generation cut before its end counts the input its provider
  reported as the stream started.** `StreamEvent::Usage(StreamUsage)` carries
  that report (roomkit-anthropic sends it), handed on as a partial
  `UsageMarker`; a cut generation's record reads `ai_usage_complete: false`.
  Migration: an exhaustive match on `StreamEvent` names its three new
  variants, `Usage`, `ThinkingDelta` and `ToolCallDelta`; code that sums
  `UsageMarker`s skips partial ones.
- **BREAKING — `ErrorRecord` has two new public fields: `attributes`** (a
  provider error's `retryable`, `provider`, `status_code` and
  `context_overflow`, a cut task's `reason`) **and `causes`**, a worker's
  ordered error chain; a `ProviderError` such as a memory's overflow is no
  longer read as retryable. Migration: build one with `ErrorRecord::new`, or
  add `attributes: Box::default()` and `causes: Vec::new()` to a struct
  literal; match it with `..`.
- **BREAKING — `ProviderErrorOptions` has a `before_request` field**
  (`ProviderError::before_request`): a refusal raised before any request, such
  as an unsupported response schema or a tool name a vendor refuses, marks no
  author image refused. Migration: add `before_request: false` to a struct
  literal.
- **BREAKING — `RoomKitError::ChannelNotRegistered` carries its message**:
  `ChannelNotRegistered { channel_id, message }`, worded per call site.
  Migration: match `ChannelNotRegistered { channel_id, .. }` where
  `ChannelNotRegistered(channel_id)` was written.
- **BREAKING — three fields became `Option`s:**
  `RoomKitError::ParticipantNotFound`'s `channel_id` (`None` for a member
  call), `Observation::channel_id` (written `""`, as Python writes an
  observation with no channel), and `FrameworkEvent::RoomRefusedEvent`'s
  `event_id`, `event_type` and `status`. Migration: match `Some(..)` where the
  value was read directly; `Observation::new` takes an id or `None`.
- **BREAKING — more public fields on types built field by field**:
  `AiResponse` (tasks, observations, reasoning), `AiToolCall` and
  `StreamToolCall` (`served`), `AiToolResultPart` (`structured_content`,
  `outcome`, `references`), `ChannelDeclaration` (identity, owner tools, turn
  serialization), `RoomContext` (`history_start_index`), `EphemeralEvent`
  (`room_created_at`), `ToolCallReport` (`refused_but_ran`), and
  `RoomKitError::RemoteTurn` (`detail`). `AiChannel::tool_handler()` returns
  an owned handler. Migration: name the new fields in a literal or start it
  from an existing value, match these types with `..`, and drop a `.cloned()`
  after `tool_handler()`.
- **BREAKING — a turn's response metadata is a `ResponseMetadata`**, a live
  record that memories, hooks and tool handlers write during the turn:
  `InboundResult::response_metadata` and `ChannelOutput::response_metadata`
  both, and a deferred call's `DeliveryHandle::wait` fills the former. An
  agent's `loop_end_reason` and `ai_usage` now sit under `turns.<channel id>`,
  no longer at the record's top level. Migration: read the record with
  `get()`, a copy, and an agent's usage under `turns` (`{"turns": {"bot":
  {"ai_usage": …}}}`); a channel builds the field with `metadata.into()`.
- **BREAKING — `CreateRoomOptions` takes the kit's store type**, as
  `RoomKitOptions` does, to carry a room's orchestration strategy, and
  implements `PartialEq` and `Debug` by hand instead of deriving them.
  Migration: write `CreateRoomOptions<S>` for a kit over a store other than
  `InMemoryStore`.
- **BREAKING — `RealtimeBackend::publish` and `publish_to_room` return a
  `Result`** (`RealtimeFuture<Result<(), ChannelError>>`): an explicit
  publication that fails returns `RoomKitError::Realtime`, text notifications
  log and go on, and local presence retries until close. Migration: a backend
  returns `Ok(())` on success and its error on failure.
- **BREAKING — MCP connection options**: `FromUrlOptions::headers` and
  `FromCommandOptions::env` take optional shared handles (`McpHeaders`,
  `McpEnvironment`) that a host may change between connections, and
  `FromUrlOptions` gains `transport` (legacy SSE) and `connect_timeout`.
  Migration: write `headers: Some(map.into())` and `env: Some(map.into())`,
  and end literals with `..Default::default()`.
- **BREAKING — `SkillRegistry` is shared and fallible**:
  `SkillRegistry::new(SkillRegistryOptions)` (or `default()`) replaces
  `new()`, `copy(names, CopyOptions)` returns a `Result`, `get_skill` returns
  `Result<Option<LoadedSkill>, SkillError>`, reads (`get_metadata`,
  `all_metadata`, `skill_names`) return owned values, and mutations take
  `&self`. Migration: match `LoadedSkill::Local` or `Served`, or use its
  common getters; `api/PYTHON_API.md` lists the rest.
- **BREAKING — `SkillMetadata` has an `allowed_tools` field**: a local skill
  that declares it keeps those tools out of a turn until the skill is
  activated. Migration: add `allowed_tools: None` to a complete
  `SkillMetadata` literal.
- **BREAKING — `default_inbound_event` takes the channel:
  `default_inbound_event(self, &message, &context)`**, and sources the event
  from the channel's id, type and provider; the pipeline keeps the type,
  visibility, address, thread, idempotency key and depth a parse wrote.
  Migration: pass the channel as the first argument.
- **BREAKING — tasks and observations a transport returns from `deliver()` or
  `deliver_stream()` are no longer stored.** The room keeps `on_event()`'s
  tasks, observations and metadata updates, `deliver()`'s metadata updates,
  and a streaming target's failure. Migration: return tasks and observations
  from `on_event()`.
- **BREAKING — a sender left pending gets a record of its own, `pending-`
  followed by 16 hex digits** of the SHA-256 of its channel and address, so a
  sender naming itself after an identity no longer takes that identity's
  record. Records an earlier release left pending keep their ids. Migration:
  read a pending sender's record id from the stored event's source, not from
  the id its channel gave.
- **BREAKING — routing reads a binding's recipient as its channel answers it**
  (`recipient_address`, else the value under `recipient_key`), at routing, on
  attach and on a metadata update, where a channel keeping its recipient under
  an undeclared key let a stranger into its room. The hidden
  `Channel::address_config` is gone and `AddressForm` gains
  `answered_recipient`. Migration: a channel that keeps its recipient under
  its own key declares it through `recipient_key` or answers
  `recipient_address`.
- **BREAKING — a routed message never commits into a room whose binding, made
  as the room was created for it, names someone else.** Once `ON_ROOM_CREATED`
  hooks are over, the room is checked as any routed room: the message is
  routed again, or refused `room_taken` with nothing stored. Migration: name
  the room (`ProcessInboundOptions::room_id`) to deliver into it regardless.
- **BREAKING — the sender `system` is reserved, and a message with no address
  enters a room only through a `group` binding.** A message routed under
  `system` is blocked `reserved_sender`, nothing written; a room opened for an
  address-less message is bound to `system` and admits no other sender until
  the integrator gives it a recipient. Migration: a host writing as `system`
  names its room.
- **BREAKING — an agent keeps the application's instruction its turn read**:
  the kit stores it as the agent's own `EventType::InstructionRead` row,
  visible to that agent alone, and its later turns replay it. `list_events()`
  returns the row and `event_count` counts it. Migration: code that counts or
  lists a room's messages skips `instruction_read` rows.
- **BREAKING — a later turn replays each earlier round of tool calls whole, as
  its turn sent it**, where it replayed the last 8 calls with older results
  cut to a preview, so a server's prompt cache now keeps the conversation's
  prefix. Migration: a caller of
  `roomkit_core::rules::transcript::conversation` drops its `replayed`
  argument.
- **BREAKING — work a hook sends into its own room runs once the hook's body
  is over**: a message, injection, post or greeting sent under the room's lock
  waits in the room's lane until the hook returns, times out or is given up,
  so a hook that waits by its own means (an event, a queue, a callback) for
  the answer to a message it just sent now waits until its timeout. Migration:
  wait for that answer outside the hook body.
- **BREAKING — JSON objects keep their members in the order they were
  written**, as Python's dicts do: a tool's JSON result reaches the model in
  its own order, and stored metadata keeps its keys' order. The workspace
  turns on serde_json's `preserve_order`, and Cargo's feature unification
  turns it on for the whole application: every `serde_json::Map` iterates in
  insertion order, where it iterated sorted. Migration: sort keys explicitly
  where your code relied on sorted maps.
- **BREAKING — failures name their class and provider as Python's**: a
  provider failure reads `ProviderError`, not `ChannelError`, in a task's
  exception, `ON_ERROR`'s `error_type` and a delivery's code, also across the
  turn backend; its text names the provider and status (`openai (401): …`);
  `ON_ERROR`'s payload is an inbound message from the failed channel in the
  trigger's thread, with a failed stream's `correlation_id`, where it was an
  outbound `system` event. Migration: code that matched `ChannelError` for a
  provider's failure matches `ProviderError`, and a hook reads `ON_ERROR`'s
  source as the failed channel.
- **A cut stores what its turn left at once and frees the room's line**: a
  streaming target reads its stream to the end, with no 50 ms grace nor
  5-second bound; `CancelOptions::timeout` bounds only the waiter, and
  `DeliveryStream::cut` tells a cut's end from the response's.
- **A call whose model writes the intent property as `roomkit_intent`**,
  without its leading underscore, has it taken as the call's intent instead of
  refused as an unknown argument, unless the tool declares that name
  (`tool_intent::take_intent` now takes whether it does).
- **An AI channel's `max_context_events` window holds the turn's own event**,
  as Python's: a turn reads one message fewer before its input.
- **JSON the model reads is written as Python's `json.dumps` writes it**: `",
  "` and `": "` separators, `\uXXXX` escapes in a call's arguments, floats as
  Python's `repr` (`1e-05`, ties to even); names quoted in errors and records
  escape what Python's `repr` escapes.

### Removed

- **BREAKING — `DeliveryHandle::request_cancel` is removed**; `cancel` is the
  handle's only cancel. Migration: write
  `handle.cancel(CancelOptions::default()).await?` for
  `handle.request_cancel()` then `handle.wait().await?`; it gives up after its
  `timeout` (5 s by default) with `RoomKitError::Timeout`, and from the room's
  own work it fails with `RoomKitError::Runtime`: cancel there with
  `cancel_delivery`.

### Fixed

- **Inbound messages keep what their channel parsed**: an SMS with media is
  stored `MMS`, an idempotency key read off the wire dedupes a redelivery, a
  channel's echo of its own output stays outbound, and the kit calls a
  channel's `normalize_address`, `conversation_address`, `reply_metadata` and
  `recipient_address` where Python's does. An instruction with an idempotency
  key is refused `instruction_not_idempotent`.
- **Routing and streaming as Python's**: the default router reads a room's
  history on the channel up to the first other sender, over the whole timeline
  (none for a `group` binding); `update_binding_metadata` names its
  correspondent; an answer streams to the first streaming transport the room
  lists, asking each whether it streams in that room.
- **Delivery records and side effects**: a set's failure is recorded on its
  event under the room's lock (`broadcast_partial_failure`, then each success
  and failure); the tasks, observations and metadata updates of each delivery
  set are written once it ends, before its `AFTER_BROADCAST` hooks, and a
  write the store fails is logged while the call goes on.
- **Deferred calls and calls a hook makes into its own room**: such a call
  runs its whole cascade ahead of the event, has its own `process_timeout`,
  and ends with the work that made it when not committed by the event's
  deadline; a handle waits for the streams a cut left unread and reads
  `RoomKitError::Timeout` when a turn never ends; a room lock's failed release
  is the call's error; a cancelled delivery reaches its turn before the caller
  resumes.
- **Hooks**: a SYNC hook outside `BEFORE_BROADCAST` that returns injected
  events has them rejected with a warning; a MODIFY with no payload keeps its
  tasks and observations; observer hooks and framework events start in the
  order they were fired on a multi-thread runtime; a streaming target that
  fails after a cut fires `ON_ERROR`; `ON_TASK_CREATED` receives a
  `task_created` event carrying the source and content of the event its task
  was made for.
- **Chain depth**: a framework-event handler (`RoomKit::on`) that posts at
  each answer keeps the turn's depth and stops at `max_chain_depth` instead of
  looping; a read-only agent's answers are audited `source_read_only`, and a
  muted agent's stream is closed unread.
- **AI turns**: a call's arguments are repaired before their schema check, a
  call with no id gets one, a result says whether its call failed
  (`is_error`), and a stream that ends without its done event completes its
  round; each round's text is its own segment; a second call under an id
  already held is refused; a call that ended before its turn was cut keeps its
  outcome instead of reading `cancelled`; a shared location or a template
  stays in later turns' history.
- **`roomkit-openai`**: `generate` sends one non-streamed completion; an error
  inside a stream or a 200 answer carries its status; a message of parts sends
  its text and images in order; a message holding a call and its result
  renders as the assistant's call; an answer with no choice is an empty answer
  with its usage; usage counts reasoning and cache-write tokens; text read
  before a stream's failure is kept; an answer names its model on
  `metadata["model"]`; a streamed answer may reach 256 MiB.
- **MCP**: `tool_filter` chooses among every tool a server lists before the
  512-tool bound counts; a part with no media type is noted as `image/png`,
  `audio` or `binary`; a successful result with no content reads `[]`.
- **Closing**: closing an AI channel cancels its running tool calls and asks
  the model no more; the kit's close returns within its bound, as a
  `SqliteStore` write holding the file gets one second, where it could hold
  the close for SQLite's 5-second busy timeout; a streaming target that
  stopped reading is cut; a cut streaming-capability query is no longer
  reported as a provider failure.
- **Turn hosts**: a verb after the turn acts in the room's organization, and
  one for another room raises `RoomKitError::Value`, no longer
  `PermissionError`; `current_turn_host()` is `None` once the kit is gone;
  `TurnTimeouts::silent_intervals` rounds a half to even.
- **Smaller fixes**: a circuit breaker in recovery gives its probe to the next
  delivery; `visible_events` reads the deleted marks of the received events
  only; the in-memory realtime backend delivers an event published twice once;
  a store without private state warns once; the kit's clock reads
  microseconds; an address held by an identity record of another organization,
  which `SqliteStore::create_identity` of 0.1.0 could leave, is free again;
  closing or archiving a room clears its pause time, and archiving an open
  room records its close time; `post()` speaks as the record a speaker's id
  names on the host channel; a `SKILL.md` with the Agent Skills
  `allowed-tools` key loads, and the skills preamble ends with Python's note.

### Security

- **BREAKING — a media reference is refused in every spelling a reader decodes
  or trims, in any scheme a reader fetches or opens itself, and when it is
  rooted.** A reference is decoded three times at most and refused when it
  holds a backslash, a control character, a `..` segment or an escape left
  over, when it starts with `~`, a drive letter or a decoded slash, or when
  its scheme names one of the 84 the RFC lists; `file%2Ename.png`,
  `app:///photos/1`, `s3://` and `gs://` stay valid. Migration: a stored event
  whose media URL is now refused fails every read of its room's history;
  before reading those rooms, read the rows directly (PostgreSQL: the events'
  `content` column; SQLite: the `content` key of the events' `data` column),
  check each media URL with `MediaContent::new`, and rewrite or delete the
  events it refuses.
- **More copies of the runtime's marks are replaced in what participants
  write**: a mark split over two text parts or two messages, written with
  punctuation or invisible characters between its words, a closing tag with a
  combining mark or a separator in another form (`</project‐instructions>`),
  the headers over a background hand-back or replayed images. A sender's
  `runtime_record` is dropped, the hand-back carries the new
  `DeliveryItem::runtime_record`, and information separators no longer start a
  line of their own.
- **A room created again under a deleted room's id takes nothing from it**, in
  any process: not its room hooks, enabled hook names, subscriptions or turns,
  nor its running work's answers, tasks and metadata. Publications carry the
  room's creation mark in the new `EphemeralEvent::room_created_at`.
- **Stores no longer tell another organization's caller that an identity
  exists**: `SqliteStore` quotes no unreadable identity record and answers
  `IdentityNotFound` for one of another organization; `create_identity` never
  takes over another organization's id; `None` and an empty organization are
  one organization on every store. A SQLite file migrates to version 14 on
  open, moving unscoped address rows to their identity's organization; 0.1.0
  refuses to open a version 14 file, so back it up before upgrading.
- **MCP: a bare tool name obeys the servers a tool policy names**: in a
  `compose_tool_handlers` chain it runs on the first server the policy admits,
  or on none, where it ran on the first server that had it.
- **`rmcp` 3.9** fixes RUSTSEC-2026-0462, unbounded buffering of a Streamable
  HTTP response; the kit's own client already bounded a response at 4 MiB.

### Known differences

What Rust still lacks against Python, listed as `[[missing]]` in
`api/mapping.toml`; the forms only the language forces are in
`api/PYTHON_API.md`.

- **Media**: voice, video, realtime speech-to-speech and recording, and what
  serves them (voice greetings, a supervisor team serving a realtime voice
  session, a worker's media resolvers), 84 Python names.
- **Tier-1b subsystems** (RMK-1544): protocol traces, event sources and the
  kit's WebSocket helpers (`attach_source`, `connect_websocket`), the provider
  contract behind `TransportChannel`, and an HTTP transport injected into an
  AI provider, 18 names.
- **MCP result validation** against a tool's `outputSchema`, and
  `MCPToolProvider.call_tool_result` (RMK-1732): Rust MCP calls do not check
  structured results against the server's declared schema.
- **Edge cases still open**: when a deferred or adopted call answers
  (RMK-1519, RMK-1523), a delivery record's grant under a lease (RMK-1526),
  and the order of a supervisor's failure reports after its first pass
  (RMK-1569).

## [0.1.0] — 2026-11-01

The first release of roomkit-rs, the Rust implementation of RoomKit: Level 0
of the RFC with nothing left out, on a tokio runtime, an AI channel with
tools, streamed answers, skills and MCP servers, a provider for
OpenAI-compatible endpoints, and a SQLite store on the Python
implementation's schema. Its public API is the Python implementation's
for every feature both have: the same names, parameters, defaults and
behaviour, checked by `make api-parity` against Python's API snapshot (roomkit
b938a855, after 0.111.0). What only the language forces is listed in `docs/architecture.md`,
every behaviour still different in `docs/rfc-gaps.md`, each with its card.

Nothing is published to crates.io: a service takes the crates from the
repository at the tag `v0.1.0`, as git dependencies, with Rust 1.92 or later
(README, "In a service"). The API will change before 1.0.

### Added

- **`roomkit`, the runtime.** `RoomKit` and its `RoomKitOptions`: channels
  registered and attached, rooms through their lifecycle and their timers,
  the inbound and broadcast pipelines (RFC §10) with hooks (`kit.hook`, on
  events, tool calls and session starts; hooks per room), permissions,
  transcoding, the chain-depth limit, routing, edits and deletes,
  instructions, direct injection, framework events (`kit.on`), read markers
  and ephemeral events (typing, presence, reactions), the turn
  backend and the kit's own turn executor, one `close()`. The `Channel`,
  `ConversationStore` and `InboundRoomRouter` traits, `InMemoryStore`,
  `DefaultInboundRoomRouter`, streamed delivery, a transport's retry
  policy, rate limit and circuit breaker, and `roomkit::testing`'s
  `RecordingTransport` and `EchoAgent`. The core's model is re-exported as
  `roomkit::model`.
- **`roomkit-ai`, the AI channel.** `AiChannel` over any `AiProvider`: the
  tool loop with its bounds, `AiTool`, `ToolHandler`, `Tool`,
  `compose_tool_handlers` and `ToolPolicy`, tool-call intents, streamed
  answers, skills from the host's directories, an MCP server's
  instructions, and `MockAiProvider` for tests.
- **`roomkit-openai`.** `OpenAiAiProvider` over an OpenAI-compatible Chat
  Completions endpoint, or stateless Responses (`OpenAiApi::Responses`),
  with streamed text and function tools, Python's model profile, and
  renewable bearer credentials (`TokenSource`).
- **`roomkit-sqlite`.** `SqliteStore`, one SQLite file on the Python
  implementation's schema (version 13; a version 12 file is migrated on
  open), with Python's full-text `search_events`; one writer and four
  read-only connections, for one process at a time.
- **`roomkit-mcp`.** `McpToolProvider`: an MCP server's tools over stdio,
  or Streamable HTTP with `features = ["http"]`, its connection bounded at
  60 seconds.
- **`roomkit-core`**, the sans-IO core the crates run on: the RFC's model,
  rules and pipeline operations, with no I/O and no async runtime. It is no
  service's API; what `roomkit` does not re-export of it may change in any
  0.x release.

### Known differences

`docs/rfc-gaps.md` lists what still differs from the Python
implementation, each with its card (RMK-1070 to RMK-1077, and the review's
RMK-1082 to RMK-1106 under RMK-1081), to close after this release.

[Unreleased]: https://github.com/roomkit-live/roomkit-rs/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/roomkit-live/roomkit-rs/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/roomkit-live/roomkit-rs/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/roomkit-live/roomkit-rs/releases/tag/v0.1.0
