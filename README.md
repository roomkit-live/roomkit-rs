# RoomKit for Rust

Build a conversation that can move between text, voice and video. In RoomKit,
a **room** owns the conversation history. **Channels** connect people, agents
and services to that room. **Hooks** let your application decide what to
accept, change or deliver.

For example, a customer can start by SMS, join a call and ask an agent to
look at a camera. The agent can delegate a lookup while the call continues.
Your application chooses which channels see the result.

[Getting started](#add-it-to-a-rust-application) · [Rust guide](https://github.com/roomkit-live/roomkit-docs/blob/main/docs/guides/rust.md) ·
[Examples](https://github.com/roomkit-live/roomkit-examples/tree/main/rust) · [Upgrade from 0.4](CHANGELOG.md#upgrading-from-040) ·
[Providers](https://github.com/roomkit-live/roomkit-providers) ·
[Specification](https://github.com/roomkit-live/roomkit-specs)

## Try it locally

Install [Rust](https://rustup.rs/) 1.92 or later. Start with a simulated
conversation in the [Rust catalogue](https://github.com/roomkit-live/roomkit-examples/tree/main/rust).
It runs without credentials or hardware.

```sh
git clone https://github.com/roomkit-live/roomkit-examples.git
cd roomkit-examples/rust
cargo run --locked --example echo_room
```

The example sends a simulated SMS, checks the room's timeline and verifies
the reply delivered to the sender. Change the last argument to try another task.

| Example | What to look for |
| --- | --- |
| [file_event_source](https://github.com/roomkit-live/roomkit-examples/blob/main/rust/infrastructure/file_event_source.rs) | Report a file change to one agent. Pass `-- path/to/file` to wait for a real edit. |
| [agent_chain](https://github.com/roomkit-live/roomkit-examples/blob/main/rust/orchestration/agent_chain.rs) | Two agents take turns within a depth limit. |
| [mcp_tasks](https://github.com/roomkit-live/roomkit-examples/blob/main/rust/tools/mcp/mcp_tasks.rs) | Follow a tool call that an MCP server runs as a task. |
| [realtime_mock](https://github.com/roomkit-live/roomkit-examples/blob/main/rust/realtime/realtime_mock.rs) | Send microphone audio and receive a model reply. |
| [room_recording](https://github.com/roomkit-live/roomkit-examples/blob/main/rust/media/recording/room_recording.rs) | Finalize two independent audio tracks in memory. |
| [conference_quickstart](https://github.com/roomkit-live/roomkit-examples/blob/main/rust/conferencing/conference_quickstart.rs) | Admit two people, then add a shared realtime model to the meeting. |
| [video_pipeline](https://github.com/roomkit-live/roomkit-examples/blob/main/rust/media/video/video_pipeline.rs) | Verify the transformed pixels at a media tap. |
| [audio_video](https://github.com/roomkit-live/roomkit-examples/blob/main/rust/media/video/audio_video.rs) | Attach an optional video track to a participant's voice call. |

## Add it to a Rust application

The SDK requires Rust **1.92** or newer and ships through Git. For a new
project, run `cargo new --edition 2024 first-room` and replace its empty
`[dependencies]` section with the following.

```toml
[dependencies]
roomkit = { git = "https://github.com/roomkit-live/roomkit-rs", tag = "v0.5.0" }
tokio = { version = "1", features = ["macros", "rt"] }
```

Use the same Git URL and reference for every engine crate. If you also use
[roomkit-providers](https://github.com/roomkit-live/roomkit-providers),
copy the exact `rev` for the SDK from the provider revision's workspace
manifest. Mixing a tag and a revision can give Cargo two copies of
`roomkit` with incompatible types. Commit your application's `Cargo.lock`.

### A first room

Put this in `src/main.rs` and run `cargo run`. Both channels are test
implementations. The assertion checks the message that reached the SMS
transport after the agent replied.

```rust
use roomkit::model::{ChannelId, ChannelType, InboundMessage, TextContent};
use roomkit::testing::{EchoAgent, EchoAgentOptions, RecordingTransport};
use roomkit::{ProcessInboundOptions, RoomKit};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let kit = RoomKit::new(Default::default());
    let sms = RecordingTransport::new(ChannelId::new("sms")?, ChannelType::SMS, Default::default());
    let agent = EchoAgent::new(ChannelId::new("agent")?, "Echo: ", EchoAgentOptions { quote: true });
    kit.register_channel(sms.clone())?;
    kit.register_channel(agent.clone())?;

    let room = kit.create_room(Default::default()).await?;
    kit.attach_channel(&room.id, sms.channel_id(), Default::default()).await?;
    kit.attach_channel(&room.id, agent.channel_id(), Default::default()).await?;

    let message = InboundMessage::new(
        sms.channel_id().clone(), "+15551234567", TextContent::new("Hello"),
    );
    let options = ProcessInboundOptions {
        room_id: Some(room.id.clone()),
        ..Default::default()
    };
    kit.process_inbound(message, options).await?;
    assert_eq!(sms.texts(), ["Echo: Hello"]);
    println!("{}", sms.texts()[0]);
    kit.close().await?;
    Ok(())
}
```

Expected output is `Echo: Hello`. To connect a real transport, keep the room
and replace the test channel with your transport and credentials.

## Choose a channel

| Use case | Entry point | What your application supplies |
| --- | --- | --- |
| Text and events | `roomkit::channels`, `CliChannel`, `roomkit::sources` | A transport or a source of external events |
| An agent with tools | `roomkit_ai::AiChannel` | A model provider, tools and permissions |
| Speech recognition → agent → speech | `VoiceChannel` | A voice backend, STT and TTS providers, optional audio stages |
| Speech-to-speech | `roomkit_realtime::RealtimeVoiceChannel` | A realtime provider and transport |
| Meetings | `ConferenceChannel` | A conference backend, optionally a bot, recorder or realtime model |
| Camera or screen share | `VideoChannel`, `AudioVideoChannel` | Video input and an optional processing pipeline |

A conference can start with people only. Register it with `framework_aware`,
use `mint_access` for each admitted participant and send the credential privately.
A bot can subscribe to separate audio tracks for attributed speech. A shared
realtime model hears the mix. Choose either the model or TTS to speak on the
bot track.

For video, `kit.join` returns the session you pass to `kit.leave`. Use
`VideoJoinOptions` for standalone video. A media tap or recorder receives the
processed frames. Use a dedicated subtitle filter per room and set `room_id`
to limit its transcription source.

## Crates

| Crate | Responsibility |
| --- | --- |
| [roomkit](crates/roomkit) | Tokio runtime, channels, routing, hooks, media pipelines, orchestration and in-memory storage |
| [roomkit-ai](crates/roomkit-ai) | Model and image generation contracts, agents, tool execution, skills and policies |
| [roomkit-realtime](crates/roomkit-realtime) | Realtime voice and video sessions, delegation and test doubles |
| [roomkit-mcp](crates/roomkit-mcp) | Model Context Protocol client and tools. Enable `http` for remote servers. |
| [roomkit-acp](crates/roomkit-acp) | Agent Client Protocol adapter |
| [roomkit-core](crates/roomkit-core) | Data models, rules and operations without I/O |

[roomkit-providers](https://github.com/roomkit-live/roomkit-providers) supplies
model integrations, devices, codecs, renderers, SQLite, PostgreSQL, Redis
and OpenTelemetry. See [Architecture](ARCHITECTURE.md) for the boundaries
between the core, the runtime and adapters.

## Run an agent in another process

A `DistributedTurnBackend` connects a room owner to workers through a
`TurnBroker` and a `TurnRegistry`. The owner registers a remote channel with
`ChannelDeclaration`. Each worker serves a `TurnExecutor` with a channel
factory. The owner stores the resulting events. Try the in-memory version
from `roomkit-examples/rust/` with `cargo run --locked --example turns_executor_organizations`.
The [Redis adapter](https://github.com/roomkit-live/roomkit-providers/tree/main/crates/roomkit-providers-redis)
implements both ports for deployments across processes.

## Compatibility and development

The [Python SDK](https://github.com/roomkit-live/roomkit) is the API reference.
The [API mapping](api/PYTHON_API.md) documents Rust forms. Shared scenarios
exercise behavior on single-threaded and multithreaded Tokio runtimes.
Provider availability varies by language.

```sh
cargo test --locked -p roomkit --test conformance
cargo doc --locked --workspace --no-deps --open
```

See [Contributing](CONTRIBUTING.md) for local gates and conformance reports.
The SDK is on the 0.x release line. Review the [changelog](CHANGELOG.md)
before upgrading.

[MIT license](LICENSE)
