//! A turn whose messages give a key twice, as a text Python's models read
//! may: each one read as Python reads it, its last value at its first
//! place (RMK-2470).

use std::future::ready;
use std::sync::Arc;
use std::time::Duration;

use roomkit::model::{
    ChannelBinding, ChannelCategory, ChannelId, ChannelOutput, ChannelType, InboundMessage,
    RoomContext, RoomEvent,
};
use roomkit::turns::wire::{Control, Frame, HostResult};
use roomkit::turns::{
    Beat, BeatWriter, Beats, BrokerMessage, ChannelCall, ChannelControl, DistributedTurnBackend,
    DistributedTurnBackendOptions, InMemoryTurnBroker, InMemoryTurnRegistry, RegistryView,
    RoomCall, RoomOwner, RoomPublication, TurnBackendHandle, TurnBroker, TurnFuture, TurnInbox,
    TurnLink, TurnRegistry, TurnRequest,
};
use roomkit::{
    Channel, ChannelError, RoomKitError, TurnExecutor, TurnExecutorOptions, TurnHost, TurnTimeouts,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

/// How long the test waits for a turn's next frame, or for the agent's
/// turn: past the owner's accept bound, so a turn nobody takes ends on its
/// own error first.
const WAIT: Duration = Duration::from_millis(250);

/// `text` with each member of its object given first with `null`, then as
/// written: the same object, its members in the same order, for a reader
/// that keeps a key's last value at its first place. A text that is no
/// object is left as it is.
fn doubled(text: &str) -> String {
    let Ok(Value::Object(members)) = serde_json::from_str::<Value>(text) else {
        return text.to_owned();
    };
    let Some(rest) = text.trim_start().strip_prefix('{') else {
        return text.to_owned();
    };
    let decoys: String = members
        .keys()
        .map(|key| Value::from(key.as_str()).to_string() + ":null,")
        .collect();
    format!("{{{decoys}{rest}")
}

/// A broker that carries each message's body with its keys given twice,
/// when it doubles.
struct Doubling(InMemoryTurnBroker, bool);

impl TurnBroker for Doubling {
    fn post<'a>(
        &'a self,
        node: &'a str,
        messages: &'a [BrokerMessage],
    ) -> TurnFuture<'a, Result<(), RoomKitError>> {
        Box::pin(async move {
            let messages: Vec<BrokerMessage> = messages
                .iter()
                .map(|message| BrokerMessage {
                    body: if self.1 {
                        doubled(&message.body)
                    } else {
                        message.body.clone()
                    },
                    ..message.clone()
                })
                .collect();
            self.0.post(node, &messages).await
        })
    }

    fn inbox<'a>(
        &'a self,
        node: &'a str,
        block: Duration,
    ) -> TurnFuture<'a, Result<Box<dyn TurnInbox>, RoomKitError>> {
        self.0.inbox(node, block)
    }

    fn acknowledge<'a>(
        &'a self,
        node: &'a str,
        ids: &'a [String],
    ) -> TurnFuture<'a, Result<(), RoomKitError>> {
        self.0.acknowledge(node, ids)
    }
}

/// A registry whose view holds each executor's declaration with its keys
/// given twice, when it doubles.
struct DoublingRegistry(InMemoryTurnRegistry, bool);

impl TurnRegistry for DoublingRegistry {
    fn connect(&self) -> TurnFuture<'_, Result<(), RoomKitError>> {
        self.0.connect()
    }

    fn connected(&self) -> bool {
        self.0.connected()
    }

    fn beat<'a>(&'a self, beat: &'a Beat) -> TurnFuture<'a, Result<(), RoomKitError>> {
        self.0.beat(beat)
    }

    fn beater(&self) -> TurnFuture<'_, Result<Box<dyn BeatWriter>, RoomKitError>> {
        self.0.beater()
    }

    fn view(&self, forget_after_ms: i64) -> TurnFuture<'_, Result<RegistryView, RoomKitError>> {
        Box::pin(async move {
            let mut view = self.0.view(forget_after_ms).await?;
            for (_, declared) in view.executors.values_mut().filter(|_| self.1) {
                *declared = declared.as_deref().map(doubled);
            }
            Ok(view)
        })
    }

    fn forget_owner<'a>(&'a self, node: &'a str) -> TurnFuture<'a, Result<(), RoomKitError>> {
        self.0.forget_owner(node)
    }

    fn beats<'a>(
        &'a self,
        members: &'a [&'a str],
        running: &'a [(&'a str, Vec<&'a str>)],
    ) -> TurnFuture<'a, Result<Beats, RoomKitError>> {
        self.0.beats(members, running)
    }

    fn holder<'a>(
        &'a self,
        channel: &'a str,
        room: &'a str,
    ) -> TurnFuture<'a, Result<Option<String>, RoomKitError>> {
        self.0.holder(channel, room)
    }

    fn hold<'a>(
        &'a self,
        channel: &'a str,
        room: &'a str,
        member: &'a str,
    ) -> TurnFuture<'a, Result<(), RoomKitError>> {
        self.0.hold(channel, room, member)
    }

    fn forget_holder<'a>(
        &'a self,
        channel: &'a str,
        room: &'a str,
    ) -> TurnFuture<'a, Result<(), RoomKitError>> {
        self.0.forget_holder(channel, room)
    }

    fn claim_presence<'a>(
        &'a self,
        channel_id: &'a str,
        room_id: &'a str,
        online: Option<bool>,
    ) -> TurnFuture<'a, Result<bool, RoomKitError>> {
        self.0.claim_presence(channel_id, room_id, online)
    }
}

fn request() -> TurnRequest {
    let fixture = include_str!("../fixtures/turns/python-case1.jsonl");
    let row: Value = serde_json::from_str(fixture.lines().next().unwrap()).unwrap();
    serde_json::from_value(row["message"].clone()).unwrap()
}

/// A turn's host, handed over after the turn, and the answer to the call
/// the turn made.
type Handed = (TurnHost, Result<Value, String>);

/// An agent whose turn calls its host once, then hands the host and the
/// call's answer over.
struct Agent {
    id: ChannelId,
    hosts: mpsc::UnboundedSender<Handed>,
}

impl Channel for Agent {
    fn channel_id(&self) -> ChannelId {
        self.id.clone()
    }

    fn channel_type(&self) -> ChannelType {
        ChannelType::AI
    }

    fn category(&self) -> ChannelCategory {
        ChannelCategory::Intelligence
    }

    fn handle_inbound(
        &self,
        message: InboundMessage,
        context: RoomContext,
    ) -> impl Future<Output = Result<RoomEvent, ChannelError>> + Send {
        ready(Ok(roomkit::default_inbound_event(self, &message, &context)))
    }

    fn deliver(
        &self,
        _: RoomEvent,
        _: ChannelBinding,
        _: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        ready(Ok(ChannelOutput::empty()))
    }

    fn on_event(
        &self,
        _: RoomEvent,
        _: ChannelBinding,
        _: RoomContext,
    ) -> impl Future<Output = Result<ChannelOutput, ChannelError>> + Send {
        let host = roomkit::current_turn_host().unwrap();
        let hosts = self.hosts.clone();
        async move {
            let answer = host.call("in_turn", None).await;
            hosts
                .send((host, answer.map_err(|error| error.to_string())))
                .unwrap();
            Ok(ChannelOutput::empty())
        }
    }
}

fn worker() -> (TurnExecutor, mpsc::UnboundedReceiver<Handed>) {
    let (hosts, receiver) = mpsc::unbounded_channel();
    let worker = TurnExecutor::new(
        move |id| {
            ready(Ok(Some(Agent {
                id,
                hosts: hosts.clone(),
            })))
        },
        TurnExecutorOptions {
            hosts: Some(["ai".into()].into()),
            executor_id: Some("agent-node".into()),
            ..Default::default()
        },
    )
    .unwrap();
    (worker, receiver)
}

/// An owner answering each room call with its verb.
struct Owner;

impl RoomOwner for Owner {
    fn room_call(&self, message: RoomCall) -> TurnFuture<'_, Result<HostResult, RoomKitError>> {
        Box::pin(async move {
            Ok(HostResult {
                call_id: message.call_id,
                result: json!({"verb": message.verb}),
                error: None,
                record_changes: None,
            })
        })
    }

    fn room_publication(&self, _: RoomPublication) -> TurnFuture<'_, Result<(), RoomKitError>> {
        Box::pin(async { Ok(()) })
    }
}

/// What a turn and a call across two nodes read.
#[derive(Debug, PartialEq)]
struct Read {
    /// Whether the owner node sees the worker's executor.
    seen: bool,
    /// The answer to a channel call.
    answered: Result<Value, String>,
    /// The turn's frames, by kind.
    frames: Vec<String>,
    /// The answer to the host call the agent's turn makes.
    host_call: Result<Value, String>,
    /// The answer to a room call the agent's host makes after its turn.
    room_call: Result<Value, String>,
}

/// What an owner node and a worker node read of a turn, of a channel call
/// and of a room call, every text between them with its keys given twice
/// when `doubling`.
async fn across(doubling: bool) -> Read {
    let broker = Arc::new(Doubling(InMemoryTurnBroker::new(), doubling));
    let registry = Arc::new(DoublingRegistry(InMemoryTurnRegistry::new(), doubling));
    let node = || {
        TurnBackendHandle::new(Arc::new(DistributedTurnBackend::new(
            Arc::<Doubling>::clone(&broker),
            Arc::<DoublingRegistry>::clone(&registry),
            DistributedTurnBackendOptions {
                timeouts: TurnTimeouts {
                    accept: Duration::from_millis(200),
                    heartbeat_interval: Duration::from_millis(10),
                    heartbeat_timeout: Duration::from_millis(200),
                    cancel: Duration::from_millis(200),
                    ..TurnTimeouts::default()
                },
                ..DistributedTurnBackendOptions::default()
            },
        )))
    };
    let (owner, worker_node) = (node(), node());
    owner.attend(Arc::new(Owner)).await.unwrap();
    let (worker, mut hosts) = worker();
    worker_node.serve(Arc::new(worker.clone())).await.unwrap();
    let executors = owner.executors_now().unwrap().await.unwrap();
    let request = request();
    let call = ChannelCall::new(
        request.channel_id.clone(),
        request.room_id.clone(),
        "unknown",
    );
    let answered = owner
        .control(ChannelControl::ChannelCall(Box::new(call)))
        .await
        .map(|answer| serde_json::to_value(answer).unwrap())
        .map_err(|error| error.to_string());
    let no_turn = || Err("no turn".to_owned());
    let (frames, host_call, room_call) = match owner.submit(request).await {
        Ok(link) => {
            let frames = frames(link.as_ref()).await;
            link.release();
            match tokio::time::timeout(WAIT, hosts.recv()).await {
                Ok(Some((host, host_call))) => {
                    let answer = host.call("probe", None).await;
                    (frames, host_call, answer.map_err(|error| error.to_string()))
                }
                Ok(None) | Err(_) => (frames, no_turn(), no_turn()),
            }
        }
        Err(error) => (vec![error.to_string()], no_turn(), no_turn()),
    };
    worker_node.close().await.unwrap();
    owner.close().await.unwrap();
    worker.close().await;
    Read {
        seen: executors
            .iter()
            .any(|seen| seen.executor_id == "agent-node"),
        answered,
        frames,
        host_call,
        room_call,
    }
}

/// The kinds of the frames a turn's link reads up to its end, each host
/// call answered with its verb, or up to a frame that does not come.
async fn frames(link: &dyn TurnLink) -> Vec<String> {
    let mut frames = Vec::new();
    loop {
        let Ok(received) = tokio::time::timeout(WAIT, link.receive()).await else {
            frames.push("no frame".to_owned());
            return frames;
        };
        match received {
            Ok((_, Frame::Accepted { .. })) => frames.push("accepted".to_owned()),
            Ok((_, Frame::HostCall { call_id, verb, .. })) => {
                frames.push(format!("host call {verb}"));
                let answer = Control::HostResult {
                    call_id,
                    result: json!({ "verb": verb }),
                    error: None,
                    record_changes: None,
                };
                link.send(answer).await.unwrap();
            }
            Ok((_, Frame::FrameworkEvent { event_type, .. })) => frames.push(event_type),
            Ok((_, Frame::Output { output, .. })) => {
                frames.push(format!("output, responded {}", output.responded));
            }
            Ok((_, Frame::End)) => {
                frames.push("end".to_owned());
                return frames;
            }
            Ok((_, other)) => frames.push(format!("{other:?}")),
            Err(error) => {
                frames.push(error.to_string());
                return frames;
            }
        }
    }
}

// Python: the turn wire's pydantic models (roomkit.turns.wire), whose
// model_validate_json reads a key given twice as its last value. Each text
// a node reads here gives each of its keys twice, null first: the executor
// declared, the request, the frames, the host call's answer, the channel
// call and its answer, the room call and its answer. Python reads each as
// the plain text. Before RMK-2470 the owner saw no executor, the channel
// call found none either, and the turn failed with no_executor.
#[tokio::test]
async fn a_turn_whose_texts_give_each_key_twice_reads_as_python_reads_it() {
    let plain = across(false).await;
    let refused = "Channel 'ai' has no per-room verb 'unknown'";
    assert_eq!(
        plain,
        Read {
            seen: true,
            answered: Ok(json!({
                "type": "channel_result",
                "result": null,
                "error": {
                    "kind": "builtins:ValueError",
                    "message": refused,
                    "args": [refused],
                    "attributes": {"variant": "Value"},
                    "causes": [],
                    "traceback": null,
                    "bases": [],
                },
                "room_state": null,
                "executor_id": "agent-node",
            })),
            frames: [
                "accepted",
                "host call in_turn",
                "output, responded false",
                "end"
            ]
            .map(str::to_owned)
            .into(),
            host_call: Ok(json!({"verb": "in_turn"})),
            room_call: Ok(json!({"verb": "probe"})),
        }
    );
    assert_eq!(across(true).await, plain);
}

#[test]
fn a_doubled_text_gives_each_key_first_as_null() {
    assert_eq!(
        doubled(r#"{"turn_id":"t","seq":1}"#),
        r#"{"turn_id":null,"seq":null,"turn_id":"t","seq":1}"#
    );
    assert_eq!(doubled("refused"), "refused");
}
