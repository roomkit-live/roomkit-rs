//! Record the actual socket callbacks, including attempts that fail or block.
use crate::{
    calls::{Called, Unreadable, field, finish},
    run::{Run, lock},
    scripted::{Reactions, event_subject},
    shape::members,
};
use futures_util::future::BoxFuture;
use roomkit::{
    ChannelError, ConnectWebsocketOptions, DisconnectWebsocketOptions, RegisterConnectionOptions,
    RoomKitError, SubscribeOptions, UnregisterConnectionOptions, UnsubscribeOptions,
    channels::StreamMessage,
    model::{ChannelId, RoomEvent},
};
use serde_json::{Value, json};
use std::sync::{Arc, Weak};

pub(crate) fn arguments(name: &str) -> Option<&'static [&'static str]> {
    Some(match name {
        "websocket.register_connection" | "connect_websocket" => &[
            "channel_id",
            "connection_id",
            "room_id",
            "send_fn",
            "stream_send_fn",
            "record_as",
            "stream_record_as",
        ],
        "websocket.subscribe" | "websocket.unsubscribe" => {
            &["channel_id", "connection_id", "room_id"]
        }
        "websocket.unregister_connection" | "disconnect_websocket" => {
            &["channel_id", "connection_id"]
        }
        _ => return None,
    })
}

pub(crate) fn check(channel: &Value, path: &str, found: &mut Vec<String>) {
    if let Some(options) = channel.get("websocket") {
        members(channel, &["id", "type", "websocket"], path, found);
        if channel["type"] != "websocket" || options != &json!({}) {
            found.push(format!(
                "{path}: expected a websocket channel with empty options"
            ));
        }
    }
}

pub(crate) fn validate(call: &Value, path: &str, found: &mut Vec<String>) {
    for member in ["send_fn", "stream_send_fn"] {
        let Some(value) = call.get(member) else {
            continue;
        };
        let Some(list) = value.as_array() else {
            found.push(format!("{path}.{member}: expected a list of reactions"));
            continue;
        };
        for (i, reaction) in list.iter().enumerate() {
            let at = format!("{path}.{member}[{i}]");
            members(reaction, &["when", "repeat", "gate", "fail"], &at, found);
            if let Some(condition) = reaction.get("when") {
                members(
                    condition,
                    &["room_id", "text", "stream"],
                    &format!("{at}.when"),
                    found,
                );
            }
        }
    }
}

type Sender<T> =
    Arc<dyn Fn(String, T) -> BoxFuture<'static, Result<(), ChannelError>> + Send + Sync>;

struct Recorder {
    run: Weak<Run>,
    channel: String,
    label: String,
    reactions: Reactions,
}

impl Recorder {
    fn new(run: &Arc<Run>, id: &ChannelId, label: &str, reactions: Option<&Value>) -> Self {
        lock(&run.observed)
            .websocket_sends
            .entry(id.to_string())
            .or_default()
            .entry(label.to_owned())
            .or_default();
        Self {
            run: Arc::downgrade(run),
            channel: id.to_string(),
            label: label.to_owned(),
            reactions: Reactions::new(reactions),
        }
    }
    fn send(&self, record: Value, subject: &Value) -> BoxFuture<'static, Result<(), ChannelError>> {
        let run = self.run.upgrade();
        if let Some(run) = &run {
            lock(&run.observed)
                .websocket_sends
                .entry(self.channel.clone())
                .or_default()
                .entry(self.label.clone())
                .or_default()
                .push(record);
        }
        let reaction = self.reactions.pick(subject);
        Box::pin(async move {
            if let (Some(run), Some(reaction)) = (run, reaction) {
                if let Some(gate) = reaction["gate"].as_str() {
                    run.gates.hold(gate).await;
                }
                if let Some(message) = reaction["fail"].as_str() {
                    return Err(message.to_owned().into());
                }
            }
            Ok(())
        })
    }
}

fn callbacks(
    run: &Arc<Run>,
    id: &ChannelId,
    connection: &str,
    spec: &Value,
) -> (Sender<RoomEvent>, Option<Sender<StreamMessage>>) {
    let label = spec["record_as"].as_str().unwrap_or(connection);
    let sender = Recorder::new(run, id, label, spec.get("send_fn"));
    let send: Sender<RoomEvent> = Arc::new(move |_, event| {
        let subject = event_subject(&event, event.room_id.as_str());
        sender.send(json!({"event":event}), &subject)
    });
    let stream = Recorder::new(
        run,
        id,
        spec["stream_record_as"].as_str().unwrap_or(label),
        spec.get("stream_send_fn"),
    );
    let stream_send: Sender<StreamMessage> = Arc::new(move |_, message| {
        let record = match message {
            StreamMessage::StreamStart { .. } => json!({"stream":"start"}),
            StreamMessage::StreamChunk { delta, .. } => json!({"stream":"delta","text":delta}),
            StreamMessage::StreamEnd { event, .. } => json!({"stream":"end","event":event}),
            StreamMessage::StreamError { error, .. } => json!({"stream":"error","error":error}),
        };
        let subject = json!({"stream":record["stream"],"text":record["text"]});
        stream.send(record, &subject)
    });
    (send, spec.get("stream_send_fn").map(|_| stream_send))
}

pub(crate) async fn call(run: &Arc<Run>, name: &str, spec: &Value) -> Result<Called, Unreadable> {
    let id: ChannelId = field(spec, "channel_id")?;
    let connection: String = field(spec, "connection_id")?;
    let organization_id = field(spec, "organization_id")?;
    let socket = || {
        lock(&run.websockets)
            .get(id.as_str())
            .cloned()
            .ok_or_else(|| format!("{id} is not a WebSocket channel"))
    };
    let result = match name {
        "connect_websocket" | "websocket.register_connection" => {
            let room = field(spec, "room_id")?;
            let (send, stream_send_fn) = callbacks(run, &id, &connection, spec);
            if name == "connect_websocket" {
                run.kit()
                    .connect_websocket(
                        &id,
                        &connection,
                        send,
                        &room,
                        ConnectWebsocketOptions {
                            organization_id,
                            stream_send_fn,
                        },
                    )
                    .await
            } else {
                socket()?.register_connection(
                    &connection,
                    send,
                    &room,
                    RegisterConnectionOptions {
                        organization_id,
                        stream_send_fn,
                    },
                )
            }
        }
        "disconnect_websocket" => {
            run.kit()
                .disconnect_websocket(
                    &id,
                    &connection,
                    DisconnectWebsocketOptions { organization_id },
                )
                .await
        }
        "websocket.unregister_connection" => socket()?
            .unregister_connection(&connection, UnregisterConnectionOptions { organization_id }),
        "websocket.subscribe" => socket()?.subscribe(
            &connection,
            &field(spec, "room_id")?,
            SubscribeOptions { organization_id },
        ),
        "websocket.unsubscribe" => socket()?.unsubscribe(
            &connection,
            &field(spec, "room_id")?,
            UnsubscribeOptions { organization_id },
        ),
        _ => return Err(format!("unknown socket operation {name}")),
    };
    if matches!(&result,Err(RoomKitError::Value(message)) if message.starts_with("No connection "))
    {
        return Ok(Err(crate::errors::named("connection_not_found")));
    }
    Ok(finish(run, name, result, |()| Value::Null))
}

#[tokio::test]
async fn replacing_a_channel_during_a_delta_keeps_the_cut_on_the_original_socket()
-> Result<(), String> {
    let mut scenario:Value=serde_json::from_str(include_str!("../../../../conformance/scenarios/transports/a-websocket-stream-cut-from-outside-ends-with-the-row-it-is-handed.json")).map_err(|e|e.to_string())?;
    let steps = scenario["steps"].as_array_mut().ok_or("missing steps")?;
    let at = steps
        .iter()
        .position(|step| step["call"] == "cancel_delivery")
        .ok_or("missing cancellation")?;
    steps.splice(at..at,[
        json!({"call":"unregister_channel","channel_id":"ws"}),
        json!({"call":"register_channel","channel":{"id":"ws","type":"websocket","websocket":{}}})
    ]);
    let problems = crate::harness::run(&scenario).await;
    assert!(problems.is_empty(), "{problems:?}");
    Ok(())
}
