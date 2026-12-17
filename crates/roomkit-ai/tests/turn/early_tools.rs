//! A structured stream can pause after one complete call (RFC §6.4, §21.3).
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use roomkit::SteerOptions;
use roomkit::model::Cancel;
use roomkit_ai::{
    AiChannel, AiChannelOptions, AiContext, AiProvider, AiResponse, AiTool, FinishReason,
    ProviderError, ProviderStream, StreamDone, StreamEvent, StreamToolCall, StreamToolCallDelta,
    ToolConcurrency, ToolHandler, ToolResult,
};
use tokio::sync::Notify;

use super::support::{Room, channel, room_id};

#[derive(Default)]
struct Script {
    asked: AtomicBool,
    log: Arc<Mutex<Vec<String>>>,
    hold: bool,
    fail: bool,
    partial: bool,
}

impl AiProvider for Script {
    fn model_name(&self) -> &'static str {
        "early"
    }
    fn supports_structured_streaming(&self) -> bool {
        true
    }

    fn generate(
        &self,
        _: &AiContext,
    ) -> impl Future<Output = Result<AiResponse, ProviderError>> + Send {
        std::future::ready(Ok(AiResponse::new("")))
    }

    fn generate_structured_stream<'a>(&'a self, _: &'a AiContext) -> ProviderStream<'a> {
        let position = if self.asked.swap(true, Ordering::SeqCst) {
            4
        } else {
            0
        };
        Box::pin(Events {
            script: self,
            position,
        })
    }
}

struct Events<'a> {
    script: &'a Script,
    position: u8,
}

impl Stream for Events<'_> {
    type Item = Result<StreamEvent, ProviderError>;
    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let call = match self.position {
            0 => StreamEvent::ToolCallDelta(StreamToolCallDelta::new("c1", "read")),
            1 => {
                self.script.log.lock().unwrap().push("complete".into());
                let mut call = StreamToolCall::new("c1", "read");
                call.partial = self.script.partial;
                StreamEvent::ToolCall(call)
            }
            3 if self.script.hold => return Poll::Pending,
            2 if self.script.fail => {
                return Poll::Ready(Some(Err(ProviderError::from("stream failed"))));
            }
            2 => StreamEvent::ToolCall(StreamToolCall::new("c2", "tail")),
            3 => {
                self.script.log.lock().unwrap().push("done".into());
                StreamEvent::Done(StreamDone {
                    finish_reason: Some(FinishReason::ToolCalls),
                    ..StreamDone::default()
                })
            }
            4 => StreamEvent::Done(StreamDone {
                finish_reason: Some(FinishReason::Stop),
                ..StreamDone::default()
            }),
            _ => return Poll::Ready(None),
        };
        self.position = if self.position == 3 {
            5
        } else {
            self.position + 1
        };
        Poll::Ready(Some(Ok(call)))
    }
}

// Python: tests/test_early_tools.py::test_first_ineligible_call_holds_the_rest
#[tokio::test]
async fn only_a_complete_eligible_prefix_gets_a_head_start() {
    for case in [
        "enabled",
        "default",
        "stateful",
        "exclusive",
        "sequential",
        "budget",
        "writer",
        "partial",
    ] {
        let script = Script {
            partial: case == "partial",
            ..Script::default()
        };
        let log = Arc::clone(&script.log);
        let seen = Arc::clone(&log);
        let mut read = AiTool::new("read", "read").unwrap();
        read.changes_state = case == "stateful";
        let handler = ToolHandler::new(move |name, _| {
            let seen = Arc::clone(&seen);
            async move {
                seen.lock().unwrap().push(name.clone());
                Ok(ToolResult::Text(name))
            }
        });
        let mut options = AiChannelOptions {
            tools: vec![read.into(), AiTool::new("tail", "tail").unwrap().into()],
            tool_handler: Some(handler),
            ..AiChannelOptions::default()
        };
        if case != "default" {
            options.early_tools = ["read".to_owned(), "tail".to_owned()].into();
        }
        match case {
            "exclusive" => {
                options.tool_concurrency = [("read".into(), ToolConcurrency::exclusive())].into();
            }
            "sequential" => {
                options.tool_concurrency = [("read".into(), ToolConcurrency::Sequential)].into();
            }
            "budget" => options.turn_budget_tokens = Some(1000),
            "writer" => {
                options.tool_invalidation =
                    [("read".to_owned(), ["tail".to_owned()].into())].into();
            }
            _ => {}
        }
        let agent = AiChannel::new(channel("assistant"), script, options).unwrap();
        let room = Room::with_agent(agent).await;
        room.says("go").await;
        let seen = log.lock().unwrap().clone();
        match case {
            "enabled" => assert_eq!(seen, ["complete", "read", "tail", "done"]),
            "partial" => assert_eq!(seen, ["complete", "done", "tail"]),
            _ => assert_eq!(seen, ["complete", "done", "read", "tail"], "{case}"),
        }
        room.kit.close().await.unwrap();
    }
}

struct Pending(Arc<Notify>);
impl Drop for Pending {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

// Python: tests/test_early_tools.py::test_interrupted_generation_joins_pending_reads
#[tokio::test]
async fn steering_or_provider_failure_drops_pending_reads() {
    for fail in [false, true] {
        let entered = Arc::new(Notify::new());
        let closed = Arc::new(Notify::new());
        let start = Arc::clone(&entered);
        let end = Arc::clone(&closed);
        let handler = ToolHandler::new(move |_, _| {
            let start = Arc::clone(&start);
            let end = Arc::clone(&end);
            async move {
                let _active = Pending(end);
                start.notify_one();
                std::future::pending().await
            }
        });
        let options = AiChannelOptions {
            tools: vec![AiTool::new("read", "read").unwrap().into()],
            early_tools: ["read".to_owned()].into(),
            tool_handler: Some(handler),
            ..AiChannelOptions::default()
        };
        let script = Script {
            hold: !fail,
            fail,
            ..Script::default()
        };
        let agent = AiChannel::new(channel("assistant"), script, options).unwrap();
        let room = Arc::new(Room::with_agent(agent).await);
        let running = Arc::clone(&room);
        let turn = tokio::spawn(async move { running.says("go").await });
        tokio::time::timeout(Duration::from_secs(5), async {
            entered.notified().await;
            if !fail {
                assert_eq!(
                    room.kit
                        .steer(
                            &room_id(),
                            &channel("assistant"),
                            Cancel::default(),
                            SteerOptions::default()
                        )
                        .await
                        .unwrap(),
                    1
                );
            }
            turn.await.unwrap();
            closed.notified().await;
        })
        .await
        .unwrap();
        room.kit.close().await.unwrap();
    }
}

#[tokio::test]
async fn a_cut_keeps_the_finished_read_on_the_realtime_bus() {
    use roomkit::SubscribeRoomOptions;
    use roomkit::realtime::{EphemeralEvent, EphemeralEventType};

    let entered = Arc::new(Notify::new());
    let start = Arc::clone(&entered);
    let handler = ToolHandler::new(move |name, _| {
        let start = Arc::clone(&start);
        async move {
            if name == "tail" {
                start.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(ToolResult::Text(name))
        }
    });
    let options = AiChannelOptions {
        tools: ["read", "tail"]
            .map(|name| AiTool::new(name, name).unwrap().into())
            .into(),
        early_tools: ["read".to_owned(), "tail".to_owned()].into(),
        tool_handler: Some(handler),
        ..AiChannelOptions::default()
    };
    let script = Script {
        hold: true,
        ..Script::default()
    };
    let agent = AiChannel::new(channel("assistant"), script, options).unwrap();
    let room = Arc::new(Room::with_agent(agent).await);
    let (send, mut receive) = tokio::sync::mpsc::unbounded_channel();
    let record = move |event: EphemeralEvent| {
        let send = send.clone();
        async move {
            if event.r#type == EphemeralEventType::ToolCallEnd {
                drop(send.send(event.data));
            }
        }
    };
    room.kit
        .subscribe_room(&room_id(), record, SubscribeRoomOptions::default())
        .await
        .unwrap();
    let running = Arc::clone(&room);
    let turn = tokio::spawn(async move { running.says("go").await });
    tokio::time::timeout(Duration::from_secs(5), async {
        entered.notified().await;
        room.kit
            .steer(
                &room_id(),
                &channel("assistant"),
                Cancel::default(),
                SteerOptions::default(),
            )
            .await
            .unwrap();
        turn.await.unwrap();
        let data = receive.recv().await.unwrap();
        let calls = data.get("tool_calls").unwrap().as_array().unwrap();
        let states: Vec<_> = calls
            .iter()
            .map(|call| {
                (
                    call["name"].as_str().unwrap(),
                    call["status"].as_str().unwrap(),
                )
            })
            .collect();
        assert_eq!(states, [("read", "completed"), ("tail", "failed")]);
    })
    .await
    .unwrap();
    room.kit.close().await.unwrap();
}
