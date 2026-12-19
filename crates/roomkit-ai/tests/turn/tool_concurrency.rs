//! Local tool scheduling in a model round (RFC §6.4).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use roomkit::Channel;
use roomkit_ai::{
    AiChannel, AiChannelOptions, AiResponse, AiTool, AiToolCall, FinishReason, MockAiProvider,
    MockAiProviderOptions, ToolConcurrency, ToolError, ToolHandler, ToolResult,
};
use tokio::sync::Notify;

use super::support::{Room, channel};

fn agent(
    streaming: bool,
    names: &[&str],
    mut options: AiChannelOptions,
) -> AiChannel<MockAiProvider> {
    let mut response = AiResponse::new("");
    for (i, name) in names.iter().enumerate() {
        response
            .tool_calls
            .push(AiToolCall::new(format!("c{i}"), *name));
        options
            .tools
            .push(AiTool::new(*name, *name).unwrap().into());
    }
    response.finish_reason = Some(FinishReason::ToolCalls);
    let model = MockAiProvider::new(MockAiProviderOptions {
        ai_responses: Some(vec![response, AiResponse::new("done")]),
        streaming,
        ..MockAiProviderOptions::default()
    });
    AiChannel::new(channel("assistant"), model, options).unwrap()
}

// Python: tests/test_tool_concurrency.py::test_sequential_waits_on_both_sides_of_the_barrier
#[tokio::test(start_paused = true)]
async fn consecutive_barriers_each_wait_for_every_earlier_call() {
    let log = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&log);
    let handler = ToolHandler::new(move |name, _| {
        let seen = Arc::clone(&seen);
        async move {
            seen.lock().unwrap().push(name.clone());
            let delay = if name == "left" { 60 } else { 20 };
            tokio::time::sleep(Duration::from_millis(delay)).await;
            seen.lock().unwrap().push(format!("end {name}"));
            Ok(ToolResult::Text(name))
        }
    });
    let options = AiChannelOptions {
        tool_handler: Some(handler),
        tool_concurrency: ["save", "refresh"]
            .map(|name| (name.to_owned(), ToolConcurrency::Sequential))
            .into(),
        ..AiChannelOptions::default()
    };
    let names = ["left", "right", "save", "refresh", "last"];
    let room = Room::with_agent(agent(true, &names, options)).await;
    room.says("Go.").await;
    let events = log.lock().unwrap().clone();
    assert_eq!(
        events,
        [
            "left",
            "right",
            "end right",
            "end left",
            "save",
            "end save",
            "refresh",
            "end refresh",
            "last",
            "end last"
        ]
    );
    room.kit.close().await.unwrap();
}

// Python: tests/test_tool_concurrency.py::test_a_failed_call_releases_its_group_and_waiting_costs_no_timeout
#[tokio::test(start_paused = true)]
async fn failure_releases_the_group_and_waiting_costs_no_timeout() {
    for streaming in [false, true] {
        let group = ToolConcurrency::exclusive();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let handler = ToolHandler::new(move |name, _| {
            let log = Arc::clone(&log);
            async move {
                log.lock().unwrap().push(name.clone());
                if name == "slow" {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    log.lock().unwrap().push("failed".into());
                    return Err(ToolError::failed("failure"));
                }
                Ok(ToolResult::Text("ok".into()))
            }
        });
        let options = AiChannelOptions {
            tool_handler: Some(handler),
            tool_concurrency: [("slow".into(), group.clone()), ("fast".into(), group)].into(),
            tool_timeouts: [("fast".into(), Some(Duration::from_millis(20)))].into(),
            ..AiChannelOptions::default()
        };
        let room = Room::with_agent(agent(streaming, &["slow", "fast"], options)).await;
        tokio::time::timeout(Duration::from_secs(5), room.says("Go."))
            .await
            .unwrap();
        assert_eq!(*seen.lock().unwrap(), ["slow", "failed", "fast"]);
        room.kit.close().await.unwrap();
    }
}

// Python: tests/test_tool_concurrency.py::test_shared_group_survives_cancelled_waiter_and_holder
#[tokio::test]
async fn close_cuts_a_queued_call_and_releases_the_group_for_another_channel() {
    let group = ToolConcurrency::exclusive();
    let started = Arc::new(Notify::new());
    let waiting = Arc::new(Notify::new());
    let seen = Arc::new(Mutex::new(Vec::new()));
    let make = |names: &[&str]| {
        let log = Arc::clone(&seen);
        let started = Arc::clone(&started);
        let waiting = Arc::clone(&waiting);
        let handler = ToolHandler::new(move |name, _| {
            let log = Arc::clone(&log);
            let started = Arc::clone(&started);
            let waiting = Arc::clone(&waiting);
            async move {
                log.lock().unwrap().push(name.clone());
                if name == "held" {
                    started.notify_one();
                    std::future::pending::<()>().await;
                }
                if name == "independent" {
                    waiting.notify_one();
                }
                Ok(ToolResult::Text(name))
            }
        });
        let options = AiChannelOptions {
            tool_handler: Some(handler),
            tool_concurrency: [((*names.first().unwrap()).to_owned(), group.clone())].into(),
            ..AiChannelOptions::default()
        };
        agent(true, names, options)
    };
    let holder = make(&["held"]);
    let waiter = make(&["cancelled", "independent"]);
    let first = Room::with_agent(holder.clone()).await;
    let second = Room::with_agent(waiter.clone()).await;
    let third = Room::with_agent(make(&["next"])).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(
            first.says("Hold."),
            async {
                started.notified().await;
                second.says("Wait.").await;
            },
            async {
                waiting.notified().await;
                assert_eq!(*seen.lock().unwrap(), ["held", "independent"]);
                waiter.close().await;
                holder.close().await;
            }
        );
        third.says("Go.").await;
    })
    .await
    .unwrap();
    assert_eq!(*seen.lock().unwrap(), ["held", "independent", "next"]);
    for room in [first, second, third] {
        room.kit.close().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn arguments_split_a_round_and_a_hook_cannot_turn_a_parallel_read_into_a_write() {
    use super::{
        HookOptions, HookResult, HookTrigger, ModifyOptions, ScriptedProvider, ScriptedRound,
        ToolCallEvent,
    };
    let model = ScriptedProvider::new([
        ScriptedRound::calling(
            "",
            [
                ("a", "access", r#"{"key":"a"}"#),
                ("b", "access", r#"{"key":"b"}"#),
                ("c", "access", r#"{"key":"write"}"#),
                ("d", "access", r#"{"key":"d"}"#),
                ("e", "access", r#"{"key":"rewrite"}"#),
            ],
        ),
        ScriptedRound::answering("done"),
    ]);
    let log = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&log);
    let mut tool = AiTool::new("access", "Access").unwrap();
    tool.parameters = serde_json::json!({"type":"object","properties":{"key":{"type":"string"}}});
    let mut options = AiChannelOptions {
        tools: vec![tool.into()],
        tool_handler: Some(ToolHandler::new(move |_, args| {
            let seen = Arc::clone(&seen);
            async move {
                let key = args["key"].as_str().unwrap().to_owned();
                seen.lock().unwrap().push(key.clone());
                tokio::time::sleep(Duration::from_millis(10)).await;
                seen.lock().unwrap().push(format!("end {key}"));
                Ok(ToolResult::Text(key))
            }
        })),
        ..Default::default()
    };
    options.tool_barriers.insert("access".into(), |args| {
        args.get("key").is_some_and(|k| k == "write")
    });
    let agent = AiChannel::new(channel("assistant"), model.clone(), options).unwrap();
    let room = Room::with_agent(agent).await;
    room.kit
        .hook(
            HookTrigger::BeforeToolUse,
            |mut event: ToolCallEvent, _| async move {
                if event.tool_call_id == "e" {
                    event.arguments.insert("key".into(), "write".into());
                }
                Ok(HookResult::modify(event, ModifyOptions::default()))
            },
            HookOptions {
                name: "rewrite".into(),
                ..Default::default()
            },
        )
        .unwrap();
    room.says("go").await;
    let events = log.lock().unwrap().clone();
    assert_eq!(&events[..2], ["a", "b"]);
    assert_eq!(&events[4..], ["write", "end write", "d", "end d"]);
    let requests = model.requests();
    let results: Vec<_> = requests[1]
        .messages
        .iter()
        .flat_map(roomkit_ai::AiMessage::tool_results)
        .collect();
    assert_eq!(results.len(), 5);
    assert!(results[4].is_error);
    assert!(results[4].as_text().contains("changed before it ran"));
    room.kit.close().await.unwrap();
}

#[tokio::test]
async fn progress_guard_runs_changed_observations_and_bounds_an_actual_loop() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for different in [true, false] {
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = Arc::clone(&calls);
        let mut responses = Vec::new();
        for id in 0..12 {
            let mut response = AiResponse::new("");
            response
                .tool_calls
                .push(AiToolCall::new(format!("c{id}"), "status"));
            response.finish_reason = Some(FinishReason::ToolCalls);
            responses.push(response);
        }
        responses.push(AiResponse::new("done"));
        let model = MockAiProvider::new(MockAiProviderOptions {
            ai_responses: Some(responses),
            ..Default::default()
        });
        let options = AiChannelOptions {
            tool_repeat_policy: roomkit_ai::ToolRepeatPolicy::ConsecutiveRounds {
                is_wait: |_, _, _| false,
            },
            tools: vec![AiTool::new("status", "Inspect state").unwrap().into()],
            tool_handler: Some(ToolHandler::new(move |_, _| {
                let index = seen.fetch_add(1, Ordering::SeqCst);
                async move {
                    Ok(ToolResult::Text(if different {
                        index.to_string()
                    } else {
                        "same".into()
                    }))
                }
            })),
            max_tool_rounds: 15,
            ..Default::default()
        };
        let room =
            Room::with_agent(AiChannel::new(channel("assistant"), model, options).unwrap()).await;
        room.says("Go.").await;
        assert_eq!(calls.load(Ordering::SeqCst), if different { 12 } else { 8 });
        room.kit.close().await.unwrap();
    }
}

#[tokio::test]
async fn steering_wakes_concurrent_tools_without_consuming_the_message() {
    use roomkit::model::InjectMessage;
    let started = Arc::new(tokio::sync::Barrier::new(3));
    let gate = Arc::clone(&started);
    let resumed = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&resumed);
    let options = AiChannelOptions {
        tool_handler: Some(ToolHandler::new(move |_, _| {
            let gate = Arc::clone(&gate);
            let seen = Arc::clone(&seen);
            async move {
                gate.wait().await;
                roomkit_ai::wait_for_steering().await;
                // A late waiter sees it too, until the loop reads it.
                roomkit_ai::wait_for_steering().await;
                seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(ToolResult::Text("awake".into()))
            }
        })),
        ..Default::default()
    };
    let room = Room::with_agent(agent(false, &["left", "right"], options)).await;
    let inject = async {
        started.wait().await;
        room.kit
            .steer(
                &super::support::room_id(),
                &channel("assistant"),
                InjectMessage::new("New instructions."),
                roomkit::SteerOptions::default(),
            )
            .await
            .unwrap()
    };
    tokio::time::timeout(Duration::from_secs(5), async {
        let (_, reached) = tokio::join!(room.says("Go."), inject);
        assert_eq!(reached, 1);
    })
    .await
    .unwrap();
    assert_eq!(resumed.load(std::sync::atomic::Ordering::SeqCst), 2);
    room.kit.close().await.unwrap();
}

// Python: test_generation_time_sums_rounds_and_excludes_tools.
#[tokio::test(start_paused = true)]
async fn generation_time_excludes_an_ordinary_tool_round() {
    use roomkit::{HookExecution, HookOptions, HookTrigger};
    use roomkit_ai::AiResponseEvent;

    let options = AiChannelOptions {
        tool_handler: Some(ToolHandler::new(|_, _| async {
            tokio::time::advance(Duration::from_secs(3)).await;
            Ok(ToolResult::Text("ready".into()))
        })),
        ..AiChannelOptions::default()
    };
    let room = Room::with_agent(agent(true, &["read"], options)).await;
    let (send, mut received) = tokio::sync::mpsc::unbounded_channel();
    room.kit
        .hook(
            HookTrigger::OnAiResponse,
            move |event: AiResponseEvent, _| {
                send.send((event.generation_ms, event.latency_ms)).unwrap();
                std::future::ready(())
            },
            HookOptions {
                name: "timing".to_owned(),
                execution: HookExecution::Async,
                ..Default::default()
            },
        )
        .unwrap();
    room.says("Go.").await;
    let (generation, total) = tokio::time::timeout(Duration::from_secs(5), received.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(total >= generation.unwrap() + 3000);
    room.kit.close().await.unwrap();
}

// Python: tests/test_tool_concurrency.py::test_a_cancel_ends_the_wait_for_a_group_another_channel_holds
#[tokio::test]
async fn a_cancel_ends_the_wait_for_a_group_another_channel_holds() {
    for streaming in [false, true] {
        let group = Arc::new(tokio::sync::Mutex::new(()));
        let held = group.lock().await;
        let (tx, mut calls) = tokio::sync::mpsc::unbounded_channel();
        let options = AiChannelOptions {
            tool_handler: Some(ToolHandler::new(move |name, _| {
                tx.send(name.clone()).unwrap();
                async move { Ok(ToolResult::Text(name)) }
            })),
            tool_concurrency: [(
                "click".into(),
                ToolConcurrency::Exclusive(Arc::clone(&group)),
            )]
            .into(),
            ..Default::default()
        };
        let waiter = agent(streaming, &["click", "look"], options);
        let room = Room::with_agent(waiter.clone()).await;
        let cancel = async {
            assert_eq!(calls.recv().await.as_deref(), Some("look"));
            for _ in 0..2 {
                waiter
                    .steer(
                        roomkit::model::Cancel::default(),
                        roomkit_ai::SteerOptions {
                            room_id: Some(super::support::room_id()),
                            ..Default::default()
                        },
                    )
                    .unwrap();
            }
        };
        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(room.says("Wait."), cancel);
        })
        .await
        .unwrap();
        drop(held);
        room.kit.close().await.unwrap();
        assert!(calls.try_recv().is_err());
    }
}
