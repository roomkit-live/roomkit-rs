//! Turn-local observation invalidation (RFC §6.4).
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{
    AiChannel, AiChannelOptions, AiTool, ToolConcurrency, ToolError, ToolHandler, ToolResult,
};

use super::support::{Room, channel};

const STALE: &str =
    "[stale_tool_result] State changed. Read again before relying on this observation.";

// Python: tests/test_tool_invalidation.py::test_only_an_ordered_read_after_a_served_writer_stays_fresh
#[tokio::test]
async fn replay_obeys_barriers_groups_and_the_actual_write_outcome() {
    for mode in [
        "parallel",
        "barrier",
        "conditional",
        "exclusive",
        "independent",
        "failure",
        "off",
    ] {
        let names = ["before", "write", "after", "other"];
        let model = ScriptedProvider::new([
            ScriptedRound::calling("", names.map(|name| (name, name, "{}"))),
            ScriptedRound::answering("done"),
        ]);
        let handler = ToolHandler::new(move |name, _| async move {
            if mode == "failure" && name == "write" {
                return Err(ToolError::failed("transaction cancelled"));
            }
            Ok(ToolResult::Text(name))
        });
        let mut options = AiChannelOptions {
            tools: names
                .map(|name| AiTool::new(name, name).unwrap().into())
                .into(),
            tool_handler: Some(handler),
            ..AiChannelOptions::default()
        };
        if mode != "off" {
            options
                .tool_invalidation
                .insert("write".into(), ["before".into(), "after".into()].into());
        }
        if mode == "conditional" {
            options.tool_barriers.insert("write".into(), |_| true);
        }
        if mode == "barrier" {
            options
                .tool_concurrency
                .insert("write".into(), ToolConcurrency::Sequential);
        }
        if matches!(mode, "exclusive" | "independent") {
            let lock = ToolConcurrency::exclusive();
            let read = if mode == "exclusive" {
                lock.clone()
            } else {
                ToolConcurrency::exclusive()
            };
            options.tool_concurrency = [("write".into(), lock), ("after".into(), read)].into();
        }
        let agent = AiChannel::new(channel("assistant"), model.clone(), options).unwrap();
        let room = Room::with_agent(agent).await;
        room.says("go").await;
        let requests = model.requests();
        let request = requests.get(1).unwrap();
        let results = request
            .messages
            .iter()
            .flat_map(roomkit_ai::AiMessage::tool_results)
            .collect::<Vec<_>>();
        let [before, writer, after, other] = results.as_slice() else {
            panic!("expected four results")
        };
        assert_eq!(writer.is_error, mode == "failure");
        assert!(!before.is_error && !after.is_error);
        assert_eq!(other.as_text(), "other");
        assert_eq!(
            before.as_text(),
            if matches!(mode, "failure" | "off") {
                "before"
            } else {
                STALE
            },
            "{mode}"
        );
        assert_eq!(
            after.as_text(),
            if matches!(mode, "parallel" | "independent") {
                STALE
            } else {
                "after"
            },
            "{mode}"
        );
        room.kit.close().await.unwrap();
    }
}
