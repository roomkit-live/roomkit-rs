//! The tools an earlier turn opened on a model that holds tools unseen (RFC
//! §6.4), where the shared scenarios (`tool-search/`, `skill-gating/`,
//! `executors/`) cannot say it: a gate that closes between two turns.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pretty_assertions::assert_eq;
use roomkit::ChannelError;
use roomkit_ai::testing::{ScriptedProvider, ScriptedRound};
use roomkit_ai::{
    AiChannel, AiChannelOptions, AiChannelTurnConfig, AiContext, Skill, SkillMetadata,
    SkillRegistry, SkillToolNames,
};

use super::router::{Holding, shop};
use super::support::{Room, channel};

/// The names `request`'s results reference, then those it holds.
fn opened_and_held(request: &AiContext) -> (Vec<String>, Vec<String>) {
    let opened = request
        .messages
        .iter()
        .flat_map(|message| message.tool_results())
        .flat_map(|result| result.references.clone())
        .collect();
    let held = request
        .tools
        .iter()
        .filter(|tool| tool.defer_loading)
        .map(|tool| tool.name.clone())
        .collect();
    (opened, held)
}

/// A registry whose one skill gates `track_shipment`.
fn gating() -> SkillRegistry {
    let skills = SkillRegistry::default();
    let mut metadata = SkillMetadata::new("shipping", "Ship parcels");
    metadata.allowed_tools = Some(SkillToolNames::List(vec!["track_shipment".to_owned()]));
    skills
        .add(Skill {
            metadata,
            instructions: "Ship.".into(),
            path: ".".into(),
        })
        .unwrap();
    skills
}

// Python: tests/test_tools_kept_open.py::test_a_skill_closed_since_shows_no_tool_it_gates
/// The first turn finds `track_shipment`, which a skill gates from the second
/// on: still declared, held, it is shown by no replayed reference, and the
/// activation that opens it references it.
#[tokio::test]
async fn a_tool_a_gate_closed_since_is_referenced_by_its_activation_alone() {
    let find = r#"{"query": "track shipment", "max_results": 1}"#;
    let model = ScriptedProvider::new([
        ScriptedRound::calling("", [("c0", "find_tools", find)]),
        ScriptedRound::answering("Found."),
        ScriptedRound::calling("", [("c1", "activate_skill", r#"{"name": "shipping"}"#)]),
        ScriptedRound::answering("Done."),
    ]);
    let turns = AtomicUsize::new(0);
    let configure = move |_, _| {
        let skills = match turns.fetch_add(1, Ordering::SeqCst) {
            0 => SkillRegistry::default(),
            _ => gating(),
        };
        let config = AiChannelTurnConfig {
            skills: Some(skills),
            ..Default::default()
        };
        let answer: Pin<
            Box<dyn Future<Output = Result<Option<AiChannelTurnConfig>, ChannelError>> + Send>,
        > = Box::pin(std::future::ready(Ok(Some(config))));
        answer
    };
    let options = AiChannelOptions {
        tools: shop().into(),
        tool_search: Some(true),
        skills: Some(SkillRegistry::default()),
        config_provider: Some(Arc::new(configure)),
        ..AiChannelOptions::default()
    };
    let agent = AiChannel::new(channel("assistant"), Holding(model.clone()), options).unwrap();
    let room = Room::with_agent(agent).await;

    room.says("Where is my parcel?").await;
    room.says("And now?").await;
    room.kit.close().await.unwrap();

    let held = vec!["lookup_order".to_owned(), "track_shipment".to_owned()];
    let opened = vec!["track_shipment".to_owned()];
    let read: Vec<_> = model.requests().iter().map(opened_and_held).collect();
    assert_eq!(
        read,
        [
            (Vec::new(), held.clone()),
            (opened.clone(), held.clone()),
            (Vec::new(), held.clone()),
            (opened, held),
        ]
    );
}
