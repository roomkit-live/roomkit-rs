//! Public policy behavior for RFC §19.7.5.
use roomkit::model::{ChannelId, ChannelType, EventSource, RoomEvent, RoomId, TextContent};
use roomkit::orchestration::{DispatchCandidate, DispatchError, DispatchPolicy, DispatchTurn};
use roomkit_ai::{
    ClassifierDispatchPolicy, ClassifierDispatchPolicyOptions as Options, MockClassifier,
    MockClassifierOptions,
};
use serde_json::json;
use std::sync::Arc;

fn turn(names: &[&str]) -> Result<DispatchTurn, DispatchError> {
    let id = RoomId::new("r1")?;
    let event = RoomEvent::new(
        id.clone(),
        EventSource::new(ChannelId::new("sms")?, ChannelType::SMS),
        TextContent::new("Need help"),
    );
    let mut turn = DispatchTurn::new(id, event);
    for name in names {
        turn.candidates
            .push(DispatchCandidate::new(ChannelId::new(*name)?));
    }
    Ok(turn)
}

#[tokio::test]
async fn one_call_per_nonempty_team_preserves_order_on_rounded_ties() -> Result<(), DispatchError> {
    let classifier = Arc::new(MockClassifier::new(MockClassifierOptions {
        answers: vec![
            serde_json::from_value(json!({"agent_0":0.4999,"agent_1":0.7,"agent_2":0.5}))?,
            serde_json::from_value(json!({"agent_0":0.1}))?,
        ],
        error: None,
    }));
    let policy = ClassifierDispatchPolicy::new(
        Arc::<MockClassifier>::clone(&classifier),
        Options::default(),
    )?;
    assert_eq!(policy.decide(turn(&[])?).await?.reason, "no candidate");
    assert_eq!(classifier.calls().len(), 0);
    let mut input = turn(&["sre", "dev", "other"])?;
    input.asked.push(ChannelId::new("sre")?);
    let decision = policy.decide(input).await?;
    assert_eq!(
        decision.agents,
        [ChannelId::new("dev")?, ChannelId::new("sre")?]
    );
    assert_eq!(decision.judgments.get("sre"), Some(&0.5));
    let calls = classifier.calls();
    assert_eq!(calls.len(), 1);
    let state = calls
        .first()
        .ok_or("classifier was not called")?
        .0
        .snapshot();
    assert_eq!(
        state["team"][0]["waits_for_an_answer_from_the_speaker"],
        true
    );
    assert!(
        state["team"][1]
            .get("waits_for_an_answer_from_the_speaker")
            .is_none()
    );
    let decision = policy.decide(turn(&["dev"])?).await?;
    assert_eq!(decision.reason, "nobody above threshold");
    assert_eq!(decision.agents.len(), 0);
    Ok(())
}

#[tokio::test]
async fn reject_bad_bounds_and_leave_errors_to_the_discussion() -> Result<(), DispatchError> {
    let classifier = Arc::new(MockClassifier::new(MockClassifierOptions {
        error: Some(Arc::new(std::io::Error::other("refused"))),
        answers: vec![],
    }));
    for (threshold, max_agents) in [(0., 1), (1.01, 1), (f64::NAN, 1), (1., 0)] {
        assert!(
            ClassifierDispatchPolicy::new(
                Arc::<MockClassifier>::clone(&classifier),
                Options {
                    threshold,
                    max_agents,
                    recent: 0
                }
            )
            .is_err()
        );
    }
    let policy = ClassifierDispatchPolicy::new(
        classifier,
        Options {
            recent: 0,
            ..Options::default()
        },
    )?;
    let mut input = turn(&["dev"])?;
    input.recent.push(input.event.clone());
    assert_eq!(policy.state(&input).snapshot()["conversation"], json!([]));
    assert!(policy.decide(input).await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_repeated_id_has_one_final_judgment() -> Result<(), DispatchError> {
    let classifier = Arc::new(MockClassifier::new(MockClassifierOptions {
        answers: vec![serde_json::from_value(
            json!({"agent_0":0.9,"agent_1":0.1,"agent_2":0.8}),
        )?],
        error: None,
    }));
    let policy = ClassifierDispatchPolicy::new(classifier, Options::default())?;
    let decision = policy.decide(turn(&["a", "a", "b"])?).await?;
    assert_eq!(decision.agents, [ChannelId::new("b")?]);
    Ok(())
}
