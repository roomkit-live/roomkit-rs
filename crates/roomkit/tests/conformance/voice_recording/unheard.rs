//! Additional interleavings of the shared unheard-reply cases.
use serde_json::{Value, json};

fn superseded() -> Value {
    serde_json::from_str(include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../conformance/scenarios/voice/",
        "speech-that-resumes-past-min-speech-ms-supersedes-the-unheard-reply.json"
    )))
    .unwrap()
}

async fn check(scenario: &Value) {
    let errors = crate::harness::run(scenario).await;
    assert!(errors.is_empty(), "{errors:#?}");
}

#[tokio::test]
async fn an_incomplete_continuation_keeps_its_next_fragment() {
    let mut scenario = superseded();
    let hooks = scenario["setup"]["hooks"].as_array_mut().unwrap();
    hooks.push(
        json!({"name":"pending","trigger":"on_turn_incomplete","execution":"async",
        "reactions":[{"gate":"joined"}]}),
    );
    hooks.push(json!({"name":"words","trigger":"on_transcription","execution":"async"}));
    scenario["expect"]["hooks"]["words"] = json!([
        {"voice":{"text":"Book a table"}},{"voice":{"text":"for"}},{"voice":{"text":"two"}}
    ]);
    let steps = scenario["steps"].as_array_mut().unwrap();
    let open = steps
        .iter_mut()
        .find(|s| s["call"] == "voice.open")
        .unwrap();
    open["turns"] = json!([true, false, true]);
    open["transcripts"] = json!(["Book a table", "for", "two"]);
    open["vad"]
        .as_array_mut()
        .unwrap()
        .extend([json!({"type":"speech_start"}), json!({"type":"speech_end"})]);
    let tail = steps
        .iter()
        .position(|s| s["open"] == "synthesizing")
        .unwrap();
    let feed = steps[tail - 1].clone();
    steps.splice(
        tail..tail,
        [json!({"wait_for":"joined"}), json!({"open":"joined"}), feed],
    );
    check(&scenario).await;
}

#[tokio::test]
async fn transport_onset_cannot_interrupt_the_held_reply() {
    for strategy in ["immediate", "confirmed"] {
        let mut scenario = superseded();
        scenario["setup"]["hooks"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "name":"heard","trigger":"on_transcription","execution":"sync",
                "reactions":[{},{"gate":"judging"}]
            }));
        let steps = scenario["steps"].as_array_mut().unwrap();
        let open = steps
            .iter_mut()
            .find(|s| s["call"] == "voice.open")
            .unwrap();
        open["interruption"]["strategy"] = json!(strategy);
        let tail = steps
            .iter()
            .position(|s| s["open"] == "synthesizing")
            .unwrap();
        steps.splice(
            tail..tail,
            [
                json!({"wait_for":"judging"}),
                json!({"call":"voice.barge_in","channel_id":"phone","participant_id":"alice"}),
                json!({"open":"judging"}),
            ],
        );
        check(&scenario).await;
    }
}

#[tokio::test]
async fn disabling_audible_interruptions_still_supersedes_an_unheard_turn() {
    let mut scenario = superseded();
    let open = scenario["steps"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|s| s["call"] == "voice.open")
        .unwrap();
    open["interruption"]["strategy"] = json!("disabled");
    check(&scenario).await;
}

#[tokio::test]
async fn blocked_speech_during_the_first_transcription_hook_never_cuts_the_reply() {
    for strategy in ["confirmed", "immediate"] {
        let mut scenario: Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../conformance/scenarios/voice/",
            "blocked-speech-before-the-reply-is-heard-releases-it.json"
        )))
        .unwrap();
        let hooks = scenario["setup"]["hooks"].as_array_mut().unwrap();
        hooks[0]["reactions"][0]["gate"] = json!("first");
        hooks.push(
            json!({"name":"onset","trigger":"on_speech_start","execution":"async",
            "reactions":[{},{"gate":"second"}]}),
        );
        hooks.push(json!({"name":"cuts","trigger":"on_barge_in","execution":"async"}));
        scenario["expect"]["hooks"]["cuts"] = json!([]);
        let steps = scenario["steps"].as_array_mut().unwrap();
        let open = steps
            .iter_mut()
            .find(|s| s["call"] == "voice.open")
            .unwrap();
        open["interruption"] = json!({"strategy":strategy});
        let index = steps
            .iter()
            .position(|s| s["wait_for"] == "thinking")
            .unwrap();
        let mut frame = steps[index + 1].clone();
        frame["frames"] = json!(["AQI="]);
        steps.splice(
            index..index + 2,
            [
                json!({"wait_for":"first"}),
                frame.clone(),
                json!({"wait_for":"second"}),
                json!({"open":"second"}),
                json!({"open":"first"}),
                json!({"wait_for":"thinking"}),
                frame,
            ],
        );
        check(&scenario).await;
    }
}
