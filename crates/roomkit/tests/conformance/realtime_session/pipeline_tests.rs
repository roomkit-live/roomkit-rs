//! Session routing and authorization while the room changes agents.
use serde_json::json;

#[tokio::test]
async fn the_new_agent_is_prompted_to_greet_in_its_room_language() {
    let case = json!({
        "setup": {"channels": [
            {"type":"realtime_voice","id":"rt","realtime":{}},
            {"type":"ai","id":"first","agent":{},"model":{"rounds":[]}},
            {"type":"ai","id":"second","agent":{"role":"Advisor","language":"French"},"model":{"rounds":[]}}
        ],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"install_pipeline","handler":"h","agents":["first","second"],"voice_channel_id":"rt","greet_on_handoff":true,
             "stages":[{"agent_id":"first","phase":"intake","next":"support"},{"agent_id":"second","phase":"support"}]},
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"a"},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"transfer","name":"handoff_conversation",
             "arguments":{"target":"second","reason":"advice","summary":"Help requested."}},
            {"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"injections":[
                {"role":"system","text":{"$contains":["[Respond in French]","Advisor","introduce yourself"]}}
            ]}}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

// Python: tests/orchestration/test_realtime_pipeline_agent_policy.py::test_the_gate_judges_a_call_by_the_agent_the_room_talks_to
#[tokio::test]
async fn the_room_changes_agent_before_the_provider_replaces_its_declarations() {
    let case = json!({
        "setup":{"channels":[
            {"id":"rt","type":"realtime_voice","realtime":{"tools":{"pay":{"result":"paid"}}}},
            {"id":"first","type":"ai","agent":{},"model":{"rounds":[]}},
            {"id":"second","type":"ai","agent":{},"model":{"rounds":[]},"tool_policy":{"deny":["pay"]}}
        ],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"install_pipeline","handler":"p","voice_channel_id":"rt","agents":["first","second"],
             "stages":[{"agent_id":"first","phase":"intake","next":"support"},{"agent_id":"second","phase":"support"}]},
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"a"},
            {"call":"save_conversation_state","room_id":"r","transitions":[{"to_phase":"support","to_agent":"second"}]},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"payment","name":"pay"},
            {"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{
              "declared":[{"pay":"$any","handoff_conversation":"$any"}],"handlers":[],
              "results":[{"call_id":"payment","result":{"$contains":"Tool 'pay' is not permitted"}}]
            }}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

// Python: tests/test_human_input_doors.py::test_a_bound_named_for_the_tool_still_applies
#[tokio::test]
async fn an_explicit_bound_on_a_human_tool_precedes_its_own_timeout() {
    let case = json!({
        "setup":{"channels":[{"id":"rt","type":"realtime_voice","realtime":{
            "tool_timeouts_ms":{"ask":10},
            "tools":{"ask":{"result":"unused host answer"}},
            "human_input":{"tool_names":["ask"],"timeout_ms":150}
        }}],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"a"},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"question","name":"ask"},
            {"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{
                "results":[{"call_id":"question","result":{"$contains":"ToolTimeoutError"}}]
            }}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

#[tokio::test]
async fn a_session_uses_only_the_pipelines_own_tool_schemas() {
    let case = json!({
        "setup":{"channels":[{"type":"realtime_voice","id":"rt","realtime":{}},
            {"id":"agent","type":"ai","agent":{},"model":{"rounds":[]},"tools":[
                {"name":"book","description":"Book a slot","parameters":{"type":"object","required":["slot"],"properties":{"slot":{"type":"string"}}},"returns":"booked"}
            ]}],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"install_pipeline","handler":"p","voice_channel_id":"rt","agents":["agent"],"stages":[{"phase":"intake","agent_id":"agent"}]},
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"a","tools":["book","handoff_conversation"]},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"booking","name":"book"},
            {"idle":true},
            {"call":"realtime.reconfigure","channel_id":"rt","tools":["book","handoff_conversation"]},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{
                "declared":[{"book":{"$absent":true},"handoff_conversation":{"$absent":true}},
                            {"book":{"$absent":true},"handoff_conversation":{"$absent":true}}],
                "results":[{"call_id":"booking","result":{"$contains":"slot"}}]
            }}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

#[tokio::test]
async fn human_definitions_and_handoff_do_not_count_towards_the_search_threshold() {
    let case = json!({
        "setup":{"channels":[{"type":"realtime_voice","id":"rt","realtime":{
            "tool_search_threshold":1,"tools":{"weather":{"result":"clear"}},
            "human_input":{"tool_names":["ask"],"tools":[{"name":"ask","description":"Ask a person"}]}
        }},{"id":"agent","type":"ai","agent":{},"model":{"rounds":[]}}],
        "rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"install_pipeline","handler":"p","voice_channel_id":"rt","agents":["agent"],"stages":[{"phase":"intake","agent_id":"agent"}]},
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"a"},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"declared":[
                {"ask":"$any","weather":"$any","handoff_conversation":"$any","find_tools":{"$absent":true}}
            ]}}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

// Python: tests/test_session_started.py::TestGreetingGate::test_voice_greeting_holds_the_gate_until_it_fails
#[tokio::test]
async fn an_agent_delivery_waits_for_an_automatic_voice_greeting_to_end() {
    let case = json!({
        "setup":{"channels":[
            {"type":"realtime_voice","id":"rt","realtime":{"inject_script":[{"gate":"greeting","fails":"greeting interrupted"}]}},
            {"type":"websocket","id":"src"},
            {"type":"ai","id":"greeter","agent":{"greeting":"Welcome","auto_greet":true},"model":{"rounds":[]}},
            {"type":"ai","id":"helper","category":"intelligence","on_event":[{"gate":"helper"}]}],
            "rooms":[{"id":"r","bindings":[{"channel_id":"src"},{"channel_id":"rt"},{"channel_id":"greeter"},{"channel_id":"helper"}]}],
            "hooks":[{"name":"dispatch","trigger":"before_broadcast","reactions":[{"when":{"text":"go"},"gate":"dispatch"}]}]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"a","background":true,"as":"start"},
            {"wait_for":"greeting"},
            {"call":"send_event","channel_id":"src","room_id":"r","content":{"type":"text","body":"go"},"background":true,"as":"send"},
            {"wait_for":"dispatch"},{"open":"dispatch"},{"wait_for":"helper"},{"open":"helper"},{"await":"send"},{"await":"start"}
        ]
    });
    let slot = crate::identity::RunSlot::default();
    let run = crate::harness::run_with(&case, slot.clone(), None, std::convert::identity);
    let observe = async {
        let state = loop {
            if let Some(run) = slot.run() {
                break run;
            }
            tokio::task::yield_now().await;
        };
        assert!(state.gates.wait_for("dispatch").await);
        let reached = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            state.gates.wait_for("helper"),
        )
        .await;
        state.gates.open("greeting");
        assert!(
            reached.is_err(),
            "the agent received the event before the greeting finished"
        );
    };
    let (differences, ()) = tokio::join!(run, observe);
    assert!(differences.is_empty(), "{differences:?}");
}
