//! A one-shot blocked context read must release its report when the session ends.
use serde_json::json;

#[tokio::test]
async fn an_ending_restarts_a_refusal_report_stalled_before_its_claim() {
    let scenario = json!({
        "setup":{"kit":{"store_faults":true},
            "channels":[{"id":"rt","type":"realtime_voice","realtime":{"tools":{"known":{"result":"ok"}}}}],
            "rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}],
            "hooks":[{"name":"reports","trigger":"on_tool_call","execution":"async"}]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"p"},
            {"store_fault":"load_room_context","room_id":"r","gate":"report"},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"c","name":"unknown"},
            {"wait_for":"report"},
            {"call":"realtime.end","channel_id":"rt"},{"idle":true}],
        "expect":{"hooks":{"reports":[{"tool_call":{"tool_call_id":"c","refused":true,"cancelled":false}}]}}
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        crate::harness::run(&scenario),
    )
    .await
    .unwrap();
    assert!(result.is_empty(), "{result:?}");
}

#[tokio::test]
async fn an_ended_sessions_call_returns_to_the_provider_while_its_report_is_held() {
    let scenario = json!({
        "setup":{"kit":{"store_faults":true},
            "channels":[{"id":"rt","type":"realtime_voice","realtime":{"mute_on_tool_call":true}}],
            "rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}],
            "hooks":[{"name":"reports","trigger":"on_tool_call","execution":"async"}]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"p"},
            {"call":"realtime.end","channel_id":"rt"},
            {"store_fault":"load_room_context","room_id":"r","gate":"report"},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"late","name":"lookup"},
            {"wait_for":"report"},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"input_muted":[true]}}},
            {"open":"report"},{"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"input_muted":[true,false],"handlers":[],"results":[]}}}],
        "expect":{"hooks":{"reports":[{"tool_call":{"tool_call_id":"late","cancelled":true}}]}}
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        crate::harness::run(&scenario),
    )
    .await
    .unwrap();
    assert!(result.is_empty(), "{result:?}");
}

#[tokio::test]
async fn overlapping_late_calls_hold_the_microphone_across_the_sessions_removal() {
    let scenario = json!({
        "setup":{"kit":{"store_faults":true},
            "channels":[{"id":"rt","type":"realtime_voice","realtime":{"mute_on_tool_call":true}}],
            "rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}],
            "event_handlers":[{"event":"voice_session_ended","reactions":[{"gate":"ending"}]}],
            "hooks":[{"name":"reports","trigger":"on_tool_call","execution":"async"}]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"p"},
            {"call":"realtime.end","channel_id":"rt","background":true,"as":"end"},
            {"wait_for":"ending"},
            {"store_fault":"load_room_context","room_id":"r","gate":"first"},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"c1","name":"lookup"},
            {"wait_for":"first"},{"open":"ending"},{"await":"end"},
            {"store_fault":"load_room_context","room_id":"r","gate":"second"},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"c2","name":"lookup"},
            {"wait_for":"second"},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"input_muted":[true]}}},
            {"open":"second"},{"open":"first"},{"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"input_muted":[true,false]}}}],
        "expect":{"hooks":{"reports":{"$unordered":[{"tool_call":{"tool_call_id":"c1","cancelled":true}},
            {"tool_call":{"tool_call_id":"c2","cancelled":true}}]}}}
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        crate::harness::run(&scenario),
    )
    .await
    .unwrap();
    assert!(result.is_empty(), "{result:?}");
}

#[tokio::test]
async fn a_skill_losing_a_prerequisite_in_a_hook_is_refused_for_model_and_observers() {
    let scenario = json!({
        "setup":{
            "channels":[{"id":"rt","type":"realtime_voice","realtime":{
                "tools":{"lookup":{"result":"ok"}},
                "tool_policy":{"role_overrides":{"observer":{"deny":["lookup"]}}},
                "skills":[{"name":"guide","description":"Read the guide","instructions":"Use lookup.","requires":["lookup"]}]
            }},{"id":"ws","type":"websocket"}],
            "rooms":[{"id":"r","bindings":[{"channel_id":"rt"},{"channel_id":"ws"}]}],
            "hooks":[
                {"name":"pause","trigger":"on_tool_call","execution":"sync","reactions":[{"gate":"judging"}]},
                {"name":"observed","trigger":"on_tool_call","execution":"async"}
            ]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"p"},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"c","name":"activate_skill","arguments":{"name":"guide"}},
            {"wait_for":"judging"},
            {"call":"add_member","room_id":"r","channel_id":"ws","participant_id":"p","role":"observer"},
            {"open":"judging"},{"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"results":[{"call_id":"c","result":{"$contains":"Required tools not available: lookup"}}]}}}],
        "expect":{"hooks":{"observed":[{"tool_call":{"tool_call_id":"c","refused":true,"is_error":true,
                                                    "result":{"$contains":"Required tools not available: lookup"}}}]}}
    });
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(3),
        crate::harness::run(&scenario),
    )
    .await
    .unwrap();
    assert!(result.is_empty(), "{result:?}");
}

#[tokio::test]
async fn an_invalid_call_retains_its_schema_and_the_sessions_prompt() {
    let scenario = json!({
        "setup":{"channels":[{"id":"rt","type":"realtime_voice","realtime":{
            "system_prompt":"Speak French.","tool_search":true,
            "tools":{"lookup":{"parameters":{"type":"object","properties":{"id":{"type":"string"}},"required":["id"]}}}
        }}],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"p"},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"bad","name":"lookup","arguments":{}},{"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{
                "declared":[{"lookup":{"$absent":true}},{"lookup":"$any"}],
                "reconfigures":[{"system_prompt":{"$contains":["Speak French.","find_tools"]}}],"handlers":[]
            }}}]
    });
    let result = crate::harness::run(&scenario).await;
    assert!(result.is_empty(), "{result:?}");
}

#[tokio::test]
async fn a_fixed_session_supplies_the_schema_of_a_required_search_tool() {
    let scenario = json!({
        "setup":{"channels":[{"id":"rt","type":"realtime_voice","realtime":{
            "tool_policy":{"deny":["*"]},"tool_search":true,
            "supports_context_preservation":true,"supports_mid_session_reconfigure":false,
            "skill_delivery_mode":"on_demand",
            "skills":[{"name":"guide","description":"Search the catalogue","instructions":"Use search.","requires":["find_tools"]}]
        }}],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"p"},
            {"call":"realtime.reconfigure","channel_id":"rt","tools":["call_tool","activate_skill"]},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"schema","name":"list_tools","arguments":{"name":"find_tools"}},{"idle":true},
            {"call":"realtime.tool_call","channel_id":"rt","call_id":"activate","name":"activate_skill","arguments":{"name":"guide"}},{"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"results":[{"call_id":"schema","result":{"$contains":"No tool named 'find_tools' exists."}},{"call_id":"activate","result":{"$contains":["required_tools","find_tools","parameters"]}}]}}}]
    });
    let result = crate::harness::run(&scenario).await;
    assert!(result.is_empty(), "{result:?}");
}

#[tokio::test]
async fn recovered_calls_report_their_final_delivery_outcome() {
    for (argument, refused) in [("2", false), ("wrong", true)] {
        let scenario = json!({
            "setup":{"kit":{"telemetry":true},"channels":[{"id":"rt","type":"realtime_voice","realtime":{
                "tools":{"lookup":{"result":"found","parameters":{"type":"object","properties":{"n":{"type":"integer"}}}}},
                "inject_script":[{"fails":"socket closed"},{"fails":"socket closed"},{"gate":"writing"}]}}],
                "rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}],
                "hooks":[{"name":"reports","trigger":"on_tool_call","execution":"async"}]},
            "steps":[
                {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"p"},
                {"call":"realtime.transcribe","channel_id":"rt","text":"call:lookup{n:1}","role":"assistant","is_final":true},{"idle":true},
                {"call":"realtime.transcribe","channel_id":"rt","text":"call:lookup{n:wrong}","role":"assistant","is_final":true},{"idle":true},
                {"call":"realtime.transcribe","channel_id":"rt","text":format!("call:lookup{{n:{argument}}}"),"role":"assistant","is_final":true},
                {"wait_for":"writing"},{"call":"realtime.end","channel_id":"rt"},{"idle":true},
                {"call":"telemetry.spans","site":"owner","kind":"realtime.tool_recovery","expect":{"result":[
                    {"status":"error","error_message":"tool lookup failed"},
                    {"status":"ok","attributes":{"realtime.tool_denied":true}},
                    {"status":"cancelled","error_message":null}
                ]}}],
            "expect":{"hooks":{"reports":[
                {"tool_call":{"name":"lookup","is_error":false}},
                {"tool_call":{"name":"lookup","refused":true,"is_error":true}},
                {"tool_call":{"name":"lookup","is_error":refused,"refused":refused,"cancelled":false}}
            ]}}
        });
        let failures = crate::harness::run(&scenario).await;
        assert!(failures.is_empty(), "{failures:?}");
    }
}
