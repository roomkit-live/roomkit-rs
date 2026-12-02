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
