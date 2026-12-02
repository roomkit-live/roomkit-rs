//! Delegation across concurrent voice sessions and channel registrations.
use serde_json::json;

// Python: tests/tasks/test_delegation_result_delivery.py::test_a_voice_delegation_is_told_in_the_session_that_delegated
#[tokio::test]
async fn the_first_of_two_live_sessions_receives_its_delegated_work() {
    let case = json!({
        "setup":{"channels":[
            {"id":"rt","type":"realtime_voice","realtime":{}},
            {"id":"src","type":"websocket"},
            {"id":"worker","type":"ai","model":{"rounds":[{"text":"Order 42 shipped."}]}}
        ],"rooms":[{"id":"r","bindings":[{"channel_id":"src"},{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"delegate_handler","handler":"h"},
            {"call":"setup_realtime_delegation","channel_id":"rt","handler":"h"},
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"alice","session_id":"s1"},
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"bob","session_id":"s2"},
            {"call":"realtime.tool_call","channel_id":"rt","session_id":"s1","name":"delegate_task","call_id":"work",
             "arguments":{"agent":"worker","task":"Find the order."}},
            {"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{
                "results":[{"call_id":"work","result":{"$contains":"worker"}}],
                "injections":[{"session_id":"s1","role":"system","text":{"$contains":["Find the order.","Order 42 shipped."]}}]
            }}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

#[tokio::test]
async fn a_name_collision_on_one_channel_leaves_its_peers_free() {
    let case = json!({
        "setup":{"channels":[
            {"id":"a","type":"realtime_voice","realtime":{}},
            {"id":"z","type":"realtime_voice","realtime":{"tools":{"delegate_loop":{"result":"host"}}}},
            {"id":"writer","type":"ai","agent":{},"model":{"rounds":[]}},
            {"id":"editor","type":"ai","agent":{},"model":{"rounds":[]}}
        ],"rooms":[{"id":"r","bindings":[{"channel_id":"a"},{"channel_id":"z"}]}],
        "strategies":[{"id":"review","loop":{"agent":"writer","reviewer":"editor","async_delivery":true}}]},
        "steps":[
            {"call":"install_strategy","strategy":"review","room_id":"r","expect":{"error":"invalid_argument"}},
            {"call":"realtime.start","channel_id":"a","room_id":"r","participant_id":"alice"},
            {"call":"realtime.start","channel_id":"z","room_id":"r","participant_id":"bob"},
            {"call":"realtime.tool_call","channel_id":"z","name":"delegate_loop","call_id":"check"},
            {"idle":true},
            {"call":"realtime.read","channel_id":"a","expect":{"result":{"declared":[{"delegate_loop":{"$absent":true}}]}}},
            {"call":"realtime.read","channel_id":"z","expect":{"result":{"results":[{"call_id":"check","result":"host"}]}}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

#[tokio::test]
async fn an_open_session_reads_a_new_delegate_before_the_provider_is_reconfigured() {
    let case = json!({
        "setup":{"channels":[
            {"id":"rt","type":"realtime_voice","realtime":{"tools":{"lookup":{"returns_context":true}}}},
            {"id":"worker","type":"ai","model":{"rounds":[]}}
        ],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"alice"},
            {"call":"delegate_handler","handler":"h"},
            {"call":"setup_realtime_delegation","channel_id":"rt","handler":"h","targets":[["worker",null]]},
            {"call":"realtime.tool_call","channel_id":"rt","name":"delegate_task","call_id":"check",
             "arguments":{"agent":"outside","task":"Check status"}},
            {"idle":true},
            {"call":"realtime.tool_call","channel_id":"rt","name":"lookup","call_id":"catalogue"},
            {"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{
                "declared":[{"lookup":"$any","delegate_task":{"$absent":true}}],
                "handlers":[{"name":"lookup","context":{"allowed_names":["delegate_task","lookup"]}}],
                "results":[{"call_id":"check","result":{"$contains":"This tool delegates only to: worker"}},
                           {"call_id":"catalogue","result":{"$present":true}}]
            }}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

#[tokio::test]
async fn an_undeclared_human_tool_does_not_replace_the_delegate() {
    let case = json!({
        "setup":{"channels":[
            {"id":"rt","type":"realtime_voice","realtime":{"human_input":{"tool_names":["delegate_task"],"timeout_ms":10}}},
            {"id":"worker","type":"ai","model":{"rounds":[]}}
        ],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}]},
        "steps":[
            {"call":"delegate_handler","handler":"h"},
            {"call":"setup_realtime_delegation","channel_id":"rt","handler":"h","targets":[["worker",null]]},
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"alice"},
            {"call":"realtime.tool_call","channel_id":"rt","name":"delegate_task","call_id":"check",
             "arguments":{"agent":"outside","task":"Check status"}},
            {"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{
                "results":[{"call_id":"check","result":{"$contains":"This tool delegates only to: worker"}}]
            }}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}

#[tokio::test]
async fn removing_a_voice_strategy_removes_its_tool_from_a_live_session() {
    let case = json!({
        "setup":{"channels":[
            {"id":"rt","type":"realtime_voice","realtime":{"tools":{"lookup":{"returns_context":true}}}},
            {"id":"writer","type":"ai","agent":{},"model":{"rounds":[]}},
            {"id":"editor","type":"ai","agent":{},"model":{"rounds":[]}}
        ],"rooms":[{"id":"r","bindings":[{"channel_id":"rt"}]}],
        "strategies":[{"id":"review","loop":{"agent":"writer","reviewer":"editor","async_delivery":true}}]},
        "steps":[
            {"call":"install_strategy","strategy":"review","room_id":"r"},
            {"call":"realtime.start","channel_id":"rt","room_id":"r","participant_id":"alice"},
            {"call":"uninstall_strategy","room_id":"r"},
            {"call":"realtime.tool_call","channel_id":"rt","name":"delegate_loop","call_id":"removed","arguments":{"task":"Help"}},
            {"idle":true},
            {"call":"realtime.tool_call","channel_id":"rt","name":"lookup","call_id":"context"},
            {"idle":true},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{
                "declared":[{"delegate_loop":"$any","lookup":"$any"}],
                "handlers":[{"name":"lookup","context":{"allowed_names":["lookup"]}}],
                "results":[{"call_id":"removed","result":{"$contains":"not declared"}},
                           {"call_id":"context","result":{"$present":true}}]
            }}}
        ]
    });
    let differences = crate::harness::run(&case).await;
    assert!(differences.is_empty(), "{differences:?}");
}
