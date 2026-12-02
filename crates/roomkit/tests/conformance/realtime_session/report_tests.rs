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
