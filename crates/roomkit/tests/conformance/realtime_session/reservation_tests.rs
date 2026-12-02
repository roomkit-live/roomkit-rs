//! Additional reservation failure paths from the Python delivery contract.
use serde_json::json;

#[tokio::test]
async fn a_failed_read_and_a_cancelled_waiter_leave_the_owner_free_to_send_once() {
    let scenario = json!({
        "setup": {
            "kit": {"store_faults": true},
            "channels": [{"id": "rt", "type": "realtime_voice", "realtime": {
                "inject_script": [{"gate": "sending"}]
            }}],
            "rooms": [{"id": "r", "bindings": [{"channel_id": "rt"}]}]
        },
        "steps": [
            {"call":"realtime.start","room_id":"r","channel_id":"rt","participant_id":"p","session_id":"s"},
            {"store_fault":"get_voice_delivery","fail":"read failed"},
            {"call":"deliver","room_id":"r","channel_id":"rt","session_id":"s","content":"Hi","idempotency_key":"k",
             "expect":{"result":{"status":"failed","error":{"retryable":true}}}},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"inject_calls":[]}}},
            {"call":"deliver","room_id":"r","channel_id":"rt","session_id":"s","content":"Hi","idempotency_key":"k",
             "as":"owner","background":true},
            {"wait_for":"sending"},
            {"call":"deliver","room_id":"r","channel_id":"rt","session_id":"s","content":"Hi","idempotency_key":"k",
             "as":"waiter","background":true},
            {"cancel":"waiter"},
            {"open":"sending"},
            {"await":"owner","expect":{"result":{"status":"sent","duplicate":false}}},
            {"call":"deliver","room_id":"r","channel_id":"rt","session_id":"s","content":"Hi","idempotency_key":"k",
             "expect":{"result":{"status":"sent","duplicate":true}}},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"inject_calls":[{"session_id":"s","text":"Hi"}]}}}
        ]
    });
    let problems = crate::harness::run(&scenario).await;
    assert!(problems.is_empty(), "{problems:?}");
}

#[tokio::test]
async fn an_unreported_submission_emits_no_successful_injection_hook() {
    let scenario = json!({
        "setup": {
            "channels": [{"id": "rt", "type": "realtime_voice", "realtime": {"inject_result":null}}],
            "rooms": [{"id": "r", "bindings": [{"channel_id": "rt"}]}],
            "hooks": [{"name":"injected","trigger":"on_realtime_text_injected","execution":"async"}]
        },
        "steps": [
            {"call":"realtime.start","room_id":"r","channel_id":"rt","participant_id":"p","session_id":"s"},
            {"call":"deliver","room_id":"r","channel_id":"rt","session_id":"s","content":"Hi","idempotency_key":"k",
             "expect":{"result":{"status":"unknown","duplicate":false}}},
            {"call":"deliver","room_id":"r","channel_id":"rt","session_id":"s","content":"Hi","idempotency_key":"k",
             "expect":{"result":{"status":"unknown","duplicate":true}}},
            {"call":"realtime.read","channel_id":"rt","expect":{"result":{"inject_calls":[{"session_id":"s","text":"Hi"}]}}}
        ],
        "expect":{"hooks":{"injected":[]}}
    });
    let problems = crate::harness::run(&scenario).await;
    assert!(problems.is_empty(), "{problems:?}");
}
