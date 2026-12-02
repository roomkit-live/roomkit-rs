use super::{arguments::parse, spoken::recognize};
use serde_json::{Value, json};

#[test]
fn only_a_final_sentence_can_call_a_tool() {
    for prefix in [
        "",
        "Bien sûr. ",
        "Un instant…\u{a0}",
        "\"Done.\" ",
        "好的。",
        "Next\n\t",
    ] {
        let text = format!("{prefix}call:lookup {{q: {{ inside }}}}。\n");
        let spoken = recognize(&text).expect("final call");
        assert_eq!(
            (spoken.name, spoken.speech, spoken.arguments),
            ("lookup", prefix.trim(), "q: { inside }")
        );
    }
    for text in [
        "You can type call:x{}",
        "call:x{} and more",
        "call:x{} quoted {here}",
        "call:x{}. Then call:y{}",
        "call:x{a:{b:{c}}}",
        "call:x{",
        "call:{}",
    ] {
        assert!(recognize(text).is_none(), "{text}");
    }
}

#[test]
fn argument_boundaries_preserve_free_text_and_unknown_properties() {
    let schema = json!({"properties":{"name":{},"note":{},"task":{},"limit":{"type":"integer"}}});
    for (text, expected) in [
        (
            "username:bob,name:alice",
            json!({"username":"bob","name":"alice"}),
        ),
        (
            "note:ok, 3:30 pm task:review the task:2 ticket",
            json!({"note":"ok, 3:30 pm","task":"review the task:2 ticket"}),
        ),
        ("name:, limit:3}", json!({"limit":3})),
        (
            "name:Paris,country:FR",
            json!({"name":"Paris","country":"FR"}),
        ),
    ] {
        assert_eq!(Value::Object(parse(text, &schema)), expected);
    }
    assert!(parse("anything:yes", &json!({"properties":{}})).is_empty());
}

#[test]
fn argument_types_follow_the_tool_schema() {
    let schema = json!({"properties":{"flag":{"type":"boolean"}, "count":{"type":"integer"}, "ratio":{"type":"number"}, "note":{"type":"string"}}});
    for (text, expected) in [
        (
            "flag:Yes count:-3 ratio:1.5 note:3",
            json!({"flag":true,"count":-3,"ratio":1.5,"note":"3"}),
        ),
        (
            "count:１_０００ ratio:١.٢٥",
            json!({"count":1000,"ratio":1.25}),
        ),
        (
            "count:2e4 ratio:2__4",
            json!({"count":"2e4","ratio":"2__4"}),
        ),
        (
            "flag:off count:many ratio:unknown",
            json!({"flag":false,"count":"many","ratio":"unknown"}),
        ),
    ] {
        assert_eq!(Value::Object(parse(text, &schema)), expected);
    }
}
