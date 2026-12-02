use roomkit_ai::discovery;
use serde_json::{Value, json};

pub(super) fn definitions(fixed: bool) -> Vec<Value> {
    let mut schemas = discovery::definitions();
    if fixed {
        for schema in &mut schemas {
            match schema.name.as_str() {
                "find_tools" => "Search the authorized catalogue by English task keywords. Returns matching tool names; use list_tools(name=...) for a complete schema, then call_tool.".clone_into(&mut schema.description),
                "list_tools" => {
                    "Read one tool's COMPLETE description and argument schema by exact name. Without name, list a compact inventory optionally filtered by category.".clone_into(&mut schema.description);
                    if let Some(properties) = schema.parameters.get_mut("properties").and_then(Value::as_object_mut) {
                        properties.insert("name".into(), json!({"type":"string","description":"Exact tool name whose complete schema is needed."}));
                    }
                }
                _ => {}
            }
        }
    }
    let mut tools: Vec<_> = schemas.into_iter().map(|tool| json!({"name":tool.name,"description":tool.description,"parameters":tool.parameters})).collect();
    if fixed {
        tools.push(call_schema());
    }
    tools
}

pub(super) fn call_schema() -> Value {
    json!({
        "name":"call_tool",
        "description":"Execute an authorized tool using its exact name and a JSON object encoded as a string. Read its schema with list_tools(name=...) first. Actions belong inside the arguments, not in the tool name.",
        "parameters":{"type":"object","properties":{
            "name":{"type":"string","description":"Exact tool name."},
            "arguments_json":{"type":"string","description":"JSON object matching the tool's argument schema, e.g. {}."}
        },"required":["name","arguments_json"],"additionalProperties":false}
    })
}

pub(super) const FIXED_PREAMBLE: &str = concat!(
    "Your visible tools are a small subset of your authorized tool catalogue. Use find_tools(query) ",
    "to discover tools for a task. ALWAYS search with ENGLISH keywords, even when speaking another ",
    "language. Use list_tools(name=<exact tool name>) to read one tool's COMPLETE description and ",
    "argument schema, then call_tool(name=<exact tool name>, arguments_json=<JSON object encoded as ",
    "a string>) to execute it. The name is the TOOL name, not an action: an action such as list ",
    "belongs inside arguments_json when that tool's schema declares it. For example, the calendar ",
    "tool may accept {\"action\":\"list\"} as its arguments. Tools already declared directly can be ",
    "called directly. list_tools(category=...) gives a compact inventory, not argument schemas. ",
    "Never claim a capability is unavailable before searching for it. Search and schema lookup do ",
    "not execute a business operation; continue with call_tool and report its actual result or ",
    "refusal.",
);
