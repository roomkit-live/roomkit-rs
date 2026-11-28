//! Fixture failures remain visible even when product errors are sanitized.

use serde_json::{Value, json};

fn scenario(name: &str) -> Value {
    let path = crate::scenarios::suite()
        .join("scenarios/served-skills")
        .join(format!("{name}.json"));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn malformed_approval_controls_are_not_truthy_host_decisions() {
    for approvals in [
        Value::Null,
        json!(true),
        json!([1]),
        json!([{}]),
        json!([{"error":1}]),
        json!([{"error":"x","extra":1}]),
    ] {
        let spec = json!({"servers":{"remote":{"replies":[],"approvals":approvals}},"operations":[{"method":"snapshot"}]});
        let mut problems = Vec::new();
        super::validate(&spec, "skill_registry_session", &mut problems);
        assert_ne!(problems, Vec::<String>::new());
    }
}

#[tokio::test]
async fn sanitized_read_errors_never_hide_a_wrong_server_request() {
    if !crate::backend_available() {
        return;
    }
    let mut scenario = scenario("load-refuses-size");
    scenario["steps"][0]["servers"]["remote"]["replies"][1]["method"] = json!("wrong/read");
    let problems = crate::harness::run(&scenario).await;
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("wrong request")),
        "{problems:?}"
    );
}

#[tokio::test]
async fn an_error_cannot_pass_as_an_expected_null_result() {
    if !crate::backend_available() {
        return;
    }
    let mut scenario = scenario("only-full-copies-fetch-unlisted");
    scenario["steps"][0]["expect"]["result"]["results"][3] = json!({"status":"ok","result":null});
    let problems = crate::harness::run(&scenario).await;
    assert!(
        problems.iter().any(|problem| problem.contains("status")),
        "{problems:?}"
    );
}

#[tokio::test]
async fn approval_exhaustion_is_not_an_expected_execution_refusal() {
    if !crate::backend_available() {
        return;
    }
    let mut scenario = scenario("execution-absent-approval");
    scenario["steps"][0]["servers"]["remote"]["approvals"] = json!([]);
    let problems = crate::harness::run(&scenario).await;
    assert!(
        problems
            .iter()
            .any(|problem| problem.contains("approval fixture exhausted")),
        "{problems:?}"
    );
}

// Python: tests/conformance/test_skill_registry_fixture.py::test_malformed_registry_controls_are_refused
#[test]
fn malformed_local_controls_are_refused() {
    for update in [
        json!({"files": []}),
        json!({"files": {"../outside": "text"}}),
        json!({"files": {"/etc/skill": "text"}}),
        json!({"files": {"a/./b": "text"}}),
        json!({"files": {"a": 1}}),
        json!({"files": {"a": {"link": ""}}}),
        json!({"files": {"a": {"link": "b", "mode": 1}}}),
        json!({"files": {"skills/a": {"link": "../../outside"}}}),
        json!({"files": {"a": {"link": "/etc"}}}),
        json!({"operations": [{"method": "discover"}]}),
        json!({"operations": [{"method": "discover", "directories": "skills"}]}),
        json!({"operations": [{"method": "discover", "directories": ["../skills"]}]}),
        json!({"operations": [{"method": "discover", "directories": ["a"], "strict": 1}]}),
        json!({"operations": [{"method": "register"}]}),
        json!({"operations": [{"method": "register", "skill_dir": "a/../b"}]}),
        json!({"operations": [{"method": "get_metadata"}]}),
        json!({"operations": [{"method": "get_unavailable_reason", "name": 1}]}),
        json!({"operations": [{"method": "closed_tool_names", "activated": "a"}]}),
        json!({"files": {"a/b/SKILL.md": "x"}, "operations": [{"method": "register", "skill_dir": "a/c"}]}),
        json!({"files": {"a/b/SKILL.md": "x"}, "operations": [{"method": "register", "skill_dir": "x"}]}),
        json!({"files": {"a": {"link": "b"}, "a/x.md": "text", "b/y.md": "text"}}),
    ] {
        let mut spec = json!({"servers": {}, "operations": [{"method": "snapshot"}]});
        spec.as_object_mut()
            .unwrap()
            .extend(update.as_object().unwrap().clone());
        let mut problems = Vec::new();
        super::validate(&spec, "skill_registry_session", &mut problems);
        assert_ne!(problems, Vec::<String>::new(), "{update}");
    }
}

// Python: tests/conformance/test_skill_registry_fixture.py::test_a_link_may_climb_out_of_a_skill_but_not_out_of_the_session
#[test]
fn a_link_may_climb_out_of_a_skill_but_not_out_of_the_session() {
    let mut spec = json!({"servers": {}, "operations": [{"method": "snapshot"}], "files": {
        "skills/a/references/x.md": {"link": "../../../outside/x.md"}, "outside/x.md": "x"}});
    let mut problems = Vec::new();
    super::validate(&spec, "skill_registry_session", &mut problems);
    assert_eq!(problems, Vec::<String>::new());
    spec["files"]["skills/a/references/y.md"] = json!({"link": "../../../../x.md"});
    super::validate(&spec, "skill_registry_session", &mut problems);
    assert_ne!(problems, Vec::<String>::new());
}

// Python: tests/conformance/test_skill_registry_fixture.py::test_a_link_that_leads_out_through_another_fails_the_session
#[test]
fn a_link_that_leads_out_through_another_fails_the_session() {
    // Each target stays inside as spelt; r climbs out only through a/b/c/d.
    let files = json!({"a/b/c/d": {"link": "../.."}, "r": {"link": "a/b/c/d/../../.."}});
    let spec = json!({"servers": {}, "files": files, "operations": [{"method": "snapshot"}]});
    let mut problems = Vec::new();
    super::validate(&spec, "skill_registry_session", &mut problems);
    assert_eq!(problems, Vec::<String>::new());
    let error = super::files::SessionFiles::new(&files).err().unwrap();
    assert!(
        error.contains("files.r: the link leads to nothing files wrote"),
        "{error}"
    );
}
