//! Python: what a scenario cannot say of `should_activate_tool_search` and of the
//! constructor: `tests/test_channels/test_stored_result_search.py`,
//! `tests/test_policy_served_exemption.py`, `tests/test_tool_search_names_export.py`.

use pretty_assertions::assert_eq;
use serde_json::json;

use super::*;

/// Thresholds as a channel defaults them.
const DEFAULTS: (usize, f64, Option<u64>) = (
    DEFAULT_TOOL_SEARCH_THRESHOLD,
    DEFAULT_TOOL_SEARCH_THRESHOLD_PCT,
    Some(DEFAULT_TOOL_SEARCH_THRESHOLD_TOKENS),
);

fn catalogue(count: usize) -> Vec<AiTool> {
    (0..count)
        .map(|at| AiTool {
            parameters: json!({ "type": "object", "properties": { "id": { "type": "string" } } }),
            ..AiTool::own(
                &format!("report_{at}"),
                &"Report on something with a long description of its filters. ".repeat(10),
                json!({}),
            )
        })
        .collect()
}

fn hides(thresholds: (usize, f64, Option<u64>), tools: &[AiTool], window: Option<u64>) -> bool {
    let tools: Vec<&AiTool> = tools.iter().collect();
    ToolSearch::checked(None, Vec::new(), thresholds, None)
        .unwrap()
        .hides(&tools, window)
}

// Python: tests/test_channels/test_stored_result_search.py::test_a_catalogue_past_the_token_cap_goes_behind_tool_search
#[test]
fn a_catalogue_past_the_token_cap_goes_behind_tool_search() {
    let (small, large) = (catalogue(4), catalogue(80));
    let tokens = |tools: &[AiTool]| tools.iter().map(estimate_tool_tokens).sum::<usize>();
    assert!(tokens(&small) < 8000 && 8000 < tokens(&large));
    let no_cap = (DEFAULTS.0, DEFAULTS.1, None);
    assert!(hides(DEFAULTS, &large, Some(1_000_000)));
    assert!(!hides(DEFAULTS, &small, Some(1_000_000)));
    assert!(!hides(no_cap, &large, Some(1_000_000)));
    assert!(hides(DEFAULTS, &large, None));
    assert!(!hides(DEFAULTS, &small, None));
}

// Python: channels/_tool_search.py's `if window:`
#[test]
fn a_window_of_nothing_falls_back_to_the_tool_count() {
    let tools = catalogue(3);
    let counting = |threshold| (threshold, DEFAULTS.1, DEFAULTS.2);
    assert!(hides(counting(2), &tools, Some(0)));
    assert!(!hides(counting(3), &tools, Some(0)));
}

// Python: tests/test_channels/test_stored_result_search.py::test_the_token_cap_is_a_positive_number_or_none
#[test]
fn the_token_cap_is_a_positive_number_or_none() {
    let checked = |tokens| ToolSearch::checked(None, Vec::new(), (20, 10.0, tokens), None);
    assert!(matches!(
        checked(Some(0)),
        Err(AiError::ToolSearchThresholdTokens)
    ));
    assert!(checked(None).is_ok());
}

// Python: tests/test_tool_search_names_export.py::test_the_names_are_exported_from_roomkit_and_roomkit_channels
#[test]
fn the_names_are_the_two_tools_tool_search_adds() {
    assert_eq!(
        TOOL_SEARCH_INFRA_TOOL_NAMES,
        [TOOL_FIND_TOOLS, TOOL_LIST_TOOLS]
    );
    assert_eq!(
        (TOOL_FIND_TOOLS, TOOL_LIST_TOOLS),
        ("find_tools", "list_tools")
    );
    let served: Vec<String> = search_tool_defs()
        .into_iter()
        .map(|tool| tool.name)
        .collect();
    assert_eq!(served, TOOL_SEARCH_INFRA_TOOL_NAMES);
}

/// A subscriber keeping each event's level and fields while it is the
/// thread's default, the test's `caplog`.
#[derive(Clone, Default)]
struct Logs(Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

impl tracing::Subscriber for Logs {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields<'a>(&'a mut String);
        impl tracing::field::Visit for Fields<'_> {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                use std::fmt::Write as _;
                let _ = write!(self.0, "{}={value:?} ", field.name());
            }
        }
        let mut fields = String::new();
        event.record(&mut Fields(&mut fields));
        self.0
            .lock()
            .unwrap()
            .push((*event.metadata().level(), fields));
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

/// A provider of `max_tools`, a turn of `declared` tools.
fn limit(max_tools: Option<usize>, declared: usize) -> ToolLimit {
    ToolLimit {
        provider: "openai".to_owned(),
        max_tools,
        declared,
    }
}

/// Whether a channel of `mode`, its thresholds `thresholds`, hides
/// `tools` under `limit`, and the warnings it logged.
fn activates(
    mode: Option<bool>,
    thresholds: (usize, f64, Option<u64>),
    tools: &[AiTool],
    limit: &ToolLimit,
) -> (bool, Vec<String>) {
    let tools: Vec<&AiTool> = tools.iter().collect();
    let search = ToolSearch::checked(mode, Vec::new(), thresholds, None).unwrap();
    let logs = Logs::default();
    let active =
        tracing::subscriber::with_default(logs.clone(), || search.activates(&tools, None, limit));
    let warnings = logs
        .0
        .lock()
        .unwrap()
        .iter()
        .filter(|(level, _)| *level == tracing::Level::WARN)
        .map(|(_, fields)| fields.clone())
        .collect();
    (active, warnings)
}

// Python: tests/test_provider_max_tools.py::test_past_max_tools
#[test]
fn a_maximum_is_passed_by_one_tool_more_and_none_is_never_passed() {
    assert!(past_max_tools(141, Some(128)));
    assert!(past_max_tools(129, Some(128)));
    assert!(!past_max_tools(128, Some(128)));
    assert!(!past_max_tools(3, Some(128)));
    assert!(!past_max_tools(10_000, None));
}

// Python: tests/test_provider_max_tools.py::TestProviderMaxTools::test_forced_off_past_the_maximum_runs_under_tool_search
#[test]
fn past_the_maximum_tool_search_off_hides_the_catalogue_and_warns() {
    let (active, warnings) = activates(Some(false), DEFAULTS, &catalogue(5), &limit(Some(5), 6));
    assert!(active);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
    for field in ["declared=6", "max_tools=5", "provider=openai"] {
        assert!(warnings[0].contains(field), "{warnings:?}");
    }
}

// Python: tests/test_provider_max_tools.py::TestProviderMaxTools::test_auto_past_the_maximum_activates_under_its_thresholds
#[test]
fn past_the_maximum_an_automatic_choice_under_its_thresholds_hides_the_catalogue() {
    let lenient = (100, 99.0, None);
    assert!(!hides(lenient, &catalogue(5), None));
    let (active, warnings) = activates(None, lenient, &catalogue(5), &limit(Some(5), 6));
    assert!(active);
    assert_eq!(warnings.len(), 1, "{warnings:?}");
}

// Python: tests/test_provider_max_tools.py::TestProviderMaxTools::test_at_the_maximum_nothing_changes
#[test]
fn at_the_maximum_or_with_none_the_settings_decide_alone() {
    for limit in [limit(Some(6), 6), limit(None, 10_000)] {
        assert_eq!(
            activates(Some(false), DEFAULTS, &catalogue(5), &limit),
            (false, Vec::new())
        );
        assert_eq!(
            activates(Some(true), DEFAULTS, &catalogue(5), &limit),
            (true, Vec::new())
        );
    }
}

// Python: tests/test_provider_max_tools.py::TestProviderMaxTools::test_no_warning_when_the_settings_turn_it_on_anyway
#[test]
fn no_warning_when_the_settings_hide_the_catalogue_anyway() {
    assert_eq!(
        activates(Some(true), DEFAULTS, &catalogue(5), &limit(Some(5), 6)),
        (true, Vec::new())
    );
}

// Python: tests/test_provider_max_tools.py::TestProviderMaxTools::test_a_floor_past_the_maximum_fails_before_any_request
#[test]
fn a_request_past_the_maximum_fails_before_it_is_made_and_is_not_tried_again() {
    let refused = max_tools_refusal("openai", 128, 141);
    assert_eq!(
        refused.message,
        "openai accepts at most 128 tools in one request; the request declares 141"
    );
    assert_eq!(
        (
            refused.retryable,
            refused.before_request,
            refused.context_overflow,
            refused.provider.as_str()
        ),
        (false, true, Some(false), "openai")
    );
    assert_eq!(refused.to_string(), refused.message);
}

// Python: tests/test_provider_max_tools.py::TestProviderMaxTools::test_a_tool_named_find_tools_fails_the_turn_before_any_request
#[test]
fn a_turn_whose_tool_takes_a_discovery_name_fails_before_any_request() {
    let refused = limit(Some(5), 7).names_taken(&["find_tools"]);
    assert!(
        refused
            .message
            .starts_with("openai accepts at most 5 tools in one request"),
        "{}",
        refused.message
    );
    assert!(
        refused.message.contains("'find_tools'"),
        "{}",
        refused.message
    );
    assert_eq!((refused.retryable, refused.before_request), (false, true));
}
