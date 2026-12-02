//! Every scenario of the suite, run on the kit the including crate makes
//! (`crate::new_kit`), on the runtime and against the known failures each
//! pass hands in.

use std::path::{Path, PathBuf};

use serde_json::Value;

use crate::junit::{self, Case, Outcome};
use crate::{harness, shape};

/// The repository's copy of the suite.
pub(crate) fn suite() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../conformance")
}

/// The scenario files under `directory`, in path order.
pub(crate) fn scenarios(directory: &Path, found: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        if path.is_dir() {
            scenarios(&path, found);
        } else if path
            .extension()
            .is_some_and(|extension| extension == "json")
        {
            found.push(path);
        }
    }
}

fn scenario_id(root: &Path, path: &Path) -> String {
    let relative = path.strip_prefix(root).unwrap().with_extension("");
    relative.to_string_lossy().replace('\\', "/")
}

/// A pass over the scenarios: its name in the suite's output, the name of
/// its runtime in the result file (`crate::junit`), and how that runtime is
/// built.
pub(crate) struct Pass {
    pub(crate) name: &'static str,
    pub(crate) runtime: &'static str,
    pub(crate) build: fn() -> tokio::runtime::Runtime,
}

/// One thread, which runs every task: the pass every store's runner makes.
pub(crate) const ONE_THREAD: Pass = Pass {
    name: "one thread",
    runtime: "current_thread",
    build: current_thread,
};

/// Four workers, as a program on tokio's default multi-thread runtime runs.
pub(crate) const FOUR_WORKERS: Pass = Pass {
    name: "four workers",
    runtime: "multi_thread_4",
    build: four_workers,
};

fn current_thread() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn four_workers() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

/// Optional features supported by the shared Rust runner on every backend:
/// the line-by-line reading of a skill's frontmatter that is not YAML
/// (roomkit-ai `skills::frontmatter`, RFC §24.1).
const PROVIDED_FEATURES: &[&str] = &["frontmatter_lines", "transport_provider", "call_recovery"];

/// Shared cases runnable with the public realtime session lifecycle and audio flows (§12.2, §12.4).
const REALTIME_SESSION_CASES: &[&str] = &[
    "realtime/a-realtime-channel-set-up-for-delegation-declares-the-tool-in-its-sessions-and-serves-it",
    "realtime/a-realtime-handler-reads-the-tools-its-session-declares-and-admits-and-none-without-a-catalogue",
    "realtime/a-task-handed-back-to-a-realtime-channel-is-a-system-instruction-into-its-session",
    "orchestration/a-background-run-asked-for-once-the-kit-began-closing-does-not-start",
    "orchestration/a-pipeline-strategy-naming-a-realtime-voice-channel-is-refused",
    "orchestration/a-room-runs-one-async-loop-at-a-time-and-is-free-for-another-before-the-outcome-is-handed-back",
    "orchestration/a-supervisor-s-realtime-tool-reaches-the-room-it-was-installed-in-alone",
    "orchestration/a-supervisor-s-realtime-tool-runs-once-per-room-and-answers-the-session-that-asked",
    "orchestration/an-async-loop-ends-with-the-kit-s-close-and-hands-nothing-back",
    "orchestration/an-async-loop-hands-its-outcome-back-as-an-instruction-to-the-session-that-called",
    "orchestration/an-async-loop-that-raised-hands-back-the-fallback-and-posts-its-error",
    "orchestration/an-async-loop-whose-producer-failed-hands-back-that-it-failed-never-its-error",
    "orchestration/an-async-loop-whose-producer-was-cut-short-says-so-and-posts-its-end-failed",
    "realtime/realtime-delegation-is-declared-in-every-room-and-acts-on-the-room-of-the-call",
    "realtime/a-greeting-reaches-each-session-of-the-realtime-channel-it-names",
    "realtime/a-handoff-applies-the-next-agent-s-policy-to-each-session-of-the-room-for-its-participant",
    "realtime/a-handoff-handler-over-a-realtime-channel-refuses-a-declared-agent-or-a-channel-that-is-no-agent",
    "realtime/a-handoff-in-one-room-leaves-another-room-s-session-and-a-later-one-the-channel-s-voice",
    "realtime/a-handoff-reconfigures-its-room-s-session-alone-and-a-language-change-the-active-agent-s",
    "realtime/a-language-change-on-a-realtime-channel-refuses-an-active-agent-held-by-its-declaration-before-writing",
    "realtime/a-pipeline-agent-s-own-tool-is-cut-at-the-realtime-channel-s-bound",
    "realtime/a-pipeline-agent-s-tool-is-served-by-its-own-handler-else-by-the-channel-s",
    "realtime/a-pipeline-agent-s-tool-named-as-a-tool-the-channel-serves-itself-is-skipped-and-the-install-goes-through",
    "realtime/a-pipeline-call-is-judged-by-the-agent-the-room-talks-to-when-it-arrives",
    "realtime/a-pipeline-session-declares-the-channel-s-tools-as-they-are-the-agent-s-and-the-handoff",
    "realtime/a-pipeline-session-s-prompt-ends-with-its-agent-s-identity",
    "realtime/a-pipeline-session-serves-the-channel-s-skills-human-input-and-server-instructions",
    "realtime/a-pipeline-session-speaks-with-its-active-agent-s-voice-and-a-handoff-switches-it",
    "realtime/a-realtime-pipeline-refuses-an-agent-held-by-its-declaration-alone",
    "realtime/a-realtime-pipeline-refuses-the-agents-human-input",
    "realtime/a-realtime-pipeline-serves-the-channel-s-server-instructions-never-an-agent-s",
    "realtime/a-session-starts-with-its-own-configuration-else-its-room-s-else-the-channel-s",
    "realtime/a-tool-name-the-channel-carries-stays-the-channel-s-under-a-pipeline-agent",
    "realtime/an-agent-with-nothing-to-set-speaks-with-the-channel-s-prompt-and-keeps-it-through-a-language-change",
    "greeting/a-realtime-session-s-greeting-is-injected-as-the-model-s-own-turn",
    "realtime/the-channel-s-and-the-active-agent-s-policies-both-hold-on-a-pipeline-session-for-its-participant",
    "realtime/tool-search-on-a-pipeline-session-lists-no-tool-either-policy-denies",
    "realtime/a-call-its-handler-declines-is-served-by-nothing-issued-or-recovered-from-speech",
    "realtime/a-call-recovered-from-speech-mutes-no-input",
    "realtime/a-call-recovered-from-speech-passes-the-gate-and-its-result-is-injected-fenced",
    "realtime/a-gate-that-refuses-a-recovered-call-runs-no-handler",
    "realtime/a-recovered-call-s-header-is-no-mark-and-a-participant-s-copy-stays-quoted",
    "realtime/every-entry-of-a-speech-to-speech-channel-cuts-a-handler-at-its-bound",
    "realtime/a-call-a-cut-delegation-left-is-answered-before-the-next-generation",
    "realtime/a-call-the-agent-backend-s-policy-denies-is-refused-before-the-channel-s-gate",
    "realtime/a-call-the-agent-backend-s-provider-served-is-reported-once",
    "realtime/a-later-tool-under-a-name-the-agent-serves-is-not-declared",
    "realtime/a-queued-delegation-keeps-the-catalogue-of-its-hand-over-and-its-call-is-judged-as-the-role-stands",
    "realtime/a-reasoning-agent-s-policy-keeps-a-bare-name-off-a-server-it-does-not-admit",
    "realtime/a-reasoning-backend-s-agent-is-refused-for-what-a-session-never-serves",
    "realtime/a-session-s-delegations-run-one-at-a-time-each-reading-the-last",
    "realtime/a-session-tool-under-a-name-the-agent-serves-is-refused",
    "realtime/an-agent-backend-asking-for-intents-takes-the-property-out-of-its-calls",
    "realtime/an-agent-backend-asks-again-after-a-call-its-provider-could-not-parse",
    "realtime/an-agent-backend-asks-again-after-an-empty-answer",
    "realtime/an-agent-backend-re-reads-a-stored-result-in-its-own-loop",
    "realtime/an-agent-backend-reads-a-call-the-gate-refuses-as-refused",
    "realtime/an-agent-backend-s-call-runs-through-the-channel-s-gate-and-handler",
    "realtime/an-agent-backend-s-call-that-closes-the-channel-is-spared-by-the-agent-s-close",
    "realtime/an-agent-backend-s-call-whose-arguments-do-not-read-is-refused-and-reported",
    "realtime/an-agent-backend-s-calls-with-no-id-are-reported-under-ids-of-their-own",
    "realtime/an-agent-backend-s-own-call-bound-does-not-apply",
    "realtime/an-agent-backend-s-policy-resolves-for-the-participant-s-role",
    "realtime/an-agent-backend-s-turn-is-traced-under-the-session-s-span",
    "realtime/an-agent-backend-serves-with-its-settings-and-the-session-s-catalogue",
    "realtime/an-agent-backend-turn-its-round-cap-cuts-fires-no-on-error",
    "realtime/an-agent-backend-turn-that-did-not-complete-is-answered-as-a-failed-backend",
    "realtime/an-agent-with-tools-of-its-own-is-refused-as-a-backend",
    "idempotency/a-process-local-store-forgets-a-voice-reservation-at-its-process-s-restart",
    "idempotency/a-shared-store-keeps-a-voice-reservation-across-a-restart-until-its-room-is-deleted",
    "realtime/a-backend-call-its-delegation-s-bound-cuts-is-reported-cancelled",
    "realtime/a-backend-call-passes-the-channel-s-policy-gate-and-bound",
    "realtime/a-backend-call-that-ends-its-session-spares-itself-and-ends-its-delegation",
    "realtime/a-backend-is-offered-what-it-may-call-and-refused-the-rest-in-the-common-order",
    "realtime/a-backend-may-delegate-a-task",
    "realtime/a-backend-reads-each-call-s-outcome",
    "realtime/a-backend-s-calls-reach-none-of-the-channel-s-own-tools",
    "realtime/a-backend-s-request-carries-its-session-and-the-transcript-since-the-last",
    "realtime/a-backend-that-gives-no-answer-is-answered-aloud-once",
    "realtime/a-channel-with-no-backend-answers-each-integrator-delegation-aloud",
    "realtime/a-delegation-whose-role-read-fails-or-outlasts-its-bound-is-answered-aloud",
    "realtime/a-host-that-sent-a-delegation-s-spoken-output-is-busy-until-the-answer-starts",
    "realtime/a-hosted-backend-s-call-passes-the-gate",
    "realtime/a-hosted-delegation-reaches-its-room",
    "realtime/a-new-delegation-needs-the-caller-question-and-a-continuation-can-follow-in-silence",
    "realtime/a-reasoning-error-reaches-the-room",
    "realtime/an-integrator-delegation-is-answered-by-the-channel-s-backend",
    "realtime/each-backend-output-reaches-the-provider-as-it-arrives",
    "realtime/the-transcript-a-backend-reads-is-not-stored",
    "realtime/a-blank-text-reaches-no-session",
    "realtime/a-broadcast-text-enters-under-its-author-s-label",
    "realtime/a-call-goes-to-the-channel-s-handler-first-and-to-on-tool-call-hooks-without-one",
    "realtime/a-call-id-names-one-call-until-its-result-goes-out",
    "realtime/a-call-naming-no-tool-is-answered-before-the-gate",
    "realtime/a-bare-name-runs-only-on-the-server-a-session-s-policy-admits",
    "realtime/a-call-served-by-hooks-or-the-channel-s-own-tools-passes-the-gate",
    "realtime/a-call-whose-arguments-came-as-text-is-refused-before-the-gate",
    "realtime/a-call-without-an-id-is-refused-and-reported-once",
    "realtime/a-call-without-an-id-on-an-ended-session-is-reported-cancelled",
    "realtime/a-call-without-an-id-through-call-tool-is-reported-under-the-tool-it-carries",
    "realtime/a-call-without-an-id-waits-for-the-transcription-before-it",
    "realtime/a-called-tool-stays-declared-for-the-session-s-catalogue",
    "realtime/a-correction-enters-the-session-silently",
    "realtime/a-delivery-naming-no-session-selects-its-session-when-its-worker-runs-it",
    "realtime/a-delivery-pinned-to-a-session-is-refused-once-the-session-or-its-channel-is-gone",
    "realtime/a-delivery-to-a-realtime-channel-without-a-session-or-a-connection-is-no-success",
    "realtime/a-delivery-to-every-session-reports-each-one-s-outcome-and-its-retry-injects-only-where-nothing-was-sent",
    "realtime/a-delivery-waiting-for-idle-waits-out-a-tool-call-the-answer-and-the-user-s-speech",
    "realtime/a-denied-or-skill-closed-tool-is-refused-before-its-arguments-are-read",
    "realtime/a-denied-tool-is-not-declared-and-its-call-is-refused",
    "realtime/a-direct-injection-from-a-hook-or-a-turn-is-at-least-as-deep-as-that-work",
    "realtime/a-failed-start-discards-the-audio-it-retained",
    "realtime/a-failed-start-ends-the-call-issued-while-it-was-pending",
    "realtime/a-failing-on-usage-callback-breaks-nothing",
    "realtime/a-full-duplex-answer-starts-with-a-partial-transcript",
    "realtime/a-full-duplex-answer-starts-with-audible-audio",
    "realtime/a-full-duplex-call-can-use-audio-alone",
    "realtime/a-full-duplex-session-fires-no-barge-in",
    "realtime/a-handler-reconnects-through-its-child",
    "realtime/a-handler-that-closes-its-channel-runs-on-and-the-other-call-is-cut",
    "realtime/a-handler-that-closes-the-kit-runs-on-and-reaches-no-hook",
    "realtime/a-handler-that-ends-its-session-from-a-task-it-starts-runs-on",
    "realtime/a-handler-that-ends-its-session-runs-on-and-the-other-call-is-cut",
    "realtime/a-held-on-usage-callback-holds-up-nothing",
    "realtime/a-hook-injection-enters-the-session-silently",
    "realtime/a-hook-on-the-model-s-words-posts-at-the-depth-of-what-it-hears",
    "realtime/a-host-that-sent-a-result-is-busy-until-the-answer-starts",
    "realtime/a-keyed-injection-is-one-per-room-channel-and-session",
    "realtime/a-keyed-injection-is-reserved-in-the-store-before-its-provider-is-called",
    "realtime/a-keyed-injection-repeated-with-other-text-is-a-conflict-a-keyed-publication-is-not",
    "realtime/a-late-cancellation-leaves-the-served-call-alone",
    "realtime/a-missing-skill-s-hint-on-a-fixed-session-points-to-call-tool",
    "realtime/a-missing-skill-s-hint-reads-and-reveals-on-a-realtime-session-as-on-a-text-turn",
    "realtime/a-model-s-transcribed-answer-names-no-event-it-responds-to",
    "realtime/a-nameless-native-tool-stays-declared-whatever-the-policy-and-tool-search",
    "realtime/a-participant-the-store-lacks-has-the-base-rules-until-it-gets-a-role",
    "realtime/a-paused-session-forwards-none-of-the-caller-s-audio-until-it-is-resumed",
    "realtime/a-provider-error-reaches-the-room",
    "realtime/a-provider-that-cannot-call-tools-is-declared-none",
    "realtime/a-queued-delivery-keeps-its-session-across-the-worker-s-retry",
    "realtime/a-queued-injection-is-retried-only-after-an-explicit-retryable-not-sent",
    "realtime/a-realtime-call-s-room-is-the-one-its-gate-loaded-else-one-read-for-the-call",
    "realtime/a-realtime-handler-reads-its-session-s-room-and-participant-and-no-response-record",
    "realtime/a-realtime-session-carries-no-task-notes",
    "realtime/a-realtime-tool-call-is-as-deep-as-the-model-s-answer-and-so-is-what-its-hooks-post",
    "realtime/a-realtime-tool-call-s-depth-is-its-session-s-answer-s",
    "realtime/a-reconfiguration-that-reconnects-the-provider-returns-the-session-to-connecting",
    "realtime/a-repeated-keyed-injection-reuses-its-outcome-unless-nothing-was-sent-and-retry-is-allowed",
    "realtime/a-replaced-catalogue-keeps-no-called-tool-and-an-old-call-retains-nothing",
    "realtime/a-report-an-ending-catches-keeps-the-outcome-already-decided",
    "realtime/a-role-the-store-holds-at-the-start-shapes-the-declared-tools",
    "realtime/a-search-judged-across-a-new-catalogue-declares-nothing",
    "realtime/a-search-s-matches-are-declared-once-its-result-went-out",
    "realtime/a-session-auditor-records-each-final-words-of-the-user-and-the-model-as-speech",
    "realtime/a-session-ended-while-paused-is-ended",
    "realtime/a-session-is-connecting-until-its-provider-is-ready-then-active-until-it-ends",
    "realtime/a-session-takes-its-instruction-directly",
    "realtime/a-session-target-is-a-transport-selection-that-addresses-no-agent",
    "realtime/a-skill-activation-declares-no-denied-tool",
    "realtime/a-skill-activation-on-a-fixed-session-reconfigures-nothing",
    "realtime/a-spared-handler-past-the-close-s-bound-is-cut-and-reported-once",
    "realtime/a-spared-handler-still-working-at-the-close-is-waited-for",
    "realtime/a-start-for-another-organization-s-room-creates-no-session",
    "realtime/a-start-whose-provider-fails-to-connect-ends-its-session",
    "realtime/a-store-without-voice-reservations-refuses-a-keyed-injection-before-sending",
    "realtime/a-voice-reservation-outlives-the-acknowledgement-of-its-queued-delivery",
    "realtime/an-abandoned-call-interrupts-its-handler",
    "realtime/an-activation-on-a-realtime-session-checks-its-requires-against-the-declared-tools",
    "realtime/an-addressed-delivery-takes-the-text-pipeline-not-the-session",
    "realtime/an-answer-that-starts-during-the-send-is-not-missed",
    "realtime/an-answer-to-an-injection-is-one-deeper-and-a-silent-one-changes-nothing",
    "realtime/an-ended-session-reports-a-late-call-once",
    "realtime/an-ended-session-takes-no-injection",
    "realtime/an-ended-session-takes-no-other-state",
    "realtime/an-ending-session-cancels-its-waiting-call-once",
    "realtime/an-event-s-metadata-chooses-no-injection-role",
    "realtime/an-explicit-session-takes-its-delivery-alone-and-a-channel-named-alone-needs-one-session",
    "realtime/an-injection-cut-raised-or-left-unrecorded-is-unknown-and-never-injected-again",
    "realtime/an-injection-reports-what-the-provider-knows-of-its-sending",
    "realtime/an-instruction-enters-the-session-as-system",
    "realtime/an-observer-s-post-at-the-limit-enters-the-session-silently-and-leaves-no-record",
    "realtime/an-output-that-could-not-be-sent-is-not-waited-for",
    "realtime/an-undeclared-tool-is-refused-and-still-reported",
    "realtime/an-unknown-name-under-tool-search-reads-that-no-such-tool-exists-on-every-entry",
    "realtime/an-unresolved-injection-is-never-authorized-again-by-a-repeat-or-a-restart",
    "realtime/at-the-depth-limit-a-broadcast-or-a-delivery-enters-the-session-silently",
    "realtime/audio-received-while-the-provider-connects-reaches-it-in-order-before-the-session-starts",
    "realtime/call-tool-stays-declared-and-the-policy-judges-the-tool-it-carries",
    "realtime/each-session-of-a-channel-fires-its-own-audio-levels-once-per-100-ms",
    "realtime/ending-a-session-disconnects-its-provider-and-its-transport",
    "realtime/last-usage-holds-what-the-provider-reported-last",
    "realtime/on-usage-is-called-on-every-report-with-its-session-and-map",
    "realtime/queued-requests-for-two-sessions-of-one-room-are-injected-apart",
    "realtime/reconfiguring-a-session-changes-that-session-only",
    "realtime/run-skill-script-is-skill-gated-and-the-skill-tools-are-not",
    "realtime/the-caller-s-audio-reaches-the-provider-and-the-provider-s-reaches-the-transport",
    "realtime/the-channel-clears-the-snapshot-at-each-turn-s-end",
    "realtime/the-channel-s-own-declared-tools-pass-the-declared-check",
    "realtime/the-input-stays-muted-until-the-last-muting-call-ends",
    "realtime/the-next-usage-report-replaces-the-snapshot",
    "realtime/the-provider-s-speech-edges-fire-their-hooks",
    "realtime/the-session-s-transcriptions-fire-their-hook-and-reach-the-room",
    "realtime/the-user-speaking-over-a-full-duplex-model-interrupts-nothing",
    "realtime/tool-search-never-names-a-denied-tool",
    "served-skills/a-realtime-provider-with-fixed-instructions-takes-a-served-body-set-apart-in-the-activation",
    "served-skills/a-realtime-session-in-inline-full-mode-holds-a-served-skill-unavailable",
    "served-skills/a-realtime-session-in-inline-full-mode-tells-nothing-of-a-server-that-lists-nothing",
    "store/a-voice-reservation-is-claimed-by-one-attempt-whose-owner-alone-completes-it",
    "verification/a-speech-to-speech-transcript-is-neither-labelled-nor-held",
];

const NO_EXECUTOR: &str = "§10.6.7: this pass has no turn executor beside the kit";

pub(crate) type ExecutorPass = fn(&Value, fn() -> tokio::runtime::Runtime) -> Option<Vec<String>>;

/// A node of a scenario's distributed turn backend, with the broker and
/// the registry it runs on.
pub(crate) struct Node {
    pub(crate) backend: roomkit::turns::DistributedTurnBackend,
    pub(crate) broker: std::sync::Arc<dyn roomkit::turns::TurnBroker>,
    pub(crate) registry: std::sync::Arc<dyn roomkit::turns::TurnRegistry>,
}

/// The scenario at `path`, which names `id`.
fn load(path: &Path, id: &str) -> Value {
    let scenario: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    assert_eq!(scenario["id"], id, "{} names another id", path.display());
    scenario
}

/// A shape the runner cannot read is a failure too, never a passing skip.
fn problems(scenario: &Value, runtime: fn() -> tokio::runtime::Runtime) -> Vec<String> {
    let unknown = shape::unknown_members(scenario);
    if !unknown.is_empty() {
        return vec![format!(
            "members the runner does not know:\n  {}",
            unknown.join("\n  ")
        )];
    }
    runtime().block_on(async {
        tokio::time::timeout(crate::SCENARIO_BOUND, harness::run(scenario))
            .await
            .unwrap_or_else(|_| vec![format!("did not finish within {:?}", crate::SCENARIO_BOUND)])
    })
}

/// What a pass found: each selected scenario with its outcome, in path
/// order, the ids of those failing, and what breaks the suite.
#[derive(Default)]
pub(crate) struct Run {
    pub(crate) cases: Vec<Case>,
    pub(crate) failing: Vec<String>,
    pub(crate) report: Vec<String>,
}

/// Every scenario under `root` whose id contains `filter`, run on the
/// runtime `pass` builds, against `known`, the known failures
/// (roomkit-specs `conformance/README.md`, "Known failures").
pub(crate) fn run(
    root: &Path,
    filter: Option<&str>,
    pass: &Pass,
    known: &[(&str, &str)],
    executors: Option<ExecutorPass>,
) -> Run {
    let mut paths = Vec::new();
    scenarios(root, &mut paths);
    assert!(!paths.is_empty(), "no scenario under {}", root.display());
    let mut run = Run::default();
    for path in &paths {
        let id = scenario_id(root, path);
        if filter.is_some_and(|needle| !id.contains(needle)) {
            continue;
        }
        let scenario = load(path, &id);
        let missing = missing_features(&scenario);
        let case = if !missing.is_empty() {
            Case {
                id,
                outcome: Outcome::Skipped(format!(
                    "missing scenario features: {}",
                    missing.join(", ")
                )),
            }
        } else if scenario["setup"].get("executors").is_some() {
            match executors.and_then(|check| check(&scenario, pass.build)) {
                Some(problems) => judge(id, &problems, known, &mut run),
                None => Case {
                    id,
                    outcome: Outcome::Skipped(NO_EXECUTOR.to_owned()),
                },
            }
        } else {
            judge(id, &problems(&scenario, pass.build), known, &mut run)
        };
        run.cases.push(case);
    }
    for (listed, _) in known {
        if !paths.iter().any(|path| scenario_id(root, path) == *listed) {
            run.report
                .push(format!("known failure {listed} names no scenario"));
        }
    }
    run
}

/// The features `scenario` requires that this runner does not provide.
fn missing_features(scenario: &Value) -> Vec<&str> {
    let realtime = scenario["id"]
        .as_str()
        .is_some_and(|id| REALTIME_SESSION_CASES.contains(&id));
    scenario["requires_features"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|name| !(PROVIDED_FEATURES.contains(name) || *name == "realtime" && realtime))
        .collect()
}

/// Every scenario with executors under `root` whose id contains `filter`,
/// run a second time by `again`, its kit served by a transport written on
/// the public contract alone (roomkit-specs `conformance/README.md`, "On a
/// transport written on the contract alone"), on the runtime `pass` builds
/// and against `known`, the known failures of its first run. A scenario
/// `again` declines is no case of the pass.
pub(crate) fn run_on_the_contract_alone(
    root: &Path,
    filter: Option<&str>,
    pass: &Pass,
    known: &[(&str, &str)],
    again: ExecutorPass,
) -> Run {
    let mut paths = Vec::new();
    scenarios(root, &mut paths);
    let mut run = Run::default();
    for path in &paths {
        let id = scenario_id(root, path);
        if filter.is_some_and(|needle| !id.contains(needle)) {
            continue;
        }
        let scenario = load(path, &id);
        if scenario["setup"].get("executors").is_none() || !missing_features(&scenario).is_empty() {
            continue;
        }
        if let Some(problems) = again(&scenario, pass.build) {
            let case = judge(id, &problems, known, &mut run);
            run.cases.push(case);
        }
    }
    run
}

/// The scenario `id` run on `pass`, its failure noted in `run`, and what
/// breaks the suite: an unexpected failure, or a known one that passes.
#[expect(
    clippy::print_stdout,
    reason = "the suite prints its known failures, as a test does"
)]
fn judge(id: String, problems: &[String], known: &[(&str, &str)], run: &mut Run) -> Case {
    let listed = known.iter().find(|(listed, _)| *listed == id);
    if !problems.is_empty() {
        run.failing.push(id.clone());
    }
    let outcome = match (problems.is_empty(), listed) {
        (true, Some((_, reason))) if !reason.starts_with("timing:") => {
            run.report
                .push(format!("{id}: passes, but is listed as a known failure"));
            Outcome::Passed
        }
        // A known failure that depends on the machine's speed may pass.
        (true, _) => Outcome::Passed,
        (false, None) => {
            run.report
                .push(format!("{id}:\n  {}", problems.join("\n  ")));
            Outcome::Failed(problems.join("\n"))
        }
        (false, Some((_, reason))) => {
            println!("known failure {id}:\n  {}", problems.join("\n  "));
            Outcome::Failed(format!("known failure: {reason}\n{}", problems.join("\n")))
        }
    };
    Case { id, outcome }
}

/// Every scenario of the repository's copy runs on `pass`; those this
/// implementation fails there are exactly `known`, the known failures.
/// When `ROOMKIT_CONFORMANCE_JUNIT` names a directory, the pass writes its
/// result file there (`crate::junit`), under its backend's name.
#[expect(
    clippy::print_stdout,
    reason = "the suite prints its count, as a test does"
)]
pub(crate) fn every_scenario_gives_what_the_rfc_says(pass: &Pass, known: &[(&str, &str)]) {
    let filter = std::env::var("ROOMKIT_CONFORMANCE_FILTER").ok();
    let executors = crate::EXECUTOR_PASS;
    let backend = crate::BACKEND;
    let output = junit::claim(backend, pass.runtime);
    let run = run(
        &suite().join("scenarios"),
        filter.as_deref(),
        pass,
        known,
        executors,
    );
    if let Some(output) = &output {
        junit::write(output, backend, pass.runtime, &run.cases);
    }
    let skipped = run
        .cases
        .iter()
        .filter(|case| matches!(case.outcome, Outcome::Skipped(_)))
        .count();
    println!(
        "{}: {} scenarios, {skipped} skipped, {} failing: {:?}",
        pass.name,
        run.cases.len(),
        run.failing.len(),
        run.failing
    );
    assert!(!run.cases.is_empty(), "no scenario matches {filter:?}");
    assert!(run.report.is_empty(), "\n{}", run.report.join("\n"));
}
