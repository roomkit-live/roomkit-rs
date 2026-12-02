//! The host executor sees the same scope and timeout as an application handler.
use super::*;
use roomkit_ai::{ScriptExecutor, ScriptResult, Skill, SkillMetadata, SkillRegistry, ToolError};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{future::Future, pin::Pin};

#[derive(Default)]
struct WaitingScript(AtomicBool);

impl ScriptExecutor for WaitingScript {
    fn execute<'a>(
        &'a self,
        _: &'a Skill,
        _: &'a str,
        _: Option<&'a Metadata>,
    ) -> Pin<Box<dyn Future<Output = Result<ScriptResult, ToolError>> + Send + 'a>> {
        Box::pin(async {
            assert_eq!(
                roomkit_ai::current_tool_actor_id().as_deref(),
                Some("caller")
            );
            assert_eq!(roomkit_ai::current_tool_call().unwrap().tool_call_id, "id");
            self.0.store(true, Ordering::Release);
            std::future::pending().await
        })
    }
}

#[tokio::test]
async fn a_script_runs_in_the_participants_call_and_times_out() {
    let path = std::env::temp_dir().join(format!("roomkit-voice-script-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(path.join("scripts")).unwrap();
    std::fs::write(path.join("scripts").join("check.txt"), "fixture").unwrap();
    let skills = Arc::new(SkillRegistry::default());
    skills
        .add(Skill {
            metadata: SkillMetadata::new("guide", "Test skill"),
            instructions: "Run the check.".into(),
            path: path.clone(),
        })
        .unwrap();
    let executor = Arc::new(WaitingScript::default());
    let options = RealtimeVoiceChannelOptions {
        skills: Some(skills),
        script_executor: Some(Arc::<WaitingScript>::clone(&executor)),
        tool_timeout_seconds: None,
        tool_timeouts: Some(BTreeMap::from([(
            "run_skill_script".into(),
            Some(Duration::from_millis(100)),
        )])),
        ..Default::default()
    };
    let arguments = Metadata::from_iter([
        ("skill_name".into(), json!("guide")),
        ("script_name".into(), json!("check.txt")),
    ]);
    let result = call_named(
        options,
        "run_skill_script",
        RealtimeToolArguments::Object(arguments),
    )
    .await;
    std::fs::remove_dir_all(path).unwrap();
    assert!(executor.0.load(Ordering::Acquire));
    assert!(result.contains("ToolTimeoutError"), "{result}");
}
