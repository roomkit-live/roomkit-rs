//! Drive the same mock provider through a conference bot's shared model.
use super::{Provider, Run, Unreadable, field, lock, optional, scripted_provider, tools};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use roomkit::voice::VoiceSession;
use roomkit_realtime::{
    ConferenceRealtimeConfig, RealtimeToolArguments, SimulateDelegationOptions,
    SimulateTranscriptionOptions,
};
use serde_json::{Value, json};
use std::{sync::Arc, time::Duration};

pub(crate) struct Model {
    provider: Arc<Provider>,
    tools: tools::Scripts,
    config: ConferenceRealtimeConfig,
}
impl Model {
    pub(crate) fn new(run: &Arc<Run>, spec: &Value) -> Result<Arc<Self>, Unreadable> {
        let mut settings = spec["realtime"].clone();
        settings["meeting"] = json!(true);
        let provider = scripted_provider(&settings, run);
        let tools = tools::Scripts::new(spec, run)?;
        let (defs, handler) = tools.with_servers(
            spec,
            None,
            &run.mcp.of(spec["channel_id"].as_str().unwrap_or_default()),
        )?;
        let mut config = ConferenceRealtimeConfig::new(Arc::<Provider>::clone(&provider));
        config.input_sample_rate = optional(&settings, "input_sample_rate")?.unwrap_or(24000);
        config.tools = Some(defs);
        config.tool_handler = handler;
        config.system_prompt = optional(spec, "system_prompt")?;
        config.tool_policy = optional(spec, "tool_policy")?;
        if spec.get("tool_timeout_seconds").is_some() {
            config.tool_timeout_seconds = super::seconds(spec, "tool_timeout_seconds")?;
        }
        if let Some(t) = spec["tool_timeouts"].as_object() {
            for name in t.keys() {
                config
                    .tool_timeouts
                    .insert(name.clone(), super::seconds(&spec["tool_timeouts"], name)?);
            }
        }
        Ok(Arc::new(Self {
            provider,
            tools,
            config,
        }))
    }
    pub(crate) fn config(&self) -> Arc<dyn roomkit::conference::ConferenceModel> {
        Arc::new(self.config.clone())
    }
    pub(crate) fn last(&self) -> Option<Arc<VoiceSession>> {
        lock(&self.provider.connecting).clone()
    }
    pub(crate) fn pending_tools(&self) -> bool {
        !lock(&self.provider.outstanding).is_empty()
    }
    pub(crate) fn read(&self) -> (Value, Value) {
        let mock = &self.provider.mock;
        let mut all = Vec::new();
        let audio: Vec<_> = mock
            .sent_audio()
            .into_iter()
            .map(|(s, b)| {
                all.extend_from_slice(&b);
                json!({"session":s,"data":BASE64_STANDARD.encode(&b),"samples":b.len()/2})
            })
            .collect();
        let results: Vec<_> = mock
            .tool_results()
            .into_iter()
            .map(|(s, id, r)| json!({"session":s,"call_id":id,"result":r}))
            .collect();
        let calls: Vec<_> = mock
            .calls()
            .into_iter()
            .filter(|c| matches!(c.method.as_str(), "interrupt" | "disconnect"))
            .map(|c| json!({"call":c.method,"session":c.args.get("session_id")}))
            .collect();
        let outputs: Vec<_> = mock
            .delegation_outputs()
            .into_iter()
            .map(|(s, id, t, b)| json!({"session":s,"delegation_id":id,"text":t,"spoken":b}))
            .collect();
        let mut injections = lock(&self.provider.injections).clone();
        for i in &mut injections {
            i["session"] = i["session_id"].take();
        }
        let mut handlers = lock(&self.tools.log).clone();
        for h in &mut handlers {
            if h["outcome"] == "failed" {
                h["outcome"] = json!("raised");
            }
        }
        (
            json!({"audio":audio,"heard":{"data":BASE64_STANDARD.encode(&all),"samples":all.len()/2},"connects":*lock(&self.provider.connects),"injections":injections,"results":results,"calls":calls,"delegation_outputs":outputs}),
            json!(handlers),
        )
    }

    pub(crate) async fn call(
        &self,
        name: &str,
        s: &Arc<VoiceSession>,
        v: &Value,
    ) -> Result<Value, Unreadable> {
        let mock = &self.provider.mock;
        let start = v["edge"] == "start";
        match name {
            "conference.tool_call" => return self.tool(s, v).await,
            "conference.cancel" => {
                let ids = field::<Vec<String>>(v, "call_ids")?;
                lock(&self.provider.outstanding).retain(|id| !ids.contains(id));
                mock.simulate_tool_call_cancellation(s, &ids).await
            }
            "realtime.response" if start => mock.simulate_response_start(s).await,
            "realtime.response" => mock.simulate_response_end(s).await,
            "realtime.speech" if start => mock.simulate_speech_start(s).await,
            "realtime.speech" => mock.simulate_speech_end(s).await,
            "realtime.transcribe" => {
                mock.simulate_transcription(
                    s,
                    &field::<String>(v, "text")?,
                    SimulateTranscriptionOptions {
                        role: field(v, "role")?,
                        is_final: optional(v, "is_final")?.unwrap_or(true),
                    },
                )
                .await
            }
            "realtime.delegate" => {
                mock.simulate_delegation(
                    s,
                    &field::<String>(v, "delegation_id")?,
                    SimulateDelegationOptions {
                        target: field(v, "target")?,
                    },
                )
                .await
            }
            "realtime.audio" => {
                for frame in field::<Vec<String>>(v, "frames")? {
                    let b = BASE64_STANDARD.decode(frame).map_err(|e| e.to_string())?;
                    mock.simulate_audio(s, b.into())
                        .await
                        .map_err(|e| e.to_string())?;
                }
                Ok(())
            }
            _ => return Err(format!("unexpected conference signal {name}")),
        }
        .map_err(|e| e.to_string())?;
        Ok(Value::Null)
    }
    async fn tool(&self, s: &Arc<VoiceSession>, v: &Value) -> Result<Value, Unreadable> {
        let id = field::<String>(v, "call_id")?;
        let args = RealtimeToolArguments::Object(optional(v, "arguments")?.unwrap_or_default());
        lock(&self.provider.outstanding).insert(id.clone());
        self.provider
            .mock
            .simulate_tool_call(s, &id, &field::<String>(v, "name")?, Some(args))
            .await
            .map_err(|e| e.to_string())?;
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Some((_, _, result)) = self
                    .provider
                    .mock
                    .tool_results()
                    .into_iter()
                    .find(|(session, call, _)| session == &s.id && call == &id)
                {
                    return serde_json::from_str(&result).unwrap_or(Value::String(result));
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .map_err(|_| format!("no answer for {id}"))
    }
}
#[tokio::test]
async fn a_connect_error_without_a_provider_callback_still_reaches_the_room() {
    let scenario = json!({
        "setup": {"rooms":[{"id":"r1"}],
                  "hooks":[{"name":"errors","trigger":"on_error","execution":"async"}]},
        "steps":[
            {"call":"conference.open","channel_id":"conf","room_id":"r1","tools":{},"vad":[],
             "realtime":{"connects":[{"fail":"no service"}]}},
            {"call":"conference.join","channel_id":"conf","participant_id":"alice"},
            {"call":"conference.publish","channel_id":"conf","participant_id":"alice",
             "track_id":"mic","kind":"audio"},
            {"idle":true},
            {"call":"conference.feed","channel_id":"conf","track_id":"mic",
             "frames":[BASE64_STANDARD.encode([1; 640])]},
            {"call":"conference.settle","channel_id":"conf","mix":true},
            {"idle":true}
        ],
        "expect":{"hooks":{"errors":[{"room_id":"r1","event":{"metadata":{
            "error_category":"realtime_provider","error_type":"ChannelError"
        }}}]}}
    });
    let differences = crate::harness::run(&scenario).await;
    assert!(differences.is_empty(), "{differences:?}");
}
#[tokio::test]
async fn the_service_is_released_and_a_failed_model_shutdown_is_reported() {
    for fault in [
        json!({"test_disconnect":"fail"}),
        json!({"test_close":"fail"}),
        json!({"test_disconnect":"stall"}),
    ] {
        let scenario = json!({
            "setup":{"rooms":[{"id":"r1"}]},
            "steps":[
                {"call":"conference.open","channel_id":"conf","room_id":"r1","tools":{},"realtime":fault},
                {"call":"conference.join","channel_id":"conf","participant_id":"alice"},
                {"call":"conference.publish","channel_id":"conf","participant_id":"alice","track_id":"mic","kind":"audio"},
                {"idle":true},
                {"call":"conference.feed","channel_id":"conf","track_id":"mic","frames":[BASE64_STANDARD.encode([1;640])]},
                {"call":"conference.settle","channel_id":"conf","mix":true},
                {"call":"conference.close","channel_id":"conf","expect":{"error":"conference_close_failed"}},
                {"call":"conference.read","channel_id":"conf","calls":["leave","close"],
                 "expect":{"result":{"calls":[{"call":"leave"},{"call":"close"}]}}},
                {"call":"close","expect":{"error":"channel_close_failed"}}
            ]
        });
        let differences =
            tokio::time::timeout(Duration::from_secs(14), crate::harness::run(&scenario))
                .await
                .unwrap();
        assert!(differences.is_empty(), "{fault}: {differences:?}");
    }
}

#[tokio::test]
async fn unplugging_the_recognizer_discards_its_pending_result_on_a_shared_lane() {
    let scenario = json!({
        "setup":{"rooms":[{"id":"r1"}]},
        "steps":[
            {"call":"conference.open","channel_id":"conf","room_id":"r1","tools":{},
             "vad":[{"type":"speech_start"},{"type":"speech_end"}],
             "stt":{"streams":[{"results":[{"text":"Late result"}],"gate":"recognizing"}]}},
            {"call":"conference.join","channel_id":"conf","participant_id":"alice"},
            {"call":"conference.publish","channel_id":"conf","participant_id":"alice","track_id":"mic","kind":"audio"},
            {"idle":true},
            {"call":"conference.feed","channel_id":"conf","track_id":"mic","frames":["AQA=","AgA="]},
            {"wait_for":"recognizing"},
            {"call":"conference.unplug","channel_id":"conf","kind":"stt"},
            {"open":"recognizing"},
            {"call":"conference.settle","channel_id":"conf"},
            {"idle":true}
        ],
        "expect":{"timeline":{"r1":[]}}
    });
    let differences = crate::harness::run(&scenario).await;
    assert!(differences.is_empty(), "{differences:?}");
}

#[tokio::test(start_paused = true)]
async fn concurrent_channel_close_observes_the_unplugged_models_failure() {
    let scenario = json!({
        "setup":{"rooms":[{"id":"r1"}]},
        "steps":[
            {"call":"conference.open","channel_id":"conf","room_id":"r1","tools":{},"realtime":{"test_close":"blocked"}},
            {"call":"conference.unplug","channel_id":"conf","kind":"realtime","background":true,"as":"unplug"},
            {"wait_for":"closing"},
            {"call":"conference.close","channel_id":"conf","expect":{"error":"conference_close_failed"}},
            {"open":"closing"},
            {"await":"unplug"},
            {"call":"close","expect":{"error":"channel_close_failed"}}
        ]
    });
    let differences = crate::harness::run(&scenario).await;
    assert!(differences.is_empty(), "{differences:?}");
}
