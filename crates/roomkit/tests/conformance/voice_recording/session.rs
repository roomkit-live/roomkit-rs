//! Feed, drain and observe each participant through the bound channel.
use super::*;

// Empty chunks bypass the VAD. Their place in the capture FIFO still lets the
// fixture drain input when the resampler has not produced a sample yet.
struct CaptureDrained(Arc<tokio::sync::Notify>);

impl AsRef<[u8]> for CaptureDrained {
    fn as_ref(&self) -> &[u8] {
        &[]
    }
}

impl Drop for CaptureDrained {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

async fn drain_capture(input: &VoiceChannelSession) -> Result<(), ChannelError> {
    let consumed = Arc::new(tokio::sync::Notify::new());
    let marker = bytes::Bytes::from_owner(CaptureDrained(Arc::clone(&consumed)));
    send_empty(input, marker).await?;
    tokio::time::timeout(std::time::Duration::from_secs(10), consumed.notified()).await?;
    // A failed worker also drops queued markers. Its closed receiver
    // distinguishes that case from a worker that consumed the marker.
    send_empty(input, bytes::Bytes::new()).await
}

async fn send_empty(input: &VoiceChannelSession, data: bytes::Bytes) -> Result<(), ChannelError> {
    if let Err(closed) = input.feed_audio(AudioChunk::new(data)).await {
        input.wait().await?;
        return Err(closed);
    }
    Ok(())
}

async fn feed(
    input: &VoiceChannelSession,
    spec: &Value,
    local: bool,
    recognizer: Option<&recognizer::Scripted>,
) -> Result<(), ChannelError> {
    let frames: Vec<String> = field(spec, "frames")?;
    let repeat = optional::<usize>(spec, "repeat")?.unwrap_or(1);
    for frame in (0..repeat).flat_map(|_| &frames) {
        let mut chunk = AudioChunk::new(STANDARD.decode(frame)?.into());
        chunk.sample_rate = optional(spec, "sample_rate")?.unwrap_or(chunk.sample_rate);
        chunk.channels = optional(spec, "channels")?.unwrap_or(chunk.channels);
        chunk.format = match optional(spec, "sample_width")?.unwrap_or(2_u16) {
            1 => "pcm_s8",
            2 => "pcm_s16le",
            4 => "pcm_s32le",
            width => return Err(format!("unsupported PCM width {width}").into()),
        }
        .into();
        chunk.timestamp_ms = optional(spec, "timestamp_ms")?;
        let mut read = recognizer
            .filter(|_| !local && !chunk.data.is_empty())
            .map(|r| r.frames.subscribe());
        input.feed_audio(chunk).await?;
        if let Some(read) = &mut read {
            tokio::time::timeout(std::time::Duration::from_secs(5), read.changed()).await??;
        }
        if local {
            drain_capture(input).await?;
        }
    }
    roomkit::testing::settle_voice_input(input).await;
    Ok(())
}

impl Fixture {
    fn read(&self, spec: &Value) -> Result<Value, ChannelError> {
        let stages: Option<Vec<String>> = optional(spec, "stages")?;
        let calls: Option<Vec<String>> = optional(spec, "calls")?;
        let rows: Vec<_> = lock(&self.recorder.rows)
            .iter()
            .filter(|v| {
                stages
                    .as_ref()
                    .is_none_or(|names| names.iter().any(|name| v["stage"] == *name))
                    && calls
                        .as_ref()
                        .is_none_or(|names| names.iter().any(|name| v["call"] == *name))
            })
            .cloned()
            .collect();
        let sessions = lock(&self.sessions);
        let cut = lock(&self.transport.cancelled);
        let counts: HashMap<_, _> = sessions
            .iter()
            .map(|(who, member)| (who, cut.get(&member.id).copied().unwrap_or(0)))
            .collect();
        let chunks = lock(&self.transport.chunks);
        let heard: HashMap<_, _> = sessions
            .iter()
            .map(|(who, member)| {
                (
                    who,
                    chunks
                        .get(&member.id)
                        .map(Vec::as_slice)
                        .unwrap_or_default(),
                )
            })
            .collect();
        let mut result = json!({"stages": rows,"cancel_audio":counts,"chunks":heard});
        let digits = lock(&self.transport.digits);
        result["dtmf_sent"] = sessions
            .iter()
            .map(|(who, m)| {
                (
                    who.clone(),
                    json!(digits.get(&m.id).map(Vec::as_slice).unwrap_or_default()),
                )
            })
            .collect();
        result["tts_contexts"] = json!(*lock(&self.tts.contexts));
        result["released_contexts"] = json!(*lock(&self.tts.released));
        result["synthesized"] = json!(*lock(&self.tts.calls));
        let audio = lock(&self.transport.audio);
        result["audio"] = sessions
            .iter()
            .map(|(who, member)| {
                let sent = audio.get(&member.id).map(Vec::as_slice).unwrap_or_default();
                (who.clone(), json!(sent))
            })
            .collect();
        result["backchannel_contexts"] = json!(
            self.detector
                .as_ref()
                .map(|d| d.contexts())
                .unwrap_or_default()
        );
        if let Some(stt) = &self.recognizer {
            result["stt_streams"] = json!(*lock(&stt.streams));
            result["batch_inputs"] = stt.batch_inputs();
        }
        Ok(result)
    }

    async fn settle(&self, run: &Run) -> Result<(), ChannelError> {
        let inputs = lock(&self.sessions)
            .values()
            .filter_map(|m| m.active.as_ref().map(|a| a.input.clone()))
            .collect::<Vec<_>>();
        for input in inputs {
            roomkit::testing::settle_voice_input(&input).await;
        }
        roomkit::testing::idle(run.kit()).await;
        if self.transport.played.continuous
            && let Some(mut active) = self.echo_activity.clone()
        {
            tokio::time::timeout(
                std::time::Duration::from_secs(5),
                active.wait_for(std::collections::HashSet::is_empty),
            )
            .await??;
        }
        Ok(())
    }

    pub(super) async fn run(
        &self,
        run: &Run,
        name: &str,
        spec: &Value,
    ) -> Result<Value, ChannelError> {
        if name == "voice.read" {
            return self.read(spec);
        }
        if name == "voice.settle" {
            self.settle(run).await?;
            return Ok(Value::Null);
        }
        let who: String = field(spec, "participant_id")?;
        match name {
            "voice.join" => {
                let id = optional(spec, "session_id")?
                    .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
                self.bind(who, id)?;
            }
            "voice.barge_in" => {
                let callback = lock(&self.transport.barge_in).clone();
                if let Some(report) = callback {
                    let session = self.active(&who)?.session;
                    std::thread::spawn(move || report(session))
                        .join()
                        .map_err(|_| "transport callback panicked")?;
                }
            }
            "voice.send_dtmf" => {
                let session = Arc::clone(
                    &lock(&self.sessions)
                        .get(&who)
                        .ok_or("unknown voice session")?
                        .session,
                );
                self.channel.send_dtmf(
                    &session,
                    &field::<String>(spec, "digit")?,
                    optional(spec, "duration_ms")?
                        .map_or_else(roomkit::SendDtmfOptions::default, |duration_ms| {
                            roomkit::SendDtmfOptions { duration_ms }
                        }),
                )?;
            }
            "voice.leave" => self.leave(&who).await?,
            "voice.play" => {
                let audio = STANDARD.decode(field::<String>(spec, "audio")?)?;
                self.channel
                    .play(
                        &self.active(&who)?.session,
                        audio,
                        roomkit::PlayOptions {
                            text: optional(spec, "text")?,
                        },
                    )
                    .await?;
            }
            "voice.say" => {
                self.channel
                    .say(
                        &self.active(&who)?.session,
                        &field::<String>(spec, "text")?,
                        None,
                    )
                    .await?;
            }
            "voice.clear_stt_buffer" => {
                return Ok(
                    json!({"bytes":self.channel.clear_stt_buffer(&self.active(&who)?.session)?}),
                );
            }
            "voice.flush_stt" => {
                let session = self.active(&who)?.session;
                let words = self
                    .channel
                    .flush_stt(
                        &session,
                        roomkit::FlushSttOptions {
                            route: optional(spec, "route")?.unwrap_or(false),
                        },
                    )
                    .await?;
                return Ok(json!({"text": words.text}));
            }
            "voice.feed" => {
                feed(
                    &self.active(&who)?.input,
                    spec,
                    self.vad_resets.is_some(),
                    self.recognizer.as_deref().filter(|_| !self.batch),
                )
                .await?;
            }
            _ => return Err(format!("unsupported voice operation {name}").into()),
        }
        Ok(Value::Null)
    }
}
