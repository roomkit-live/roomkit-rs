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

async fn wait_for_next(
    rx: &mut watch::Receiver<HashMap<String, usize>>,
    stream: &str,
    before: usize,
) -> Result<(), ChannelError> {
    tokio::time::timeout(
        std::time::Duration::from_secs(10),
        rx.wait_for(|counts| counts.get(stream).copied().unwrap_or_default() > before),
    )
    .await??;
    Ok(())
}

async fn feed(input: &VoiceChannelSession, spec: &Value) -> Result<(), ChannelError> {
    for frame in field::<Vec<String>>(spec, "frames")? {
        let mut chunk = AudioChunk::new(STANDARD.decode(frame)?.into());
        chunk.sample_rate = optional(spec, "sample_rate")?.unwrap_or(chunk.sample_rate);
        chunk.channels = optional(spec, "channels")?.unwrap_or(chunk.channels);
        chunk.timestamp_ms = optional(spec, "timestamp_ms")?;
        input.feed_audio(chunk).await?;
        drain_capture(input).await?;
    }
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
        let cut = lock(&self.transport.cancelled);
        let counts: HashMap<_, _> = self
            .sessions
            .iter()
            .map(|(who, (s, _))| (who, cut.get(&s.id).copied().unwrap_or(0)))
            .collect();
        let chunks = lock(&self.transport.chunks);
        let heard: HashMap<_, _> = self
            .sessions
            .iter()
            .map(|(who, (session, _))| {
                (
                    who,
                    chunks
                        .get(&session.id)
                        .map(Vec::as_slice)
                        .unwrap_or_default(),
                )
            })
            .collect();
        Ok(json!({"stages": rows,"cancel_audio":counts,"chunks":heard}))
    }

    async fn leave(&self, session: &VoiceSession) -> Result<(), ChannelError> {
        let mut resets = self.vad_resets.clone();
        let before = self
            .bound_resets
            .get(&session.id)
            .copied()
            .unwrap_or_default();
        self.channel.unbind_session(session);
        if let Some(mut stopped) = self.stopped.clone() {
            stopped.wait_for(|seen| seen.contains(&session.id)).await?;
        } else {
            wait_for_next(&mut resets, &session.id, before).await?;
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
            return Ok(Value::Null);
        }
        let who: String = field(spec, "participant_id")?;
        let (session, input) = self
            .sessions
            .get(&who)
            .ok_or("unknown session participant")?;
        match name {
            "voice.say" => {
                self.channel
                    .say(session, &field::<String>(spec, "text")?, None)
                    .await?;
            }
            "voice.feed" => {
                feed(input, spec).await?;
            }
            "voice.leave" => self.leave(session).await?,
            _ => return Err(format!("unsupported voice operation {name}").into()),
        }
        Ok(Value::Null)
    }
}
