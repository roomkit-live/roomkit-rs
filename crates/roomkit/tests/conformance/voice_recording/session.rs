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
            // Repeated frames also cross asynchronous capture stages. Only
            // scripted holds require queueing them without a consumer.
            .filter(|stt| !local && !chunk.data.is_empty() && (repeat == 1 || !stt.can_hold))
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

// A capture worker may be waiting on a kit task on another executor thread.
// Repoll after that task completes, including turns from the same STT final.
async fn settle_room(run: &Run, inputs: &[VoiceChannelSession]) -> Result<(), ChannelError> {
    let held = run.gates.held_count();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if !run.gates.has_waiters() {
                roomkit::testing::idle(run.kit()).await;
            }
            for input in inputs {
                roomkit::testing::settle_voice_input(input).await;
            }
            let blocked = run.gates.held_count();
            if blocked > held
                || !inputs
                    .iter()
                    .any(|input| roomkit::testing::voice_input_pending(input, blocked == 0))
            {
                return;
            }
            tokio::task::yield_now().await;
        }
    })
    .await?;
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
        let mut result = json!({"stages": rows,"cancel_audio":{},"chunks":{},"dtmf_sent":{}});
        for (who, m) in sessions.iter() {
            result["cancel_audio"][who] = json!(
                lock(&m.transport.cancelled)
                    .get(&m.id)
                    .copied()
                    .unwrap_or_default()
            );
            result["chunks"][who] = json!(
                lock(&m.transport.chunks)
                    .get(&m.id)
                    .map(Vec::as_slice)
                    .unwrap_or_default()
            );
            result["dtmf_sent"][who] = json!(
                lock(&m.transport.digits)
                    .get(&m.id)
                    .map(Vec::as_slice)
                    .unwrap_or_default()
            );
        }
        result["sessions"]=lock(&self.history).iter().map(|(who,history)|(who.clone(),json!(history.iter().map(|s|json!({"session_id":s.id,"state":s.state(),"room_id":s.room_id,"participant_id":s.participant_id,"channel_id":s.channel_id})).collect::<Vec<_>>()))).collect();
        result["tts_contexts"] = json!(*lock(&self.tts.contexts));
        result["released_contexts"] = json!(*lock(&self.tts.released));
        result["synthesized_voices"] = json!(*lock(&self.tts.voices));
        result["synthesized"] = json!(*lock(&self.tts.calls));
        result["transports"] = lock(&self.transports)
            .iter()
            .map(|(name, t)| (name.clone(), json!(*lock(&t.connection.calls))))
            .collect();
        result["audio"] = sessions
            .iter()
            .map(|(who, member)| {
                let audio = lock(&member.transport.audio);
                let sent = audio.get(&member.id).map(Vec::as_slice).unwrap_or_default();
                (who.clone(), json!(sent))
            })
            .collect();
        for who in lock(&self.pushed).keys() {
            result["audio"][who] = json!([]);
        }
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

    pub(super) fn inputs(&self) -> Vec<VoiceChannelSession> {
        lock(&self.sessions)
            .values()
            .filter_map(|m| m.active.as_ref().map(|a| a.input.clone()))
            .collect()
    }

    async fn settle(&self, run: &Run) -> Result<(), ChannelError> {
        let inputs = self.inputs();
        for input in &inputs {
            roomkit::testing::settle_voice_input(input).await;
        }
        settle_room(run, &inputs).await?;
        // An incomplete turn starts its silence timer after inference. If a
        // different speaker triggers another judgment, wait from that one.
        if let Some(wait) = self.turn_wait {
            let mut verdicts = self.recorder.judgments.subscribe();
            loop {
                verdicts.borrow_and_update();
                tokio::time::sleep(wait).await;
                settle_room(run, &inputs).await?;
                if !verdicts.has_changed()? {
                    break;
                }
            }
        }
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
        if matches!(
            name,
            "voice.stream" | "voice.list_voices" | "voice.synthesize_dialogue"
        ) {
            return self.synthesis(run, name, spec).await;
        }
        if name == "voice.read" {
            return self.read(spec);
        }
        if name == "voice.settle" {
            self.settle(run).await?;
            return Ok(Value::Null);
        }
        if name == "voice.add_backend" {
            return self.add_transport(spec);
        }
        let who: String = field(spec, "participant_id")?;
        match name {
            "voice.hang_up" => self.hang_up(&who, spec).await?,
            "voice.set_state" => self
                .active(&who)?
                .session
                .set_state(field(spec, "state")?)?,
            "voice.set_stt_language" => self
                .channel
                .set_stt_language(&self.active(&who)?.session, spec["language"].as_str())?,
            "voice.join" => self.bind(run, who, spec).await?,
            "voice.connect" => self.connect(who, spec).await?,
            "voice.client_disconnected" | "voice.dtmf_received" | "voice.barge_in" => {
                self.report(run, name, &who, spec).await?;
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
            "voice.leave" => self.leave(run, &who).await?,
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
            "voice.feed" => self.feed_session(&who, spec).await?,
            _ => return Err(format!("unsupported voice operation {name}").into()),
        }
        Ok(Value::Null)
    }

    async fn hang_up(&self, who: &str, spec: &Value) -> Result<(), ChannelError> {
        let mut options = roomkit::voice::HangUpOptions::default();
        if let Some(secs) = optional(spec, "within")? {
            options.within = std::time::Duration::try_from_secs_f64(secs)?;
        }
        self.channel
            .hang_up(&self.active(who)?.session, options)
            .await;
        Ok(())
    }

    async fn report(
        &self,
        run: &Run,
        name: &str,
        who: &str,
        spec: &Value,
    ) -> Result<(), ChannelError> {
        match name {
            "voice.client_disconnected" => {
                let active = self.active(who)?;
                let callback = lock(&lock(&self.sessions)[who].transport.connection.end)
                    .clone()
                    .ok_or("no disconnect receiver")?;
                callback(active.session);
            }
            "voice.dtmf_received" => {
                let active = self.active(who)?;
                let callback = lock(&lock(&self.sessions)[who].transport.connection.digits)
                    .clone()
                    .ok_or("no digit receiver")?;
                callback(
                    active.session,
                    roomkit::voice::DtmfEvent::new(
                        field::<String>(spec, "digit")?,
                        field(spec, "duration_ms")?,
                    ),
                );
            }
            "voice.barge_in" => {
                let callback = lock(&lock(&self.sessions)[who].transport.barge_in).clone();
                if let Some(report) = callback {
                    let held = run.gates.held_count();
                    let session = self.active(who)?.session;
                    std::thread::spawn(move || report(session))
                        .join()
                        .map_err(|_| "transport callback panicked")?;
                    // The next step may open the playback gate. First let the cut
                    // finish or reach its own scripted hook gate.
                    let input = self.active(who)?.input;
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        loop {
                            roomkit::testing::settle_voice_input(&input).await;
                            if run.gates.held_count() > held
                                || !roomkit::testing::voice_input_pending(&input, false)
                            {
                                return;
                            }
                            tokio::task::yield_now().await;
                        }
                    })
                    .await?;
                }
            }
            _ => return Err("unknown transport signal".into()),
        }
        Ok(())
    }

    async fn feed_session(&self, who: &str, spec: &Value) -> Result<(), ChannelError> {
        let pending = lock(&self.pushed).get(who).cloned();
        let (transport, session, active) = if let Some((transport, session)) = pending {
            (transport, session, None)
        } else {
            let active = self.active(who)?;
            let transport = Arc::clone(&lock(&self.sessions)[who].transport);
            if Arc::ptr_eq(&transport, &self.transport) {
                return feed(
                    &active.input,
                    spec,
                    self.vad_resets.is_some(),
                    self.recognizer.as_deref().filter(|_| !self.batch),
                )
                .await;
            }
            (transport, active.session, Some(active.input))
        };
        let callbacks = lock(&transport.connection.audio).clone();
        for data in field::<Vec<String>>(spec, "frames")? {
            let frame = STANDARD.decode(&data)?;
            for callback in &callbacks {
                callback(Arc::clone(&session), frame.clone().into()).await?;
            }
            if let Some(input) = &active {
                drain_capture(input).await?;
            }
        }
        Ok(())
    }
}
