//! Exercise streaming recognition and confirmed text (RFC §§12.2, 12.4.1).
use super::calls::{Called, Unreadable, field, optional};
use futures_util::{StreamExt, TryStreamExt, stream};
use roomkit::voice::{
    AudioChunk, DuplexPlayback, DuplexTurn, SttAudio, SttProvider, TranscriptCursor,
    TranscriptionResult, VoiceFuture,
};
use serde_json::{Value, json};

struct BatchRecognizer(TranscriptionResult);

impl SttProvider for BatchRecognizer {
    fn supports_language_override(&self) -> bool {
        true
    }

    fn transcribe<'a>(
        &'a self,
        _audio: SttAudio,
        _language: Option<&'a str>,
    ) -> VoiceFuture<'a, TranscriptionResult> {
        Box::pin(async { Ok(self.0.clone()) })
    }
}

pub(crate) async fn transcribe_stream(spec: &Value) -> Result<Called, Unreadable> {
    let reply = &spec["reply"];
    let mut result = TranscriptionResult::new(field::<String>(reply, "text")?);
    result.language = optional(reply, "language")?;
    let provider = BatchRecognizer(result);
    let audio = stream::iter([Ok(AudioChunk::new(vec![0; 640].into()))]).boxed();
    let requested: Option<String> = optional(spec, "language")?;
    let mut output = provider.transcribe_stream(audio, requested.as_deref());
    let mut languages = Vec::new();
    let mut results = Vec::new();
    while let Some(result) = output.try_next().await.map_err(|e| e.to_string())? {
        results.push(json!({"is_final": result.is_final, "is_speech_end": result.is_speech_end}));
        if result.is_final {
            languages.push(result.language);
        }
    }
    Ok(Ok(json!({"languages": languages, "results": results})))
}

pub(crate) fn committed_deltas(spec: &Value) -> Result<Called, Unreadable> {
    let mut cursors = std::collections::HashMap::<String, TranscriptCursor>::new();
    let mut deltas = Vec::new();
    for update in field::<Vec<Value>>(spec, "hypotheses")? {
        let key = optional::<String>(&update, "stream")?.unwrap_or_else(|| "main".into());
        let text = field::<String>(&update, "text")?;
        let prefix = optional::<String>(&update, "stable_prefix")?;
        let is_final = optional::<bool>(&update, "is_final")?.unwrap_or(false);
        let cursor = cursors.entry(key).or_default();
        deltas.push(cursor.advance(&text, prefix.as_deref(), is_final).ok());
    }
    Ok(Ok(json!({"deltas": deltas})))
}

pub(crate) fn duplex_turn(spec: &Value) -> Result<Called, Unreadable> {
    let mut turn = DuplexTurn::new();
    let mut cuts = Vec::new();
    for u in field::<Vec<Value>>(spec, "updates")? {
        cuts.push(turn.observe(
            &field::<String>(&u, "decision")?,
            &optional::<String>(&u, "candidate")?.unwrap_or_default(),
            optional::<bool>(&u, "is_final")?.unwrap_or(false),
        ));
    }
    Ok(Ok(json!({"cuts":cuts})))
}

pub(crate) fn played_prefix(spec: &Value) -> Result<Called, Unreadable> {
    let mut playback = DuplexPlayback::new(field::<String>(spec, "text")?);
    let mut accepted = Vec::new();
    for m in field::<Vec<Value>>(spec, "marks")? {
        accepted.push(playback.mark(&field::<String>(&m, "prefix")?, field(&m, "end_ms")?));
    }
    let heard: Vec<_> = field::<Vec<u64>>(spec, "played_ms")?
        .into_iter()
        .map(|ms| playback.heard(ms))
        .collect();
    Ok(Ok(json!({"accepted":accepted,"heard":heard})))
}
