//! Read the language reported by a recognizer independently of the requested language (RFC §12.2).
use super::calls::{Called, Unreadable, field, optional};
use futures_util::{StreamExt, TryStreamExt, stream};
use roomkit::voice::{AudioChunk, SttAudio, SttProvider, TranscriptionResult, VoiceFuture};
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
    while let Some(result) = output.try_next().await.map_err(|e| e.to_string())? {
        if result.is_final {
            languages.push(result.language);
        }
    }
    Ok(Ok(json!({"languages": languages})))
}
