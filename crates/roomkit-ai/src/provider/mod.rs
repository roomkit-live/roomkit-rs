//! The provider a model is reached through (RFC §6.7): Python's
//! `roomkit.providers.ai.AIProvider`, what one generation is asked and what
//! it answers.

mod call_rules;
mod catalog;
mod chat_dialect;
mod chat_messages;
mod context;
mod date;
mod dynamic;
mod error;
mod finish_reason;
mod first_token;
mod image_parts;
mod json_schema;
mod model_tags;
mod response;
mod response_schema;
mod round_parts;
mod thinking_blocks;
mod tool_declaration;

use std::future::Future;
use std::pin::Pin;

use futures_core::Stream;

pub use self::call_rules::{
    CallCutOptions, CallGarbledOptions, CallPartialOptions, call_cut, call_garbled, call_partial,
    unreadable_arguments,
};
pub(crate) use self::catalog::BILLED_USAGE_COUNTERS;
pub use self::catalog::{ModelInfo, ModelPricing, listing};
pub use self::chat_dialect::{ChatDialect, ChatDialectOptions, OPENAI_CHAT};
pub use self::chat_messages::chat_messages;
pub use self::context::{
    AiContentPart, AiContext, AiImagePart, AiMessage, AiMessageContent, AiRole, AiTextPart,
    AiThinkingPart, AiToolCallPart, AiToolResultPart,
};
pub(crate) use self::context::{ai_messages, ai_messages_with};
pub use self::date::Date;
pub use self::dynamic::DynAiProvider;
pub use self::error::{ProviderError, ProviderErrorOptions, is_context_overflow_message};
pub use self::finish_reason::FinishReason;
#[doc(hidden)]
pub use self::first_token::FirstToken;
pub use self::image_parts::{image_part_base64, image_part_payload, image_part_uri};
pub use self::json_schema::{SchemaMismatchOptions, check_portable_schema, schema_mismatch};
pub use self::model_tags::{
    SPEECH_CAPABILITY, TRANSCRIPTION_CAPABILITY, speech_tags, with_speech_tags,
};
pub use self::response::{
    AiResponse, AiToolCall, CallIds, ServedCall, StreamDone, StreamEvent, StreamTextDelta,
    StreamThinkingDelta, StreamToolCall, StreamToolCallDelta, StreamUsage, is_truncation,
    read_tool_calls, stream_call_of, thinking_parts_of, tool_arguments, tool_call_of,
};
pub(crate) use self::response::{is_malformed_call, response_events};
pub use self::response_schema::{
    ResponseSchemaError, ResponseSchemaErrorOptions, ResponseSchemaFailure,
};
#[doc(hidden)]
pub use self::response_schema::{check_schema_answer, checked_stream, schema_for_generate};
pub use self::round_parts::{RoundTranscript, round_parts};
pub use self::thinking_blocks::ThinkingBlocks;
pub use self::tool_declaration::{
    chat_tool_declarations, declared_parameters, some_vendor_accepts_tool_name,
};
use crate::stream::{Yielder, items, next};

/// The metadata key for a credential lent to one generation.
pub const API_KEY_METADATA_KEY: &str = "api_key";

/// The events of one generation, as a structured stream reads them: text
/// as it comes, the calls, then the end.
pub type ProviderStream<'a> =
    Pin<Box<dyn Stream<Item = Result<StreamEvent, ProviderError>> + Send + 'a>>;

/// The text of one generation, as it comes.
pub type TextStream<'a> = Pin<Box<dyn Stream<Item = Result<String, ProviderError>> + Send + 'a>>;

/// A model provider (RFC §6.7): Python's `AIProvider`. `model_name` and
/// `generate` are required; everything else is provided as Python
/// provides it.
///
/// The agent's tool loop is the same for every provider (RFC §6.4 "One
/// loop, streamed or not", Appendix A.9): it reads
/// [`generate_structured_stream`](Self::generate_structured_stream), which
/// wraps [`generate`](Self::generate) for a provider that does not stream.
pub trait AiProvider: Send + Sync + 'static {
    /// The provider's name, which the agent's channel declares: Python's
    /// `name`, the provider's class name by default.
    fn name(&self) -> &str {
        short_type_name::<Self>()
    }

    /// The model the provider reaches, as configured: Python's
    /// `model_name`.
    fn model_name(&self) -> &str;

    /// Whether the configured model takes images (RFC §6.4).
    fn supports_vision(&self) -> bool {
        false
    }

    /// The provider's curated catalogue: what it knows of its models
    /// before any request, without a key (Python's classmethod
    /// `available_models()`). Not what the provider offers today, which
    /// only its endpoint can say; a model absent from it is ordinary. None
    /// by default.
    fn available_models() -> Vec<ModelInfo> {
        Vec::new()
    }

    /// The models the provider's API reports live: the discovery surface,
    /// the only answer that reflects the caller's own account, unlike
    /// [`available_models`](Self::available_models), which it falls back to
    /// for a provider whose API has no models endpoint (Python's
    /// `list_models()`).
    fn list_models(&self) -> impl Future<Output = Result<Vec<ModelInfo>, ProviderError>> + Send {
        std::future::ready(Ok(Self::available_models()))
    }

    /// The catalogue's entry for the configured model (Python's
    /// `catalog_entry()`), `None` for a model the catalogue does not carry,
    /// a custom or local one behind a base URL, or one newer than the
    /// catalogue.
    fn catalog_entry(&self) -> Option<ModelInfo> {
        let model = self.model_name();
        Self::available_models()
            .into_iter()
            .find(|entry| entry.id == model)
    }

    /// The configured model's input context window, in tokens, from the
    /// catalogue (Python's `context_window`): `None` for a model it does
    /// not carry, which a caller degrades on rather than assume one.
    fn context_window(&self) -> Option<u64> {
        self.catalog_entry().and_then(|entry| entry.context_window)
    }

    /// Whether [`generate_stream`](Self::generate_stream) streams.
    fn supports_streaming(&self) -> bool {
        false
    }

    /// Whether [`generate_structured_stream`](Self::generate_structured_stream)
    /// streams, rather than wrap a whole response.
    fn supports_structured_streaming(&self) -> bool {
        false
    }

    /// Whether [`generate`](Self::generate) and the streams honour
    /// [`AiContext::response_schema`] (RFC §6.7): Python's
    /// `supports_response_schema`, false by default. A provider default,
    /// not a fact about every model it reaches. The contract is the
    /// implementation's to keep: refuse a schema it cannot carry before
    /// sending anything, and never return an answer that does not satisfy
    /// it.
    fn supports_response_schema(&self) -> bool {
        false
    }

    /// Whether a response schema may ride a turn that also carries tools
    /// (RFC §6.7): the model then calls tools or answers in the schema,
    /// only the final answer checked. Python's
    /// `supports_response_schema_with_tools`, false by default, as wherever
    /// the constraint is a decoding grammar, which keeps the model from
    /// calling a tool.
    fn supports_response_schema_with_tools(&self) -> bool {
        false
    }

    /// Whether the provider holds deferred tool definitions and accepts
    /// references that make them callable. False for gateways by default.
    fn supports_deferred_tools(&self) -> bool {
        false
    }

    /// The most tools the configured model's vendor accepts in one request
    /// (RFC §6.7), Python's `max_tools`: a vendor refuses a request that
    /// declares more, whatever it asks. Past it an AI channel runs the turn
    /// under Tool Search whatever its `tool_search` says, and never makes a
    /// request that would declare more: the generation fails before it
    /// (RFC §6.4). `None` by default: no maximum known, none enforced. A
    /// provider whose maximum differs per model reads its catalogue here, as
    /// [`context_window`](Self::context_window) does.
    fn max_tools(&self) -> Option<usize> {
        None
    }

    /// One whole generation answering `context`.
    fn generate<'a>(
        &'a self,
        context: &'a AiContext,
    ) -> impl Future<Output = Result<AiResponse, ProviderError>> + Send + 'a;

    /// The text of one generation answering `context`, as it comes. A
    /// provider that does not stream fails it, as Python's raises
    /// `NotImplementedError`.
    fn generate_stream<'a>(&'a self, _context: &'a AiContext) -> TextStream<'a> {
        let failure = format!("{} does not support streaming generation", self.name());
        Box::pin(items(
            move |out: Yielder<Result<String, ProviderError>>| async move {
                out.give(Err(ProviderError::from(failure))).await;
            },
        ))
    }

    /// The events of one generation answering `context`. By default, as
    /// Python's: a turn without tools streams through
    /// [`generate_stream`](Self::generate_stream) when the provider streams
    /// text, ending `stop`; any other wraps [`generate`](Self::generate),
    /// everything it returned kept.
    fn generate_structured_stream<'a>(&'a self, context: &'a AiContext) -> ProviderStream<'a> {
        if self.supports_streaming() && context.tools.is_empty() {
            let mut text = self.generate_stream(context);
            return Box::pin(items(
                move |out: Yielder<Result<StreamEvent, ProviderError>>| async move {
                    while let Some(delta) = next(&mut text).await {
                        match delta {
                            Ok(text) => {
                                let delta = StreamTextDelta { text };
                                out.give(Ok(StreamEvent::TextDelta(delta))).await;
                            }
                            Err(error) => return out.give(Err(error)).await,
                        }
                    }
                    // A text stream reports no usage and no stop reason.
                    let done = StreamDone {
                        finish_reason: Some(FinishReason::Stop),
                        ..StreamDone::default()
                    };
                    out.give(Ok(StreamEvent::Done(done))).await;
                },
            ));
        }
        let response = self.generate(context);
        Box::pin(items(
            move |out: Yielder<Result<StreamEvent, ProviderError>>| async move {
                match response.await {
                    Ok(response) => {
                        for event in response_events(response) {
                            out.give(Ok(event)).await;
                        }
                    }
                    Err(error) => out.give(Err(error)).await,
                }
            },
        ))
    }

    /// Releases what the provider holds: Python's `close()`, which the AI
    /// channel's close calls. Nothing by default.
    fn close(&self) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// The name of the type `T`, without its path nor its parameters.
pub(crate) fn short_type_name<T: ?Sized>() -> &'static str {
    let full = std::any::type_name::<T>();
    let base = full.split('<').next().unwrap_or(full);
    base.rsplit("::").next().unwrap_or(base)
}
