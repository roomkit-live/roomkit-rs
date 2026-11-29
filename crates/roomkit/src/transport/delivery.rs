//! A transport channel's delivery through its provider: Python's
//! `TransportChannel.deliver`.

use roomkit_core::model::{
    ChannelBinding, ChannelId, ChannelOutput, ChannelType, Metadata, ProviderResult, RoomEvent,
};
use roomkit_core::rules::addresses::written_recipient;
use serde_json::Value;

use super::TransportProvider;
use crate::RoomKitError;
use crate::channel::ChannelError;
use crate::telemetry::{
    Attr, OpenSpan, RecordMetricOptions, SpanKind, StartSpanOptions, current_kit_telemetry,
};

/// What a delivery reads of its channel.
pub(super) struct Delivering {
    pub(super) channel_id: ChannelId,
    pub(super) channel_type: ChannelType,
    pub(super) recipient_key: Option<String>,
    pub(super) requires_recipient: bool,
    pub(super) defaults: Metadata,
}

impl Delivering {
    /// Hands `event` to `provider`, to the recipient `binding` holds under
    /// the channel's recipient key, with the channel's defaults as the
    /// send's keywords: a default that is `null` read from the binding's
    /// metadata under its name, any other as it is.
    ///
    /// # Errors
    ///
    /// Python's `NoRecipientError` for a binding with no recipient where
    /// the channel needs one, refused before the provider is called;
    /// Python's `ProviderDeliveryError` for a result that is no success;
    /// and what the provider raised.
    pub(super) async fn delivered(
        self,
        provider: TransportProvider,
        event: RoomEvent,
        binding: ChannelBinding,
    ) -> Result<ChannelOutput, ChannelError> {
        let key = self.recipient_key.as_deref();
        let recipient = key.and_then(|key| written_recipient(&binding.metadata, key));
        if recipient.is_none() && self.requires_recipient {
            let refused = RoomKitError::no_recipient(self.channel_id.as_str(), key.unwrap_or(""));
            return Err(Box::new(refused));
        }
        let to = recipient.unwrap_or_default();
        let keywords: Metadata = self
            .defaults
            .iter()
            .map(|(name, value)| {
                let value = match value {
                    Value::Null => binding.metadata.get(name).cloned().unwrap_or(Value::Null),
                    given @ (Value::Bool(_)
                    | Value::Number(_)
                    | Value::String(_)
                    | Value::Array(_)
                    | Value::Object(_)) => given.clone(),
                };
                (name.clone(), value)
            })
            .collect();
        let name = provider.name();
        let span = self.span(&event, &to, &name);
        // The kit's durations are on tokio's clock, which a paused test moves.
        let started = tokio::time::Instant::now();
        let sent = provider.send(&event, &to, &keywords).await;
        let result = match sent {
            Ok(result) => result,
            Err(error) => {
                if let Some(span) = span {
                    span.fail_error(class_of(&error), error.to_string(), Metadata::new());
                }
                return Err(error);
            }
        };
        let milliseconds = started.elapsed().as_secs_f64() * 1000.0;
        ended(span, &result, &name, milliseconds);
        if !result.success {
            return Err(Box::new(RoomKitError::ProviderDelivery { result }));
        }
        Ok(ChannelOutput {
            provider_result: Some(result),
            ..ChannelOutput::empty()
        })
    }

    /// The span of the send, Python's `framework.delivery`, under the kit
    /// whose call this is: its channel type, its provider, and its
    /// recipient where the kit records what can hold personal data.
    fn span(&self, event: &RoomEvent, to: &str, provider: &str) -> Option<OpenSpan> {
        let telemetry = current_kit_telemetry()?;
        let channel_type = serde_json::to_value(&self.channel_type).unwrap_or_default();
        let mut attributes = Metadata::new();
        attributes.insert(Attr::DELIVERY_CHANNEL_TYPE.to_owned(), channel_type);
        if telemetry.sensitive {
            attributes.insert(Attr::DELIVERY_RECIPIENT.to_owned(), Value::from(to));
        }
        attributes.insert(Attr::PROVIDER.to_owned(), Value::from(provider));
        let options = StartSpanOptions {
            room_id: Some(event.room_id.to_string()),
            channel_id: Some(self.channel_id.to_string()),
            attributes,
            ..StartSpanOptions::default()
        };
        Some(OpenSpan::start(
            &telemetry,
            SpanKind::Delivery,
            "framework.delivery",
            options,
        ))
    }
}

/// The name of `error`'s Python class, as the span of a raised send names
/// it (Python's `type(exc).__name__`): a kit error's class, the one a
/// [`ClassedError`](crate::ClassedError) names, else `ChannelError`, as the
/// kit reads an error of no class.
fn class_of(error: &ChannelError) -> String {
    if let Some(kit) = error.downcast_ref::<RoomKitError>() {
        return kit.class_name();
    }
    error.downcast_ref::<crate::ClassedError>().map_or_else(
        || "ChannelError".to_owned(),
        |classed| classed.class().to_owned(),
    )
}

/// Ends the send's span with what its result says, and records how long it
/// took (`roomkit.delivery.duration_ms`), as Python's `deliver` does.
fn ended(span: Option<OpenSpan>, result: &ProviderResult, provider: &str, milliseconds: f64) {
    let Some(telemetry) = current_kit_telemetry() else {
        return;
    };
    let mut attributes = Metadata::new();
    attributes.insert(
        Attr::DELIVERY_SUCCESS.to_owned(),
        Value::from(result.success),
    );
    let error = result.error.as_deref().filter(|error| !error.is_empty());
    if let (Some(error), true) = (error, telemetry.sensitive) {
        attributes.insert(Attr::DELIVERY_ERROR.to_owned(), Value::from(error));
    }
    if let Some(id) = result
        .provider_message_id
        .as_deref()
        .filter(|id| !id.is_empty())
    {
        attributes.insert(Attr::DELIVERY_MESSAGE_ID.to_owned(), Value::from(id));
    }
    if let Some(span) = span {
        if result.success {
            span.end(attributes);
        } else {
            let said = error
                .filter(|_| telemetry.sensitive)
                .unwrap_or("send_failed");
            span.fail(said, attributes);
        }
    }
    let options = RecordMetricOptions {
        unit: "ms".to_owned(),
        attributes: Metadata::from_iter([(Attr::PROVIDER.to_owned(), Value::from(provider))]),
    };
    telemetry
        .provider
        .record_metric("roomkit.delivery.duration_ms", milliseconds, options);
}
