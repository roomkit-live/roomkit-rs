//! The RCS provider interface (RFC Appendix A.7): Python's
//! `roomkit.providers.rcs`, its `RCSProvider`, its `RCSDeliveryResult` and
//! its public mock.
//!
//! A provider sends a room's event to a phone number over RCS, falling back
//! to SMS where the number cannot take RCS unless the send says not to, and
//! answers with an [`RcsDeliveryResult`], which says the channel that
//! carried the message. It may say whether a number takes RCS
//! ([`check_capability`](RcsProvider::check_capability)), read its vendor's
//! webhook into an [`InboundMessage`] and check the webhook's signature.
//! The RCS channel ([`rcs_channel`](crate::rcs_channel)) hands it each
//! event it delivers, with its fallback setting, through a
//! [`TransportProvider`](crate::TransportProvider). The vendors' providers
//! live outside the core, in `roomkit-providers`.

use std::future::{Future, ready};
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use super::not_implemented;
use crate::channel::ChannelError;
use crate::model::{InboundMessage, Metadata, ProviderResult, RoomEvent};

/// The name [`MockRcsProvider`] goes by: Python's, the name of its class,
/// which spells the acronym in capitals where Rust's type does not.
const MOCK_NAME: &str = "MockRCSProvider";

/// The sender [`MockRcsProvider`] sends as by default: Python's
/// `MockRCSProvider(sender_id="mock_rcs_agent")`.
const MOCK_SENDER_ID: &str = "mock_rcs_agent";

/// The channel that carried a message RCS was asked for.
const RCS: &str = "rcs";

/// What an RCS send answers: Python's `RCSDeliveryResult`, a
/// `ProviderResult` that also says the channel that carried the message and
/// whether it fell back to SMS. Rust has no subclass of a structure: the
/// result's [`ProviderResult`] part is its
/// [`From`](#impl-From<RcsDeliveryResult>-for-ProviderResult) conversion.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RcsDeliveryResult {
    /// Whether the provider accepted the message.
    pub success: bool,
    /// The provider's message id.
    #[serde(default)]
    pub provider_message_id: Option<String>,
    /// The provider's error, when it refused.
    #[serde(default)]
    pub error: Option<String>,
    /// Provider-specific data.
    #[serde(default)]
    pub metadata: Metadata,
    /// The channel that carried the message: `rcs`, or `sms` when it fell
    /// back.
    #[serde(default = "rcs")]
    pub channel_used: String,
    /// Whether the message fell back to SMS.
    #[serde(default)]
    pub fallback: bool,
}

/// The default of [`RcsDeliveryResult::channel_used`].
fn rcs() -> String {
    RCS.to_owned()
}

impl RcsDeliveryResult {
    /// A result that says whether the provider accepted the message, carried
    /// over RCS with no fallback, as Python's defaults say.
    #[must_use]
    pub fn new(success: bool) -> Self {
        Self {
            success,
            provider_message_id: None,
            error: None,
            metadata: Metadata::new(),
            channel_used: rcs(),
            fallback: false,
        }
    }
}

impl From<RcsDeliveryResult> for ProviderResult {
    /// The result's `ProviderResult` part: what Python's `RCSDeliveryResult`
    /// is as a `ProviderResult`, without `channel_used` and `fallback`.
    fn from(result: RcsDeliveryResult) -> Self {
        Self {
            provider_message_id: result.provider_message_id,
            error: result.error,
            metadata: result.metadata,
            ..Self::new(result.success)
        }
    }
}

/// The keywords of [`RcsProvider::send`]: Python's `fallback=True`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SendOptions {
    /// Whether the message may fall back to SMS where the number cannot
    /// take RCS: on by default.
    pub fallback: bool,
}

impl Default for SendOptions {
    fn default() -> Self {
        Self { fallback: true }
    }
}

/// The keywords of [`RcsProvider::verify_signature`]: Python's
/// `timestamp=None`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VerifySignatureOptions {
    /// The request's timestamp header, for a vendor that signs one.
    pub timestamp: Option<String>,
}

/// An RCS provider (RFC Appendix A.7): Python's `RCSProvider`. Its
/// [`send`](Self::send) delivers an event; its
/// [`check_capability`](Self::check_capability) says whether a number takes
/// RCS, its [`parse_webhook`](Self::parse_webhook) reads a vendor's payload
/// of a message received and its
/// [`verify_signature`](Self::verify_signature) checks that its vendor
/// signed a webhook, which a provider that does none of them leaves
/// refused.
pub trait RcsProvider: Send + Sync + 'static {
    /// The provider's name, the name of its type by default: Python's
    /// `name`, the name of its class.
    fn name(&self) -> &str {
        crate::kit::short_type_name::<Self>()
    }

    /// The sender or agent the provider sends as: Python's `sender_id`.
    fn sender_id(&self) -> &str;

    /// Whether the provider can fall back to SMS: `true` by default, as
    /// Python's `supports_fallback`.
    fn supports_fallback(&self) -> bool {
        true
    }

    /// Sends `event` to `to`, allowed to fall back to SMS as `options` say:
    /// what the vendor answered, a refusal among them, as an
    /// [`RcsDeliveryResult`].
    ///
    /// # Errors
    ///
    /// What the provider raised in place of a result, as Python's `send`
    /// may raise.
    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        options: SendOptions,
    ) -> impl Future<Output = Result<RcsDeliveryResult, ChannelError>> + Send + 'a;

    /// Whether `phone_number` takes RCS: Python's
    /// `check_capability(phone_number)`.
    ///
    /// # Errors
    ///
    /// By default the provider checks no number, as Python's base class
    /// raises `NotImplementedError` in the same words.
    fn check_capability(
        &self,
        phone_number: &str,
    ) -> impl Future<Output = Result<bool, ChannelError>> + Send {
        let _ = phone_number;
        ready(Err(not_implemented(format!(
            "{} does not support RCS capability checking",
            self.name()
        ))))
    }

    /// The message a vendor's webhook payload says: Python's
    /// `parse_webhook(payload)`.
    ///
    /// # Errors
    ///
    /// By default the provider reads no webhook, as Python's base class
    /// raises `NotImplementedError`.
    fn parse_webhook(
        &self,
        payload: Metadata,
    ) -> impl Future<Output = Result<InboundMessage, ChannelError>> + Send {
        drop(payload);
        ready(Err(not_implemented(format!(
            "{} reads no webhook",
            self.name()
        ))))
    }

    /// Whether the vendor signed `payload`, a webhook's raw body, as
    /// `signature` and the timestamp `options` name (the request's
    /// headers) say: Python's `verify_signature(payload, signature,
    /// timestamp=None)`.
    ///
    /// # Errors
    ///
    /// By default the provider checks no signature, as Python's base class
    /// raises `NotImplementedError` in the same words.
    fn verify_signature(
        &self,
        payload: &[u8],
        signature: &str,
        options: VerifySignatureOptions,
    ) -> Result<bool, ChannelError> {
        let _ = (payload, signature);
        drop(options);
        Err(not_implemented(format!(
            "{} does not support webhook signature verification",
            self.name()
        )))
    }

    /// Releases what the provider holds: nothing by default.
    fn close(&self) -> impl Future<Output = ()> + Send {
        ready(())
    }
}

/// A send a [`MockRcsProvider`] recorded: Python's `calls` entries,
/// `{"event", "to", "fallback"}`.
#[derive(Clone, Debug, PartialEq)]
pub struct RcsCall {
    /// The event sent.
    pub event: RoomEvent,
    /// The recipient.
    pub to: String,
    /// Whether the send allowed the fallback to SMS.
    pub fallback: bool,
}

/// What [`MockRcsProvider::new`] takes: Python's
/// `MockRCSProvider(sender_id="mock_rcs_agent", *, simulate_fallback=False,
/// simulate_failure=False)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MockRcsProviderOptions {
    /// The sender the mock sends as.
    pub sender_id: String,
    /// Whether a send that allows the fallback falls back to SMS, and
    /// [`check_capability`](RcsProvider::check_capability) says no number
    /// takes RCS.
    pub simulate_fallback: bool,
    /// Whether every send is refused.
    pub simulate_failure: bool,
}

impl Default for MockRcsProviderOptions {
    fn default() -> Self {
        Self {
            sender_id: MOCK_SENDER_ID.to_owned(),
            simulate_fallback: false,
            simulate_failure: false,
        }
    }
}

/// The public mock of the interface: Python's `MockRCSProvider`, whose name
/// it goes by. It records each send ([`calls`](Self::calls)) and accepts it
/// under the id `mock_rcs_<n>`, the n-th send, carried over RCS; with
/// `simulate_fallback`, a send that allows the fallback is carried over SMS
/// under `mock_sms_<n>`; with `simulate_failure`, every send is refused
/// (`simulated_failure`). Its clones share what it recorded, so that a test
/// keeps one while a channel holds the other.
#[derive(Clone, Debug)]
pub struct MockRcsProvider {
    options: Arc<MockRcsProviderOptions>,
    calls: Arc<Mutex<Vec<RcsCall>>>,
}

impl Default for MockRcsProvider {
    fn default() -> Self {
        Self::new(MockRcsProviderOptions::default())
    }
}

impl MockRcsProvider {
    /// A mock that recorded nothing yet.
    #[must_use]
    pub fn new(options: MockRcsProviderOptions) -> Self {
        Self {
            options: Arc::new(options),
            calls: Arc::default(),
        }
    }

    /// Every send recorded, in order: Python's `calls`.
    #[must_use]
    pub fn calls(&self) -> Vec<RcsCall> {
        self.calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// The result of the `sent`-th send, which allowed the fallback or not.
    fn answer(&self, sent: usize, fallback: bool) -> RcsDeliveryResult {
        if self.options.simulate_failure {
            return RcsDeliveryResult {
                error: Some("simulated_failure".to_owned()),
                ..RcsDeliveryResult::new(false)
            };
        }
        if self.options.simulate_fallback && fallback {
            return RcsDeliveryResult {
                provider_message_id: Some(format!("mock_sms_{sent}")),
                channel_used: "sms".to_owned(),
                fallback: true,
                ..RcsDeliveryResult::new(true)
            };
        }
        RcsDeliveryResult {
            provider_message_id: Some(format!("mock_rcs_{sent}")),
            ..RcsDeliveryResult::new(true)
        }
    }
}

impl RcsProvider for MockRcsProvider {
    fn name(&self) -> &str {
        MOCK_NAME
    }

    fn sender_id(&self) -> &str {
        &self.options.sender_id
    }

    fn send<'a>(
        &'a self,
        event: &'a RoomEvent,
        to: &'a str,
        options: SendOptions,
    ) -> impl Future<Output = Result<RcsDeliveryResult, ChannelError>> + Send + 'a {
        let call = RcsCall {
            event: event.clone(),
            to: to.to_owned(),
            fallback: options.fallback,
        };
        let mut calls = self
            .calls
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        calls.push(call);
        let sent = calls.len();
        drop(calls);
        ready(Ok(self.answer(sent, options.fallback)))
    }

    fn check_capability(
        &self,
        phone_number: &str,
    ) -> impl Future<Output = Result<bool, ChannelError>> + Send {
        let _ = phone_number;
        ready(Ok(!self.options.simulate_fallback))
    }
}

#[cfg(test)]
mod tests {
    use crate::model::{ChannelId, ChannelType, EventSource, RoomId, TextContent};

    use super::*;

    fn event() -> RoomEvent {
        let channel = ChannelId::new("ws").unwrap();
        let source = EventSource::new(channel, ChannelType::WEBSOCKET);
        let room = RoomId::new("room-1").unwrap();
        RoomEvent::new(room, source, TextContent::new("Hello RCS!"))
    }

    fn mock(simulate_fallback: bool, simulate_failure: bool) -> MockRcsProvider {
        MockRcsProvider::new(MockRcsProviderOptions {
            simulate_fallback,
            simulate_failure,
            ..MockRcsProviderOptions::default()
        })
    }

    /// The result of one send of `mock`, allowed to fall back or not.
    async fn sent(mock: &MockRcsProvider, fallback: bool) -> RcsDeliveryResult {
        let options = SendOptions { fallback };
        mock.send(&event(), "+15145559999", options).await.unwrap()
    }

    // Python: tests/test_providers/test_rcs.py::TestMockRCSProvider::test_send_rcs_success
    #[tokio::test]
    async fn send_rcs_success() {
        let mock = MockRcsProvider::default();
        let result = sent(&mock, true).await;
        assert!(result.success);
        assert_eq!(result.channel_used, "rcs");
        assert!(!result.fallback);
        assert_eq!(result.provider_message_id.as_deref(), Some("mock_rcs_1"));
        assert_eq!(mock.name(), "MockRCSProvider");
        assert_eq!(mock.sender_id(), "mock_rcs_agent");
        assert!(mock.supports_fallback());
    }

    // Python: test_send_rcs_with_fallback and test_send_rcs_no_fallback_when_disabled
    #[tokio::test]
    async fn a_send_falls_back_only_where_it_allows_it() {
        let mock = mock(true, false);
        let fell_back = sent(&mock, true).await;
        assert_eq!(
            (fell_back.channel_used.as_str(), fell_back.fallback),
            ("sms", true)
        );
        assert_eq!(fell_back.provider_message_id.as_deref(), Some("mock_sms_1"));
        let kept = sent(&mock, false).await;
        assert_eq!((kept.channel_used.as_str(), kept.fallback), ("rcs", false));
        assert_eq!(kept.provider_message_id.as_deref(), Some("mock_rcs_2"));
        let calls = mock.calls();
        assert_eq!(
            calls.iter().map(|call| call.fallback).collect::<Vec<_>>(),
            [true, false]
        );
        assert_eq!(calls[0].to, "+15145559999");
    }

    // Python: test_send_rcs_failure
    #[tokio::test]
    async fn send_rcs_failure() {
        let result = sent(&mock(true, true), true).await;
        assert!(!result.success);
        assert_eq!(result.error.as_deref(), Some("simulated_failure"));
        assert_eq!(
            (result.channel_used.as_str(), result.fallback),
            ("rcs", false)
        );
        assert_eq!(result.provider_message_id, None);
    }

    // Python: test_check_capability and test_sender_id
    #[tokio::test]
    async fn check_capability_and_sender_id() {
        let takes = MockRcsProvider::default();
        assert!(takes.check_capability("+15145559999").await.unwrap());
        assert!(!mock(true, false).check_capability("+1").await.unwrap());
        let named = MockRcsProvider::new(MockRcsProviderOptions {
            sender_id: "my_brand_agent".to_owned(),
            ..MockRcsProviderOptions::default()
        });
        assert_eq!(named.sender_id(), "my_brand_agent");
    }

    /// A provider that overrides nothing it may leave.
    struct Bare;

    impl RcsProvider for Bare {
        fn sender_id(&self) -> &'static str {
            "agent"
        }

        fn send<'a>(
            &'a self,
            _event: &'a RoomEvent,
            _to: &'a str,
            _options: SendOptions,
        ) -> impl Future<Output = Result<RcsDeliveryResult, ChannelError>> + Send + 'a {
            ready(Ok(RcsDeliveryResult::new(true)))
        }
    }

    // Python: src/roomkit/providers/rcs/base.py RCSProvider's defaults.
    #[tokio::test]
    async fn a_provider_refuses_what_it_does_not_override_in_python_s_words() {
        let refused = Bare.check_capability("+1").await.unwrap_err();
        assert_eq!(
            refused.to_string(),
            "Bare does not support RCS capability checking"
        );
        let class = refused.downcast_ref::<crate::ClassedError>().unwrap();
        assert_eq!(class.class(), "NotImplementedError");
        let options = VerifySignatureOptions::default();
        let unsigned = Bare.verify_signature(b"{}", "sig", options).unwrap_err();
        assert_eq!(
            unsigned.to_string(),
            "Bare does not support webhook signature verification"
        );
        assert!(Bare.parse_webhook(Metadata::new()).await.is_err());
    }

    // Python: RCSDeliveryResult(ProviderResult) and its defaults, read as a
    // ProviderResult and in its serialized form.
    #[test]
    fn a_delivery_result_is_a_provider_result_with_its_channel() {
        let result = RcsDeliveryResult {
            provider_message_id: Some("id".to_owned()),
            ..RcsDeliveryResult::new(true)
        };
        let part = ProviderResult::from(result.clone());
        assert!(part.success);
        assert_eq!(part.provider_message_id.as_deref(), Some("id"));
        let written = serde_json::to_value(&result).unwrap();
        assert_eq!(
            written,
            serde_json::json!({
                "success": true, "provider_message_id": "id", "error": null,
                "metadata": {}, "channel_used": "rcs", "fallback": false
            })
        );
        let read: RcsDeliveryResult =
            serde_json::from_value(serde_json::json!({"success": false})).unwrap();
        assert_eq!(read, RcsDeliveryResult::new(false));
    }
}
