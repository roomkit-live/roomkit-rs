//! The implementation's own channels of the platform types over its public
//! mock providers (roomkit-specs `conformance/README.md`, Setup,
//! `platform`; feature `transport_provider`), what a registered channel
//! declares (Calls, `channel.read`), and what each mock was handed
//! (Expectations, `provider_sends`). Python's `_script` platform channels.

use std::collections::BTreeMap;

use roomkit::Channel;
use roomkit::model::ChannelId;
use roomkit::providers::buzz::MockBuzzProvider;
use roomkit::providers::discord::MockDiscordProvider;
use roomkit::providers::email::MockEmailProvider;
use roomkit::providers::http::MockHttpProvider;
use roomkit::providers::imessage::MockIMessageProvider;
use roomkit::providers::messenger::MockMessengerProvider;
use roomkit::providers::rcs::MockRcsProvider;
use roomkit::providers::sms::MockSmsProvider;
use roomkit::providers::teams::MockTeamsProvider;
use roomkit::providers::telegram::MockTelegramProvider;
use roomkit::providers::whatsapp::MockWhatsAppProvider;
use roomkit::{
    BuzzChannelOptions, DiscordChannelOptions, EmailChannelOptions, HttpChannelOptions,
    ImessageChannelOptions, MessengerChannelOptions, RcsChannelOptions, SmsChannelOptions,
    TeamsChannelOptions, TelegramChannelOptions, TransportChannel, TransportProvider, buzz_channel,
    discord_channel, email_channel, http_channel, imessage_channel, messenger_channel, rcs_channel,
    sms_channel, teams_channel, telegram_channel,
};
use roomkit::{
    WhatsappChannelOptions, WhatsappPersonalChannelOptions, whatsapp_channel,
    whatsapp_personal_channel,
};
use serde_json::{Value, json};

use crate::calls::{Called, Unreadable, field};
use crate::run::{Run, lock};

/// What an option of a factory takes, as a shape problem names it.
#[derive(Clone, Copy)]
enum Kind {
    Text,
    Boolean,
}

impl Kind {
    fn takes(self, value: &Value) -> bool {
        match self {
            Self::Text => value.is_string(),
            Self::Boolean => value.is_boolean(),
        }
    }

    const fn named(self) -> &'static str {
        match self {
            Self::Text => "a string",
            Self::Boolean => "a boolean",
        }
    }
}

/// The platform types (Appendix A) and the options each factory takes,
/// with what each takes; `cli`, a terminal, takes no `platform` option
/// either.
const TYPES: &[(&str, &[(&str, Kind)])] = &[
    ("sms", &[("from_number", Kind::Text)]),
    ("email", &[("from_address", Kind::Text)]),
    ("whatsapp", &[]),
    ("whatsapp_personal", &[]),
    ("imessage", &[]),
    ("messenger", &[]),
    ("teams", &[]),
    ("rcs", &[("fallback", Kind::Boolean)]),
    ("telegram", &[]),
    ("webhook", &[]),
    ("discord", &[]),
    ("buzz", &[]),
    ("cli", &[]),
];

/// What the runner cannot read of a `platform` channel, as Python's
/// `platform_problems`: a type with no factory, an option its type's
/// factory does not take or of another kind than it takes, another member.
pub(crate) fn problems(channel: &Value, path: &str, found: &mut Vec<String>) {
    let Some(members) = channel.as_object() else {
        return;
    };
    for name in members.keys() {
        if !matches!(name.as_str(), "id" | "type" | "platform") {
            found.push(format!("{path}: {name}"));
        }
    }
    let kind = channel["type"].as_str().unwrap_or_default();
    let taken = TYPES.iter().find(|(name, _)| *name == kind);
    if taken.is_none() {
        found.push(format!("{path}.type: no platform type {kind:?}"));
    }
    let Some(options) = channel["platform"].as_object() else {
        return found.push(format!("{path}.platform: expected an object"));
    };
    let taken = taken.map_or(&[][..], |(_, options)| *options);
    for (name, value) in options {
        match taken.iter().find(|(option, _)| option == name) {
            None => found.push(format!("{path}.platform: {name}")),
            Some((_, kind)) if !kind.takes(value) => {
                found.push(format!("{path}.platform.{name}: expected {}", kind.named()));
            }
            Some(_) => {}
        }
    }
}

pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    (call == "channel.read").then_some(&["channel_id"])
}

/// A terminal has no external transport provider.
pub(crate) fn terminal(channel_id: ChannelId) -> Result<roomkit::CliChannel, Unreadable> {
    roomkit::CliChannel::new(roomkit::CliChannelOptions {
        channel_id,
        ..Default::default()
    })
    .map_err(|error| error.to_string())
}

/// The implementation's own channel `spec` declares, of its type, over the
/// public mock of its type's provider interface, which `run` keeps for
/// `provider_sends`.
pub(crate) fn built(
    run: &Run,
    spec: &Value,
    channel_id: ChannelId,
) -> Result<TransportChannel, Unreadable> {
    let options = &spec["platform"];
    let text = |name: &str| options[name].as_str().map(str::to_owned);
    match spec["type"].as_str() {
        Some("email") => {
            let mock = MockEmailProvider::new();
            kept(run, &channel_id, Mocked::Email(mock.clone()));
            let options = EmailChannelOptions {
                provider: Some(TransportProvider::email(mock)),
                from_address: text("from_address"),
            };
            Ok(email_channel(channel_id, options))
        }
        Some("sms") => {
            let mock = MockSmsProvider::new();
            kept(run, &channel_id, Mocked::Sms(mock.clone()));
            let options = SmsChannelOptions {
                provider: Some(TransportProvider::sms(mock)),
                from_number: text("from_number"),
                default_country_code: None,
            };
            Ok(sms_channel(channel_id, options))
        }
        Some("rcs") => {
            let mock = MockRcsProvider::default();
            kept(run, &channel_id, Mocked::Rcs(mock.clone()));
            let options = RcsChannelOptions {
                provider: Some(TransportProvider::rcs(mock)),
                fallback: options["fallback"].as_bool().unwrap_or(true),
                default_country_code: None,
            };
            Ok(rcs_channel(channel_id, options))
        }
        Some("imessage") => {
            let mock = MockIMessageProvider::new();
            kept(run, &channel_id, Mocked::IMessage(mock.clone()));
            let options = ImessageChannelOptions {
                provider: Some(TransportProvider::imessage(mock)),
            };
            Ok(imessage_channel(channel_id, options))
        }
        Some("messenger") => {
            let mock = MockMessengerProvider::new();
            kept(run, &channel_id, Mocked::Messenger(mock.clone()));
            let options = MessengerChannelOptions {
                provider: Some(TransportProvider::messenger(mock)),
            };
            Ok(messenger_channel(channel_id, options))
        }
        Some(kind @ ("whatsapp" | "whatsapp_personal")) => Ok(whatsapp(run, channel_id, kind)),
        Some("telegram") => {
            let mock = MockTelegramProvider::new();
            kept(run, &channel_id, Mocked::Telegram(mock.clone()));
            let options = TelegramChannelOptions {
                provider: Some(TransportProvider::telegram(mock)),
            };
            Ok(telegram_channel(channel_id, options))
        }
        Some("teams") => {
            let mock = MockTeamsProvider::new();
            kept(run, &channel_id, Mocked::Teams(mock.clone()));
            let options = TeamsChannelOptions {
                provider: Some(TransportProvider::teams(mock)),
            };
            Ok(teams_channel(channel_id, options))
        }
        Some("webhook") => {
            let mock = MockHttpProvider::new();
            kept(run, &channel_id, Mocked::Http(mock.clone()));
            let options = HttpChannelOptions {
                provider: Some(TransportProvider::http(mock)),
            };
            Ok(http_channel(channel_id, options))
        }
        Some("discord") => {
            let mock = MockDiscordProvider::new();
            kept(run, &channel_id, Mocked::Discord(mock.clone()));
            let options = DiscordChannelOptions {
                provider: Some(TransportProvider::discord(mock)),
            };
            Ok(discord_channel(channel_id, options))
        }
        Some("buzz") => {
            let mock = MockBuzzProvider::new();
            kept(run, &channel_id, Mocked::Buzz(mock.clone()));
            let options = BuzzChannelOptions {
                provider: Some(TransportProvider::buzz(mock)),
            };
            Ok(buzz_channel(channel_id, options))
        }
        other => Err(format!("platform: unknown transport {other:?}")),
    }
}

fn whatsapp(run: &Run, channel_id: ChannelId, kind: &str) -> TransportChannel {
    let mock = MockWhatsAppProvider::new();
    kept(run, &channel_id, Mocked::WhatsApp(mock.clone()));
    let provider = Some(TransportProvider::whatsapp(mock));
    if kind == "whatsapp" {
        whatsapp_channel(
            channel_id,
            WhatsappChannelOptions {
                provider,
                ..WhatsappChannelOptions::default()
            },
        )
    } else {
        whatsapp_personal_channel(
            channel_id,
            WhatsappPersonalChannelOptions {
                provider,
                ..WhatsappPersonalChannelOptions::default()
            },
        )
    }
}

/// Keeps `mock`, the provider of the channel `channel_id`, for
/// `provider_sends`.
fn kept(run: &Run, channel_id: &ChannelId, mock: Mocked) {
    let mut mocks = lock(&run.platform_mocks);
    let built = mocks.entry(channel_id.to_string()).or_default();
    built.push(Mock { mock, before: 0 });
}

/// What `channel` declares, as `channel.read` answers it: its type, its
/// category, its direction and its capabilities in the serialized form.
pub(crate) fn read(channel: &impl Channel) -> Value {
    json!({
        "channel_type": channel.channel_type(),
        "category": channel.category(),
        "direction": channel.direction(),
        "capabilities": channel.capabilities(),
    })
}

/// The `channel.read` call: what the channel it names declared as it was
/// registered.
pub(crate) fn call(run: &Run, spec: &Value) -> Result<Called, Unreadable> {
    let id: String = field(spec, "channel_id")?;
    let read = lock(&run.channel_reads).get(&id).cloned();
    Ok(Ok(read.ok_or_else(|| {
        format!("channel.read: no registered channel {id}")
    })?))
}

/// A platform channel's mock, and how many sends it held when the steps
/// started: a send of the setup is not compared (README, Setup).
#[derive(Debug)]
pub(crate) struct Mock {
    mock: Mocked,
    before: usize,
}

/// The public mock of a platform type's provider interface.
#[derive(Debug)]
enum Mocked {
    Email(MockEmailProvider),
    Sms(MockSmsProvider),
    Rcs(MockRcsProvider),
    IMessage(MockIMessageProvider),
    Messenger(MockMessengerProvider),
    Telegram(MockTelegramProvider),
    WhatsApp(MockWhatsAppProvider),
    Teams(MockTeamsProvider),
    Http(MockHttpProvider),
    Discord(MockDiscordProvider),
    Buzz(MockBuzzProvider),
}

impl Mocked {
    /// Each send the mock was handed, in order, as it records it: the
    /// event as delivered, the recipient and the sender, with the subject
    /// for an email, each the empty string where the channel passed none;
    /// for RCS, the event, the recipient and the fallback setting; for
    /// iMessage, Messenger, Telegram, WhatsApp, Teams, the webhook, Discord and Buzz, the event
    /// and the recipient.
    fn sends(&self) -> Vec<(String, Value)> {
        match self {
            Self::Email(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| {
                    let room = sent.event.room_id.to_string();
                    let written = json!({
                        "event": sent.event,
                        "to": sent.to,
                        "from": sent.from,
                        "subject": sent.subject,
                    });
                    (room, written)
                })
                .collect(),
            Self::Sms(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| {
                    let room = sent.event.room_id.to_string();
                    let written = json!({"event": sent.event, "to": sent.to, "from": sent.from});
                    (room, written)
                })
                .collect(),
            Self::Rcs(mock) => mock
                .calls()
                .into_iter()
                .map(|call| {
                    let room = call.event.room_id.to_string();
                    let written =
                        json!({"event": call.event, "to": call.to, "fallback": call.fallback});
                    (room, written)
                })
                .collect(),
            Self::IMessage(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| sent_to(&sent.event, &sent.to))
                .collect(),
            Self::Messenger(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| sent_to(&sent.event, &sent.to))
                .collect(),
            Self::Telegram(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| sent_to(&sent.event, &sent.to))
                .collect(),
            Self::WhatsApp(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| sent_to(&sent.event, &sent.to))
                .collect(),
            Self::Teams(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| sent_to(&sent.event, &sent.to))
                .collect(),
            Self::Http(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| sent_to(&sent.event, &sent.to))
                .collect(),
            Self::Discord(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| sent_to(&sent.event, &sent.to))
                .collect(),
            Self::Buzz(mock) => mock
                .sent()
                .into_iter()
                .map(|sent| sent_to(&sent.event, &sent.to))
                .collect(),
        }
    }
}

fn sent_to(event: &roomkit::model::RoomEvent, to: &str) -> (String, Value) {
    (event.room_id.to_string(), json!({"event": event, "to": to}))
}

/// Marks how many sends each mock holds as the steps start.
pub(crate) fn mark(run: &Run) {
    for mocks in lock(&run.platform_mocks).values_mut() {
        for mock in mocks {
            mock.before = mock.mock.sends().len();
        }
    }
}

/// Per room and platform channel, each send its mocks were handed once the
/// steps started, in order, as each mock records it.
pub(crate) fn sends(run: &Run) -> BTreeMap<String, BTreeMap<String, Vec<Value>>> {
    let mut sends: BTreeMap<String, BTreeMap<String, Vec<Value>>> = BTreeMap::new();
    let mocks = lock(&run.platform_mocks);
    let all = mocks
        .iter()
        .flat_map(|(channel, built)| built.iter().map(move |mock| (channel, mock)));
    for (channel, Mock { mock, before }) in all {
        for (room, written) in mock.sends().into_iter().skip(*before) {
            let per_room = sends.entry(room).or_default();
            per_room.entry(channel.clone()).or_default().push(written);
        }
    }
    sends
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::problems;

    /// An option is read as the kind its factory takes, as Python's
    /// `platform_problems` reads it: the rcs factory's `fallback` is a
    /// boolean, the email factory's `from_address` a text.
    #[test]
    fn an_option_of_another_kind_than_its_factory_takes_is_refused() {
        let mut found = Vec::new();
        let rcs = json!({"id": "r", "type": "rcs", "platform": {"fallback": "yes"}});
        problems(&rcs, "setup.channels[0]", &mut found);
        let email = json!({"id": "e", "type": "email", "platform": {"from_address": true}});
        problems(&email, "setup.channels[1]", &mut found);
        let taken = json!({"id": "t", "type": "rcs", "platform": {"fallback": false}});
        problems(&taken, "setup.channels[2]", &mut found);
        assert_eq!(
            found,
            [
                "setup.channels[0].platform.fallback: expected a boolean",
                "setup.channels[1].platform.from_address: expected a string",
            ]
        );
    }
}
