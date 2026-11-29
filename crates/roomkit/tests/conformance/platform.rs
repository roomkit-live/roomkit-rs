//! The implementation's own channels of the platform types over its public
//! mock providers (roomkit-specs `conformance/README.md`, Setup,
//! `platform`; feature `transport_provider`), what a registered channel
//! declares (Calls, `channel.read`), and what each mock was handed
//! (Expectations, `provider_sends`). Python's `_script` platform channels.
//!
//! Only the email channel is ported (Appendix A.2): a scenario whose
//! `platform` channel is of another type is refused as unreadable, and is
//! listed in `KNOWN_FAILURES` until its type's contract comes (RMK-2240).

use std::collections::BTreeMap;

use roomkit::Channel;
use roomkit::model::ChannelId;
use roomkit::providers::email::MockEmailProvider;
use roomkit::{EmailChannelOptions, TransportChannel, TransportProvider, email_channel};
use serde_json::{Value, json};

use crate::calls::{Called, Unreadable, field};
use crate::run::{Run, lock};

/// The platform types (Appendix A) and the options each factory takes;
/// `cli`, a terminal, takes no `platform` option either.
const TYPES: &[(&str, &[&str])] = &[
    ("sms", &["from_number"]),
    ("email", &["from_address"]),
    ("whatsapp", &[]),
    ("whatsapp_personal", &[]),
    ("messenger", &[]),
    ("teams", &[]),
    ("rcs", &[]),
    ("telegram", &[]),
    ("webhook", &[]),
    ("cli", &[]),
];

/// What the runner cannot read of a `platform` channel, as Python's
/// `platform_problems`: a type with no factory, an option its type's
/// factory does not take or that is no text, another member.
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
        if !taken.contains(&name.as_str()) {
            found.push(format!("{path}.platform: {name}"));
        } else if !value.is_string() {
            found.push(format!("{path}.platform.{name}: expected a string"));
        }
    }
}

pub(crate) fn arguments(call: &str) -> Option<&'static [&'static str]> {
    (call == "channel.read").then_some(&["channel_id"])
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
    match spec["type"].as_str() {
        Some("email") => {
            let mock = MockEmailProvider::new();
            let mut mocks = lock(&run.platform_mocks);
            let built = mocks.entry(channel_id.to_string()).or_default();
            built.push(Mock {
                mock: mock.clone(),
                before: 0,
            });
            drop(mocks);
            let from_address = options["from_address"].as_str().map(str::to_owned);
            let options = EmailChannelOptions {
                provider: Some(TransportProvider::email(mock)),
                from_address,
            };
            Ok(email_channel(channel_id, options))
        }
        other => Err(format!(
            "platform: the {other:?} channel is not ported to roomkit-rs yet (RMK-2240)"
        )),
    }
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
    mock: MockEmailProvider,
    before: usize,
}

/// Marks how many sends each mock holds as the steps start.
pub(crate) fn mark(run: &Run) {
    for mocks in lock(&run.platform_mocks).values_mut() {
        for mock in mocks {
            mock.before = mock.mock.sent().len();
        }
    }
}

/// Per room and platform channel, each send its mocks were handed once the
/// steps started, in order: the event as delivered, the recipient, the
/// sender and the subject, each the empty string where the channel passed
/// none.
pub(crate) fn sends(run: &Run) -> BTreeMap<String, BTreeMap<String, Vec<Value>>> {
    let mut sends: BTreeMap<String, BTreeMap<String, Vec<Value>>> = BTreeMap::new();
    let mocks = lock(&run.platform_mocks);
    let all = mocks
        .iter()
        .flat_map(|(channel, built)| built.iter().map(move |mock| (channel, mock)));
    for (channel, Mock { mock, before }) in all {
        for sent in mock.sent().into_iter().skip(*before) {
            let written = json!({
                "event": sent.event,
                "to": sent.to,
                "from": sent.from,
                "subject": sent.subject,
            });
            let room = sent.event.room_id.to_string();
            let per_room = sends.entry(room).or_default();
            per_room.entry(channel.clone()).or_default().push(written);
        }
    }
    sends
}
