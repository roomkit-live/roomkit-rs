//! What a router and a caller read of a registered channel
//! ([`RoomKit::get_channel`](crate::RoomKit::get_channel)): its synchronous
//! members, as the kit holds them, and its close, for a channel
//! [`RoomKit::unregister_channel`](crate::RoomKit::unregister_channel)
//! handed back.

use std::fmt::{self, Debug};
use std::sync::Arc;

use roomkit_core::model::{
    ChannelBinding, ChannelCategory, ChannelDirection, ChannelId, ChannelType,
};
use roomkit_core::ops::ChannelConfig;
use roomkit_core::rules::addresses::AddressForm;

use crate::channel::{BoxFuture, DynChannel};
use crate::kit::addresses::channel_recipient;

/// A registered channel as the kit holds it, an object a trait with
/// `async` methods cannot be: its id, type, category and direction, how it
/// writes the addresses a router compares (RFC §5.7), and how it takes a
/// room's turns (RFC §6.4). Only the kit makes one.
pub trait RegisteredChannel: sealed::Sealed + Debug + Send + Sync {
    /// Observe the registered channel's protocol traffic.
    fn on_trace(&self, callback: crate::TraceObserver, options: crate::OnTraceOptions);
    /// Whether the registered channel has protocol observers.
    fn trace_enabled(&self) -> bool;
    /// Deliver one trace through the channel's observers.
    fn emit_trace(&self, trace: crate::model::ProtocolTrace);
    /// The same model host exposed by the registered channel instance.
    fn realtime_model_host(&self) -> Option<&dyn crate::RealtimeModelHost>;
    /// The channel's id.
    fn channel_id(&self) -> &ChannelId;

    /// Its type.
    fn channel_type(&self) -> &ChannelType;

    /// What it does.
    fn category(&self) -> ChannelCategory;

    /// What it can do physically.
    fn direction(&self) -> ChannelDirection;

    /// The binding metadata key it delivers to (RFC §5.7), if any.
    fn recipient_key(&self) -> Option<&str>;

    /// `address` in the channel's form (RFC §5.7): a phone number in E.164,
    /// an email address lower-case.
    fn normalize_address(&self, address: &str) -> String;

    /// The recipient `binding` delivers to, in the channel's form: its value
    /// under the recipient key, when it is one.
    fn recipient_address(&self, binding: &ChannelBinding) -> Option<String>;

    /// Whether the room's owner runs the channel's turns in a room one after
    /// the other, in the order they were asked (RFC §6.4):
    /// [`Channel::serializes_room_turns`](crate::Channel::serializes_room_turns),
    /// by default whether it steers them.
    fn serializes_room_turns(&self) -> bool;

    /// Whether a message for a room where the channel's turn runs is handed
    /// to that turn, which reads it at its next stop, rather than a turn of
    /// its own (RFC §6.4, §21.3):
    /// [`Channel::steers_room_turns`](crate::Channel::steers_room_turns).
    fn steers_room_turns(&self) -> bool;

    /// Releases what the channel holds ([`Channel::close`](crate::Channel::close),
    /// RFC §6.1): the caller's to call once
    /// [`unregister_channel`](crate::RoomKit::unregister_channel) handed the
    /// channel back, as the Python implementation's caller awaits
    /// `channel.close()`; the kit's close closes only the channels
    /// registered then.
    fn close(&self) -> BoxFuture<'_, ()>;
}

/// The kit's own view: the configuration the core keeps of a channel, and
/// the channel.
pub(crate) struct Registered {
    pub(crate) declaration: ChannelConfig,
    pub(crate) channel: Arc<dyn DynChannel>,
}

impl Debug for Registered {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Registered")
            .field("declaration", &self.declaration)
            .finish_non_exhaustive()
    }
}

impl RegisteredChannel for Registered {
    fn on_trace(&self, callback: crate::TraceObserver, options: crate::OnTraceOptions) {
        self.channel.add_trace(callback, options);
    }
    fn trace_enabled(&self) -> bool {
        self.channel.traces_enabled()
    }
    fn emit_trace(&self, trace: crate::model::ProtocolTrace) {
        self.channel.report_trace(trace);
    }
    fn realtime_model_host(&self) -> Option<&dyn crate::RealtimeModelHost> {
        self.channel.realtime_model_host()
    }
    fn channel_id(&self) -> &ChannelId {
        &self.declaration.channel_id
    }

    fn channel_type(&self) -> &ChannelType {
        &self.declaration.channel_type
    }

    fn category(&self) -> ChannelCategory {
        self.declaration.category
    }

    fn direction(&self) -> ChannelDirection {
        self.declaration.direction
    }

    fn recipient_key(&self) -> Option<&str> {
        self.declaration.recipient_key.as_deref()
    }

    fn normalize_address(&self, address: &str) -> String {
        self.channel.normalize_address(address)
    }

    fn recipient_address(&self, binding: &ChannelBinding) -> Option<String> {
        self.channel.recipient_address(binding)
    }

    fn serializes_room_turns(&self) -> bool {
        self.channel.serializes_room_turns()
    }

    fn steers_room_turns(&self) -> bool {
        self.channel.steers_room_turns()
    }

    fn close(&self) -> BoxFuture<'_, ()> {
        self.channel.close()
    }
}

impl sealed::Sealed for Registered {
    fn form(&self) -> AddressForm {
        self.declaration.form()
    }

    fn routed_recipient(&self, binding: &ChannelBinding) -> Option<String> {
        channel_recipient(
            &*self.channel,
            self.declaration.recipient_key.as_deref(),
            binding,
        )
    }
}

/// What makes [`RegisteredChannel`] the kit's alone, and what the default
/// router reads of it beside its members.
pub(crate) mod sealed {
    use roomkit_core::model::ChannelBinding;
    use roomkit_core::rules::addresses::AddressForm;

    /// Implemented by the kit's views only.
    pub trait Sealed {
        /// The form the channel's addresses are compared in.
        fn form(&self) -> AddressForm;

        /// Who `binding` delivers to, as routing reads it (RFC §5.7, §10.4,
        /// Python's `routed_recipient`, RMK-1129): the channel's own
        /// `recipient_address`, or when it answers none the value under its
        /// declared key, in its form. A value there that is not a recipient
        /// is no answer: a caller reads it apart, as someone else's.
        fn routed_recipient(&self, binding: &ChannelBinding) -> Option<String>;
    }
}
