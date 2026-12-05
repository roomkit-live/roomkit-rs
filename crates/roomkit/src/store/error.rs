//! Why a store refused or failed a request, and what a store that could
//! not be reached reports as its cause.

use std::error::Error;
use std::ops::Deref;

use roomkit_core::model::{
    ChannelId, ChannelType, ErrorRecord, EventId, IdentityId, ParticipantId, RoomId, TaskId,
};
use thiserror::Error;

/// What a store that could not be reached or failed reports as its cause:
/// a database driver's error, an I/O error, or a message (`"connection
/// refused".into()`).
///
/// It reads as the error it holds: it dereferences to it, which is
/// [`StoreError::Unavailable`]'s source, shows it, and gives it back
/// ([`into_inner`](Self::into_inner)). It equals only itself: a cause
/// cannot be compared. It is not an error of its own, so the source chain
/// goes from the store's error to the cause, with nothing between; the
/// store's error reads in the cause's words, as Python propagates the
/// error the store met itself.
pub struct StoreFailure(Box<dyn Error + Send + Sync>);

impl StoreFailure {
    /// The failure `cause` stands for: the error the store met, or a
    /// message.
    pub fn new(cause: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self(cause.into())
    }

    /// The error it holds.
    pub fn into_inner(self) -> Box<dyn Error + Send + Sync> {
        self.0
    }
}

/// Anything a boxed error is made from: an error, or a message.
impl<E: Into<Box<dyn Error + Send + Sync>>> From<E> for StoreFailure {
    fn from(cause: E) -> Self {
        Self::new(cause)
    }
}

impl Deref for StoreFailure {
    type Target = dyn Error + Send + Sync + 'static;

    fn deref(&self) -> &Self::Target {
        &*self.0
    }
}

impl AsRef<dyn Error + Send + Sync + 'static> for StoreFailure {
    fn as_ref(&self) -> &(dyn Error + Send + Sync + 'static) {
        &*self.0
    }
}

/// Shows the error it holds, as that error shows itself.
impl std::fmt::Display for StoreFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.0, formatter)
    }
}

/// Shows the error it holds, as that error shows itself.
impl std::fmt::Debug for StoreFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, formatter)
    }
}

/// One failure equals itself only.
impl PartialEq for StoreFailure {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}

impl Eq for StoreFailure {}

/// Why a store refused or failed a request.
///
/// Two errors are equal when they are the same refusal, field for field; an
/// [`Unavailable`](Self::Unavailable) error only to itself, since its cause
/// cannot be compared.
#[derive(Debug, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum StoreError {
    /// A room with the id exists already, Python's `RoomAlreadyExistsError`.
    #[error("room {0} exists already")]
    RoomAlreadyExists(RoomId),
    /// No room has the id.
    #[error("room {0} does not exist")]
    RoomNotFound(RoomId),
    /// The room has a participant with the id already (RFC §5.5, §14.3),
    /// Python's `ParticipantExistsError`: nothing is written.
    #[error("Participant {participant_id} is already in room {room_id}")]
    ParticipantExists {
        /// The room.
        room_id: RoomId,
        /// The participant.
        participant_id: ParticipantId,
    },
    /// The room has no participant with the id, Python's
    /// `ParticipantNotFoundError`: nothing is written.
    #[error("Participant {participant_id} is not in room {room_id}")]
    ParticipantNotFound {
        /// The room.
        room_id: RoomId,
        /// The participant.
        participant_id: ParticipantId,
    },
    /// No identity of the organization has the id.
    #[error("no identity {0} in the organization")]
    IdentityNotFound(IdentityId),
    /// Another identity of the organization uses the address on channels of
    /// the type already (RFC §14.1, gap G-060), as Python's store raises
    /// `AddressLinkedError`: the address, which the caller passed, and the
    /// identity that holds it, another's, are left out.
    #[error("This {channel_type} address is linked to another identity of the organization")]
    AddressLinked {
        /// The channel type.
        channel_type: ChannelType,
    },
    /// No event has the id (RFC §14.1 `update_event`), or the target of
    /// an edit or a delete is gone by its commit.
    #[error("event {0} does not exist")]
    EventNotFound(EventId),
    /// No task has the id (RFC §14.3 `update_task`): an update is no
    /// creation, which `add_task` makes; nothing written.
    #[error("task {0} does not exist")]
    TaskNotFound(TaskId),
    /// The room holds an event of the same source channel with the same
    /// idempotency key (RFC §13.4, §14.3): the commit is refused, nothing
    /// written, and the event the key names is kept. The pipeline looks a
    /// key up under the room lock before it commits, so a direct commit is
    /// the one that meets it: a record committed outside the pipeline,
    /// which is never a replay (RFC §10.5), or a caller of the store
    /// itself. A blank key is no key, and an event under an id the store
    /// holds is outside this rule.
    #[error("room {room_id} holds an event of channel {channel_id} with the key {key:?}")]
    IdempotencyKeyTaken {
        /// The room.
        room_id: RoomId,
        /// The event's source channel.
        channel_id: ChannelId,
        /// The key.
        key: String,
    },
    /// Python's `EventIndexTakenError`: the room holds another event at the
    /// index an added event carries (RFC §8.1, §14.3). The commit is
    /// refused, nothing written, and the event at that index is kept. A
    /// commit takes the room's next index under the store's lock, so only
    /// an event added at an index of its own meets it, a caller of
    /// [`add_event`](super::ConversationStore::add_event); an event under
    /// an id the store holds is outside this rule.
    #[error("room {room_id} holds another event at the index {index}")]
    EventIndexTaken {
        /// The room.
        room_id: RoomId,
        /// The index.
        index: u64,
    },
    /// A read's arguments cannot be served together, the Python
    /// implementation's `ValueError`: a timeline read's two cursors,
    /// which exclude each other (RFC §14.1), or a filter that admits
    /// nothing by construction ([`ListEventsOptions::validate`]). Also a
    /// record the model cannot read, its id alone told, as the SQLite
    /// store of `roomkit-providers-sqlite` refuses one by id (HITL 47b7dfc6).
    ///
    /// [`ListEventsOptions::validate`]: super::ListEventsOptions::validate
    #[error("{0}")]
    Value(String),
    /// This store does not implement durable reservations for voice injections.
    #[error("voice delivery reservations are not supported by this store")]
    VoiceDeliveryUnsupported,
    /// The store could not be reached or failed: in the words of the error
    /// it met, as Python propagates that error itself (RMK-2545), which is
    /// the cause ([`std::error::Error::source`]).
    #[error("{0}")]
    Unavailable(#[source] StoreFailure),
}

/// A value its model refuses, as the Python implementation's `ValueError`.
impl From<roomkit_core::model::ModelError> for StoreError {
    fn from(error: roomkit_core::model::ModelError) -> Self {
        Self::Value(error.to_string())
    }
}

impl StoreError {
    /// A store that could not be reached or failed, with `cause`, the error
    /// it met, or a message.
    pub fn unavailable(cause: impl Into<Box<dyn Error + Send + Sync>>) -> Self {
        Self::Unavailable(StoreFailure::new(cause))
    }

    /// The error as the core records it, as Python's `error_record` reads
    /// the exception a store raised (RMK-2552): its message alone
    /// (`connection refused`), the sources of the error it met its causes,
    /// nearest first.
    pub(crate) fn to_record(&self) -> ErrorRecord {
        let error_type = match self {
            Self::RoomAlreadyExists(_) => "RoomAlreadyExists",
            Self::RoomNotFound(_) => "RoomNotFound",
            Self::ParticipantExists { .. } => "ParticipantExists",
            Self::ParticipantNotFound { .. } => "ParticipantNotFound",
            Self::IdentityNotFound(_) => "IdentityNotFound",
            Self::AddressLinked { .. } => "AddressLinked",
            Self::EventNotFound(_) => "EventNotFound",
            Self::TaskNotFound(_) => "TaskNotFound",
            Self::IdempotencyKeyTaken { .. } => "IdempotencyKeyTaken",
            Self::EventIndexTaken { .. } => "EventIndexTaken",
            Self::Value(_) => "Value",
            Self::VoiceDeliveryUnsupported => "NotImplementedError",
            Self::Unavailable(_) => "StoreUnavailable",
        };
        // The error a store met is the record; its own sources, its causes.
        let causes = if let Self::Unavailable(failure) = self {
            crate::turns::cause_records(&**failure)
        } else {
            Vec::new()
        };
        ErrorRecord {
            causes,
            ..ErrorRecord::new(error_type, self.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io;

    use pretty_assertions::assert_eq;

    use super::*;

    /// The cause is the error's source, and the error reads in its words,
    /// shown once in the record the core keeps (RMK-2545).
    #[test]
    fn an_unavailable_store_keeps_the_error_it_met_as_its_cause() {
        let met = io::Error::new(io::ErrorKind::ConnectionRefused, "connection refused");
        let error = StoreError::unavailable(met);
        let cause = error
            .source()
            .and_then(|cause| cause.downcast_ref::<io::Error>())
            .map(io::Error::kind);
        assert_eq!(
            (cause, error.to_string(), error.to_record().message),
            (
                Some(io::ErrorKind::ConnectionRefused),
                "connection refused".to_owned(),
                "connection refused".to_owned()
            )
        );
    }

    /// The error a store met, its own cause behind it.
    #[derive(Debug, thiserror::Error)]
    #[error("pool timed out")]
    struct Met(#[source] io::Error);

    /// The record the core keeps of a store failure is the error the store
    /// met as Python's `error_record` gives it (RMK-2552): its words alone,
    /// its own sources its causes, nearest first. Its words were followed
    /// by its causes'.
    #[test]
    fn a_store_failure_s_record_holds_its_causes_apart() {
        let met = Met(io::Error::other("connection refused"));
        let record = StoreError::unavailable(met).to_record();
        let causes: Vec<_> = record
            .causes
            .iter()
            .map(|cause| cause.message.as_str())
            .collect();
        assert_eq!(
            (record.message.as_str(), causes),
            ("pool timed out", vec!["connection refused"])
        );
    }

    /// A failure reads as the error it holds, as the boxed cause it was
    /// read: built from a message, shown, borrowed and given back.
    #[test]
    fn a_failure_reads_as_the_error_it_holds() {
        let met = io::Error::new(io::ErrorKind::ConnectionRefused, "connection refused");
        let failure = StoreFailure::from(met);
        let borrowed = failure
            .as_ref()
            .downcast_ref::<io::Error>()
            .map(io::Error::kind);
        let shown = failure.to_string();
        let given_back = failure.into_inner().downcast::<io::Error>().ok();
        let message: StoreFailure = "the pool is closed".into();
        assert_eq!(
            (
                borrowed,
                shown,
                given_back.map(|error| error.kind()),
                message.to_string()
            ),
            (
                Some(io::ErrorKind::ConnectionRefused),
                "connection refused".to_owned(),
                Some(io::ErrorKind::ConnectionRefused),
                "the pool is closed".to_owned()
            )
        );
    }

    /// A cause of no size takes no address of its own.
    #[derive(Debug)]
    struct Refused;

    impl std::fmt::Display for Refused {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("refused")
        }
    }

    impl Error for Refused {}

    /// An unavailable store's cause cannot be compared: the error equals
    /// itself only, as a refusal equals the same refusal, whatever its cause
    /// is, one of no size included.
    #[test]
    fn an_unavailable_store_equals_itself_only() {
        let error = StoreError::unavailable(Refused);
        let itself = &error;
        let room = RoomId::new("room_1").unwrap();
        assert_eq!(
            (
                error == *itself,
                error == StoreError::unavailable(Refused),
                StoreError::unavailable("connection refused")
                    == StoreError::unavailable("connection refused"),
                StoreError::RoomNotFound(room.clone()) == StoreError::RoomNotFound(room),
            ),
            (true, false, false, true)
        );
    }
}
