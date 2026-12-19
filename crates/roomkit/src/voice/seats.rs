//! Hold capacity while a live call retires the stages of its previous room.
//! A cancelled admission releases both reservations when its permit drops.
use crate::{ChannelError, model::RoomId};
use std::sync::{Arc, Weak};

pub(crate) struct Seat {
    pub id: String,
    pub room: RoomId,
}

#[derive(Default)]
pub(crate) struct Seats(Vec<Weak<Seat>>);

impl Seats {
    pub(crate) fn check(
        &mut self,
        id: &str,
        room: &RoomId,
        used: usize,
        maximum: usize,
    ) -> Result<(), ChannelError> {
        self.0.retain(|s| s.strong_count() != 0);
        let reserved = self
            .0
            .iter()
            .filter_map(Weak::upgrade)
            .filter(|s| &s.room == room && s.id != id)
            .count();
        if used + reserved >= maximum {
            return Err(super::refusal(
                "BridgeFull",
                format!("Room {room} has reached max bridge participants ({maximum})"),
            ));
        }
        Ok(())
    }

    pub(crate) fn consume(&mut self, id: &str, room: &RoomId) {
        self.0
            .retain(|s| s.upgrade().is_some_and(|s| s.id != id || &s.room != room));
    }

    pub(crate) fn hold(
        &mut self,
        seat: &Arc<Seat>,
        used: usize,
        maximum: usize,
    ) -> Result<(), ChannelError> {
        self.check(&seat.id, &seat.room, used, maximum)?;
        self.0.push(Arc::downgrade(seat));
        Ok(())
    }
}
