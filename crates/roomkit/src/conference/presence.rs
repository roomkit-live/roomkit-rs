//! Reconcile a remote connection with its existing room membership.
use super::{ConferenceChannel, ConferenceParticipant, ParticipantCallback, metadata};
use crate::{
    ConversationStore, RoomKit, RoomKitError,
    model::{IdentificationStatus, Participant, ParticipantStatus, RoomId},
};
use std::sync::Arc;

impl<S: ConversationStore> ConferenceChannel<S> {
    pub(super) fn callback(&self, joined: bool) -> ParticipantCallback {
        let channel = Arc::downgrade(&self.0);
        Arc::new(move |room, participant| {
            let channel = channel.upgrade();
            Box::pin(async move {
                if let Some(inner) = channel {
                    Self(inner).presence(&room, participant, joined).await?;
                }
                Ok(())
            })
        })
    }

    async fn presence(
        &self,
        room: &RoomId,
        participant: ConferenceParticipant,
        joined: bool,
    ) -> Result<(), RoomKitError> {
        if participant.participant_id.as_str() == self.0.options.bot_identity {
            return Ok(());
        }
        let kit = self.kit()?;
        let roster = self.0.roster.subscribe();
        let Ok(lifetime) = self.attachment(room) else {
            return Ok(());
        };
        if !self.bound(&kit, room, &lifetime).await? {
            return Ok(());
        }
        // The service may await its initial roster callbacks inside join_as_bot.
        if joined && !self.joining(room) && !self.try_join(room, &lifetime).await {
            return Ok(());
        }
        if !joined {
            self.release_video(room, &participant.participant_id).await;
        }
        let identity = if joined {
            self.identify(&kit, room, &lifetime, &participant).await?
        } else {
            None
        };
        let recorded = self
            .in_room(
                &kit,
                room,
                &lifetime,
                self.record(&kit, room, &participant, joined, identity),
            )
            .await?;
        drop(roster);
        if recorded.is_some()
            && let Ok((unit, _announcement)) = self.activity(room, &lifetime)
        {
            kit.announce_conference_presence(
                room,
                &self.0.id,
                &participant.participant_id,
                joined,
                unit,
            )
            .await?;
        }
        Ok(())
    }

    async fn record(
        &self,
        kit: &RoomKit<S>,
        room: &RoomId,
        participant: &ConferenceParticipant,
        joined: bool,
        identity: Option<crate::model::IdentityResult>,
    ) -> Result<(), RoomKitError> {
        let id = &participant.participant_id;
        let member = kit.store().get_participant(room, id).await?;
        kit.check_conference_resources()?;
        if let Some(mut existing) = member {
            let before = existing.clone();
            if joined {
                self.refresh(&mut existing, participant);
            } else if existing.channel_id == self.0.id
                && matches!(
                    existing.status,
                    ParticipantStatus::Active | ParticipantStatus::Inactive
                )
            {
                existing.status = ParticipantStatus::Left;
            }
            if existing != before {
                kit.store().update_participant(existing).await?;
            }
        } else if joined {
            let mut new = Participant::at(
                id.clone(),
                room.clone(),
                self.0.id.clone(),
                kit.inner.environment().now(),
            );
            new.identification = IdentificationStatus::Unknown;
            new.external_id = Some(id.to_string());
            self.refresh(&mut new, participant);
            if let Some(identity) = identity {
                super::identity::apply(&mut new, identity);
            }
            kit.store().add_participant(new).await?;
        }
        Ok(())
    }

    fn refresh(&self, existing: &mut Participant, arrival: &ConferenceParticipant) {
        if let Some(channels) = roomkit_core::ops::channels_reached(existing, &self.0.id) {
            existing.connected_via = channels;
        }
        // A connection can restore a departure on this channel, never a ban.
        if existing.channel_id == self.0.id && existing.status == ParticipantStatus::Left {
            existing.status = ParticipantStatus::Active;
        }
        if existing.display_name.is_none() {
            existing.display_name.clone_from(&arrival.display_name);
        }
        metadata::merge(&mut existing.metadata, arrival);
    }
}
