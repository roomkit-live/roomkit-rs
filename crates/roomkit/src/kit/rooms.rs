//! The room lifecycle (RFC §5.1): the kit's calls for a room's creation,
//! its read and its transitions, each for the organization its options
//! name (RFC §17.2).

use std::sync::Arc;
use std::sync::atomic::Ordering;

use roomkit_core::model::{Room, RoomId};
use roomkit_core::ops::{
    AnnounceRoomCreated, ArchiveRoom, CloseRoom, CreateRoom, PauseRoom, ReopenRoom, ResumeRoom,
};
use roomkit_core::rules::organizations;

use super::RoomKit;
use super::events::room_work;
use super::options::{
    ArchiveRoomOptions, CloseRoomOptions, CreateRoomOptions, GetRoomOptions, PauseRoomOptions,
    ReopenRoomOptions, ResumeRoomOptions,
};
use super::room_created::RefusedOnceSealed;
use crate::driver;
use crate::error::RoomKitError;
use crate::orchestration::Orchestration;
use crate::store::{ConversationStore, StoreError};

impl<S: ConversationStore> RoomKit<S> {
    /// Creates a room (RFC §5.1): its id the one `options` names or a
    /// generated one, its timers, its agent response policy (the kit's
    /// unless named) and its metadata, belonging to the organization the
    /// options name. A key of its metadata only the framework writes, under
    /// `roomkit:` or of the room's private state, is dropped with a warning,
    /// the rest written. Its status, instants and counters are a new
    /// room's.
    ///
    /// Then runs its `ON_ROOM_CREATED` hooks and waits for them, each within
    /// its timeout, before it emits `room_created` (RFC §10.1 step 2): what
    /// they set up, the agent they attach for instance, is in place when the
    /// call returns (RFC Appendix B.1, gap G-050).
    ///
    /// # Errors
    ///
    /// Returns [`RoomKitError::RoomAlreadyExists`] when the room exists
    /// already, nothing written, as Python raises `RoomAlreadyExistsError`;
    /// [`RoomKitError::Value`] for a room id holding a NUL character, which
    /// leads the keys of the kit's other locks in a shared lock manager
    /// (RFC §13.5), as Python's `ValueError`; [`RoomKitError::KitClosed`]
    /// when an `ON_ROOM_CREATED` hook closed the kit, which spares the
    /// creation awaiting it: the room is stored, its `room_created` never
    /// emitted (RFC §12.10.4).
    /// With a strategy (`options.orchestration`, or the kit's), the room is
    /// written, then installed, then announced, as Python's: its
    /// `ON_ROOM_CREATED` hooks see what the install set up (RFC §19.7). An
    /// install that fails returns what
    /// [`install_strategy`](Self::install_strategy) returns, the room kept,
    /// unannounced, holding the strategy only when the install could not be
    /// read or taken back whole.
    ///
    /// A room's hooks end with the room (RFC §9.1, §17.2): the room hooks
    /// and enabled names an earlier room of the id left, deleted from the
    /// store, are forgotten before the room is announced, as its strategy
    /// is; those registered while no room held the id are the new room's.
    pub async fn create_room(&self, options: CreateRoomOptions<S>) -> Result<Room, RoomKitError> {
        let orchestration = options
            .orchestration
            .clone()
            .unwrap_or_else(|| self.inner.default_orchestration.clone());
        let forgets = options
            .room_id
            .as_ref()
            .is_some_and(|room_id| self.earlier_room_left(room_id));
        if orchestration.is_none() && !forgets && options.recorders.is_empty() {
            let room = self.create_room_record(options, true).await?;
            // A registration that began once the id was checked counts the
            // room as holding it.
            self.inner
                .room_hook_lifetime
                .room_created(&room.id, room.created_at, |_| {});
            return Ok(room);
        }
        // Boxed: a room created with no strategy keeps a small future.
        Box::pin(self.create_room_with_strategy(options, orchestration)).await
    }

    /// The room `options` describes, written, then the room hooks an
    /// earlier room of its id left and the strategy recorded for the id
    /// taken back, its strategy installed and its creation announced, in
    /// that order: its `ON_ROOM_CREATED` hooks see what the install set up
    /// (RFC §19.7).
    async fn create_room_with_strategy(
        &self,
        options: CreateRoomOptions<S>,
        orchestration: Option<Arc<dyn Orchestration<S>>>,
    ) -> Result<Room, RoomKitError> {
        let room = if options.recorders.is_empty() {
            let room = self.create_room_record(options, false).await?;
            self.prepare_new_room(&room);
            room
        } else {
            self.create_recorded_room(options).await?
        };
        self.set_up_created_room(&room, orchestration).await?;
        let announce = AnnounceRoomCreated::new(self.config(), room.id.clone());
        let announce = RefusedOnceSealed::new(announce, Arc::clone(&self.inner.tasks));
        let environment = self.inner.environment();
        driver::run_on(&self.inner, environment, "create_room", announce)
            .await??
            .map_err(RoomKitError::from)?;
        Ok(room)
    }

    /// Sets up `room`, which an inbound run created for a message no room
    /// held (RFC §10.1 step 2), before the run announces it, as
    /// [`create_room`](Self::create_room) sets up a room it creates, as
    /// Python's step 2 creates its room through `create_room`: the kit's
    /// strategy installed, so that its `ON_ROOM_CREATED` hooks see the
    /// agents the strategy attached (RFC §9.2, §19.7), and what an earlier
    /// room of the id left taken back. A room needing neither is left as
    /// written.
    ///
    /// # Errors
    ///
    /// What [`install_strategy`](Self::install_strategy) returns for an
    /// install that fails.
    pub(crate) async fn set_up_opened_room(&self, room: &Room) -> Result<(), RoomKitError> {
        let orchestration = self.inner.default_orchestration.clone();
        if orchestration.is_none() && !self.earlier_room_left(&room.id) {
            return Ok(());
        }
        self.prepare_new_room(room);
        self.set_up_created_room(room, orchestration).await
    }

    /// Whether an earlier room of `room_id` left room hooks, a strategy
    /// record or ephemeral subscriptions, which a room created with the id
    /// takes back.
    fn earlier_room_left(&self, room_id: &RoomId) -> bool {
        self.inner.recordings.find(room_id).is_some()
            || self.holds_strategy_record(room_id)
            || self.has_room_hooks_to_settle(room_id)
            || self.inner.room_subscriptions.holds(room_id)
    }

    // Clear earlier consent and hooks once, before announcing any recording.
    pub(super) fn prepare_new_room(&self, room: &Room) {
        // Its old context is gone. Never give the replacement room the old URLs.
        if let Some((_, ended)) = self.inner.recordings.end(&room.id)
            && !ended.is_empty()
        {
            tracing::info!(
                count = ended.len(),
                "finalized recordings of a replaced room"
            );
        }
        self.forget_room_hooks(&room.id, room.created_at);
    }

    /// `room`, written and not yet announced, set up: what an earlier room
    /// of its id left taken back, then `orchestration` installed.
    async fn set_up_created_room(
        &self,
        room: &Room,
        orchestration: Option<Arc<dyn Orchestration<S>>>,
    ) -> Result<(), RoomKitError> {
        // So were its subscriptions to the room's ephemerals (RFC §8.4).
        for subscription_id in self.inner.room_subscriptions.earlier_room(&room.id) {
            self.inner.realtime.unsubscribe(&subscription_id).await;
        }
        self.forget_strategy(&room.id).await?;
        if let Some(strategy) = orchestration {
            // The path install_strategy() takes: claimed, recorded (RFC §19.7).
            Box::pin(self.install_on(&room.id, strategy, room.organization_id.clone())).await?;
        }
        Ok(())
    }

    /// The room `options` describes, written, its creation announced when
    /// `announced`.
    pub(super) async fn create_room_record(
        &self,
        options: CreateRoomOptions<S>,
        announced: bool,
    ) -> Result<Room, RoomKitError> {
        let inner = &self.inner;
        let environment = inner.environment();
        let config = self.config();
        let room_id = options.room_id.unwrap_or_else(|| environment.new_room_id());
        let room = Room {
            organization_id: options.organization_id,
            timers: options.timers.unwrap_or_default(),
            agent_response_policy: options
                .agent_response_policy
                .unwrap_or(config.agent_response_policy),
            metadata: options.metadata,
            ..Room::at(room_id, environment.now())
        };
        let room_id = room.id.clone();
        let create = CreateRoom::new(config, room);
        let create = if announced {
            create
        } else {
            create.unannounced()
        };
        let create = RefusedOnceSealed::new(create, Arc::clone(&inner.tasks));
        let created = driver::run_on(inner, environment, "create_room", create).await??;
        created.map_err(|error| match RoomKitError::from(error) {
            taken if taken.recorded_refusal() == Some("RoomAlreadyExists") => {
                RoomKitError::RoomAlreadyExists(room_id)
            }
            error => error,
        })
    }

    /// The room `room_id`, as the store holds it.
    ///
    /// # Errors
    ///
    /// Returns [`RoomKitError::Store`] with [`StoreError::RoomNotFound`] when the
    /// room does not exist or is not of the organization `options` names
    /// (RFC §17.2), and when the store fails the read.
    pub async fn get_room(
        &self,
        room_id: &RoomId,
        options: GetRoomOptions,
    ) -> Result<Room, RoomKitError> {
        let room = self
            .store()
            .get_room(room_id)
            .await
            .map_err(|error| self.read_failed(error))?;
        room.filter(|room| organizations::admits(options.organization_id.as_deref(), room))
            .ok_or_else(|| StoreError::RoomNotFound(room_id.clone()).into())
    }

    /// What a read the store failed answers: [`RoomKitError::KitClosed`]
    /// once the kit's close released its store, as the Python
    /// implementation's kit answers a read against the store it closed
    /// (RFC §12.10.4); the store's error otherwise.
    pub(super) fn read_failed(&self, error: StoreError) -> RoomKitError {
        let released = self.inner.store_released.load(Ordering::Acquire);
        if released && matches!(error, StoreError::Unavailable(_)) {
            return RoomKitError::KitClosed;
        }
        error.into()
    }

    /// Checks that the organization `organization_id` reaches the room
    /// `room_id`, when it names one: the read a scoped call makes first, as
    /// the Python implementation's do.
    pub(super) async fn reached(
        &self,
        room_id: &RoomId,
        organization_id: Option<&str>,
    ) -> Result<(), RoomKitError> {
        let Some(organization_id) = organization_id else {
            return Ok(());
        };
        let options = GetRoomOptions {
            organization_id: Some(organization_id.to_owned()),
        };
        self.get_room(room_id, options).await.map(drop)
    }

    /// Pauses an active room (RFC §5.1); it still accepts events, the first
    /// one delivered resumes it. A paused room is left as it is. Returns the
    /// room as it now stands.
    ///
    /// # Errors
    ///
    /// Returns [`RoomKitError::RoomNotFound`] when the room does not exist or
    /// is not of the organization `options` names, and
    /// [`RoomKitError::TransitionRefused`], nothing written, when it is
    /// CLOSED or ARCHIVED (gap G-074).
    pub async fn pause_room(
        &self,
        room_id: &RoomId,
        options: PauseRoomOptions,
    ) -> Result<Room, RoomKitError> {
        let pause = PauseRoom::new(self.config(), room_id.clone(), options.organization_id);
        let pause = match room_work(room_id) {
            Some((draw, floor)) => pause.made_in(draw, floor),
            None => pause,
        };
        Ok(driver::run(&self.inner, "pause_room", pause).await??)
    }

    /// Resumes a paused room (RFC §5.1), restarting its inactivity timer. An
    /// active room is left as it is. Returns the room as it now stands.
    ///
    /// # Errors
    ///
    /// As [`pause_room`](Self::pause_room).
    pub async fn resume_room(
        &self,
        room_id: &RoomId,
        options: ResumeRoomOptions,
    ) -> Result<Room, RoomKitError> {
        let resume = ResumeRoom::new(self.config(), room_id.clone(), options.organization_id);
        let resume = match room_work(room_id) {
            Some((draw, floor)) => resume.made_in(draw, floor),
            None => resume,
        };
        Ok(driver::run(&self.inner, "resume_room", resume).await??)
    }

    /// Reopens a closed room: it accepts events again (RFC §5.1). It holds
    /// no strategy, its close took it back out (RFC §19.7): install one
    /// again if it should. Returns the room as it now stands.
    ///
    /// # Errors
    ///
    /// Returns [`RoomKitError::RoomNotFound`] when the room does not exist or
    /// is not of the organization `options` names, and
    /// [`RoomKitError::TransitionRefused`], nothing written, when it is not
    /// CLOSED: an archived room is never left (gap G-074).
    pub async fn reopen_room(
        &self,
        room_id: &RoomId,
        options: ReopenRoomOptions,
    ) -> Result<Room, RoomKitError> {
        let reopen = ReopenRoom::new(self.config(), room_id.clone(), options.organization_id);
        let reopen = match room_work(room_id) {
            Some((draw, floor)) => reopen.made_in(draw, floor),
            None => reopen,
        };
        Ok(driver::run(&self.inner, "reopen_room", reopen).await??)
    }

    /// Closes a room: it refuses every new event from now on (RFC §5.1). Its
    /// strategy is then taken back out, as
    /// [`uninstall_strategy`](Self::uninstall_strategy) does, before this
    /// returns (RFC §19.7). A closed room is left as it is. Returns the room
    /// as it now stands.
    ///
    /// # Errors
    ///
    /// Returns [`RoomKitError::RoomNotFound`] when the room does not exist or
    /// is not of the organization `options` names, and
    /// [`RoomKitError::TransitionRefused`], nothing written, when it is
    /// ARCHIVED: an archived room is never left (gap G-074).
    pub async fn close_room(
        &self,
        room_id: &RoomId,
        options: CloseRoomOptions,
    ) -> Result<Room, RoomKitError> {
        let close = CloseRoom::new(self.config(), room_id.clone(), options.organization_id);
        let close = match room_work(room_id) {
            Some((draw, floor)) => close.made_in(draw, floor),
            None => close,
        };
        Ok(driver::run(&self.inner, "close_room", close).await??)
    }

    /// Archives a room: a terminal, read-only state it never leaves (RFC
    /// §5.1); a room archived still open has its strategy taken back out,
    /// as a closed one (RFC §19.7). An archived room is left as it is.
    /// Returns the room as it now stands.
    ///
    /// # Errors
    ///
    /// Returns [`RoomKitError::RoomNotFound`] when the room does not exist or is
    /// not of the organization `options` names.
    pub async fn archive_room(
        &self,
        room_id: &RoomId,
        options: ArchiveRoomOptions,
    ) -> Result<Room, RoomKitError> {
        let archive = ArchiveRoom::new(self.config(), room_id.clone(), options.organization_id);
        let archive = match room_work(room_id) {
            Some((draw, floor)) => archive.made_in(draw, floor),
            None => archive,
        };
        Ok(driver::run(&self.inner, "archive_room", archive).await??)
    }
}
