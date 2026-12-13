//! Task results waiting for the floor (RFC §19.7.5 rule 19). Only their
//! ids enter the public queue. A second process can finish the same posts
//! on uninstall using the room's private list and the same replay keys.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use roomkit_core::model::{ChannelId, ChannelType, Metadata, RoomId};
use roomkit_core::rules::discussion::config::DiscussionConfig;
use serde::{Deserialize, Serialize};

use super::SpeakQueueChange;
use super::queue::Entry;
use super::room::DiscussionRoom;
use crate::SendEventOptions;
use crate::context::Section;
use crate::error::RoomKitError;
use crate::kit::RoomKit;
use crate::store::ConversationStore;
use crate::tasks::Kind;

const KEY: &str = "_speak_queue_results";

/// The private wire format shared with Python's `ListedResult`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ListedResult {
    pub(super) id: String,
    agent: ChannelId,
    depth: u32,
    result: PostedResult,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct PostedResult {
    body: String,
    metadata: Metadata,
    channel_type: ChannelType,
}

impl ListedResult {
    pub(crate) fn new(
        id: String,
        agent: ChannelId,
        depth: u32,
        body: String,
        metadata: Metadata,
        channel_type: ChannelType,
    ) -> Self {
        Self {
            id,
            agent,
            depth,
            result: PostedResult {
                body,
                metadata,
                channel_type,
            },
        }
    }

    pub(crate) async fn commit<S: ConversationStore>(
        &self,
        kit: &RoomKit<S>,
        room: &RoomId,
    ) -> Result<(), RoomKitError> {
        if kit.inner.tasks.is_closing() {
            return Err(RoomKitError::KitClosed);
        }
        let options = SendEventOptions {
            chain_depth: self.depth,
            metadata: self.result.metadata.clone(),
            addressed_to: Some(Vec::new()),
            idempotency_key: Some(self.id.clone()),
            ..SendEventOptions::default()
        };
        let text = roomkit_core::model::TextContent::new(self.result.body.clone());
        match kit.send_event(room, &self.agent, text, options).await {
            Ok(_) => Ok(()),
            Err(RoomKitError::ChannelNotFound { .. }) => {
                if !kit
                    .store()
                    .check_idempotency(room, &self.id, Some(&self.agent))
                    .await?
                {
                    tracing::warn!(result = %self.id, %room, "the posting agent was detached");
                }
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

async fn load<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: &RoomId,
) -> Result<Vec<ListedResult>, RoomKitError> {
    let Some(mut state) = kit.store().get_private_state(room, KEY).await? else {
        return Ok(Vec::new());
    };
    let Some(results) = state.shift_remove("results") else {
        return Ok(Vec::new());
    };
    serde_json::from_value(results).map_err(|error| RoomKitError::Value(error.to_string()))
}

async fn save<S: ConversationStore>(
    kit: &RoomKit<S>,
    room: &RoomId,
    results: &[ListedResult],
) -> Result<(), RoomKitError> {
    let value = if results.is_empty() {
        None
    } else {
        let array = serde_json::to_value(results)
            .map_err(|error| RoomKitError::Value(error.to_string()))?;
        Some(Metadata::from_iter([("results".to_owned(), array)]))
    };
    kit.store().set_private_state(room, KEY, value).await?;
    Ok(())
}

impl<S: ConversationStore> DiscussionRoom<S> {
    pub(super) fn holds_result(&self, id: &str) -> bool {
        self.state().posts.iter().any(|post| post.id == id)
    }

    pub(super) async fn queue_result(&self, post: ListedResult) -> Result<bool, RoomKitError> {
        if !self.gives_turns() || !self.config().agents.contains(&post.agent) {
            return Ok(false);
        }
        let kit = self.kit()?;
        let section = Section::enter(&kit.inner.locks, &self.room_id).await?;
        let queued = section.scope(self.keep_result(&kit, &post)).await?;
        drop(section);
        if queued {
            self.fire(SpeakQueueChange::Queued, vec![post.agent], Some(post.id));
            self.rouse();
        } else {
            self.post_later(post.id);
        }
        Ok(true)
    }

    /// The private write precedes the public queue change under the same lock.
    async fn keep_result(
        &self,
        kit: &RoomKit<S>,
        post: &ListedResult,
    ) -> Result<bool, RoomKitError> {
        let room = kit.store().get_room(&self.room_id).await?;
        if room
            .as_ref()
            .and_then(|room| DiscussionConfig::stored(&room.metadata))
            .is_some()
        {
            let mut list = load(kit, &self.room_id).await?;
            if !list.iter().any(|item| item.id == post.id) {
                list.push(post.clone());
                save(kit, &self.room_id, &list).await?;
            }
        }
        self.edit(kit, |state, live| {
            live.posts.push(post.clone());
            if !live.stored || live.closed || state.over {
                return false;
            }
            state.queue_instruction(
                &post.agent,
                &post.id,
                post.depth,
                Some(self.me.clone()),
                true,
            );
            true
        })
        .await
    }

    /// The driver owns the turn, but the kit owns its write. Cutting the
    /// driver leaves an in-flight post free to finish, keyed for replay.
    pub(super) async fn post_turn(&self, entry: &Entry) {
        let Some(id) = entry.instruction.as_ref() else {
            return;
        };
        if let Some(task) = self.start_post(id.clone(), false) {
            drop(task.await);
        }
    }

    pub(super) fn post_later(&self, id: String) {
        drop(self.start_post(id, true));
    }

    fn start_post(&self, id: String, wait: bool) -> Option<tokio::task::JoinHandle<()>> {
        let kit = self.kit.upgrade()?;
        let room = self.this.upgrade()?;
        if kit.inner.tasks.is_closing() {
            return None;
        }
        let tasks = Arc::clone(&kit.inner.tasks);
        tasks.spawn_alone(Kind::Turn, async move {
            while wait && room.state().turn.is_some() {
                if kit.inner.tasks.is_closing() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            if let Err(error) = room.post_once(&kit, &id).await {
                tracing::warn!(result = %id, %error, "the result remains listed for uninstall");
            }
        })
    }

    async fn post_once(&self, kit: &RoomKit<S>, id: &str) -> Result<(), RoomKitError> {
        let post = {
            let mut live = self.state();
            let Some(index) = live.posts.iter().position(|item| item.id == id) else {
                return Ok(());
            };
            live.posts.remove(index)
        };
        post.commit(kit, &self.room_id).await?;
        let section = Section::enter(&kit.inner.locks, &self.room_id).await?;
        section
            .scope(async {
                let mut list = load(kit, &self.room_id).await?;
                let before = list.len();
                list.retain(|item| item.id != id);
                if list.len() != before {
                    save(kit, &self.room_id, &list).await?;
                }
                Ok(())
            })
            .await
    }

    /// Transfer private state to a guard before removing the configuration.
    pub(super) async fn take_listed(
        &self,
        kit: &RoomKit<S>,
    ) -> Result<UninstallPosts<'_, S>, RoomKitError> {
        let list = load(kit, &self.room_id).await?;
        if !list.is_empty() {
            save(kit, &self.room_id, &[]).await?;
        }
        Ok(UninstallPosts {
            room: self,
            posts: list.into(),
        })
    }
}

/// Once the list leaves private storage, a cancelled uninstall must hand
/// the unfinished tail back to the kit, including any commit in flight.
pub(super) struct UninstallPosts<'a, S: ConversationStore> {
    room: &'a DiscussionRoom<S>,
    posts: VecDeque<ListedResult>,
}

impl<S: ConversationStore> UninstallPosts<'_, S> {
    pub(super) async fn finish(mut self, kit: &RoomKit<S>) {
        for post in std::mem::take(&mut self.room.state().posts) {
            if !self.posts.iter().any(|item| item.id == post.id) {
                self.posts.push_back(post);
            }
        }
        while let Some(post) = self.posts.front() {
            if let Err(error) = post.commit(kit, &self.room.room_id).await {
                tracing::warn!(result = %post.id, %error, "could not post a result before detaching its agent");
            }
            self.posts.pop_front();
        }
    }
}

impl<S: ConversationStore> Drop for UninstallPosts<'_, S> {
    fn drop(&mut self) {
        for post in self.posts.drain(..) {
            let id = post.id.clone();
            let mut live = self.room.state();
            if !live.posts.iter().any(|item| item.id == id) {
                live.posts.push(post);
            }
            drop(live);
            self.room.post_later(id);
        }
    }
}
