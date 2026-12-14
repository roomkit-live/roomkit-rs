//! Preserve SDK request/result handling while legacy callers own queued writes.
//!
//! A request its caller gives up on once it is sent, at its deadline or
//! dropped, tells the server with `notifications/cancelled`, the reason its
//! caller's, as Python's SDK does (RMK-2210); legacy SSE does it through its
//! writer's queue. On a 2026-07-28 Streamable HTTP connection the transport
//! closes the request's stream instead, that revision's signal, as Python's
//! does.

use rmcp::model::{
    CallToolRequestParams, CancelledNotification, CancelledNotificationParam, ClientNotification,
    ClientRequest, RequestId, ServerResult,
};
use rmcp::service::{Peer, PeerRequestOptions, RoleClient, ServiceError};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::runtime::Handle;
use tokio::sync::Notify;

use super::McpServer;
use crate::questions::settling::Answered;
use crate::tasks::{Called, gives_a_task};

impl McpServer {
    pub(crate) async fn host_request(
        &self,
        request: ClientRequest,
    ) -> Result<ServerResult, ServiceError> {
        #[cfg(feature = "http")]
        if let Some(writer) = &self.inner.legacy {
            return crate::http::legacy::request::send(&self.inner.peer, writer, request).await;
        }
        cancelled_on_drop(&self.inner.peer, &self.inner.cancellations, request).await
    }

    /// The server's answer to a tool call: its result, or, on a 2026-07-28
    /// connection, what it asks first or the task it runs the call as.
    pub(super) async fn tool_request(
        &self,
        params: CallToolRequestParams,
    ) -> Result<Answered<Called>, ServiceError> {
        let result = |result| Answered::Result(Called::Result(Box::new(result)));
        #[cfg(feature = "http")]
        if let Some(writer) = &self.inner.legacy {
            let request = ClientRequest::CallToolRequest(rmcp::model::CallToolRequest::new(params));
            let answer =
                crate::http::legacy::request::send(&self.inner.peer, writer, request).await?;
            return if let ServerResult::CallToolResult(answer) = answer {
                Ok(result(answer))
            } else {
                Err(ServiceError::UnexpectedResponse)
            };
        }
        let request = ClientRequest::CallToolRequest(rmcp::model::CallToolRequest::new(params));
        let answer =
            cancelled_on_drop(&self.inner.peer, &self.inner.cancellations, request).await?;
        // A task the SDK reads, or no call result: what the raw capture made
        // of an empty one.
        let given = if let ServerResult::InputRequiredResult(shown) = &answer {
            crate::raw::carried(shown)
        } else if let ServerResult::CallToolResult(answer) = answer {
            return Ok(result(answer));
        } else {
            None
        };
        let given = given.ok_or(ServiceError::UnexpectedResponse)?;
        Ok(if gives_a_task(&given) {
            let server = self.clone();
            Answered::Result(Called::Task { server, given })
        } else {
            Answered::InputRequired(given)
        })
    }
}

/// The reason a cancellation gives, Python's: its provider cancels a request
/// it gives up on as its caller.
const CANCELLED: &str = "caller cancelled";

/// How long a cancellation's write may take at most, as Python's SDK bounds
/// that courtesy write: past it, the connection's next request goes out.
const CANCELLATION_WAIT: Duration = Duration::from_secs(5);

/// The cancellations a connection's callers left, until each is written.
/// A drop cannot wait for its cancellation's write, so the connection's next
/// request and its close do, each write bounded by [`CANCELLATION_WAIT`]: the
/// server learns of a request given up before what the provider sends after
/// it, on a transport that posts each message on its own as on one that
/// writes them in turn. Python's provider has that order from its event
/// loop, which runs the abandoned call's cancellation first, and its one
/// write stream.
#[derive(Default)]
pub(crate) struct Cancellations {
    pending: AtomicUsize,
    written: Notify,
}

impl Cancellations {
    /// Waits for the cancellations left to be written, [`CANCELLATION_WAIT`]
    /// at most: a write whose task never runs holds nothing up past it.
    pub(super) async fn written(&self) {
        let _all = tokio::time::timeout(CANCELLATION_WAIT, self.all_written()).await;
    }

    async fn all_written(&self) {
        loop {
            let written = self.written.notified();
            if self.pending.load(Ordering::Acquire) == 0 {
                return;
            }
            written.await;
        }
    }

    /// Runs `write`, a cancellation's, on `runtime`, left to write until it
    /// ends or its task is dropped unrun, as by its runtime's shutdown: no
    /// request waits for a write that will never come.
    fn spawn(self: &Arc<Self>, runtime: &Handle, write: impl Future<Output = ()> + Send + 'static) {
        let left = Left::new(Arc::clone(self));
        runtime.spawn(async move {
            let _left = left;
            write.await;
        });
    }
}

/// A cancellation left to write, counted until dropped.
struct Left(Arc<Cancellations>);

impl Left {
    fn new(cancellations: Arc<Cancellations>) -> Self {
        cancellations.pending.fetch_add(1, Ordering::AcqRel);
        Self(cancellations)
    }
}

impl Drop for Left {
    fn drop(&mut self) {
        self.0.pending.fetch_sub(1, Ordering::AcqRel);
        self.0.written.notify_waiters();
    }
}

/// The server's answer to `request`, sent on `peer` once the cancellations
/// its earlier callers left are written; dropped before the answer comes, it
/// tells the server the request is cancelled.
async fn cancelled_on_drop(
    peer: &Peer<RoleClient>,
    cancellations: &Arc<Cancellations>,
    request: ClientRequest,
) -> Result<ServerResult, ServiceError> {
    cancellations.written().await;
    let handle = peer
        .send_request_with_option(request, PeerRequestOptions::no_options())
        .await?;
    let mut waiting = Abandoned {
        peer: peer.clone(),
        cancellations: Arc::clone(cancellations),
        id: Some(handle.id.clone()),
    };
    let answer = handle.await_response().await;
    waiting.id = None;
    answer
}

/// A sent request whose answer its caller waits for: dropped while it
/// still waits, it sends the server `notifications/cancelled` naming it.
struct Abandoned {
    peer: Peer<RoleClient>,
    cancellations: Arc<Cancellations>,
    id: Option<RequestId>,
}

impl Drop for Abandoned {
    fn drop(&mut self) {
        let Some(id) = self.id.take() else {
            return;
        };
        // A drop outside a runtime has no connection left to tell.
        let Ok(runtime) = Handle::try_current() else {
            return;
        };
        let params = CancelledNotificationParam::new(Some(id), Some(CANCELLED.into()));
        let notification =
            ClientNotification::CancelledNotification(CancelledNotification::new(params));
        let peer = self.peer.clone();
        self.cancellations.spawn(&runtime, async move {
            // A connection closed has no server left to tell.
            let _told =
                tokio::time::timeout(CANCELLATION_WAIT, peer.send_notification(notification)).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A cancellation whose task its runtime drops unrun is waited for no
    /// more: the connection's next request goes out.
    #[test]
    fn a_cancellation_dropped_unwritten_is_waited_for_no_more() {
        let cancellations = Arc::new(Cancellations::default());
        let gone = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        cancellations.spawn(gone.handle(), std::future::pending());
        drop(gone);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let written = runtime.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), cancellations.written()).await
        });
        assert!(written.is_ok());
    }

    /// A cancellation whose task never runs holds the connection's next
    /// request, and its close, [`CANCELLATION_WAIT`] at most.
    #[tokio::test(start_paused = true)]
    async fn a_cancellation_never_run_holds_nothing_up_past_its_bound() {
        let cancellations = Arc::new(Cancellations::default());
        let idle = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        cancellations.spawn(idle.handle(), std::future::pending());
        let started = tokio::time::Instant::now();
        let written = tokio::time::timeout(Duration::from_secs(60), cancellations.written()).await;
        assert_eq!(
            (written.is_ok(), started.elapsed()),
            (true, CANCELLATION_WAIT)
        );
        idle.shutdown_background();
    }
}
