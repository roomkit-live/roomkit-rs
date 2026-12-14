//! Preserve SDK request/result handling while legacy callers own queued writes.
//!
//! A request its caller gives up on once it is sent, at its deadline or
//! dropped, tells the server with `notifications/cancelled`, the reason its
//! caller's, as Python's SDK does on every transport (RMK-2210); legacy SSE
//! does it through its writer's queue.

use rmcp::model::{
    CallToolRequestParams, CancelledNotification, CancelledNotificationParam, ClientNotification,
    ClientRequest, RequestId, ServerResult,
};
use rmcp::service::{Peer, PeerRequestOptions, RoleClient, ServiceError};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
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
/// Python's SDK writes a request's cancellation before its caller's call
/// returns; a drop cannot wait, so the connection's next request does: the
/// server learns of a request given up before what follows it, on a
/// transport that posts each message on its own as on one that writes them
/// in turn.
#[derive(Default)]
pub(crate) struct Cancellations {
    pending: AtomicUsize,
    written: Notify,
}

impl Cancellations {
    /// Waits for the cancellations left to be written.
    async fn written(&self) {
        loop {
            let written = self.written.notified();
            if self.pending.load(Ordering::Acquire) == 0 {
                return;
            }
            written.await;
        }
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
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let params = CancelledNotificationParam::new(Some(id), Some(CANCELLED.into()));
        let notification =
            ClientNotification::CancelledNotification(CancelledNotification::new(params));
        let peer = self.peer.clone();
        let cancellations = Arc::clone(&self.cancellations);
        cancellations.pending.fetch_add(1, Ordering::AcqRel);
        runtime.spawn(async move {
            // A connection closed has no server left to tell.
            let _told =
                tokio::time::timeout(CANCELLATION_WAIT, peer.send_notification(notification)).await;
            cancellations.pending.fetch_sub(1, Ordering::AcqRel);
            cancellations.written.notify_waiters();
        });
    }
}
