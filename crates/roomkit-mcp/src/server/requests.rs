//! Preserve SDK request/result handling while legacy callers own queued writes.

use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, ClientRequest, ServerResult,
};
use rmcp::service::ServiceError;

use super::McpServer;
use crate::questions::settling::Answered;

impl McpServer {
    pub(crate) async fn host_request(
        &self,
        request: ClientRequest,
    ) -> Result<ServerResult, ServiceError> {
        #[cfg(feature = "http")]
        if let Some(writer) = &self.inner.legacy {
            return crate::http::legacy::request::send(&self.inner.peer, writer, request).await;
        }
        self.inner.peer.send_request(request).await
    }

    /// The server's answer to a tool call: its result, or, on a 2026-07-28
    /// connection, what it asks first.
    pub(super) async fn tool_request(
        &self,
        params: CallToolRequestParams,
    ) -> Result<Answered<CallToolResult>, ServiceError> {
        #[cfg(feature = "http")]
        if let Some(writer) = &self.inner.legacy {
            let request = ClientRequest::CallToolRequest(rmcp::model::CallToolRequest::new(params));
            let result =
                crate::http::legacy::request::send(&self.inner.peer, writer, request).await?;
            return if let ServerResult::CallToolResult(result) = result {
                Ok(Answered::Result(result))
            } else {
                Err(ServiceError::UnexpectedResponse)
            };
        }
        let asked = match self.inner.peer.call_tool_once(params).await? {
            CallToolResponse::Complete(result) => return Ok(Answered::Result(result)),
            CallToolResponse::InputRequired(shown) => crate::raw::carried(&shown),
            CallToolResponse::Task(_) | _ => None,
        };
        asked
            .map(Answered::InputRequired)
            .ok_or(ServiceError::UnexpectedResponse)
    }
}
