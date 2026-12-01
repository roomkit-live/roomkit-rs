//! The connected MCP provider is a tool source: a channel given it among
//! its tools reads its tools again at the start of each turn (RFC §21.2).

use std::future::Future;
use std::pin::Pin;

use roomkit::ChannelError;
use roomkit_ai::{AiTool, ToolHandler, ToolSource};

use crate::{AsToolHandlerOptions, McpToolProvider};

impl ToolSource for McpToolProvider {
    fn current_tools(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AiTool>, ChannelError>> + Send + '_>> {
        Box::pin(async move { Ok(Self::current_tools(self).await?) })
    }

    /// The provider's handler with its defaults, as Python's protocol asks
    /// for `as_tool_handler()`.
    fn as_tool_handler(&self) -> Result<ToolHandler, ChannelError> {
        Ok(Self::as_tool_handler(
            self,
            AsToolHandlerOptions::default(),
        )?)
    }
}
