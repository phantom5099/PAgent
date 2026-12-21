//! 合并全局和项目 MCP 配置，按工作区复用本地 Stdio 或远端 HTTP 连接。
//!
//! [`McpManager`] 管理配置与连接。[`register_mcp_tools`] 向模型提供管理、检索和调用入口，
//! 由回合引擎分别判定联网与外部变更权限。

mod config;
mod error;
mod http;
mod jsonrpc;
mod pool;
mod stdio;
mod tools;
mod types;

#[cfg(test)]
mod tests;

pub use error::McpError;
pub use pool::McpManager;
pub use tools::register_mcp_tools;
pub use types::{
    McpConnectionState, McpScope, McpServerConfig, McpServerConfigInit, McpServerEntry,
    McpServerName, McpSource, McpTransport, McpUrl,
};
