//! MCP 模块领域错误定义（擦除 `reqwest` 等第三方底层类型，保留 `#[source]` 链）。

use std::{error::Error, io};

use thiserror::Error;

/// `mcp` 模块闭合错误枚举。
#[derive(Debug, Error)]
pub enum McpError {
    /// 服务器名称非法。
    #[error("invalid MCP server name: {reason}")]
    InvalidName {
        /// 校验失败原因。
        reason: String,
    },
    /// HTTP URL 非法。
    #[error("invalid MCP server URL: {reason}")]
    InvalidUrl {
        /// 校验失败原因。
        reason: String,
    },
    /// 服务器配置非法。
    #[error("invalid MCP configuration: {reason}")]
    InvalidConfig {
        /// 校验失败原因。
        reason: String,
    },
    /// 同作用域下同名服务器已存在。
    #[error("MCP server '{name}' already exists")]
    AlreadyExists {
        /// 冲突的服务器名称。
        name: String,
    },
    /// 指定服务器不存在。
    #[error("MCP server '{name}' not found")]
    NotFound {
        /// 目标服务器名称。
        name: String,
    },
    /// 目标服务器已被禁用。
    #[error("MCP server '{name}' is disabled")]
    Disabled {
        /// 被禁用的服务器名称。
        name: String,
    },
    /// 目标地址解析到非公网/云元数据 IP 被 SSRF 防线拦截。
    #[error("MCP HTTP request blocked by SSRF policy: {reason}")]
    SsrfBlocked {
        /// 拦截原因（不含敏感请求体）。
        reason: String,
    },
    /// 受限沙箱无可用 OS runner（Fail-Closed）。
    #[error("SANDBOX_UNAVAILABLE: {reason}")]
    SandboxUnavailable {
        /// 不可用原因。
        reason: String,
    },
    /// 传输层故障（子进程启动/管道断开/HTTP 请求失败）。
    #[error("MCP transport error for '{server}': {message}")]
    Transport {
        /// 服务器名称。
        server: String,
        /// 脱敏错误摘要。
        message: String,
        /// 底层原因链。
        #[source]
        source: Option<Box<dyn Error + Send + Sync>>,
    },
    /// JSON-RPC 2.0 协议或远端工具执行错误。
    #[error("MCP protocol error for '{server}': {message}")]
    Protocol {
        /// 服务器名称。
        server: String,
        /// 协议错误信息。
        message: String,
    },
    /// 连接或工具调用超时。
    #[error("MCP operation timed out for '{server}'")]
    Timeout {
        /// 服务器名称。
        server: String,
    },
    /// 请求被取消令牌中止。
    #[error("MCP operation cancelled")]
    Cancelled,
    /// 配置文件读写或原子落盘失败。
    #[error("MCP I/O failed during {context}: {source}")]
    Io {
        /// 操作上下文。
        context: &'static str,
        /// 底层系统错误。
        #[source]
        source: io::Error,
    },
}
