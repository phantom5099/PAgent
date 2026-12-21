//! 校验 MCP 配置并描述生效来源和连接状态。传输参数的调试输出隐藏凭据值。

use std::{collections::BTreeMap, fmt, path::PathBuf};

use reqwest::{
    Url,
    header::{HeaderName, HeaderValue},
};

use crate::error::McpError;

const MAX_SERVER_NAME_LEN: usize = 64;
/// 默认单服务器最大并发工具调用数。
pub(crate) const DEFAULT_CONCURRENCY: usize = 3;
/// 单服务器允许配置的最大并发数上限。
pub(crate) const MAX_CONCURRENCY: usize = 16;

/// 铅封的 MCP 服务器名称（1–64 位 ASCII 字母/数字/连字符/下划线）。
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct McpServerName(String);

impl McpServerName {
    /// 解析并校验 MCP 服务器名称。
    pub fn parse(raw: &str) -> Result<Self, McpError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.len() > MAX_SERVER_NAME_LEN {
            return Err(McpError::InvalidName {
                reason: format!("server name must be 1..={MAX_SERVER_NAME_LEN} ASCII characters"),
            });
        }
        if !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(McpError::InvalidName {
                reason: "server name may only contain ASCII letters, digits, '-' and '_'"
                    .to_owned(),
            });
        }
        Ok(Self(trimmed.to_owned()))
    }

    /// 返回底层只读字符串切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for McpServerName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// 铅封的 MCP HTTP 端点 URL（仅允许 `http` / `https` 且必须具备有效主机名、禁止内嵌凭据）。
#[derive(Clone, PartialEq, Eq)]
pub struct McpUrl(Url);

impl fmt::Debug for McpUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("McpUrl")
            .field(&self.0.origin().ascii_serialization())
            .finish()
    }
}

impl McpUrl {
    /// 检查地址语法和协议，禁止内嵌凭据。解析成功不表示目标可以访问，地址拦截和 DNS 校验在发包时执行。
    pub fn parse(raw: &str) -> Result<Self, McpError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
            return Err(McpError::InvalidUrl {
                reason: "URL must be non-empty and free of control characters".to_owned(),
            });
        }
        let parsed = Url::parse(trimmed).map_err(|err| McpError::InvalidUrl {
            reason: format!("malformed URL: {err}"),
        })?;
        Self::from_url(parsed)
    }

    pub(crate) fn from_url(parsed: Url) -> Result<Self, McpError> {
        match parsed.scheme() {
            "http" | "https" => {}
            other => {
                return Err(McpError::InvalidUrl {
                    reason: format!(
                        "unsupported scheme '{other}'; only http and https are allowed"
                    ),
                });
            }
        }
        if parsed.host_str().is_none() {
            return Err(McpError::InvalidUrl {
                reason: "URL must specify a host".to_owned(),
            });
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(McpError::InvalidUrl {
                reason: "URL must not embed userinfo credentials".to_owned(),
            });
        }
        Ok(Self(parsed))
    }

    /// 借用完整 URL，可能包含敏感路径或查询参数。诊断时应使用仅显示源站的 `Debug`。
    #[must_use]
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }

    pub(crate) fn as_url(&self) -> &Url {
        &self.0
    }
}

/// MCP 传输方式（闭合带载荷枚举，手写脱敏 `Debug` 不打印 `env` / `headers` 凭据值）。
#[derive(Clone, PartialEq, Eq)]
pub enum McpTransport {
    /// 本地子进程 Stdio JSON-RPC 2.0（经 `sandbox::spawn_process` 启动）。
    Stdio {
        /// 可执行程序名或路径。
        command: String,
        /// 命令行参数列表。
        args: Vec<String>,
        /// 附加环境变量映射。
        env: BTreeMap<String, String>,
    },
    /// 远端 Streamable HTTP JSON-RPC 2.0（每跳执行解析后 IP SSRF 校验）。
    Http {
        /// 规范化端点 URL。
        url: McpUrl,
        /// 附加请求头映射。
        headers: BTreeMap<String, String>,
    },
}

impl fmt::Debug for McpTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stdio { command, args, env } => {
                let keys: Vec<&str> = env.keys().map(String::as_str).collect();
                f.debug_struct("Stdio")
                    .field("command", command)
                    .field("args_len", &args.len())
                    .field("env_keys", &keys)
                    .finish()
            }
            Self::Http { url, headers } => {
                let keys: Vec<&str> = headers.keys().map(String::as_str).collect();
                f.debug_struct("Http")
                    .field("url", url)
                    .field("header_keys", &keys)
                    .finish()
            }
        }
    }
}

/// 构造 [`McpServerConfig`] 的聚合输入参数（唯一校验构造入口）。
pub struct McpServerConfigInit {
    /// 服务器唯一名称。
    pub name: McpServerName,
    /// 是否启用。
    pub enabled: bool,
    /// 传输方式与对应参数。
    pub transport: McpTransport,
    /// 可选并发上限（缺省时由 `mcp` 内部归为默认值 `3`，并截断至 `1..=16`）。
    pub concurrency: Option<usize>,
    /// 断连后是否允许自动重连。
    pub auto_reconnect: bool,
}

/// 经入口一次性校验铅封的 MCP 服务器领域配置（字段私有，调用方不可绕过校验直接构造）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpServerConfig {
    name: McpServerName,
    enabled: bool,
    transport: McpTransport,
    concurrency: usize,
    auto_reconnect: bool,
}

impl McpServerConfig {
    /// 检查 Stdio 命令、参数与环境变量，或 HTTP 请求头。非法传输参数返回 [`McpError::InvalidConfig`]。
    /// 并发上限默认为 3，超出 `1..=16` 时调整到最近的边界值。
    pub fn new(init: McpServerConfigInit) -> Result<Self, McpError> {
        let concurrency = init
            .concurrency
            .unwrap_or(DEFAULT_CONCURRENCY)
            .clamp(1, MAX_CONCURRENCY);
        validate_transport(&init.transport)?;
        Ok(Self {
            name: init.name,
            enabled: init.enabled,
            transport: init.transport,
            concurrency,
            auto_reconnect: init.auto_reconnect,
        })
    }

    /// 返回服务器名称。
    #[must_use]
    pub const fn name(&self) -> &McpServerName {
        &self.name
    }

    /// 返回是否启用。
    #[must_use]
    pub const fn enabled(&self) -> bool {
        self.enabled
    }

    /// 返回传输方式。
    #[must_use]
    pub const fn transport(&self) -> &McpTransport {
        &self.transport
    }

    /// 返回单服务器最大并发调用数（保证处于 `1..=16`）。
    #[must_use]
    pub const fn concurrency(&self) -> usize {
        self.concurrency
    }

    /// 返回断连后是否自动重连。
    #[must_use]
    pub const fn auto_reconnect(&self) -> bool {
        self.auto_reconnect
    }

    pub(crate) fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }
}

fn validate_transport(transport: &McpTransport) -> Result<(), McpError> {
    match transport {
        McpTransport::Stdio { command, args, env } => {
            if command.trim().is_empty() || command.contains('\0') {
                return Err(McpError::InvalidConfig {
                    reason: "stdio command must be non-empty and contain no NUL bytes".to_owned(),
                });
            }
            if args.iter().any(|a| a.contains('\0')) {
                return Err(McpError::InvalidConfig {
                    reason: "stdio arguments must not contain NUL bytes".to_owned(),
                });
            }
            for (k, v) in env {
                if k.is_empty() || k.contains('=') || k.contains('\0') || v.contains('\0') {
                    return Err(McpError::InvalidConfig {
                        reason: format!("invalid stdio env key '{k}'"),
                    });
                }
            }
        }
        McpTransport::Http { url: _, headers } => {
            for (k, v) in headers {
                HeaderName::from_bytes(k.as_bytes()).map_err(|err| McpError::InvalidConfig {
                    reason: format!("invalid HTTP header name '{k}': {err}"),
                })?;
                HeaderValue::from_str(v).map_err(|err| McpError::InvalidConfig {
                    reason: format!("invalid HTTP header value for '{k}': {err}"),
                })?;
            }
        }
    }
    Ok(())
}

/// MCP 配置作用域（闭合枚举）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum McpScope {
    /// 全局作用域（`<data_dir>/mcp.json`）。
    Global,
    /// 工作区作用域（合并全局与 `<cwd>/.pagent/mcp.json`）。
    Workspace(PathBuf),
}

/// MCP 配置来源层级（闭合枚举）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpSource {
    /// 全局配置。
    Global,
    /// 项目工作区配置。
    Project,
}

impl McpSource {
    /// 返回稳定字符串表示。
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Global => "global",
            Self::Project => "project",
        }
    }
}

/// 当前查询作用域下的服务器状态。查询本身不探测远端是否仍可访问。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpConnectionState {
    /// 已禁用。
    Disabled,
    /// 已启用，但本次查询没有匹配的活动连接。
    Idle,
    /// 已连接并完成工具目录发现。
    Connected {
        /// 已发现的远端工具总数。
        tool_count: usize,
    },
}

/// 合并后的单台 MCP 服务器条目视图（供设置接口与状态查询使用）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct McpServerEntry {
    /// 生效配置。
    pub config: McpServerConfig,
    /// 生效来源。
    pub source: McpSource,
    /// 是否覆盖了同名全局条目。
    pub has_project_override: bool,
    /// 当前闭合连接状态。
    pub connection: McpConnectionState,
}

/// 远端 MCP 服务器暴露的单个工具元数据（内部使用）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct McpRemoteTool {
    pub(crate) server: McpServerName,
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) input_schema_json: String,
    pub(crate) read_only_hint: bool,
}
