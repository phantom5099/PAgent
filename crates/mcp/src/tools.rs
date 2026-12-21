//! MCP 模型工具：`manage_mcp`（≤15 内联 / >15 降级）、`mcp_search`（先排序再截断）与动态并发分类 `mcp_call`。

use std::{path::Path, sync::Arc};

use serde::Deserialize;
use serde_json::Value;
use tool::{
    Access, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistryBuilder,
    ToolSpec,
};

use crate::{
    pool::{ConnectIntent, McpManager},
    types::{McpConnectionState, McpRemoteTool, McpScope, McpServerName},
};

/// 超过该工具总数阈值时，`manage_mcp` 降级为摘要模式并提示改用 `mcp_search`。
pub(crate) const INLINE_TOOL_THRESHOLD: usize = 15;
const DEFAULT_SEARCH_LIMIT: usize = 10;
const MAX_SEARCH_LIMIT: usize = 25;

const MANAGE_MCP_SCHEMA: &str = r#"{"type":"object","properties":{"action":{"type":"string","enum":["status","connect","disconnect","reconnect","list_tools"]},"server":{"type":"string","description":"Target MCP server name (required for connect/disconnect/reconnect)"}},"required":["action"],"additionalProperties":false}"#;
const MCP_SEARCH_SCHEMA: &str = r#"{"type":"object","properties":{"query":{"type":"string","description":"Keyword to match against MCP tool names and descriptions"},"server":{"type":"string","description":"Optional MCP server name filter"},"limit":{"type":"integer","minimum":1,"maximum":25}},"required":["query"],"additionalProperties":false}"#;
const MCP_CALL_SCHEMA: &str = r#"{"type":"object","properties":{"server":{"type":"string","description":"Target MCP server name"},"tool":{"type":"string","description":"Remote MCP tool name"},"arguments":{"type":"object","description":"JSON arguments object passed to the remote MCP tool"}},"required":["server","tool"],"additionalProperties":false}"#;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum ManageAction {
    Status,
    Connect,
    Disconnect,
    Reconnect,
    ListTools,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ManageMcpArgs {
    action: ManageAction,
    #[serde(default)]
    server: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct McpSearchArgs {
    query: String,
    #[serde(default)]
    server: Option<String>,
    #[serde(default)]
    limit: Option<usize>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct McpCallArgs {
    server: String,
    tool: String,
    #[serde(default)]
    arguments: serde_json::Map<String, Value>,
}

#[derive(Deserialize)]
struct McpCallTargetHint {
    server: String,
    tool: String,
}

/// 管理 MCP 服务器连接状态与工具目录（≤15 内联完整定义，>15 降级为摘要引导使用 `mcp_search`）。
pub(crate) struct ManageMcpTool {
    manager: Arc<McpManager>,
}

impl ManageMcpTool {
    #[must_use]
    pub(crate) const fn new(manager: Arc<McpManager>) -> Self {
        Self { manager }
    }
}

impl Tool for ManageMcpTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "manage_mcp",
            description: "Inspect MCP server status, lazily connect/disconnect/reconnect servers, or list discovered MCP tools.",
            parameters_schema_json: MANAGE_MCP_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        Box::pin(async move {
            let args: ManageMcpArgs = serde_json::from_str(arguments_json)
                .map_err(|err| ToolOutcome::err(format!("invalid manage_mcp arguments: {err}")))?;
            match args.action {
                ManageAction::Status => {
                    Ok(PreparedCall::new(Access::Plain, move |ctx| async move {
                        self.handle_status(ctx.cwd()).await
                    }))
                }
                ManageAction::ListTools => {
                    Ok(PreparedCall::new(Access::Plain, move |ctx| async move {
                        self.handle_list_tools(ctx.cwd(), args.server.as_deref())
                    }))
                }
                ManageAction::Connect | ManageAction::Reconnect => {
                    let intent = if matches!(args.action, ManageAction::Reconnect) {
                        ConnectIntent::ExplicitReconnect
                    } else {
                        ConnectIntent::ExplicitConnect
                    };
                    let pending = self
                        .manager
                        .prepare_connection(&args.server_name()?, ctx, intent)
                        .await
                        .map_err(|err| ToolOutcome::err(err.to_string()))?;
                    let access = pending.access();
                    Ok(PreparedCall::new(access, move |ctx| async move {
                        match pending.connect(&ctx).await {
                            Ok(live) => ToolOutcome::ok(format_tool_catalog(live.tools())),
                            Err(err) => ToolOutcome::err(err.to_string()),
                        }
                    }))
                }
                ManageAction::Disconnect => {
                    let name = args.server_name()?;
                    Ok(PreparedCall::new(Access::Plain, move |ctx| async move {
                        if self.manager.disconnect_server(ctx.cwd(), &name).await {
                            ToolOutcome::ok(format!("disconnected MCP server '{name}'"))
                        } else {
                            ToolOutcome::ok(format!("MCP server '{name}' was not connected"))
                        }
                    }))
                }
            }
        })
    }
}

impl ManageMcpArgs {
    fn server_name(&self) -> Result<McpServerName, ToolOutcome> {
        let raw = self
            .server
            .as_deref()
            .ok_or_else(|| ToolOutcome::err("manage_mcp requires 'server' for this action"))?;
        McpServerName::parse(raw).map_err(|err| ToolOutcome::err(err.to_string()))
    }
}

impl ManageMcpTool {
    async fn handle_status(&self, cwd: &Path) -> ToolOutcome {
        let mgr = Arc::clone(&self.manager);
        let scope = McpScope::Workspace(cwd.to_path_buf());
        let entries = match tokio::task::spawn_blocking(move || mgr.list_servers(&scope)).await {
            Ok(Ok(list)) => list,
            Ok(Err(err)) => return ToolOutcome::err(err.to_string()),
            Err(err) => return ToolOutcome::err(format!("manage_mcp status worker failed: {err}")),
        };
        if entries.is_empty() {
            return ToolOutcome::ok("no MCP servers configured for this workspace");
        }
        let mut lines = Vec::with_capacity(entries.len());
        for entry in entries {
            let status = match entry.connection {
                McpConnectionState::Disabled => "disabled".to_owned(),
                McpConnectionState::Idle => "idle".to_owned(),
                McpConnectionState::Connected { tool_count } => {
                    format!("connected ({tool_count} tools)")
                }
            };
            lines.push(format!(
                "- {} [{}]: {status}",
                entry.config.name(),
                entry.source.as_str()
            ));
        }
        ToolOutcome::ok(lines.join("\n"))
    }

    fn handle_list_tools(&self, cwd: &Path, server_filter: Option<&str>) -> ToolOutcome {
        let parsed_filter = match server_filter {
            Some(raw) => match McpServerName::parse(raw) {
                Ok(n) => Some(n),
                Err(err) => return ToolOutcome::err(err.to_string()),
            },
            None => None,
        };
        let mut tools = self.manager.list_connected_tools(cwd);
        if let Some(ref filter) = parsed_filter {
            tools.retain(|t| &t.server == filter);
        }
        if tools.is_empty() {
            return ToolOutcome::ok(
                "no connected MCP tools available (call manage_mcp with action='connect' first)",
            );
        }
        ToolOutcome::ok(format_tool_catalog(&tools))
    }
}

/// 格式化 MCP 工具目录：总数 `<= 15` 完整内联，超过 `15` 降级为紧凑摘要引导使用 `mcp_search`。
pub(crate) fn format_tool_catalog(tools: &[McpRemoteTool]) -> String {
    if tools.is_empty() {
        return "connected MCP server exposed 0 tools".to_owned();
    }
    if tools.len() <= INLINE_TOOL_THRESHOLD {
        let mut lines = Vec::with_capacity(tools.len());
        for tool in tools {
            let mode = if tool.read_only_hint {
                "readOnly"
            } else {
                "mutating"
            };
            lines.push(format!(
                "- {}:{} [{mode}]: {}\n  schema: {}",
                tool.server, tool.name, tool.description, tool.input_schema_json
            ));
        }
        return lines.join("\n");
    }

    let mut lines = Vec::with_capacity(INLINE_TOOL_THRESHOLD + 2);
    lines.push(format!(
        "MCP tool catalog degraded ({} tools > inline limit {INLINE_TOOL_THRESHOLD}); use `mcp_search` to inspect schemas:",
        tools.len()
    ));
    for tool in tools.iter().take(INLINE_TOOL_THRESHOLD) {
        lines.push(format!("- {}:{}", tool.server, tool.name));
    }
    lines.push(format!(
        "... and {} more tool(s)",
        tools.len().saturating_sub(INLINE_TOOL_THRESHOLD)
    ));
    lines.join("\n")
}

/// 在已连接的 MCP 工具目录中按关键字检索工具定义（只读并发安全，先排序再截断）。
pub(crate) struct McpSearchTool {
    manager: Arc<McpManager>,
}

impl McpSearchTool {
    #[must_use]
    pub(crate) const fn new(manager: Arc<McpManager>) -> Self {
        Self { manager }
    }
}

impl Tool for McpSearchTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "mcp_search",
            description: "Search connected MCP tools by keyword and inspect their schemas.",
            parameters_schema_json: MCP_SEARCH_SCHEMA,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            let args: McpSearchArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid mcp_search arguments: {err}"));
                }
            };
            let filter = match args.server.as_deref() {
                Some(raw) => match McpServerName::parse(raw) {
                    Ok(n) => Some(n),
                    Err(err) => return ToolOutcome::err(err.to_string()),
                },
                None => None,
            };
            let query = args.query.trim().to_ascii_lowercase();
            let limit = args
                .limit
                .unwrap_or(DEFAULT_SEARCH_LIMIT)
                .clamp(1, MAX_SEARCH_LIMIT);

            let mut matches: Vec<McpRemoteTool> = self
                .manager
                .list_connected_tools(ctx.cwd())
                .into_iter()
                .filter(|t| filter.as_ref().is_none_or(|f| &t.server == f))
                .filter(|t| {
                    query.is_empty()
                        || t.name.to_ascii_lowercase().contains(&query)
                        || t.description.to_ascii_lowercase().contains(&query)
                })
                .collect();

            if matches.is_empty() {
                return ToolOutcome::ok("no matching connected MCP tools found");
            }
            // 先按 (server, name) 稳定排序，再截断至 limit
            matches.sort_by(|a, b| a.server.cmp(&b.server).then_with(|| a.name.cmp(&b.name)));
            matches.truncate(limit);

            let mut lines = Vec::with_capacity(matches.len());
            for tool in matches {
                let mode = if tool.read_only_hint {
                    "readOnly"
                } else {
                    "mutating"
                };
                lines.push(format!(
                    "- {}:{} [{mode}]: {}\n  schema: {}",
                    tool.server, tool.name, tool.description, tool.input_schema_json
                ));
            }
            ToolOutcome::ok(lines.join("\n"))
        })
    }
}

/// 调用远端 MCP 工具（单次解析连接、按 `readOnlyHint` 动态分类并发安全，缺省 Fail-Closed 串行）。
pub(crate) struct McpCallTool {
    manager: Arc<McpManager>,
}

impl McpCallTool {
    #[must_use]
    pub(crate) const fn new(manager: Arc<McpManager>) -> Self {
        Self { manager }
    }
}

impl Tool for McpCallTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "mcp_call",
            description: "Invoke a tool exposed by a configured MCP server.",
            parameters_schema_json: MCP_CALL_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn parallel_safe_for(&self, cwd: &Path, arguments_json: &str) -> bool {
        let Ok(hint) = serde_json::from_str::<McpCallTargetHint>(arguments_json) else {
            return false;
        };
        let Ok(server) = McpServerName::parse(&hint.server) else {
            return false;
        };
        self.manager
            .cached_tool_read_only_hint(cwd, &server, &hint.tool)
            == Some(true)
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        Box::pin(async move {
            let args: McpCallArgs = serde_json::from_str(arguments_json)
                .map_err(|err| ToolOutcome::err(format!("invalid mcp_call arguments: {err}")))?;
            let server = McpServerName::parse(&args.server)
                .map_err(|err| ToolOutcome::err(err.to_string()))?;
            let pending = self
                .manager
                .prepare_connection(&server, ctx, ConnectIntent::ImplicitCall)
                .await
                .map_err(|err| ToolOutcome::err(err.to_string()))?;
            let access = pending.access();
            Ok(PreparedCall::then(access, move |ctx| async move {
                let live = pending
                    .connect(&ctx)
                    .await
                    .map_err(|err| ToolOutcome::err(err.to_string()))?;
                // 并发提示来自缓存。只有实际握手的工具目录才能描述本次调用。
                let meta = live.find_tool(&args.tool).ok_or_else(|| {
                    ToolOutcome::err(format!("MCP tool '{server}:{}' not found", args.tool))
                })?;
                let access = if meta.read_only_hint {
                    Access::Plain
                } else {
                    Access::ExternalMutation
                };
                Ok(PreparedCall::new(access, move |ctx| async move {
                    match live
                        .invoke_tool(
                            &server,
                            &args.tool,
                            Value::Object(args.arguments),
                            ctx.cancel(),
                        )
                        .await
                    {
                        Ok(text) => ToolOutcome::ok(text),
                        Err(err) => ToolOutcome::err(err.to_string()),
                    }
                }))
            }))
        })
    }
}

/// 向工具注册表批量注册 `manage_mcp`、`mcp_search` 与 `mcp_call`。
pub fn register_mcp_tools(builder: &mut ToolRegistryBuilder, manager: Arc<McpManager>) {
    builder
        .register(ManageMcpTool::new(Arc::clone(&manager)))
        .register(McpSearchTool::new(Arc::clone(&manager)))
        .register(McpCallTool::new(manager));
}
