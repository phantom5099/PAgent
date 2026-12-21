//! 技能发现与 MCP 服务器设置，磁盘 I/O 由阻塞池执行。

use std::collections::BTreeMap;

use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path as AxumPath, Query, State, rejection::JsonRejection},
};
use pagent::{
    AssembledRuntime,
    mcp::{
        McpConnectionState, McpScope, McpServerConfig, McpServerConfigInit, McpServerEntry,
        McpServerName, McpTransport, McpUrl,
    },
    sessions::WorkspacePath,
    skills::{SkillScope, SkillSummary},
};
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::{error::ApiError, middleware::RequestId};

/// 只在省略 `cwd` 时选择全局，避免把无效的项目路径或拼错的参数当作全局操作。
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ScopeQuery {
    cwd: Option<WorkspacePath>,
}

/// 单个技能摘要对外响应体。
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SkillSummaryResponse {
    name: String,
    description: String,
    skill_path: String,
    source: String,
}

impl From<SkillSummary> for SkillSummaryResponse {
    fn from(s: SkillSummary) -> Self {
        Self {
            name: s.name.as_str().to_owned(),
            description: s.description,
            skill_path: s.skill_path.display().to_string(),
            source: s.source.as_str().to_owned(),
        }
    }
}

/// 创建或更新 MCP 服务器配置的请求体（闭合传输枚举防止 `command` 与 `url` 非法混用）。
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct UpsertMcpServerRequest {
    name: String,
    #[serde(default = "default_enabled")]
    enabled: bool,
    transport: WireMcpTransport,
    #[serde(default)]
    concurrency: Option<usize>,
    #[serde(default = "default_enabled")]
    auto_reconnect: bool,
}

/// 对外 wire MCP 传输方式闭合枚举。
#[derive(Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
enum WireMcpTransport {
    /// 本地 Stdio 子进程传输。
    Stdio {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
    },
    /// 远端 Streamable HTTP 传输。
    Http {
        url: String,
        #[serde(default)]
        headers: BTreeMap<String, String>,
    },
}

/// 单个 MCP 服务器连接状态对外闭合枚举（字段统一 `camelCase`）。
#[derive(Clone, Debug, Serialize)]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireMcpConnectionState {
    /// 已禁用。
    Disabled,
    /// 已启用但尚未懒连接。
    Idle,
    /// 已连接并发现远端工具。
    Connected {
        /// 已发现的远端工具总数。
        tool_count: usize,
    },
}

/// 单个 MCP 服务器设置条目对外响应体。
#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct McpServerEntryResponse {
    name: String,
    enabled: bool,
    transport: WireMcpTransport,
    concurrency: usize,
    auto_reconnect: bool,
    source: String,
    has_project_override: bool,
    connection: WireMcpConnectionState,
}

impl From<McpServerEntry> for McpServerEntryResponse {
    fn from(entry: McpServerEntry) -> Self {
        let transport = match entry.config.transport() {
            McpTransport::Stdio { command, args, env } => WireMcpTransport::Stdio {
                command: command.clone(),
                args: args.clone(),
                env: env.clone(),
            },
            McpTransport::Http { url, headers } => WireMcpTransport::Http {
                url: url.as_str().to_owned(),
                headers: headers.clone(),
            },
        };
        let connection = match entry.connection {
            McpConnectionState::Disabled => WireMcpConnectionState::Disabled,
            McpConnectionState::Idle => WireMcpConnectionState::Idle,
            McpConnectionState::Connected { tool_count } => {
                WireMcpConnectionState::Connected { tool_count }
            }
        };
        Self {
            name: entry.config.name().as_str().to_owned(),
            enabled: entry.config.enabled(),
            transport,
            concurrency: entry.config.concurrency(),
            auto_reconnect: entry.config.auto_reconnect(),
            source: entry.source.as_str().to_owned(),
            has_project_override: entry.has_project_override,
            connection,
        }
    }
}

/// 设置变更成功确认响应体。
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SettingsOkResponse {
    ok: bool,
}

/// 切换 MCP 服务器启停请求体。
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SetMcpEnabledRequest {
    enabled: bool,
}

/// `GET /api/settings/skills`：列出全局或指定工作区的全部技能摘要。
pub(super) async fn list_skills(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Query(query): Query<ScopeQuery>,
) -> Result<Json<Vec<SkillSummaryResponse>>, ApiError> {
    let scope = match query.cwd {
        None => SkillScope::Global,
        Some(cwd) => SkillScope::Workspace(cwd.as_path().to_owned()),
    };
    let list = task::spawn_blocking(move || deps.skills().list_skills(&scope))
        .await
        .map_err(|err| {
            ApiError::internal(
                format!("skill list worker failed: {err}"),
                request_id.clone(),
            )
        })?
        .map_err(|err| ApiError::from_skill(&err, request_id))?;
    Ok(Json(
        list.into_iter().map(SkillSummaryResponse::from).collect(),
    ))
}

/// `GET /api/settings/mcp`：列出当前作用域生效的全部 MCP 服务器及闭合连接状态。
pub(super) async fn list_mcp_servers(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Query(query): Query<ScopeQuery>,
) -> Result<Json<Vec<McpServerEntryResponse>>, ApiError> {
    let scope = query.mcp_scope();
    let entries = task::spawn_blocking(move || deps.mcp().list_servers(&scope))
        .await
        .map_err(|err| {
            ApiError::internal(format!("mcp list worker failed: {err}"), request_id.clone())
        })?
        .map_err(|err| ApiError::from_mcp(&err, request_id))?;
    Ok(Json(
        entries
            .into_iter()
            .map(McpServerEntryResponse::from)
            .collect(),
    ))
}

/// `POST /api/settings/mcp`：新增一台 MCP 服务器配置（项目覆盖同名全局项时自动断开旧连接）。
pub(super) async fn create_mcp_server(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Query(query): Query<ScopeQuery>,
    input: Result<Json<UpsertMcpServerRequest>, JsonRejection>,
) -> axum::response::Result<Json<SettingsOkResponse>> {
    let req = mcp_request(input)?;
    let scope = query.mcp_scope();
    let cfg = parse_mcp_config(req, &request_id)?;
    deps.mcp()
        .create_server(&scope, cfg)
        .await
        .map_err(|err| ApiError::from_mcp(&err, request_id))?;
    Ok(Json(SettingsOkResponse { ok: true }))
}

/// `PUT /api/settings/mcp/{name}`：更新指定 MCP 服务器配置并断开旧连接。
pub(super) async fn update_mcp_server(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    AxumPath(raw_name): AxumPath<String>,
    Query(query): Query<ScopeQuery>,
    input: Result<Json<UpsertMcpServerRequest>, JsonRejection>,
) -> axum::response::Result<Json<SettingsOkResponse>> {
    let req = mcp_request(input)?;
    let scope = query.mcp_scope();
    let target = McpServerName::parse(&raw_name)
        .map_err(|err| ApiError::from_mcp(&err, request_id.clone()))?;
    let cfg = parse_mcp_config(req, &request_id)?;
    deps.mcp()
        .update_server(&scope, &target, cfg)
        .await
        .map_err(|err| ApiError::from_mcp(&err, request_id))?;
    Ok(Json(SettingsOkResponse { ok: true }))
}

/// `DELETE /api/settings/mcp/{name}`：由 `Bytes` 提取器执行路由的零字节限制，避免误用正文指定作用域。
pub(super) async fn delete_mcp_server(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    AxumPath(raw_name): AxumPath<String>,
    Query(query): Query<ScopeQuery>,
    _: Bytes,
) -> Result<Json<SettingsOkResponse>, ApiError> {
    let scope = query.mcp_scope();
    let target = McpServerName::parse(&raw_name)
        .map_err(|err| ApiError::from_mcp(&err, request_id.clone()))?;
    deps.mcp()
        .delete_server(&scope, &target)
        .await
        .map_err(|err| ApiError::from_mcp(&err, request_id))?;
    Ok(Json(SettingsOkResponse { ok: true }))
}

/// `POST /api/settings/mcp/{name}/enabled`：启停指定 MCP 服务器。
pub(super) async fn set_mcp_server_enabled(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    AxumPath(raw_name): AxumPath<String>,
    Query(query): Query<ScopeQuery>,
    input: Result<Json<SetMcpEnabledRequest>, JsonRejection>,
) -> axum::response::Result<Json<SettingsOkResponse>> {
    let req = mcp_request(input)?;
    let scope = query.mcp_scope();
    let target = McpServerName::parse(&raw_name)
        .map_err(|err| ApiError::from_mcp(&err, request_id.clone()))?;
    deps.mcp()
        .set_server_enabled(&scope, &target, req.enabled)
        .await
        .map_err(|err| ApiError::from_mcp(&err, request_id))?;
    Ok(Json(SettingsOkResponse { ok: true }))
}

impl ScopeQuery {
    fn mcp_scope(&self) -> McpScope {
        match &self.cwd {
            None => McpScope::Global,
            Some(cwd) => McpScope::Workspace(cwd.as_path().to_owned()),
        }
    }
}

fn mcp_request<T>(input: Result<Json<T>, JsonRejection>) -> axum::response::Result<T> {
    // 默认解析错误可能包含请求头或环境变量的原始值。
    let Json(req) = input.map_err(|err| (err.status(), "Invalid MCP request"))?;
    Ok(req)
}

fn parse_mcp_config(
    req: UpsertMcpServerRequest,
    request_id: &RequestId,
) -> Result<McpServerConfig, ApiError> {
    let name = McpServerName::parse(&req.name)
        .map_err(|err| ApiError::from_mcp(&err, request_id.clone()))?;
    let transport = match req.transport {
        WireMcpTransport::Stdio { command, args, env } => {
            McpTransport::Stdio { command, args, env }
        }
        WireMcpTransport::Http { url, headers } => McpTransport::Http {
            url: McpUrl::parse(&url).map_err(|err| ApiError::from_mcp(&err, request_id.clone()))?,
            headers,
        },
    };
    McpServerConfig::new(McpServerConfigInit {
        name,
        enabled: req.enabled,
        transport,
        concurrency: req.concurrency,
        auto_reconnect: req.auto_reconnect,
    })
    .map_err(|err| ApiError::from_mcp(&err, request_id.clone()))
}

const fn default_enabled() -> bool {
    true
}
