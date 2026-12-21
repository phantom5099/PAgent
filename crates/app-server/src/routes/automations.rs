//! 定时自动化（5 段 Cron）HTTP CRUD 与手动触发薄路由（同步落盘均卸载至阻塞池）。

use axum::{
    Extension, Json,
    extract::{Path, State},
};
use pagent::{
    AssembledRuntime,
    automations::{
        AutomationEntry, AutomationId, CreateAutomationInput, CronExpr, UpdateAutomationInput,
    },
    sessions::WorkspacePath,
};
use serde::{Deserialize, Serialize};
use tokio::task;

use crate::{
    error::ApiError, middleware::RequestId, routes::RequestLifetime, sse::WirePermissionMode,
};

const fn default_enabled() -> bool {
    true
}

/// 创建或更新定时自动化任务的请求体。
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct UpsertAutomationRequest {
    name: String,
    cron: String,
    cwd: String,
    prompt: String,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    permission_mode: WirePermissionMode,
    #[serde(default = "default_enabled")]
    enabled: bool,
}

/// 启停定时自动化任务请求体。
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct SetAutomationEnabledRequest {
    enabled: bool,
}

/// 单条定时自动化任务对外响应体。
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AutomationResponse {
    id: String,
    name: String,
    cron: String,
    cwd: String,
    prompt: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    model: Option<String>,
    permission_mode: WirePermissionMode,
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_run_at_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_session_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

/// 手动触发定时任务成功响应体。
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct TriggerAutomationResponse {
    automation_id: String,
    session_id: String,
}

/// 删除定时任务成功确认响应体。
#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct AutomationOkResponse {
    ok: bool,
}

impl From<AutomationEntry> for AutomationResponse {
    fn from(entry: AutomationEntry) -> Self {
        Self {
            id: entry.id.as_str().to_owned(),
            name: entry.name,
            cron: entry.cron.as_str().to_owned(),
            cwd: entry.cwd.as_str().to_owned(),
            prompt: entry.prompt,
            model: entry.model,
            permission_mode: entry.permission_mode.into(),
            enabled: entry.enabled,
            last_run_at_ms: entry.last_run_at_ms,
            last_session_id: entry.last_session_id,
            last_error: entry.last_error,
        }
    }
}

/// `GET /api/automations`：列出全部定时自动化任务。
pub(super) async fn list_automations(
    State(deps): State<AssembledRuntime>,
) -> Json<Vec<AutomationResponse>> {
    let entries = deps.scheduler().list_automations();
    Json(entries.into_iter().map(AutomationResponse::from).collect())
}

/// `POST /api/automations`：创建新定时自动化任务。
pub(super) async fn create_automation(
    State(deps): State<AssembledRuntime>,
    Extension(req_id): Extension<RequestId>,
    Json(req): Json<UpsertAutomationRequest>,
) -> Result<Json<AutomationResponse>, ApiError> {
    let cron =
        CronExpr::parse(&req.cron).map_err(|err| ApiError::from_scheduler(&err, req_id.clone()))?;
    let cwd = WorkspacePath::parse(&req.cwd)
        .map_err(|err| ApiError::from_session(&err, req_id.clone()))?;
    let input = CreateAutomationInput {
        name: req.name,
        cron,
        cwd,
        prompt: req.prompt,
        model: req.model,
        permission_mode: req.permission_mode.into(),
        enabled: req.enabled,
    };
    let scheduler = deps.scheduler().clone();
    let created = task::spawn_blocking(move || scheduler.create_automation(input))
        .await
        .map_err(|err| {
            ApiError::internal(format!("scheduler worker failed: {err}"), req_id.clone())
        })?
        .map_err(|err| ApiError::from_scheduler(&err, req_id))?;
    Ok(Json(AutomationResponse::from(created)))
}

/// `PUT /api/automations/{id}`：更新指定定时自动化任务。
pub(super) async fn update_automation(
    State(deps): State<AssembledRuntime>,
    Extension(req_id): Extension<RequestId>,
    Path(raw_id): Path<String>,
    Json(req): Json<UpsertAutomationRequest>,
) -> Result<Json<AutomationResponse>, ApiError> {
    let id = AutomationId::parse(&raw_id)
        .map_err(|err| ApiError::from_scheduler(&err, req_id.clone()))?;
    let cron =
        CronExpr::parse(&req.cron).map_err(|err| ApiError::from_scheduler(&err, req_id.clone()))?;
    let cwd = WorkspacePath::parse(&req.cwd)
        .map_err(|err| ApiError::from_session(&err, req_id.clone()))?;
    let input = UpdateAutomationInput {
        name: req.name,
        cron,
        cwd,
        prompt: req.prompt,
        model: req.model,
        permission_mode: req.permission_mode.into(),
        enabled: req.enabled,
    };
    let scheduler = deps.scheduler().clone();
    let updated = task::spawn_blocking(move || scheduler.update_automation(&id, input))
        .await
        .map_err(|err| {
            ApiError::internal(format!("scheduler worker failed: {err}"), req_id.clone())
        })?
        .map_err(|err| ApiError::from_scheduler(&err, req_id))?;
    Ok(Json(AutomationResponse::from(updated)))
}

/// `POST /api/automations/{id}/enabled`：启停指定定时自动化任务。
pub(super) async fn set_automation_enabled(
    State(deps): State<AssembledRuntime>,
    Extension(req_id): Extension<RequestId>,
    Path(raw_id): Path<String>,
    Json(req): Json<SetAutomationEnabledRequest>,
) -> Result<Json<AutomationResponse>, ApiError> {
    let id = AutomationId::parse(&raw_id)
        .map_err(|err| ApiError::from_scheduler(&err, req_id.clone()))?;
    let scheduler = deps.scheduler().clone();
    let updated = task::spawn_blocking(move || scheduler.set_enabled(&id, req.enabled))
        .await
        .map_err(|err| {
            ApiError::internal(format!("scheduler worker failed: {err}"), req_id.clone())
        })?
        .map_err(|err| ApiError::from_scheduler(&err, req_id))?;
    Ok(Json(AutomationResponse::from(updated)))
}

/// `POST /api/automations/{id}/trigger` 手动触发无人值守任务。断连后等待调度器完成回收或投递。
pub(super) async fn trigger_automation(
    State(deps): State<AssembledRuntime>,
    Extension(req_id): Extension<RequestId>,
    Extension(RequestLifetime(cancel)): Extension<RequestLifetime>,
    Path(raw_id): Path<String>,
) -> Result<Json<TriggerAutomationResponse>, ApiError> {
    let id = AutomationId::parse(&raw_id)
        .map_err(|err| ApiError::from_scheduler(&err, req_id.clone()))?;
    let res = deps
        .scheduler()
        .trigger_now_with_cancel(&id, &cancel)
        .await
        .map_err(|err| ApiError::from_scheduler(&err, req_id))?;
    Ok(Json(TriggerAutomationResponse {
        automation_id: res.automation_id.as_str().to_owned(),
        session_id: res.session_id,
    }))
}

/// `DELETE /api/automations/{id}`：删除指定定时自动化任务。
pub(super) async fn delete_automation(
    State(deps): State<AssembledRuntime>,
    Extension(req_id): Extension<RequestId>,
    Path(raw_id): Path<String>,
) -> Result<Json<AutomationOkResponse>, ApiError> {
    let id = AutomationId::parse(&raw_id)
        .map_err(|err| ApiError::from_scheduler(&err, req_id.clone()))?;
    let scheduler = deps.scheduler().clone();
    task::spawn_blocking(move || scheduler.delete_automation(&id))
        .await
        .map_err(|err| {
            ApiError::internal(format!("scheduler worker failed: {err}"), req_id.clone())
        })?
        .map_err(|err| ApiError::from_scheduler(&err, req_id))?;
    Ok(Json(AutomationOkResponse { ok: true }))
}
