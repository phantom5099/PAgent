//! 查询和预览工作区快照，恢复时区分文件写入失败与恢复后的会话提交失败。

use axum::{
    Extension, Json,
    extract::{Path, Query, State},
};
use pagent::{AssembledRuntime, sessions::TurnId};
use serde::{Deserialize, Serialize};

use crate::{error::ApiError, middleware::RequestId, routes::parse_locator};

#[derive(Deserialize)]
pub(super) struct CheckpointQuery {
    cwd: String,
}

/// 单个代码快照条目对外响应体。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CheckpointEntryResponse {
    turn_id: u64,
    commit_id: String,
    created_at_secs: u64,
}

/// 代码快照差异预览响应体。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct CheckpointDiffResponse {
    turn_id: u64,
    stat: String,
    diff: String,
    untracked_files: Vec<String>,
    truncated: bool,
}

/// `POST /api/sessions/{id}/checkpoints/{turn_id}/restore` 请求体。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RestoreCheckpointRequest {
    cwd: String,
}

/// `POST /api/sessions/{id}/checkpoints/{turn_id}/restore` 响应体。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct RestoreCheckpointResponse {
    turn_id: u64,
    commit_id: String,
    prompt_estimate: u64,
}

pub(super) async fn list_checkpoints(
    State(deps): State<AssembledRuntime>,
    Path(session_id): Path<String>,
    Query(query): Query<CheckpointQuery>,
    Extension(req_id): Extension<RequestId>,
) -> Result<Json<Vec<CheckpointEntryResponse>>, ApiError> {
    let locator = parse_locator(&query.cwd, &session_id, &req_id)?;
    let entries = deps
        .checkpoints(&locator)
        .list()
        .await
        .map_err(|err| ApiError::from_checkpoint(&err, req_id))?;
    Ok(Json(
        entries
            .into_iter()
            .map(|e| CheckpointEntryResponse {
                turn_id: e.turn_id.get(),
                commit_id: e.commit_id,
                created_at_secs: e.created_at_secs,
            })
            .collect(),
    ))
}

pub(super) async fn diff_checkpoint(
    State(deps): State<AssembledRuntime>,
    Path((session_id, turn_raw)): Path<(String, u64)>,
    Query(query): Query<CheckpointQuery>,
    Extension(req_id): Extension<RequestId>,
) -> Result<Json<CheckpointDiffResponse>, ApiError> {
    let locator = parse_locator(&query.cwd, &session_id, &req_id)?;
    let turn_id =
        TurnId::parse(turn_raw).map_err(|err| ApiError::from_session(&err, req_id.clone()))?;
    let diff = deps
        .checkpoints(&locator)
        .diff(turn_id)
        .await
        .map_err(|err| ApiError::from_checkpoint(&err, req_id))?;
    Ok(Json(CheckpointDiffResponse {
        turn_id: diff.turn_id.get(),
        stat: diff.stat,
        diff: diff.diff,
        untracked_files: diff.untracked_files,
        truncated: diff.truncated,
    }))
}

pub(super) async fn restore_checkpoint(
    State(deps): State<AssembledRuntime>,
    Path((session_id, turn_raw)): Path<(String, u64)>,
    Extension(req_id): Extension<RequestId>,
    Json(body): Json<RestoreCheckpointRequest>,
) -> Result<Json<RestoreCheckpointResponse>, ApiError> {
    let locator = parse_locator(&body.cwd, &session_id, &req_id)?;
    let turn_id =
        TurnId::parse(turn_raw).map_err(|err| ApiError::from_session(&err, req_id.clone()))?;
    let outcome = deps
        .checkpoints(&locator)
        .restore(turn_id)
        .await
        .map_err(|err| ApiError::from_restore(&err, req_id))?;
    Ok(Json(RestoreCheckpointResponse {
        turn_id: outcome.turn_id.get(),
        commit_id: outcome.commit_id,
        prompt_estimate: outcome.prompt_estimate,
    }))
}
