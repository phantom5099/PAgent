//! 会话 CRUD、元数据变更、历史查询、分叉、压缩与回滚薄路由（每条 route 只调一个意图级 API）。

mod dto;

use axum::{
    Extension, Json,
    extract::{Path, Query, State},
};
use pagent::{
    AssembledRuntime,
    sessions::{CompactResult, CreateSessionInput, TurnId, WorkspacePath},
};
use tokio::task;

use self::dto::{
    CompactRequest, CompactResponse, CreateSessionRequest, CreateSessionResponse, CwdQuery,
    ForkRequest, ForkResponse, OkResponse, RenameRequest, RenameResponse, RollbackRequest,
    RollbackResponse, SessionSummaryResponse, SetModelRequest, SetModelResponse,
    SetPermissionsRequest, SetPermissionsResponse, UiTurnResponse, map_ui_turn,
};
use super::parse_locator;
use crate::{error::ApiError, middleware::RequestId};

#[cfg(test)]
type WorkerPauseHook = (
    tokio::sync::oneshot::Sender<()>,
    tokio::sync::oneshot::Receiver<()>,
);

#[cfg(test)]
static CREATE_WORKER_PAUSE: std::sync::Mutex<Option<WorkerPauseHook>> = std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) fn arm_create_session_worker_pause(
    entered_tx: tokio::sync::oneshot::Sender<()>,
    release_rx: tokio::sync::oneshot::Receiver<()>,
) {
    *CREATE_WORKER_PAUSE.lock().unwrap() = Some((entered_tx, release_rx));
}

pub(super) async fn list_sessions(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Query(query): Query<CwdQuery>,
) -> Result<Json<Vec<SessionSummaryResponse>>, ApiError> {
    let cwd = WorkspacePath::parse(&query.cwd)
        .map_err(|err| ApiError::from_session(&err, request_id.clone()))?;
    let sessions = deps.sessions().clone();
    let summaries = task::spawn_blocking(move || sessions.list(&cwd))
        .await
        .map_err(|err| {
            ApiError::internal(
                format!("blocking session list task failed: {err}"),
                request_id.clone(),
            )
        })?
        .map_err(|err| ApiError::from_session(&err, request_id))?;

    Ok(Json(
        summaries
            .into_iter()
            .map(|s| SessionSummaryResponse {
                session_id: s.session_id.as_str().to_owned(),
                cwd: s.cwd.as_str().to_owned(),
                title: s.title,
                model: s.model,
                permission_mode: s.permission_mode.into(),
                created_at_ms: s.created_at_ms,
                updated_at_ms: s.updated_at_ms,
            })
            .collect(),
    ))
}

pub(super) async fn create_session(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Json(body): Json<CreateSessionRequest>,
) -> Result<Json<CreateSessionResponse>, ApiError> {
    let cwd = WorkspacePath::parse(&body.cwd)
        .map_err(|err| ApiError::from_session(&err, request_id.clone()))?;
    let hub = deps.hub().clone();
    let input = CreateSessionInput {
        cwd,
        title: body.title.unwrap_or_default(),
        model: body.model,
        permission_mode: body.permission_mode.into(),
    };
    let meta = task::spawn_blocking(move || {
        #[cfg(test)]
        if let Some((entered_tx, release_rx)) = CREATE_WORKER_PAUSE.lock().unwrap().take() {
            entered_tx.send(()).unwrap();
            release_rx.blocking_recv().unwrap();
        }
        hub.create_session(input)
    })
    .await
    .map_err(|err| {
        ApiError::internal(
            format!("blocking create session task failed: {err}"),
            request_id.clone(),
        )
    })?
    .map_err(|err| ApiError::from_agent(&err, request_id))?;

    Ok(Json(CreateSessionResponse {
        session_id: meta.session_id.as_str().to_owned(),
        title: meta.title,
        model: meta.model,
        permission_mode: meta.permission_mode.into(),
    }))
}

pub(super) async fn session_history(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Query(query): Query<CwdQuery>,
) -> Result<Json<Vec<UiTurnResponse>>, ApiError> {
    let locator = parse_locator(&query.cwd, &id, &request_id)?;
    let sessions = deps.sessions().clone();
    let turns = task::spawn_blocking(move || sessions.read_ui_turns(&locator))
        .await
        .map_err(|err| {
            ApiError::internal(
                format!("blocking session history task failed: {err}"),
                request_id.clone(),
            )
        })?
        .map_err(|err| ApiError::from_session(&err, request_id))?;
    Ok(Json(turns.into_iter().map(map_ui_turn).collect()))
}

pub(super) async fn rename_session(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Json(body): Json<RenameRequest>,
) -> Result<Json<RenameResponse>, ApiError> {
    let locator = parse_locator(&body.cwd, &id, &request_id)?;
    let title = deps
        .hub()
        .rename_session(&locator, body.title)
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    Ok(Json(RenameResponse { title }))
}

pub(super) async fn set_model(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Json(body): Json<SetModelRequest>,
) -> Result<Json<SetModelResponse>, ApiError> {
    let locator = parse_locator(&body.cwd, &id, &request_id)?;
    let model = deps
        .hub()
        .set_model(&locator, body.model)
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    Ok(Json(SetModelResponse { model }))
}

pub(super) async fn set_permissions(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Json(body): Json<SetPermissionsRequest>,
) -> Result<Json<SetPermissionsResponse>, ApiError> {
    let locator = parse_locator(&body.cwd, &id, &request_id)?;
    let updated = deps
        .hub()
        .set_permission_mode(&locator, body.permission_mode.into())
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    Ok(Json(SetPermissionsResponse {
        permission_mode: updated.into(),
    }))
}

pub(super) async fn fork_session(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Json(body): Json<ForkRequest>,
) -> Result<Json<ForkResponse>, ApiError> {
    let locator = parse_locator(&body.cwd, &id, &request_id)?;
    let at_turn_id = body
        .at_turn_id
        .map(TurnId::parse)
        .transpose()
        .map_err(|err| ApiError::from_session(&err, request_id.clone()))?;
    let forked = deps
        .hub()
        .fork_session(&locator, at_turn_id)
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    Ok(Json(ForkResponse {
        session_id: forked.meta.session_id.as_str().to_owned(),
        prompt_estimate: forked.prompt_estimate,
    }))
}

pub(super) async fn compact_session(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Json(body): Json<CompactRequest>,
) -> Result<Json<CompactResponse>, ApiError> {
    let locator = parse_locator(&body.cwd, &id, &request_id)?;
    let outcome = deps
        .hub()
        .compact_session(&locator)
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    let resp = match outcome {
        CompactResult::Completed(c) => CompactResponse::Completed {
            did_compress: c.did_compress,
            released_tokens: c.released_tokens,
            prompt_estimate: c.prompt_estimate,
        },
        CompactResult::ScheduledForNextStep { turn_id } => CompactResponse::Scheduled {
            turn_id: turn_id.get(),
        },
    };
    Ok(Json(resp))
}

pub(super) async fn rollback_context(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Json(body): Json<RollbackRequest>,
) -> Result<Json<RollbackResponse>, ApiError> {
    let locator = parse_locator(&body.cwd, &id, &request_id)?;
    let through_turn_id = TurnId::parse(body.through_turn_id)
        .map_err(|err| ApiError::from_session(&err, request_id.clone()))?;
    let outcome = deps
        .hub()
        .rollback_context(
            &locator,
            through_turn_id,
            body.reason.unwrap_or_else(|| "user rollback".to_owned()),
        )
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    Ok(Json(RollbackResponse {
        prompt_estimate: outcome.prompt_estimate,
    }))
}

pub(super) async fn delete_session(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Query(query): Query<CwdQuery>,
) -> Result<Json<OkResponse>, ApiError> {
    let locator = parse_locator(&query.cwd, &id, &request_id)?;
    deps.hub()
        .delete_session(&locator)
        .await
        .map_err(|err| ApiError::from_agent(&err, request_id))?;
    Ok(Json(OkResponse { ok: true }))
}
