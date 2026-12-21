//! 路由总装配入口（挂载健康检查、会话、消息/观察流、模型、资产、设置、自动化与语音转写路由及中间件）。

mod assets;
mod automations;
mod checkpoints;
mod health;
mod interactions;
mod messages;
mod models;
mod sessions;
mod settings;
mod transcription;

use axum::{
    Extension, Router,
    body::Body,
    extract::{DefaultBodyLimit, State},
    http::Request,
    middleware::{self as axum_mw, Next},
    response::{IntoResponse, Response},
    routing::{delete, get, post, put},
};
use pagent::{
    AssembledRuntime,
    sessions::{SessionId, SessionLocator, WorkspacePath},
};
#[cfg(test)]
pub(crate) use sessions::arm_create_session_worker_pause;
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    error::{ApiError, method_not_allowed_handler, not_found_handler},
    middleware::{RequestId, cors_layer, request_id_and_access_log},
};

fn parse_locator(
    raw_cwd: &str,
    raw_session_id: &str,
    request_id: &RequestId,
) -> Result<SessionLocator, ApiError> {
    let cwd = WorkspacePath::parse(raw_cwd)
        .map_err(|err| ApiError::from_session(&err, request_id.clone()))?;
    let session_id = SessionId::parse(raw_session_id)
        .map_err(|err| ApiError::from_session(&err, request_id.clone()))?;
    Ok(SessionLocator::root(cwd, session_id))
}

pub(crate) fn build_router(
    deps: AssembledRuntime,
    shutdown: CancellationToken,
    tracker: TaskTracker,
) -> Router {
    // request_id 中间件置于最外层，保证 200、404/405、handler 异常与 CORS 预检均回写 X-Request-Id 并落日志
    session_routes()
        .merge(extension_routes())
        .with_state(deps)
        .layer(Extension(shutdown))
        .fallback(not_found_handler)
        .method_not_allowed_fallback(method_not_allowed_handler)
        .layer(axum_mw::from_fn_with_state(tracker, track_accepted_request))
        .layer(cors_layer())
        .layer(axum_mw::from_fn(request_id_and_access_log))
}

#[derive(Clone)]
struct RequestLifetime(CancellationToken);

async fn track_accepted_request(
    State(tracker): State<TaskTracker>,
    Extension(request_id): Extension<RequestId>,
    mut req: Request<Body>,
    next: Next,
) -> Response {
    // 断连只通知关心请求寿命的处理函数。已受理的任务仍须完成写入或回收，停机才能放锁。
    let lifetime = CancellationToken::new();
    let _cancel_on_drop = lifetime.clone().drop_guard();
    req.extensions_mut().insert(RequestLifetime(lifetime));
    match tracker.spawn(next.run(req)).await {
        Ok(response) => response,
        Err(err) => ApiError::internal(format!("HTTP request worker failed: {err}"), request_id)
            .into_response(),
    }
}

fn session_routes() -> Router<AssembledRuntime> {
    Router::new()
        .route("/api/health", get(health::get_health))
        .route("/api/models", get(models::list_models))
        .route("/api/assets/{id}", get(assets::get_asset))
        .route(
            "/api/sessions",
            get(sessions::list_sessions).post(sessions::create_session),
        )
        .route("/api/sessions/{id}/history", get(sessions::session_history))
        .route("/api/sessions/{id}/title", put(sessions::rename_session))
        .route("/api/sessions/{id}/model", put(sessions::set_model))
        .route(
            "/api/sessions/{id}/permissions",
            put(sessions::set_permissions),
        )
        .route("/api/sessions/{id}/fork", post(sessions::fork_session))
        .route(
            "/api/sessions/{id}/compact",
            post(sessions::compact_session),
        )
        .route(
            "/api/sessions/{id}/rollback",
            post(sessions::rollback_context),
        )
        .route("/api/sessions/{id}", delete(sessions::delete_session))
        .route("/api/sessions/{id}/messages", post(messages::post_message))
        .route("/api/sessions/{id}/events", get(messages::subscribe_events))
        .route("/api/sessions/{id}/abort", post(messages::abort_turn))
        .route(
            "/api/sessions/{id}/interactions/{interaction_id}",
            post(interactions::resolve_interaction),
        )
        .route(
            "/api/sessions/{id}/checkpoints",
            get(checkpoints::list_checkpoints),
        )
        .route(
            "/api/sessions/{id}/checkpoints/{turn_id}/diff",
            get(checkpoints::diff_checkpoint),
        )
        .route(
            "/api/sessions/{id}/checkpoints/{turn_id}/restore",
            post(checkpoints::restore_checkpoint),
        )
}

fn extension_routes() -> Router<AssembledRuntime> {
    Router::new()
        .route("/api/settings/skills", get(settings::list_skills))
        .route(
            "/api/settings/mcp",
            get(settings::list_mcp_servers).post(settings::create_mcp_server),
        )
        .route(
            "/api/settings/mcp/{name}",
            delete(settings::delete_mcp_server)
                .route_layer(DefaultBodyLimit::max(0))
                .put(settings::update_mcp_server),
        )
        .route(
            "/api/settings/mcp/{name}/enabled",
            post(settings::set_mcp_server_enabled),
        )
        .route(
            "/api/automations",
            get(automations::list_automations).post(automations::create_automation),
        )
        .route(
            "/api/automations/{id}",
            put(automations::update_automation).delete(automations::delete_automation),
        )
        .route(
            "/api/automations/{id}/enabled",
            post(automations::set_automation_enabled),
        )
        .route(
            "/api/automations/{id}/trigger",
            post(automations::trigger_automation),
        )
        .route(
            "/api/audio/transcribe",
            post(transcription::transcribe_audio)
                .layer(DefaultBodyLimit::max(transcription::AUDIO_BODY_LIMIT_BYTES)),
        )
}
