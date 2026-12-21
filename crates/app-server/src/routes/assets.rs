//! `GET /api/assets/{id}` 媒体资产只读二进制下载路由。

use axum::{
    Extension,
    extract::{Path, Query, State},
    http::{HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use pagent::{
    AssembledRuntime,
    sessions::{AssetId, WorkspacePath},
};
use serde::Deserialize;
use tokio::task;

use crate::{error::ApiError, middleware::RequestId};

#[derive(Deserialize)]
pub(super) struct AssetQuery {
    cwd: String,
}

pub(super) async fn get_asset(
    State(deps): State<AssembledRuntime>,
    Extension(request_id): Extension<RequestId>,
    Path(id): Path<String>,
    Query(query): Query<AssetQuery>,
) -> Result<Response, ApiError> {
    let cwd = WorkspacePath::parse(&query.cwd)
        .map_err(|err| ApiError::from_session(&err, request_id.clone()))?;
    let asset_id =
        AssetId::parse(&id).map_err(|err| ApiError::from_session(&err, request_id.clone()))?;
    let sessions = deps.sessions().clone();
    let asset = task::spawn_blocking(move || sessions.read_asset(&cwd, &asset_id))
        .await
        .map_err(|err| {
            ApiError::internal(
                format!("blocking asset read task failed: {err}"),
                request_id.clone(),
            )
        })?
        .map_err(|err| ApiError::from_session(&err, request_id))?;

    let content_type = HeaderValue::from_str(&asset.mime_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, content_type)],
        asset.bytes,
    )
        .into_response())
}
