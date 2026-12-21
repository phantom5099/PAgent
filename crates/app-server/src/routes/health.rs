//! `GET /api/health` 存活探针。

use axum::Json;
use serde::Serialize;

/// 健康检查状态字面量（闭合枚举，避免手写字符串漂移）。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum HealthStatus {
    /// 服务就绪。
    Ok,
}

/// `GET /api/health` 的对外响应体。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct HealthResponse {
    /// 服务当前状态。
    status: HealthStatus,
}

pub(super) async fn get_health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: HealthStatus::Ok,
    })
}
