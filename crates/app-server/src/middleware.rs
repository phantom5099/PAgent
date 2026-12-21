//! `X-Request-Id` 铅封 Newtype、访问日志中间件与本地回环 CORS 策略。

use std::{fmt, sync::Arc, time::Instant};

use axum::{
    extract::Request,
    http::{HeaderName, Method, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use tower_http::cors::{Any, CorsLayer};
use uuid::Uuid;

const X_REQUEST_ID: HeaderName = HeaderName::from_static("x-request-id");
const MAX_REQUEST_ID_LEN: usize = 128;

/// 单次 HTTP 请求的铅封追踪标识（单一文本表示，HTTP 响应头编码交由 `axum` 响应边界统一完成）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RequestId(Arc<str>);

impl RequestId {
    /// 校验客户端透传的 `X-Request-Id`；缺失或非法时单次生成 UUID v4。
    pub(crate) fn parse_or_generate(raw: Option<&str>) -> Self {
        if let Some(candidate) = raw.map(str::trim)
            && is_valid_request_id(candidate)
        {
            return Self(Arc::from(candidate));
        }

        let mut buf = Uuid::encode_buffer();
        let encoded: &str = Uuid::new_v4().hyphenated().encode_lower(&mut buf);
        Self(Arc::from(encoded))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for RequestId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

fn is_valid_request_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_REQUEST_ID_LEN
        && value.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(crate) fn cors_layer() -> CorsLayer {
    CorsLayer::new()
        .allow_origin(Any)
        .allow_methods([
            Method::GET,
            Method::POST,
            Method::PUT,
            Method::PATCH,
            Method::DELETE,
            Method::OPTIONS,
        ])
        .allow_headers([header::CONTENT_TYPE, header::AUTHORIZATION, X_REQUEST_ID])
        .expose_headers([X_REQUEST_ID])
}

pub(crate) async fn request_id_and_access_log(mut req: Request, next: Next) -> Response {
    let raw_header = req
        .headers()
        .get(&X_REQUEST_ID)
        .and_then(|val| val.to_str().ok());
    let request_id = RequestId::parse_or_generate(raw_header);
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let started_at = Instant::now();

    req.extensions_mut().insert(request_id.clone());

    let res = next.run(req).await;
    let status = res.status().as_u16();
    let duration_ms = u64::try_from(started_at.elapsed().as_millis()).unwrap_or(u64::MAX);

    log_http_access(&request_id, method.as_str(), &path, status, duration_ms);
    ([(X_REQUEST_ID, request_id.as_str())], res).into_response()
}

fn log_http_access(
    request_id: &RequestId,
    method: &str,
    path: &str,
    status: u16,
    duration_ms: u64,
) {
    if status >= 500 {
        tracing::error!(
            module = "server",
            request_id = %request_id,
            method,
            path,
            status,
            duration_ms,
            "HTTP request failed with server error"
        );
    } else if status >= 400 {
        tracing::warn!(
            module = "server",
            request_id = %request_id,
            method,
            path,
            status,
            duration_ms,
            "HTTP request failed with client error"
        );
    } else if path == "/api/health" {
        tracing::debug!(
            module = "server",
            request_id = %request_id,
            method,
            path,
            status,
            duration_ms,
            "HTTP health check completed"
        );
    } else {
        tracing::info!(
            module = "server",
            request_id = %request_id,
            method,
            path,
            status,
            duration_ms,
            "HTTP request completed"
        );
    }
}
