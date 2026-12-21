//! 对外统一错误体、`ErrorCode` 到 HTTP 状态码的唯一穷举映射、领域错误转换与 404/405 兜底处理器。

use std::borrow::Cow;

use axum::{
    Extension, Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use pagent::{
    automations::SchedulerError,
    checkpoints::{CheckpointError, RestoreError},
    mcp::McpError,
    sessions::{AgentError, SessionError},
    skills::SkillError,
    transcription::TranscriptionError,
};
use serde::Serialize;

use crate::middleware::RequestId;

/// 领域错误对外提供的稳定分类，序列化到 `error.code`。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ErrorCode {
    /// 请求参数或路径不合法。
    InvalidInput,
    /// 当前调用方无权执行目标操作。
    Forbidden,
    /// 目标路由、会话或资产不存在。
    NotFound,
    /// 目标路由不支持当前 HTTP 方法。
    MethodNotAllowed,
    /// 状态冲突（如回合正在停止、会话已删除或被另一进程锁定）。
    Conflict,
    /// 不支持的媒体类型或魔数校验失败。
    UnsupportedMedia,
    /// 请求体超过大小上限。
    PayloadTooLarge,
    /// 上游模型供应商调用失败或缺少凭据。
    UpstreamError,
    /// 服务内部未预期错误。
    InternalError,
}

/// 统一错误响应外层信封：`{"error": {"code", "message", "requestId"}}`。
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct ErrorEnvelope {
    /// 结构化错误载荷。
    error: ErrorPayload,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct ErrorPayload {
    code: ErrorCode,
    message: Cow<'static, str>,
    request_id: String,
}

/// HTTP 边界统一错误响应类型。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ApiError {
    code: ErrorCode,
    message: Cow<'static, str>,
    request_id: RequestId,
}

pub(crate) async fn not_found_handler(Extension(request_id): Extension<RequestId>) -> ApiError {
    ApiError::new(ErrorCode::NotFound, "Route not found", request_id)
}

pub(crate) async fn method_not_allowed_handler(
    Extension(request_id): Extension<RequestId>,
) -> ApiError {
    ApiError::new(
        ErrorCode::MethodNotAllowed,
        "Method not allowed",
        request_id,
    )
}

impl ApiError {
    pub(crate) fn from_restore(err: &RestoreError, request_id: RequestId) -> Self {
        match err {
            RestoreError::Prepare(error) => Self::from_agent(error, request_id),
            RestoreError::Checkpoint(error) => Self::from_checkpoint(error, request_id),
            RestoreError::Commit(_) => Self::internal(
                "workspace restored, but session rollback could not be recorded",
                request_id,
            ),
        }
    }

    pub(crate) fn from_skill(err: &SkillError, request_id: RequestId) -> Self {
        let code = match err {
            SkillError::InvalidName { .. } => ErrorCode::InvalidInput,
            SkillError::NotFound { .. } => ErrorCode::NotFound,
            SkillError::TooLarge { .. } => ErrorCode::PayloadTooLarge,
            SkillError::Io { .. } => ErrorCode::InternalError,
        };
        Self::new(code, err.to_string(), request_id)
    }

    pub(crate) fn from_mcp(err: &McpError, request_id: RequestId) -> Self {
        let code = match err {
            McpError::InvalidName { .. }
            | McpError::InvalidUrl { .. }
            | McpError::InvalidConfig { .. }
            | McpError::SsrfBlocked { .. } => ErrorCode::InvalidInput,
            McpError::NotFound { .. } => ErrorCode::NotFound,
            McpError::AlreadyExists { .. } | McpError::Disabled { .. } | McpError::Cancelled => {
                ErrorCode::Conflict
            }
            McpError::Transport { .. } | McpError::Protocol { .. } | McpError::Timeout { .. } => {
                ErrorCode::UpstreamError
            }
            McpError::SandboxUnavailable { .. } | McpError::Io { .. } => ErrorCode::InternalError,
        };
        Self::new(code, err.to_string(), request_id)
    }

    pub(crate) fn from_scheduler(err: &SchedulerError, request_id: RequestId) -> Self {
        match err {
            SchedulerError::InvalidCron { .. } | SchedulerError::InvalidInput { .. } => {
                Self::new(ErrorCode::InvalidInput, err.to_string(), request_id)
            }
            SchedulerError::NotFound { .. } => {
                Self::new(ErrorCode::NotFound, err.to_string(), request_id)
            }
            SchedulerError::Agent(agent_err) => Self::from_agent(agent_err, request_id),
            SchedulerError::Io { .. } | SchedulerError::Codec { .. } => {
                Self::new(ErrorCode::InternalError, err.to_string(), request_id)
            }
        }
    }

    pub(crate) fn from_transcription(err: &TranscriptionError, request_id: RequestId) -> Self {
        let code = match err {
            TranscriptionError::InvalidInput { .. } => ErrorCode::InvalidInput,
            TranscriptionError::PayloadTooLarge { .. } => ErrorCode::PayloadTooLarge,
            TranscriptionError::UnsupportedFormat => ErrorCode::UnsupportedMedia,
            TranscriptionError::NotConfigured | TranscriptionError::Upstream { .. } => {
                ErrorCode::UpstreamError
            }
            TranscriptionError::Disabled | TranscriptionError::Cancelled => ErrorCode::Conflict,
        };
        Self::new(code, err.to_string(), request_id)
    }

    pub(crate) fn from_agent(err: &AgentError, request_id: RequestId) -> Self {
        let code = match err {
            AgentError::InvalidInput { .. } => ErrorCode::InvalidInput,
            AgentError::Forbidden { .. } => ErrorCode::Forbidden,
            AgentError::SessionNotFound { .. } | AgentError::InteractionNotFound { .. } => {
                ErrorCode::NotFound
            }
            AgentError::SessionDeleted { .. }
            | AgentError::TurnStopping { .. }
            | AgentError::TurnMismatch { .. }
            | AgentError::AdmissionPending
            | AgentError::SessionLocked { .. }
            | AgentError::SubagentCapacityExceeded { .. }
            | AgentError::Cancelled => ErrorCode::Conflict,
            AgentError::UnsupportedMedia { .. } => ErrorCode::UnsupportedMedia,
            AgentError::Upstream { .. } => ErrorCode::UpstreamError,
            AgentError::Internal { .. } => ErrorCode::InternalError,
            AgentError::Session(s_err) => session_error_code(s_err),
        };
        Self::new(code, err.to_string(), request_id)
    }

    pub(crate) fn invalid_input(
        message: impl Into<Cow<'static, str>>,
        request_id: RequestId,
    ) -> Self {
        Self::new(ErrorCode::InvalidInput, message, request_id)
    }

    pub(crate) fn internal(message: impl Into<Cow<'static, str>>, request_id: RequestId) -> Self {
        Self::new(ErrorCode::InternalError, message, request_id)
    }

    pub(crate) fn from_session(err: &SessionError, request_id: RequestId) -> Self {
        Self::new(session_error_code(err), err.to_string(), request_id)
    }

    pub(crate) fn from_checkpoint(err: &CheckpointError, request_id: RequestId) -> Self {
        Self::new(checkpoint_error_code(err), err.to_string(), request_id)
    }

    fn new(code: ErrorCode, message: impl Into<Cow<'static, str>>, request_id: RequestId) -> Self {
        Self {
            code,
            message: message.into(),
            request_id,
        }
    }
}

const fn session_error_code(err: &SessionError) -> ErrorCode {
    match err {
        SessionError::InvalidInput { .. } => ErrorCode::InvalidInput,
        SessionError::NotFound { .. } | SessionError::AssetNotFound { .. } => ErrorCode::NotFound,
        SessionError::UnsupportedMedia { .. } => ErrorCode::UnsupportedMedia,
        SessionError::WriterLocked { .. } => ErrorCode::Conflict,
        SessionError::Io { .. } | SessionError::Codec { .. } => ErrorCode::InternalError,
    }
}

const fn checkpoint_error_code(err: &CheckpointError) -> ErrorCode {
    match err {
        CheckpointError::NotFound(_) => ErrorCode::NotFound,
        CheckpointError::Io { .. } | CheckpointError::GitFailed { .. } => ErrorCode::InternalError,
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = self.code.status();
        let envelope = ErrorEnvelope {
            error: ErrorPayload {
                code: self.code,
                message: self.message,
                request_id: self.request_id.as_str().to_owned(),
            },
        };
        (status, Json(envelope)).into_response()
    }
}

impl ErrorCode {
    /// 唯一的错误码到 HTTP 状态码映射表（严禁 `_ =>` 兜底）。
    const fn status(self) -> StatusCode {
        match self {
            Self::InvalidInput => StatusCode::BAD_REQUEST,
            Self::Forbidden => StatusCode::FORBIDDEN,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::Conflict => StatusCode::CONFLICT,
            Self::UnsupportedMedia => StatusCode::UNSUPPORTED_MEDIA_TYPE,
            Self::PayloadTooLarge => StatusCode::PAYLOAD_TOO_LARGE,
            Self::UpstreamError => StatusCode::BAD_GATEWAY,
            Self::InternalError => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}
