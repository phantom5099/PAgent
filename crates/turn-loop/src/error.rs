//! 单回合推理与端口回调错误类型（禁用 `Context`/`Llm` 裸 `#[from]`，防绕过 `Cancelled` 归口）。

use std::error::Error;

use context::ContextError;
use thiserror::Error;

/// `TurnPort` 与宿主 actor 通信失败原因。
#[derive(Debug, Error)]
#[error("turn port operation failed: {message}")]
pub struct PortError {
    message: String,
    #[source]
    source: Option<Box<dyn Error + Send + Sync>>,
}

impl PortError {
    /// 构造带底层原因链的端口错误。
    #[must_use]
    pub fn with_source(message: impl Into<String>, source: Box<dyn Error + Send + Sync>) -> Self {
        Self {
            message: message.into(),
            source: Some(source),
        }
    }

    /// 构造不带底层 source 的端口错误（如 actor 通道已关闭）。
    #[must_use]
    pub fn message(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            source: None,
        }
    }
}

/// 单回合推理与空闲压缩执行错误。
#[derive(Debug, Error)]
pub enum TurnLoopError {
    /// 模型或上下文操作被取消。
    #[error("turn cancelled")]
    Cancelled,
    /// 回合端口落盘或通信失败。
    #[error(transparent)]
    Port(#[from] PortError),
    /// 上下文投影或压缩失败。
    #[error("context error: {0}")]
    Context(#[source] ContextError),
    /// 模型路由、多模态准入或推理流失败。
    #[error("model error: {0}")]
    Llm(#[source] llm::LlmError),
    /// 模型返回完全空的助手回复且无工具调用。
    #[error("model returned an empty response")]
    EmptyResponse,
    /// 停止钩子在本回合已用尽续跑次数后再次要求继续。
    #[error("stop hook exceeded the per-turn continuation limit ({limit})")]
    StopLimitExceeded {
        /// 每回合允许的续跑次数。
        limit: usize,
    },
    /// 内部异步任务调度失败。
    #[error("internal turn runtime error: {0}")]
    Internal(String),
}

/// `TurnLoopError` 对外（仅 `agent`）提供的闭合故障分类（避免向 HTTP 层泄漏 `turn-loop` 与 `llm` 内部错误枚举）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TurnFailureClass {
    /// 请求指定的模型不在目录中。
    InvalidModelInput,
    /// 当前模型不支持所提交的多模态媒体类型。
    UnsupportedMedia,
    /// 操作被取消。
    Cancelled,
    /// 上游模型调用失败、凭据缺失或格式非法、空回复。
    Upstream,
    /// 内部端口、上下文窗口、停止钩子或任务运行时故障。
    Internal,
}

impl TurnLoopError {
    /// 按相同规则归类推理和摘要错误。未知模型属于输入错误，凭据缺失或无效属于上游错误。
    #[must_use]
    pub const fn classify(&self) -> TurnFailureClass {
        match self {
            Self::Cancelled | Self::Context(ContextError::Cancelled) => TurnFailureClass::Cancelled,
            Self::EmptyResponse => TurnFailureClass::Upstream,
            Self::Port(_)
            | Self::StopLimitExceeded { .. }
            | Self::Context(ContextError::Persist(_) | ContextError::Asset(_))
            | Self::Internal(_) => TurnFailureClass::Internal,
            Self::Llm(llm_err) | Self::Context(ContextError::Llm(llm_err)) => match llm_err {
                llm::LlmError::ModelNotFound { .. } => TurnFailureClass::InvalidModelInput,
                llm::LlmError::UnsupportedMedia { .. } => TurnFailureClass::UnsupportedMedia,
                llm::LlmError::Cancelled => TurnFailureClass::Cancelled,
                llm::LlmError::InvalidApiKey
                | llm::LlmError::MissingApiKey { .. }
                | llm::LlmError::Http { .. }
                | llm::LlmError::Stream { .. }
                | llm::LlmError::UnsupportedProtocol { .. }
                | llm::LlmError::InvalidCatalog { .. } => TurnFailureClass::Upstream,
            },
        }
    }
}

pub(crate) fn map_llm_error(err: llm::LlmError) -> TurnLoopError {
    match err {
        llm::LlmError::Cancelled => TurnLoopError::Cancelled,
        other @ (llm::LlmError::InvalidApiKey
        | llm::LlmError::InvalidCatalog { .. }
        | llm::LlmError::ModelNotFound { .. }
        | llm::LlmError::MissingApiKey { .. }
        | llm::LlmError::UnsupportedMedia { .. }
        | llm::LlmError::Http { .. }
        | llm::LlmError::Stream { .. }
        | llm::LlmError::UnsupportedProtocol { .. }) => TurnLoopError::Llm(other),
    }
}
