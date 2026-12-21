//! 模型调用与目录解析错误类型（取消恒映射为 `Cancelled`，不向外泄漏第三方 HTTP/JSON 错误类型）。

use std::error::Error;

use thiserror::Error;

/// 模型目录与流式推理调用失败原因。
#[derive(Debug, Error)]
pub enum LlmError {
    /// 调用方取消令牌已触发（取消恒映射为中止，绝不混同为网络或上游错误）。
    #[error("model completion cancelled")]
    Cancelled,
    /// API Key 为空或含非法非可见 ASCII 字符。
    #[error("invalid API key format")]
    InvalidApiKey,
    /// `models.json` 无法解析或存在重复/非法模型条目。
    #[error("invalid model catalog: {source}")]
    InvalidCatalog {
        /// 擦除解析器类型的底层错误链。
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    /// 请求的模型 ID 未在目录中注册。
    #[error("unknown model '{model_id}'")]
    ModelNotFound {
        /// 请求的模型 ID。
        model_id: String,
    },
    /// 目标供应商缺少所需 API Key 凭据。
    #[error("missing API key for provider '{provider}' (env '{api_key_env}')")]
    MissingApiKey {
        /// 供应商名称。
        provider: String,
        /// 对应的环境变量名提示。
        api_key_env: String,
    },
    /// 目标模型或协议不支持输入中的多模态媒体类型。
    #[error("model '{model_id}' does not support media type '{mime_type}'")]
    UnsupportedMedia {
        /// 模型 ID。
        model_id: String,
        /// 被拒绝的 MIME 类型。
        mime_type: String,
    },
    /// 供应商 HTTP 请求或非 2xx 响应错误。
    #[error("upstream HTTP error ({status:?}): {message}")]
    Http {
        /// 若已收到 HTTP 响应则为状态码。
        status: Option<u16>,
        /// 脱敏后的结构化错误摘要（严禁包含原始响应体、凭据或提示词）。
        message: String,
        /// 可选底层网络错误链。
        #[source]
        source: Option<Box<dyn Error + Send + Sync>>,
    },
    /// 流式 SSE 帧解析或协议状态异常。
    #[error("upstream stream protocol error: {message}")]
    Stream {
        /// 脱敏错误说明。
        message: String,
        /// 可选底层协议/解析错误链。
        #[source]
        source: Option<Box<dyn Error + Send + Sync>>,
    },
    /// 上游返回的协议暂未受当前客户端支持。
    #[error("unsupported provider protocol '{protocol}' for model '{model_id}'")]
    UnsupportedProtocol {
        /// 协议名。
        protocol: &'static str,
        /// 模型 ID。
        model_id: String,
    },
}
