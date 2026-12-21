//! 语音转写领域错误类型。

use std::error::Error;

use thiserror::Error;

/// 语音转写失败原因（闭合枚举，不含第三方库类型）。
#[derive(Debug, Error)]
pub enum TranscriptionError {
    /// 输入参数不合法。
    #[error("invalid transcription input: {reason}")]
    InvalidInput {
        /// 具体原因。
        reason: String,
    },
    /// 音频字节超过上限。
    #[error("audio payload size {bytes} bytes exceeds limit ({max_bytes} bytes)")]
    PayloadTooLarge {
        /// 实际字节数。
        bytes: usize,
        /// 允许最大字节数。
        max_bytes: usize,
    },
    /// 无法识别音频格式，或当前转写驱动不支持此格式。
    #[error("unsupported audio format for transcription")]
    UnsupportedFormat,
    /// 宿主配置关闭了语音转写。
    #[error("speech transcription is disabled")]
    Disabled,
    /// 已选供应商缺少格式有效的凭据。
    #[error("missing or invalid API key for the configured transcription service")]
    NotConfigured,
    /// 请求被取消。
    #[error("transcription cancelled")]
    Cancelled,
    /// 上游语音转写供应商返回错误或网络失败。
    #[error("transcription upstream error: {message}")]
    Upstream {
        /// 脱敏错误摘要。
        message: String,
        /// 底层原因链。
        #[source]
        source: Option<Box<dyn Error + Send + Sync>>,
    },
}
