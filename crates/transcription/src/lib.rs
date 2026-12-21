//! 将音频字节转成文本和可选元数据。宿主负责解码入站数据并提供凭据查询函数。
//!
//! [`ValidatedAudio`] 检查通用大小限制和文件头。[`TranscriptionService`] 再按配置的
//! 单个驱动检查上传条件，逐次读取凭据，复用连接池。

mod audio;
mod error;
mod service;

#[cfg(test)]
mod tests;

pub use audio::ValidatedAudio;
pub use error::TranscriptionError;
pub use service::{
    TranscriptionConfig, TranscriptionRequest, TranscriptionResult, TranscriptionService,
};
