//! 会话存储与转录错误类型（保留底层错误链，不向公开 API 泄漏第三方序列化错误类型）。

use std::{error::Error, io, path::PathBuf};

use thiserror::Error;

/// 会话存储、资产与转录读写失败原因。
#[derive(Debug, Error)]
pub enum SessionError {
    /// 会话 ID、资产 ID、回合号或工作区路径不满足铅封不变量。
    #[error("invalid session identifier or path ({field}): {reason}")]
    InvalidInput {
        /// 违规字段名。
        field: &'static str,
        /// 具体原因。
        reason: String,
    },
    /// 目标会话文件不存在。
    #[error("session '{session_id}' not found")]
    NotFound {
        /// 目标会话标识。
        session_id: String,
    },
    /// 目标媒体资产不存在。
    #[error("asset '{asset_id}' not found")]
    AssetNotFound {
        /// 目标资产标识。
        asset_id: String,
    },
    /// 不支持的媒体类型或魔数校验失败。
    #[error("unsupported media payload: {reason}")]
    UnsupportedMedia {
        /// 拒绝原因。
        reason: String,
    },
    /// 另一个进程正在持有该会话的排他写句柄。
    #[error("session '{session_id}' is currently locked by another active writer")]
    WriterLocked {
        /// 被锁定的会话标识。
        session_id: String,
    },
    /// 文件系统 I/O 错误。
    #[error("session storage I/O error at '{}': {source}", path.display())]
    Io {
        /// 涉及的文件或目录路径。
        path: PathBuf,
        /// 底层文件系统错误。
        #[source]
        source: io::Error,
    },
    /// JSONL 转录行损坏或序列化失败。
    #[error("session transcript codec error at '{}': {source}", path.display())]
    Codec {
        /// 涉及的转录文件路径。
        path: PathBuf,
        /// 擦除具体序列化库类型的底层错误链。
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
}
