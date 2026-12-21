//! 技能发现与读取领域错误定义。

use std::io;

use thiserror::Error;

/// 解析名称、发现目录或读取技能全文时可能返回的错误。
#[derive(Debug, Error)]
pub enum SkillError {
    /// 技能名称不合法。
    #[error("invalid skill name: {reason}")]
    InvalidName {
        /// 校验失败原因。
        reason: String,
    },
    /// 目标技能在当前作用域不存在。
    #[error("skill '{name}' not found")]
    NotFound {
        /// 查找失败的技能名。
        name: String,
    },
    /// 技能正文超过单文件字节上限。
    #[error("skill '{name}' exceeds maximum size of {max_bytes} bytes")]
    TooLarge {
        /// 超限技能名。
        name: String,
        /// 允许的最大字节数。
        max_bytes: usize,
    },
    /// 磁盘读取失败。
    #[error("skill I/O failed during {context}: {source}")]
    Io {
        /// 操作上下文。
        context: &'static str,
        /// 底层系统错误。
        #[source]
        source: io::Error,
    },
}
