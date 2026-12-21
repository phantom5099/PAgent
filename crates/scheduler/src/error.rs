//! 定时任务调度领域错误类型。

use std::{io, path::PathBuf};

use thiserror::Error;

/// 定时任务解析、存储与触发错误。
#[derive(Debug, Error)]
pub enum SchedulerError {
    /// Cron 表达式非法。
    #[error("invalid cron expression '{expr}': {reason}")]
    InvalidCron {
        /// 原始表达式。
        expr: String,
        /// 违规原因。
        reason: String,
    },
    /// 输入字段不合法。
    #[error("invalid automation input ({field}): {reason}")]
    InvalidInput {
        /// 字段名。
        field: &'static str,
        /// 违规说明。
        reason: String,
    },
    /// 目标定时任务不存在。
    #[error("automation '{id}' not found")]
    NotFound {
        /// 定时任务 ID。
        id: String,
    },
    /// 触发会话执行失败。
    #[error("failed to trigger automation session: {0}")]
    Agent(#[from] agent::AgentError),
    /// 磁盘存储或软链校验失败。
    #[error("automation storage I/O error at {path}: {source}")]
    Io {
        /// 涉及路径。
        path: PathBuf,
        /// 底层 I/O 错误。
        #[source]
        source: io::Error,
    },
    /// JSON 编解码失败。
    #[error("automation JSON codec error at {path}: {source}")]
    Codec {
        /// 涉及路径。
        path: PathBuf,
        /// 底层解析错误。
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}
