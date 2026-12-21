//! Shadow Git 快照错误类型。

use std::io;

use session::TurnId;
use thiserror::Error;

/// 代码快照操作失败原因。
#[derive(Debug, Error)]
pub enum CheckpointError {
    /// 指定回合尚未建立快照基线。
    #[error("checkpoint for turn {0} not found")]
    NotFound(TurnId),
    /// 底层文件系统错误。
    #[error("checkpoint filesystem error ({context}): {source}")]
    Io {
        /// 操作上下文。
        context: &'static str,
        /// 底层 I/O 错误。
        #[source]
        source: io::Error,
    },
    /// Git 子进程执行返回非零退出码。
    #[error("git {op} failed (exit {code}): {stderr}")]
    GitFailed {
        /// Git 子命令标识。
        op: &'static str,
        /// 退出码。
        code: i32,
        /// 错误输出摘要。
        stderr: String,
    },
}
