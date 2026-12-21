//! 沙箱策略与路径边界校验错误类型。

use std::{io, path::PathBuf};

use process_sandbox::ProcessSandboxError;
use thiserror::Error;

/// 沙箱策略解析、路径围栏或受限子进程启动错误。
#[derive(Debug, Error)]
pub enum SandboxError {
    /// 写目标路径包含非法成分、软链环或无法规范化。
    #[error("invalid write target path '{}': {reason}", path.display())]
    InvalidPath {
        /// 原始路径。
        path: PathBuf,
        /// 非法原因。
        reason: String,
    },
    /// 写前复检发现目标路径越出当前策略可写根集合。
    #[error("write target '{}' is outside allowed writable roots", path.display())]
    OutOfBounds {
        /// 规范化后的越界路径。
        path: PathBuf,
    },
    /// 路径规范化期间发生底层文件系统 I/O 错误。
    #[error("failed to inspect path '{}': {source}", path.display())]
    Io {
        /// 目标路径。
        path: PathBuf,
        /// 底层 I/O 错误。
        #[source]
        source: io::Error,
    },
    /// 底层 OS 进程沙箱不可用或启动失败。
    #[error(transparent)]
    Process(#[from] ProcessSandboxError),
}

impl SandboxError {
    /// 仅当底层 OS 进程沙箱明确缺失可用 runner 时返回 `true`（类型化判定，禁止下游扫报错文案）。
    #[must_use]
    pub const fn is_unavailable(&self) -> bool {
        match self {
            Self::Process(proc_err) => match proc_err {
                ProcessSandboxError::Unavailable { .. } => true,
                ProcessSandboxError::InvalidSpec { .. }
                | ProcessSandboxError::Io { .. }
                | ProcessSandboxError::Os { .. } => false,
            },
            Self::InvalidPath { .. } | Self::OutOfBounds { .. } | Self::Io { .. } => false,
        }
    }
}
