//! OS 进程沙箱错误类型（不泄漏平台底层错误类型，保留 `#[source]` 链）。

use std::io;

use thiserror::Error;

/// 进程沙箱准备或启动失败原因。
#[derive(Debug, Error)]
pub enum ProcessSandboxError {
    /// 目标平台缺少所需沙箱运行时（如 Linux 无 `bwrap`、macOS 无 `sandbox-exec`），绝不降级无隔离运行。
    #[error("OS sandbox unavailable: {reason}")]
    Unavailable {
        /// 不可用原因。
        reason: String,
    },
    /// 启动规格参数非法（如空程序名或目录缺失）。
    #[error("invalid process spawn specification: {reason}")]
    InvalidSpec {
        /// 非法原因。
        reason: String,
    },
    /// 底层文件系统或进程 I/O 错误。
    #[error("process sandbox I/O failed ({context}): {source}")]
    Io {
        /// 操作上下文。
        context: &'static str,
        /// 底层 I/O 错误。
        #[source]
        source: io::Error,
    },
    /// 平台原生安全 API 调用失败（如 Win32 `CreateRestrictedToken` / `SetNamedSecurityInfoW`）。
    #[error("OS sandbox API '{api}' failed with error code {code}")]
    Os {
        /// 失败的系统 API 名称。
        api: &'static str,
        /// 操作系统错误码。
        code: u32,
    },
}
