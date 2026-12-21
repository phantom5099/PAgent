//! 在 Linux、macOS 和 Windows 启动并管理子进程。系统调用和平台资源留在本模块。
//!
//! 调用者选择受限或直接启动，用 [`ConfinedChild`] 处理管道和等待退出，
//! 需要跨线程响应超时或取消时可单独持有 [`ChildKiller`]。

mod child;
mod error;
mod types;

#[cfg(target_os = "macos")]
mod darwin;
#[cfg(target_os = "linux")]
mod linux;
#[cfg(windows)]
mod windows;

#[cfg(test)]
mod tests;

pub use child::{ChildKiller, ConfinedChild};
pub use error::ProcessSandboxError;
pub use types::{
    DenialAttribution, Enforcement, ProcessNetwork, ProcessPolicy, RestrictedMode, SpawnSpec,
    StdinMode, attribute_exit,
};

/// 校验规格并按给定策略同步启动受限进程。可写根应由调用者事先规范化。
///
/// 规格无效返回 [`ProcessSandboxError::InvalidSpec`]，缺少平台支持或运行器返回
/// [`ProcessSandboxError::Unavailable`]。启动成功后也应检查 [`ConfinedChild::enforcement`]。
/// Windows 禁网只能达到 [`Enforcement::Partial`]，工作区目录的权限设置不会在退出时还原。
pub fn spawn_confined(
    spec: &SpawnSpec,
    policy: &ProcessPolicy,
) -> Result<ConfinedChild, ProcessSandboxError> {
    spec.validate()?;

    #[cfg(target_os = "linux")]
    {
        linux::spawn_linux_confined(spec, policy)
    }
    #[cfg(target_os = "macos")]
    {
        darwin::spawn_darwin_confined(spec, policy)
    }
    #[cfg(windows)]
    {
        windows::spawn_windows_confined(spec, policy)
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
    {
        let _ = policy;
        Err(ProcessSandboxError::Unavailable {
            reason: "OS process sandbox is not supported on this target platform".to_owned(),
        })
    }
}

/// 校验规格后直接启动进程，不施加文件或网络限制。仅用于已获完全访问权限的操作。
/// 进程仍加入独立进程组或 Windows 作业，以便在超时或取消时请求终止。
pub fn spawn_unconfined(spec: &SpawnSpec) -> Result<ConfinedChild, ProcessSandboxError> {
    spec.validate()?;

    #[cfg(windows)]
    {
        windows::spawn_windows_unconfined(spec)
    }
    #[cfg(not(windows))]
    {
        child::spawn_std_unconfined(spec)
    }
}
