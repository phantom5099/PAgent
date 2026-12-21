//! 按单次执行策略检查文件写入并启动进程。策略由调用者提供，本模块不发起审批。
//!
//! 宿主网络工具还需单独检查目标地址。[`check_literal_ip_host`] 预检字面地址，
//! [`resolve_and_verify_host`] 返回通过检查的整组连接地址。

use std::path::{Path, PathBuf};

use process_sandbox::{
    ProcessNetwork, ProcessPolicy, RestrictedMode, spawn_confined, spawn_unconfined,
};

mod boundary;
mod error;
mod ssrf;

#[cfg(test)]
mod tests;

pub use boundary::{
    canonicalize_for_write, recheck_write_target_before_write, required_write_mode,
};
pub use error::SandboxError;
pub use process_sandbox::{
    ChildKiller, ConfinedChild, DenialAttribution, Enforcement, SpawnSpec, StdinMode,
    attribute_exit,
};
pub use ssrf::{IpSafety, SsrfError, check_literal_ip_host, classify_ip, resolve_and_verify_host};

/// 沙箱写入范围按权限从低到高排列。文件工具的读取不受此模式约束。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum SandboxMode {
    /// 只读：任何写操作均视为越界（子进程仅可写沙箱私有临时目录）。
    ReadOnly,
    /// 工作区写：允许写入工作区及平台临时目录。
    WorkspaceWrite,
    /// 完全放开：所有写入放行，子进程不经过 OS 沙箱直接启动。
    FullAccess,
}

impl SandboxMode {
    /// 返回用于诊断提示的稳定模式名。
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only",
            Self::WorkspaceWrite => "workspace_write",
            Self::FullAccess => "full_access",
        }
    }
}

/// 请求的网络权限。实际进程隔离强度见 [`ConfinedChild::enforcement`]。
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum NetworkAccess {
    /// 关闭网络权限。Windows 受限令牌无法单独阻断子进程联网。
    Disabled,
    /// 允许联网。宿主发起的网络工具请求仍需检查目标地址。
    Enabled,
}

/// 单次工具或钩子调用的不可变执行策略快照（已解析的调用与运行中进程保留原快照）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExecutionPolicy {
    mode: SandboxMode,
    network: NetworkAccess,
    workspace_root: PathBuf,
}

impl ExecutionPolicy {
    /// 绑定工作区和文件、网络边界。完全访问直接启动进程，网络权限随之开放。
    #[must_use]
    pub fn new(root: &Path, mode: SandboxMode, network: NetworkAccess) -> Self {
        Self {
            mode,
            network: if mode == SandboxMode::FullAccess {
                NetworkAccess::Enabled
            } else {
                network
            },
            workspace_root: root.to_owned(),
        }
    }

    /// 返回本次调用生效的沙箱模式。
    #[must_use]
    pub const fn mode(&self) -> SandboxMode {
        self.mode
    }

    /// 返回本次调用生效的网络访问开关。
    #[must_use]
    pub const fn network(&self) -> NetworkAccess {
        self.network
    }

    /// 返回主工作区根目录。
    #[must_use]
    pub fn workspace_root(&self) -> &Path {
        &self.workspace_root
    }
}

/// 按本次策略同步启动子进程，调用方负责排空管道和等待退出。
///
/// [`SandboxMode::FullAccess`] 直接启动。受限模式缺少系统隔离能力时返回错误，
/// 可用 [`SandboxError::is_unavailable`] 识别。Windows 请求禁网时仍可能启动，
/// 此时 [`ConfinedChild::enforcement`] 返回 [`Enforcement::Partial`]。
pub fn spawn_process(
    spec: &SpawnSpec,
    policy: &ExecutionPolicy,
    session_id: &str,
) -> Result<ConfinedChild, SandboxError> {
    let restricted_mode = match policy.mode {
        SandboxMode::FullAccess => return Ok(spawn_unconfined(spec)?),
        SandboxMode::ReadOnly => RestrictedMode::ReadOnly,
        SandboxMode::WorkspaceWrite => RestrictedMode::WorkspaceWrite {
            writable_roots: boundary::writable_roots(policy.workspace_root())?,
        },
    };

    let network = match policy.network {
        NetworkAccess::Disabled => ProcessNetwork::Disabled,
        NetworkAccess::Enabled => ProcessNetwork::Enabled,
    };

    let proc_policy = ProcessPolicy {
        mode: restricted_mode,
        network,
        session_id: session_id.to_owned(),
    };
    Ok(spawn_confined(spec, &proc_policy)?)
}
