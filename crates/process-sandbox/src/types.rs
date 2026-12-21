//! OS 沙箱策略输入、执行规格、隔离强度与退出归因规则（先判 runner 失败，再判沙箱拒绝）。

use std::{collections::BTreeMap, path::PathBuf};

use crate::error::ProcessSandboxError;

/// 受限启动时的文件写入范围。直接启动使用独立的 [`crate::spawn_unconfined`] 入口。
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RestrictedMode {
    /// 只读：仅允许写入沙箱私有临时目录，工作区与其余路径只读。
    ReadOnly,
    /// 允许写入指定目录。Windows 会将宿主全局临时目录替换为私有目录。
    WorkspaceWrite {
        /// 允许写入的规范化根目录列表。
        writable_roots: Vec<PathBuf>,
    },
}

/// 受限子进程网络隔离开关。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessNetwork {
    /// 禁止外网（Linux `--unshare-net`、macOS `(deny network*)`、Windows 报告 `Partial`）。
    Disabled,
    /// 允许外网。
    Enabled,
}

/// 平台沙箱实际达成的强制隔离强度。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Enforcement {
    /// 平台能落实所选策略。直接启动也返回此值，此时没有文件或网络限制。
    Full,
    /// 文件写入获 OS 强制执行，但个别维度受 OS 机制限制（如 Windows 受限令牌无法单独禁网）。
    Partial,
}

/// 根据退出码和诊断文本推测的原因，无法证明命令实际执行到了哪一步。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DenialAttribution {
    /// 检测到沙箱运行器启动或初始化失败的迹象。
    RunnerFailure,
    /// 检测到权限拒绝的迹象。
    SandboxDenied,
    /// 成功退出，或未命中上述两类特征。
    Normal,
}

/// 传入 `process-sandbox` 的受限策略快照。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcessPolicy {
    /// 受限写入模式及合法可写根载荷。
    pub mode: RestrictedMode,
    /// 网络访问开关。
    pub network: ProcessNetwork,
    /// 用于确定性派生 Windows 能力 SID 的会话标识。
    pub session_id: String,
}

/// 决定子进程能否从父进程接收输入。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StdinMode {
    /// 空输入，读取即达 EOF。
    Null,
    /// 可写管道，用于传入钩子事件或持续发送 MCP 消息。
    Piped,
}

/// 待启动的子进程规格。
#[derive(Clone, Debug)]
pub struct SpawnSpec {
    /// 可执行程序名或绝对路径。
    pub program: String,
    /// 传给程序的参数列表（不含 `argv[0]`）。
    pub args: Vec<String>,
    /// 子进程工作目录。
    pub cwd: PathBuf,
    /// 附加或覆盖的环境变量（子进程默认继承当前环境再叠加本映射）。
    pub env_overrides: BTreeMap<String, String>,
    /// 标准输入模式（默认场景显式传 `StdinMode::Null`，交互子进程传 `StdinMode::Piped`）。
    pub stdin: StdinMode,
}

impl SpawnSpec {
    pub(crate) fn validate(&self) -> Result<(), ProcessSandboxError> {
        if self.program.trim().is_empty() {
            return Err(ProcessSandboxError::InvalidSpec {
                reason: "program must be non-empty".to_owned(),
            });
        }
        if self.program.contains('\0') || self.args.iter().any(|a| a.contains('\0')) {
            return Err(ProcessSandboxError::InvalidSpec {
                reason: "program and arguments must not contain NUL bytes".to_owned(),
            });
        }
        if !self.cwd.is_dir() {
            return Err(ProcessSandboxError::InvalidSpec {
                reason: format!("working directory '{}' does not exist", self.cwd.display()),
            });
        }
        for (k, v) in &self.env_overrides {
            if k.is_empty() || k.contains('=') || k.contains('\0') || v.contains('\0') {
                return Err(ProcessSandboxError::InvalidSpec {
                    reason: format!("invalid environment override key '{k}'"),
                });
            }
        }
        Ok(())
    }
}

/// Windows `STATUS_DLL_INIT_FAILED` (`0xC0000142`) 的有符号 32 位表示。
pub(crate) const WINDOWS_STATUS_DLL_INIT_FAILED: i32 = 0xC000_0142_u32.cast_signed();
/// Windows `STATUS_ACCESS_DENIED` (`0xC0000022`) 的有符号 32 位表示。
const WINDOWS_STATUS_ACCESS_DENIED: i32 = 0xC000_0022_u32.cast_signed();

const RUNNER_FAILURE_MARKERS: &[&str] = &[
    "bwrap:",
    "sandbox-exec:",
    "setting up uid map",
    "creating new namespace failed",
    "status_dll_init_failed",
    "0xc0000142",
];

const SANDBOX_DENIAL_MARKERS: &[&str] = &[
    "read-only file system",
    "permission denied",
    "operation not permitted",
    "access is denied",
    "access to the path",
    "unauthorizedaccessexception",
    "eperm",
    "eacces",
    "erofs",
];

/// 零退出码直接归为普通退出。非零时，结合 Windows 状态码和标准错误文本，
/// 先判断运行器故障，再判断权限拒绝。当前分类不使用隔离强度。
#[must_use]
pub fn attribute_exit(
    exit_code: i32,
    stderr_text: &str,
    _enforcement: Enforcement,
) -> DenialAttribution {
    if exit_code == 0 {
        return DenialAttribution::Normal;
    }

    if cfg!(windows) && exit_code == WINDOWS_STATUS_DLL_INIT_FAILED {
        return DenialAttribution::RunnerFailure;
    }

    let lower = stderr_text.to_ascii_lowercase();
    if RUNNER_FAILURE_MARKERS
        .iter()
        .any(|marker| lower.contains(marker))
    {
        return DenialAttribution::RunnerFailure;
    }

    // Windows ERROR_ACCESS_DENIED (5) / STATUS_ACCESS_DENIED 或典型拒绝诊断文本
    let windows_denied_code =
        cfg!(windows) && (exit_code == 5 || exit_code == WINDOWS_STATUS_ACCESS_DENIED);
    if windows_denied_code
        || SANDBOX_DENIAL_MARKERS
            .iter()
            .any(|marker| lower.contains(marker))
    {
        return DenialAttribution::SandboxDenied;
    }

    DenialAttribution::Normal
}
