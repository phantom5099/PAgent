//! 将工具声明的操作与本批调用共享的工作区权限比较，决定是否需要单次批准。
//!
//! [`ExecutionGrant::evaluate`] 只计算策略。回合引擎负责请求答复，只有
//! [`ApprovalOutcome::AllowedOnce`] 才能让当前阶段使用候选策略。

use std::path::Path;

use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};

mod decision;

#[cfg(test)]
mod tests;

pub use decision::{ApprovalDecision, ApprovalOutcome, Operation};

/// 一波工具及钩子共享的基础执行策略，单次批准不会修改此快照。
pub struct ExecutionGrant {
    policy: ExecutionPolicy,
}

impl ExecutionGrant {
    /// 只读模式下，操作声明会修改资源、联网或需要更高文件权限时询问。
    #[must_use]
    pub fn read_only(root: &Path) -> Self {
        Self::restricted(root, SandboxMode::ReadOnly)
    }

    /// 允许写入工作区和平台临时目录。要求完全访问或声明联网时询问。
    #[must_use]
    pub fn workspace(root: &Path) -> Self {
        Self::restricted(root, SandboxMode::WorkspaceWrite)
    }

    fn restricted(root: &Path, mode: SandboxMode) -> Self {
        Self {
            policy: ExecutionPolicy::new(root, mode, NetworkAccess::Disabled),
        }
    }

    /// 允许工作区外写入与网络访问，不申请额外授权。
    #[must_use]
    pub fn full_access(root: &Path) -> Self {
        Self {
            policy: ExecutionPolicy::new(root, SandboxMode::FullAccess, NetworkAccess::Enabled),
        }
    }

    /// 借用基础策略。直接放行的操作使用此策略，单次提权不会改变它。
    #[must_use]
    pub const fn policy(&self) -> &ExecutionPolicy {
        &self.policy
    }
}
