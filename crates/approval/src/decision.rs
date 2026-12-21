//! 将本阶段的访问需求合并为一次准入判定，区分用户同意执行和扩大进程权限。

use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};

use crate::ExecutionGrant;

/// 单次人工审批结果。只有当前阶段能够使用本次答复。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApprovalOutcome {
    /// 用户明确批准本次执行。
    AllowedOnce,
    /// 用户拒绝本次执行。
    Rejected,
    /// 本次审批已取消。用户取消审批不会中止回合，回合中止也可能产生此结果。
    Cancelled,
    /// 无可用交互订阅者或答复通道。
    Unavailable,
}

/// 工具为当前执行阶段声明的能力。调用方需填入预检结果，判定时不会探测路径或解析命令。
pub struct Operation {
    /// 可以修改文件或外部资源。
    pub mutates: bool,
    /// 具备联网能力。
    pub network: bool,
    /// 由子进程执行。此时批准联网能力本身不会解除进程隔离。
    pub process: bool,
    /// 文件预检或进程显式申请的最低模式。`None` 和较低的模式均保留基础模式。
    pub requested: Option<SandboxMode>,
}

/// 本阶段的准入决策。
pub enum ApprovalDecision {
    /// 操作已处于允许范围内。
    Allowed,
    /// 只有当用户批准时，才能把待确认的策略交给执行者。
    NeedsApproval(ExecutionPolicy),
}

impl ExecutionGrant {
    /// 合并本阶段的修改、联网和提权需求，返回放行决定或待批准的策略。
    ///
    /// [`ApprovalDecision::Allowed`] 沿用 [`Self::policy`]。需要批准时，宿主网络请求
    /// 可以单独获得联网权限，受限进程只有申请并获准完全访问才会解除网络限制。
    /// 拒绝、取消或无人答复时应放弃候选策略，下一阶段有新的访问需求时须重新判定。
    ///
    /// ```
    /// use std::path::Path;
    ///
    /// use approval::{ApprovalDecision, ExecutionGrant, Operation};
    /// use sandbox::{NetworkAccess, SandboxMode};
    ///
    /// let grant = ExecutionGrant::read_only(Path::new("project"));
    /// let fetch = Operation { mutates: false, network: true, process: false, requested: None };
    /// let ApprovalDecision::NeedsApproval(candidate) = grant.evaluate(&fetch) else {
    ///     panic!("只读模式下联网应先询问");
    /// };
    /// assert_eq!(candidate.network(), NetworkAccess::Enabled);
    /// assert_eq!(candidate.mode(), SandboxMode::ReadOnly);
    /// assert_eq!(grant.policy().network(), NetworkAccess::Disabled);
    /// ```
    #[must_use]
    pub fn evaluate(&self, operation: &Operation) -> ApprovalDecision {
        let current = self.policy();
        let mode = current.mode();
        let required = mode.max(operation.requested.unwrap_or(mode));
        let ask_network = operation.network && current.network() == NetworkAccess::Disabled;
        let ask_mutation = operation.mutates && mode == SandboxMode::ReadOnly;
        if required == mode && !ask_network && !ask_mutation {
            return ApprovalDecision::Allowed;
        }

        // 进程具备联网能力会触发审批，但普通调用不会因此解除系统隔离。
        let network = if ask_network && !operation.process {
            NetworkAccess::Enabled
        } else {
            current.network()
        };
        ApprovalDecision::NeedsApproval(ExecutionPolicy::new(
            current.workspace_root(),
            required,
            network,
        ))
    }
}
