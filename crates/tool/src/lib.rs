//! 用 [`ToolRegistry`] 共享工具实现，用 [`ToolContext`] 区分每次调用的身份和权限。
//!
//! [`Tool::prepare`] 交出一次性计划。调度者评估 [`PreparedCall::facts`] 后才能执行，
//! 收到 [`CallProgress::Next`] 时须重新评估下一阶段。

use std::path::Path;

mod call;
mod context;
mod registry;

#[cfg(test)]
mod tests;

pub use call::{Access, CallFacts, CallProgress, PrepareFuture, PreparedCall};
pub use context::ToolContext;
pub use registry::{ToolRegistry, ToolRegistryBuilder};

/// 供模型选择工具并供调度者判断并行性和资源需求的静态声明。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ToolSpec {
    /// 工具唯一名称。
    pub name: &'static str,
    /// 面向模型的简明工具说明。
    pub description: &'static str,
    /// 参数 JSON Schema 字符串。
    pub parameters_schema_json: &'static str,
    /// 能否参与同波并发。
    pub parallel_safe: bool,
    /// 是否具备修改工作区或其他用户文件的能力。
    pub modifies_files: bool,
    /// 是否具备对外联网能力。
    pub accesses_network: bool,
}

/// 单次工具执行输出。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ToolOutcome {
    /// 返回给模型并写入转录的纯文本结果。
    pub text: String,
    /// 本次工具调用是否以错误告终。
    pub is_error: bool,
}

impl ToolOutcome {
    /// 构造成功工具结果。
    #[must_use]
    pub fn ok(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_error: false,
        }
    }

    /// 构造失败工具结果（返回给模型以决定重试或调整方案）。
    #[must_use]
    pub fn err(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_error: true,
        }
    }
}

/// 运行时共享的工具实现。不同会话可以并发调用，身份应取自 [`ToolContext`]。
pub trait Tool: Send + Sync {
    /// 返回工具静态规格。
    fn spec(&self) -> ToolSpec;

    /// 解析参数并预检所需资源，需授权的操作留给执行闭包。
    ///
    /// 此处只能看到基础策略。准备失败直接返回 [`ToolOutcome::err`]，
    /// 执行时以调度者交给闭包的新上下文为准。
    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a>;

    /// 允许动态工具根据目标元数据决定是否可以并行。
    fn parallel_safe_for(&self, _cwd: &Path, _arguments_json: &str) -> bool {
        self.spec().parallel_safe
    }

    /// 会话删除或运行时关闭时，释放该会话的资源，保留其他会话的状态。
    fn on_session_closed(&self, _session_id: &str) {}
}
