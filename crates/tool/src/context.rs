//! 单次工具调用的工作区策略与会话身份。

use std::{borrow::Cow, path::Path};

use sandbox::ExecutionPolicy;
use tokio_util::sync::CancellationToken;

/// 一个阶段的上下文。标识和取消令牌由调用者持有，执行策略可以移交给阻塞任务。
#[derive(Clone)]
pub struct ToolContext<'a> {
    session_id: &'a str,
    root_session_id: &'a str,
    call_id: &'a str,
    policy: Cow<'a, ExecutionPolicy>,
    cancel: &'a CancellationToken,
}

impl<'a> ToolContext<'a> {
    /// 将本阶段的执行策略与原调用绑定。
    #[must_use]
    pub const fn new(
        session_id: &'a str,
        root_session_id: &'a str,
        call_id: &'a str,
        policy: Cow<'a, ExecutionPolicy>,
        cancel: &'a CancellationToken,
    ) -> Self {
        Self {
            session_id,
            root_session_id,
            call_id,
            policy,
            cancel,
        }
    }

    /// 当前会话标识。
    #[must_use]
    pub const fn session_id(&self) -> &'a str {
        self.session_id
    }

    /// 会话树根标识。根会话返回自身的标识。
    #[must_use]
    pub const fn root_session_id(&self) -> &'a str {
        self.root_session_id
    }

    /// 当前工具调用标识。
    #[must_use]
    pub const fn call_id(&self) -> &'a str {
        self.call_id
    }

    /// 当前工作区根目录。
    #[must_use]
    pub fn cwd(&self) -> &Path {
        self.policy.workspace_root()
    }

    /// 借用当前阶段的实际执行边界。
    #[must_use]
    pub fn policy(&self) -> &ExecutionPolicy {
        &self.policy
    }

    /// 消费上下文并取出可移入任务的策略。仅在原策略为借用时复制。
    #[must_use]
    pub fn into_policy(self) -> ExecutionPolicy {
        self.policy.into_owned()
    }

    /// 借用回合取消令牌。长期运行的工具需主动监听，并按自身语义收尾。
    #[must_use]
    pub const fn cancel(&self) -> &'a CancellationToken {
        self.cancel
    }
}
