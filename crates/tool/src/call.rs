//! 单次调用计划。工具拥有已解析的参数，调度方只读取资源需求并交付实际执行策略。

use std::{future::Future, pin::Pin};

use sandbox::SandboxMode;

use crate::{ToolContext, ToolOutcome, ToolSpec};

/// 本次调用在工具静态声明之外携带的资源信息。
pub enum Access {
    /// 无需补充资源信息。
    Plain,
    /// 一批文件写入。
    Write {
        /// 预检得到的最低写入模式。
        required: SandboxMode,
    },
    /// 进程启动参数。未声明模式时遵守当前边界。
    Process {
        /// 期望使用的进程沙箱模式。
        requested: Option<SandboxMode>,
    },
    /// 主机发起的一次网络请求。
    Network,
    /// 对外部服务产生变更。
    ExternalMutation,
}

/// 准备阶段只解析与预检。失败时直接返回工具错误。
pub type PrepareFuture<'a> =
    Pin<Box<dyn Future<Output = Result<PreparedCall<'a>, ToolOutcome>> + Send + 'a>>;
type Step<'a> = Pin<Box<dyn Future<Output = CallProgress<'a>> + Send + 'a>>;

/// 当前阶段完成后返回最终结果，或交出需要重新评估的新阶段。
pub enum CallProgress<'a> {
    /// 操作结束。
    Complete(ToolOutcome),
    /// 获得新的资源信息，尚未执行下一步。
    Next(PreparedCall<'a>),
}

/// 当前阶段实际涉及的能力。静态声明与动态资源信息取并集。
pub struct CallFacts {
    /// 修改文件或外部资源。
    pub mutates: bool,
    /// 可能对外联网。
    pub network: bool,
    /// 执行子进程。
    pub process: bool,
    /// 文件所需或进程请求的沙箱模式。
    pub requested: Option<SandboxMode>,
}

/// 一次性执行计划。构造时封存参数，执行时消费整个计划。
pub struct PreparedCall<'a> {
    access: Access,
    run: Box<dyn FnOnce(ToolContext<'a>) -> Step<'a> + Send + 'a>,
}

impl<'a> PreparedCall<'a> {
    /// 无需动态预检时直接返回准备结果。静态声明的写入和联网能力仍参与审批。
    pub fn plain<F, Fut>(run: F) -> PrepareFuture<'a>
    where
        F: FnOnce(ToolContext<'a>) -> Fut + Send + 'a,
        Fut: Future<Output = ToolOutcome> + Send + 'a,
    {
        Box::pin(std::future::ready(Ok(Self::new(Access::Plain, run))))
    }

    /// 将资源描述和单次执行绑定。
    pub fn new<F, Fut>(access: Access, run: F) -> Self
    where
        F: FnOnce(ToolContext<'a>) -> Fut + Send + 'a,
        Fut: Future<Output = ToolOutcome> + Send + 'a,
    {
        Self {
            access,
            run: Box::new(move |ctx| {
                Box::pin(async move { CallProgress::Complete(run(ctx).await) })
            }),
        }
    }

    /// 当前访问才能确定后续权限时使用。闭包返回 `Ok` 交出新计划，
    /// 返回 `Err` 则以该工具结果结束调用。
    pub fn then<F, Fut>(access: Access, run: F) -> Self
    where
        F: FnOnce(ToolContext<'a>) -> Fut + Send + 'a,
        Fut: Future<Output = Result<Self, ToolOutcome>> + Send + 'a,
    {
        Self {
            access,
            run: Box::new(move |ctx| {
                Box::pin(async move {
                    match run(ctx).await {
                        Ok(next) => CallProgress::Next(next),
                        Err(error) => CallProgress::Complete(error),
                    }
                })
            }),
        }
    }

    /// 汇总静态与动态能力。声明的文件修改或联网能力始终生效。
    #[must_use]
    pub fn facts(&self, spec: ToolSpec) -> CallFacts {
        let mut facts = CallFacts {
            mutates: spec.modifies_files,
            network: spec.accesses_network,
            process: false,
            requested: None,
        };
        match self.access {
            Access::Plain => {}
            Access::Write { required } => {
                facts.requested = Some(required);
                facts.mutates = true;
            }
            Access::Process { requested } => {
                facts.process = true;
                facts.requested = requested;
            }
            Access::Network => facts.network = true,
            Access::ExternalMutation => facts.mutates = true,
        }
        facts
    }

    /// 消费计划，将本阶段获准使用的策略交给工具。
    ///
    /// 调用方负责在执行前检查权限与取消信号，遇到 [`CallProgress::Next`] 重新判定。
    pub fn execute(
        self,
        ctx: ToolContext<'a>,
    ) -> impl Future<Output = CallProgress<'a>> + Send + 'a {
        (self.run)(ctx)
    }
}
