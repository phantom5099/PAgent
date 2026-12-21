//! 钩子入口。按规则顺序运行脚本，并在对应事件内收敛其决策。

use std::{path::Path, sync::Arc};

use crate::{
    CompactOutcome, CompactTrigger, HookContext, HookError, PromptDecision, StopDecision,
    ToolDecision, TurnStatus,
    config::{Rule, load_rules_from_data_dir},
    decision::{Action, Reply},
    event::Event,
    process::{Failure, execute},
};

/// 各会话共享的一组不可变规则。克隆复用已加载的规则，修改文件需重新加载。
///
/// 每次事件按声明顺序执行命中的脚本。取消会停止后续调度并请求终止在途脚本，
/// 已经发生的文件写入等副作用不会回滚。
#[derive(Clone, Default)]
pub struct HookRunner {
    rules: Arc<[Rule]>,
}

impl HookRunner {
    /// 同步读取 `hooks.yaml`。文件缺失或为空时返回空规则集，读取失败或任一规则非法时返回错误。
    pub fn load_from_data_dir(data_dir: &Path) -> Result<Self, HookError> {
        Ok(Self {
            rules: load_rules_from_data_dir(data_dir)?.into(),
        })
    }

    /// 会话首次启动时收集补充上下文。
    pub async fn session_start(&self, ctx: &HookContext<'_>) -> Option<String> {
        self.context(ctx, Event::SessionStart).await
    }

    /// 在消息入队前检查用户文本。全部通过时按声明顺序用换行拼接补充上下文。
    /// 首次拦截、执行失败或输出无效时返回 [`PromptDecision::Block`]，丢弃已收集的上下文。
    pub async fn user_prompt_submit(&self, ctx: &HookContext<'_>, prompt: &str) -> PromptDecision {
        let mut additional_context = None;
        let reason = self
            .visit(
                ctx,
                Event::UserPromptSubmit { prompt },
                |reply| match reply {
                    Ok(Reply::Context { text }) => {
                        append(&mut additional_context, text);
                        None
                    }
                    other => block_reason(other),
                },
            )
            .await;
        match reason {
            Some(reason) => PromptDecision::Block { reason },
            None => PromptDecision::Allow { additional_context },
        }
    }

    /// 以工具名和原始参数字符串检查调用。拦截、执行失败或输出无效时返回 [`ToolDecision::Block`]。
    /// [`ToolDecision::Allow`] 只允许进入后续权限判定，脚本不能代替用户批准。
    pub async fn pre_tool_use(
        &self,
        ctx: &HookContext<'_>,
        name: &str,
        arguments: &str,
    ) -> ToolDecision {
        let event = Event::PreToolUse {
            tool_name: name,
            arguments,
        };
        match self.visit(ctx, event, block_reason).await {
            None => ToolDecision::Allow,
            Some(reason) => ToolDecision::Block { reason },
        }
    }

    /// 从工具执行结果收集补充上下文。
    pub async fn post_tool_use(
        &self,
        ctx: &HookContext<'_>,
        name: &str,
        output: &str,
    ) -> Option<String> {
        self.context(
            ctx,
            Event::PostToolUse {
                tool_name: name,
                output,
            },
        )
        .await
    }

    /// 通知脚本即将发起人工审批，不接收脚本的授权决定。
    pub async fn permission_request(&self, ctx: &HookContext<'_>, summary: &str) {
        self.observe(ctx, Event::PermissionRequest { summary })
            .await;
    }

    /// 仅在实际发起摘要压缩时通知脚本。
    pub async fn pre_compact(&self, ctx: &HookContext<'_>, trigger: CompactTrigger) {
        self.observe(ctx, Event::PreCompact { trigger }).await;
    }

    /// 通知压缩结果，只有新摘要已经提交才收集补充上下文。
    pub async fn post_compact(
        &self,
        ctx: &HookContext<'_>,
        trigger: CompactTrigger,
        outcome: CompactOutcome,
    ) -> Option<String> {
        let event = Event::PostCompact { trigger, outcome };
        match outcome {
            CompactOutcome::Committed => self.context(ctx, event).await,
            CompactOutcome::Skipped | CompactOutcome::Cancelled | CompactOutcome::Failed => {
                self.observe(ctx, event).await;
                None
            }
        }
    }

    /// 子智能体首次启动时收集补充上下文。
    pub async fn subagent_start(&self, ctx: &HookContext<'_>, agent_path: &str) -> Option<String> {
        self.context(ctx, Event::SubagentStart { agent_path }).await
    }

    /// 通知子智能体的回合结算。
    pub async fn subagent_stop(
        &self,
        ctx: &HookContext<'_>,
        agent_path: &str,
        outcome: TurnStatus,
    ) {
        self.observe(
            ctx,
            Event::SubagentStop {
                agent_path,
                outcome,
            },
        )
        .await;
    }

    /// 返回首个有效的续跑请求，忽略脚本错误和其他类型的答复。
    /// 是否采纳建议和扣减续跑次数由会话决定。
    pub async fn stop(&self, ctx: &HookContext<'_>, final_message: &str) -> StopDecision {
        let reason = self
            .visit(ctx, Event::Stop { final_message }, |reply| match reply {
                Ok(Reply::Action(Action::Continue { reason })) => Some(reason),
                Ok(
                    Reply::Empty {} | Reply::Context { .. } | Reply::Action(Action::Block { .. }),
                )
                | Err(_) => None,
            })
            .await;
        match reason {
            Some(reason) => StopDecision::Continue { reason },
            None => StopDecision::Finish,
        }
    }

    /// 通知主动中断。
    pub async fn interrupt(&self, ctx: &HookContext<'_>) {
        self.observe(ctx, Event::Interrupt).await;
    }

    /// 通知最终回合状态。
    pub async fn turn_end(&self, ctx: &HookContext<'_>, outcome: TurnStatus) {
        self.observe(ctx, Event::TurnEnd { outcome }).await;
    }

    async fn context(&self, ctx: &HookContext<'_>, event: Event<'_>) -> Option<String> {
        let mut collected = None;
        self.visit(ctx, event, |reply| {
            match reply {
                Ok(Reply::Context { text }) => append(&mut collected, text),
                Ok(Reply::Action(_) | Reply::Empty {}) | Err(_) => {}
            }
            None
        })
        .await;
        collected
    }

    async fn observe(&self, ctx: &HookContext<'_>, event: Event<'_>) {
        self.visit(ctx, event, |_| None).await;
    }

    async fn visit(
        &self,
        ctx: &HookContext<'_>,
        event: Event<'_>,
        mut decide: impl FnMut(Result<Reply, Failure>) -> Option<String>,
    ) -> Option<String> {
        let mut payload = None;
        for rule in self.rules.iter() {
            if !rule.matches(&event) {
                continue;
            }
            if ctx.cancel.is_cancelled() {
                return decide(Err(Failure::Cancelled));
            }
            let input = if let Some(input) = &payload {
                input
            } else {
                let Ok(bytes) = event.encode(ctx) else {
                    tracing::warn!(event = ?rule.point, "hook input cannot be encoded");
                    return decide(Err(Failure::Input));
                };
                payload.insert(Arc::from(bytes))
            };
            let result = execute(rule, ctx, Arc::clone(input))
                .await
                .and_then(|raw| Reply::parse(&raw));
            if let Err(error) = &result {
                tracing::warn!(event = ?rule.point, %error, "hook failed");
            }
            if let Some(reason) = decide(result) {
                return Some(reason);
            }
        }
        None
    }
}

fn block_reason(reply: Result<Reply, Failure>) -> Option<String> {
    match reply {
        Ok(Reply::Empty {}) => None,
        Ok(Reply::Action(Action::Block { reason })) => Some(reason),
        Ok(Reply::Context { .. } | Reply::Action(Action::Continue { .. })) => {
            Some(Failure::Output.to_string())
        }
        Err(failure) => Some(failure.to_string()),
    }
}

fn append(collected: &mut Option<String>, text: String) {
    match collected {
        Some(previous) => {
            previous.push('\n');
            previous.push_str(&text);
        }
        None => *collected = Some(text),
    }
}
