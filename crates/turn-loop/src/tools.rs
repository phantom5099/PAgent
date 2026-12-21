//! 由工具判断本次调用能否并发。每波共享基础权限，结果按模型给出的调用顺序提交。

use std::{borrow::Cow, path::Path};

use approval::{ApprovalDecision, ApprovalOutcome, ExecutionGrant, Operation};
use context::ContextWindow;
use futures_util::future::join_all;
use hook::ToolDecision;
use llm::ToolDefinition;
use session::{StoredToolCall, TranscriptRecord};
use tool::{CallProgress, Tool, ToolContext, ToolOutcome, ToolRegistry};

use crate::{
    error::TurnLoopError,
    event::TurnEvent,
    port::{TurnInput, TurnPort},
    turn::StepRuntime,
};

/// 构造回合开局冻结的确定性有序工具定义列表（维持提示词缓存不变量）。
pub(crate) fn build_frozen_tool_definitions(registry: &ToolRegistry) -> Vec<ToolDefinition> {
    registry
        .specs()
        .into_iter()
        .map(|spec| ToolDefinition {
            name: spec.name.to_owned(),
            description: spec.description.to_owned(),
            parameters_schema_json: spec.parameters_schema_json.to_owned(),
        })
        .collect()
}

/// 执行单步模型返回的全部工具调用：按并发分类保序分波执行，并行与串行路径共享同一个真实审批通道与单次权限快照。
pub(crate) async fn execute_tool_calls(
    calls: &[StoredToolCall],
    window: &mut ContextWindow,
    rt: &StepRuntime<'_>,
    port: &mut impl TurnPort,
) -> Result<(), TurnLoopError> {
    for call in calls {
        port.emit(TurnEvent::ToolCall { call: call.clone() }).await;
    }

    let cwd = rt.input.locator.cwd().as_path();
    let mut remaining = calls;
    let mut feedback = Vec::new();
    while !remaining.is_empty() {
        if rt.cancel.is_cancelled() {
            return Err(TurnLoopError::Cancelled);
        }
        let grant = port.execution_policy(cwd);
        let width = count_leading_parallel(remaining, cwd, rt.deps.tools()).max(1);
        let (batch, rest) = remaining.split_at(width);
        let outcomes = join_all(
            batch
                .iter()
                .map(|call| execute_single_call(call, rt, &grant, port)),
        )
        .await;
        // 后置脚本被中断时工具可能已经产生外部变更，先保留本波结果。
        for (call, (outcome, extra)) in batch.iter().zip(outcomes) {
            record_tool_outcome(call, outcome, window, rt.input, port).await?;
            feedback.extend(extra);
        }
        remaining = rest;
    }
    if rt.cancel.is_cancelled() {
        return Err(TurnLoopError::Cancelled);
    }
    // 所有工具响应必须紧随同一条助手消息，附加上下文不能拆散这组配对。
    for text in feedback {
        let record = TranscriptRecord::AdditionalContext {
            turn_id: rt.input.turn_id,
            text,
        };
        port.commit(window, record).await?;
    }
    Ok(())
}

fn count_leading_parallel(calls: &[StoredToolCall], cwd: &Path, registry: &ToolRegistry) -> usize {
    calls
        .iter()
        .take_while(|call| {
            registry
                .get(&call.name)
                .is_some_and(|t| t.parallel_safe_for(cwd, &call.arguments_json))
        })
        .count()
}

async fn execute_single_call(
    call: &StoredToolCall,
    rt: &StepRuntime<'_>,
    grant: &ExecutionGrant,
    port: &impl TurnPort,
) -> (ToolOutcome, Option<String>) {
    let Some(tool_impl) = rt.deps.tools().get(&call.name) else {
        return (
            ToolOutcome::err(format!("unknown tool '{}'", call.name)),
            None,
        );
    };
    let hooks = rt.deps.hooks();
    let context = rt.hook_context(grant);
    match hooks
        .pre_tool_use(&context, &call.name, &call.arguments_json)
        .await
    {
        ToolDecision::Allow => {}
        ToolDecision::Block { reason } => {
            return (
                ToolOutcome::err(format!("blocked by pre_tool_use hook: {reason}")),
                None,
            );
        }
    }
    let outcome = run_tool(tool_impl, call, rt, grant, port).await;
    let extra = hooks
        .post_tool_use(&context, &call.name, &outcome.text)
        .await;
    (outcome, extra)
}

async fn record_tool_outcome(
    call: &StoredToolCall,
    outcome: ToolOutcome,
    window: &mut ContextWindow,
    input: &TurnInput,
    port: &mut impl TurnPort,
) -> Result<(), TurnLoopError> {
    let record = TranscriptRecord::ToolResult {
        turn_id: input.turn_id,
        tool_call_id: call.id.clone(),
        tool_name: call.name.clone(),
        output: outcome.text.clone(),
    };
    port.commit(window, record).await?;
    port.emit(TurnEvent::ToolResult {
        call_id: call.id.clone(),
        name: call.name.clone(),
        output: outcome.text,
    })
    .await;
    Ok(())
}

async fn run_tool(
    tool: &dyn Tool,
    call: &StoredToolCall,
    rt: &StepRuntime<'_>,
    grant: &ExecutionGrant,
    port: &impl TurnPort,
) -> ToolOutcome {
    let context = rt.hook_context(grant);
    let locator = &rt.input.locator;
    let invocation = |policy| {
        ToolContext::new(
            locator.session_id().as_str(),
            locator.root_session_id().as_str(),
            &call.id,
            policy,
            rt.cancel,
        )
    };
    let base = invocation(Cow::Borrowed(grant.policy()));
    let mut plan = match tool.prepare(&call.arguments_json, &base).await {
        Ok(plan) => plan,
        Err(error) => return error,
    };
    loop {
        if rt.cancel.is_cancelled() {
            return ToolOutcome::err("tool call cancelled");
        }
        let facts = plan.facts(tool.spec());
        let decision = grant.evaluate(&Operation {
            mutates: facts.mutates,
            network: facts.network,
            process: facts.process,
            requested: facts.requested,
        });
        let policy = match decision {
            ApprovalDecision::Allowed => Cow::Borrowed(grant.policy()),
            ApprovalDecision::NeedsApproval(policy) => {
                rt.deps
                    .hooks()
                    .permission_request(&context, &call.name)
                    .await;
                let outcome = tokio::select! {
                    biased;
                    () = rt.cancel.cancelled() => ApprovalOutcome::Cancelled,
                    answer = port.request_approval(call) => answer,
                };
                match outcome {
                    ApprovalOutcome::AllowedOnce => Cow::Owned(policy),
                    ApprovalOutcome::Rejected => {
                        return ToolOutcome::err("operation denied by user");
                    }
                    ApprovalOutcome::Cancelled => return ToolOutcome::err("tool call cancelled"),
                    ApprovalOutcome::Unavailable => {
                        return ToolOutcome::err("approval unavailable");
                    }
                }
            }
        };
        match plan.execute(invocation(policy)).await {
            CallProgress::Complete(outcome) => return outcome,
            CallProgress::Next(next) => plan = next,
        }
    }
}
