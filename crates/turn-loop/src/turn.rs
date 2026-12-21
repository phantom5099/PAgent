//! 固定本轮提示词和工具目录，每步吸收已保存的输入，收尾前再次核对待处理消息。

use approval::ExecutionGrant;
use context::{
    CompactionTrigger, ContextBudget, ContextWindow, HistoryRequest, project_assistant_response,
};
use hook::HookContext;
use llm::{CompletionRequest, CompletionResponse, StreamDelta, ToolDefinition};
use tokio::{sync::mpsc, task};
use tokio_util::sync::CancellationToken;

use crate::{
    compaction::{TurnCompactionHost, map_context_error},
    error::{TurnLoopError, map_llm_error},
    event::TurnEvent,
    port::{FinishDecision, TurnDeps, TurnInput, TurnOutcome, TurnPort},
    prompt::build_frozen_system_prompt,
    tools::{build_frozen_tool_definitions, execute_tool_calls},
};

pub(crate) struct StepRuntime<'a> {
    pub(crate) input: &'a TurnInput,
    pub(crate) budget: &'a ContextBudget,
    pub(crate) frozen_system: &'a str,
    pub(crate) frozen_tools: &'a [ToolDefinition],
    pub(crate) deps: &'a TurnDeps,
    pub(crate) cancel: &'a CancellationToken,
}

impl StepRuntime<'_> {
    pub(crate) fn hook_context<'a>(&'a self, grant: &'a ExecutionGrant) -> HookContext<'a> {
        HookContext {
            session_id: self.input.locator.session_id().as_str(),
            turn_id: Some(self.input.turn_id.get()),
            policy: grant.policy(),
            cancel: self.cancel,
        }
    }
}

enum StepNext {
    ContinueLoop,
    CheckFinish { final_text: String },
}

/// 接管 [`ContextWindow`] 并执行一个回合。调用方应已保存首条输入，并通过端口协调后续写入。
///
/// 模型、系统提示词和工具目录在本轮固定，工具授权在每波执行前读取。
/// 通过 `cancel` 请求中止并等待 [`TurnOutcome`]，以收回窗口。中断不会撤销
/// 已保存的记录或已发生的工具副作用，已启动的工具还可能需要时间返回结果。
pub async fn run_turn(
    mut window: ContextWindow,
    input: TurnInput,
    deps: &TurnDeps,
    port: &mut impl TurnPort,
    cancel: CancellationToken,
) -> TurnOutcome {
    if cancel.is_cancelled() {
        return TurnOutcome::Interrupted { window };
    }
    let model = match deps.catalog().resolve_model(&input.model_id) {
        Ok(model) => model,
        Err(err) => {
            return TurnOutcome::Failed {
                window,
                error: map_llm_error(err),
            };
        }
    };
    let budget = ContextBudget {
        model_id: model.id.clone(),
        compaction_model_id: deps.compaction_model().map(str::to_owned),
        context_window: model.context_window,
    };

    let cwd = input.locator.cwd().clone();
    let prompt_contributors = deps.prompt_contributors_arc();
    let frozen_system =
        match task::spawn_blocking(move || build_frozen_system_prompt(&cwd, &prompt_contributors))
            .await
        {
            Ok(prompt) => prompt,
            Err(err) => {
                return TurnOutcome::Failed {
                    window,
                    error: TurnLoopError::Internal(format!("failed to build system prompt: {err}")),
                };
            }
        };
    if cancel.is_cancelled() {
        return TurnOutcome::Interrupted { window };
    }

    let frozen_tools = build_frozen_tool_definitions(deps.tools());
    let runtime = StepRuntime {
        input: &input,
        budget: &budget,
        frozen_system: &frozen_system,
        frozen_tools: &frozen_tools,
        deps,
        cancel: &cancel,
    };
    match run_step_loop(&mut window, &runtime, port).await {
        Ok(final_text) => TurnOutcome::Completed { window, final_text },
        Err(TurnLoopError::Cancelled) => TurnOutcome::Interrupted { window },
        Err(error) => TurnOutcome::Failed { window, error },
    }
}

async fn run_step_loop(
    window: &mut ContextWindow,
    runtime: &StepRuntime<'_>,
    port: &mut impl TurnPort,
) -> Result<String, TurnLoopError> {
    let mut trigger = CompactionTrigger::Auto;

    loop {
        if runtime.cancel.is_cancelled() {
            return Err(TurnLoopError::Cancelled);
        }
        trigger = match execute_single_step(window, runtime, port, trigger).await? {
            StepNext::ContinueLoop => CompactionTrigger::Auto,
            StepNext::CheckFinish { final_text } => {
                let Some(next) =
                    settle_finish_handshake(window, runtime, port, &final_text).await?
                else {
                    return Ok(final_text);
                };
                next
            }
        };
    }
}

/// 同一份候选回复仅检查一次。脚本运行时 Actor 可接收新消息，最终决定由 Actor 原子提交。
async fn settle_finish_handshake(
    window: &mut ContextWindow,
    rt: &StepRuntime<'_>,
    port: &mut impl TurnPort,
    final_text: &str,
) -> Result<Option<CompactionTrigger>, TurnLoopError> {
    loop {
        let pending = port.take_inputs().await?;
        if !pending.absorbed_records.is_empty() {
            return Ok(Some(pending.apply(window)));
        }
        if !pending.force_compact {
            break;
        }
        compact_before_finish(window, rt, port).await?;
    }

    let grant = port.execution_policy(rt.input.locator.cwd().as_path());
    let mut decision = rt
        .deps
        .hooks()
        .stop(&rt.hook_context(&grant), final_text)
        .await;
    loop {
        match port.request_finish(decision).await? {
            // Continue 携带已经落盘的输入，须先并入窗口，再由步循环处理取消。
            FinishDecision::Continue(more) => return Ok(Some(more.apply(window))),
            FinishDecision::Finish | FinishDecision::CompactOnly(_) if rt.cancel.is_cancelled() => {
                return Err(TurnLoopError::Cancelled);
            }
            FinishDecision::StopLimitExceeded => {
                return Err(TurnLoopError::StopLimitExceeded {
                    limit: rt.deps.max_stop_continuations(),
                });
            }
            FinishDecision::Finish => return Ok(None),
            FinishDecision::CompactOnly(pending) => {
                compact_before_finish(window, rt, port).await?;
                decision = pending;
            }
        }
    }
}

async fn compact_before_finish(
    window: &mut ContextWindow,
    rt: &StepRuntime<'_>,
    port: &mut impl TurnPort,
) -> Result<(), TurnLoopError> {
    window
        .compact_now(
            rt.deps.model_client(),
            rt.budget,
            &mut TurnCompactionHost::new(port, rt),
            rt.cancel,
        )
        .await
        .map_err(map_context_error)?;
    Ok(())
}

async fn execute_single_step(
    window: &mut ContextWindow,
    rt: &StepRuntime<'_>,
    port: &mut impl TurnPort,
    trigger: CompactionTrigger,
) -> Result<StepNext, TurnLoopError> {
    let step_inputs = port.take_inputs().await?;
    let allow_empty_reply = step_inputs.allow_empty_reply;
    let trigger = match step_inputs.apply(window) {
        CompactionTrigger::Forced => CompactionTrigger::Forced,
        CompactionTrigger::Auto => trigger,
    };

    let mut messages = {
        let mut host = TurnCompactionHost::new(port, rt);
        window
            .history(
                HistoryRequest {
                    model: rt.deps.model_client(),
                    assets: rt.deps.store().reader(),
                    cwd: rt.input.locator.cwd(),
                    budget: rt.budget,
                    trigger,
                    cancel: rt.cancel,
                },
                &mut host,
            )
            .await
            .map_err(map_context_error)?
    };

    window.extend_permissions(port.take_permission_changes().await?, &mut messages);
    let req = CompletionRequest {
        model_id: rt.budget.model_id.clone(),
        system: rt.frozen_system.to_owned(),
        messages,
        tools: rt.frozen_tools.to_vec(),
    };
    let response = stream_model_step(rt.deps, &req, port, rt.cancel).await?;
    let final_text = if response.tool_calls.is_empty() && !response.text.trim().is_empty() {
        response.text.clone()
    } else {
        String::new()
    };
    let (usage, projected) = project_assistant_response(rt.input.turn_id, response);
    let Some((assistant_record, tool_calls)) = projected else {
        if !allow_empty_reply {
            return Err(TurnLoopError::EmptyResponse);
        }
        port.emit(TurnEvent::Executing { usage }).await;
        return Ok(StepNext::CheckFinish {
            final_text: String::new(),
        });
    };

    port.commit(window, assistant_record).await?;
    port.emit(TurnEvent::Executing { usage }).await;

    if tool_calls.is_empty() {
        return Ok(StepNext::CheckFinish { final_text });
    }
    execute_tool_calls(&tool_calls, window, rt, port).await?;
    Ok(StepNext::ContinueLoop)
}

async fn stream_model_step(
    deps: &TurnDeps,
    req: &CompletionRequest,
    port: &mut impl TurnPort,
    cancel: &CancellationToken,
) -> Result<CompletionResponse, TurnLoopError> {
    let (delta_tx, mut delta_rx) = mpsc::unbounded_channel();
    let mut on_delta = move |delta: StreamDelta| {
        drop(delta_tx.send(delta));
    };

    let completion_fut = deps
        .model_client()
        .stream_completion(req, &mut on_delta, cancel);
    tokio::pin!(completion_fut);

    let outcome = loop {
        tokio::select! {
            res = &mut completion_fut => break res,
            maybe_delta = delta_rx.recv() => {
                if let Some(delta) = maybe_delta {
                    emit_delta(port, delta).await;
                }
            }
        }
    };

    // 排空模型流结束瞬间尚未转发的尾部增量
    while let Ok(delta) = delta_rx.try_recv() {
        emit_delta(port, delta).await;
    }

    outcome.map_err(map_llm_error)
}

async fn emit_delta(port: &mut impl TurnPort, delta: StreamDelta) {
    let event = match delta {
        StreamDelta::Reasoning(text) => TurnEvent::ReasoningDelta(text),
        StreamDelta::Text(text) => TurnEvent::TextDelta(text),
    };
    port.emit(event).await;
}
