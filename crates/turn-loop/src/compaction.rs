//! 回合内经 `TurnPort` 提交压缩结果。空闲压缩在短时写锁内核对历史，合并后归还窗口。

use std::{mem, path::Path};

use approval::ExecutionGrant;
use context::{
    CompactionCommit, CompactionHost, CompactionOutcome, CompactionTrigger, ContextBudget,
    ContextWindow, PersistError, PersistOutcome, SummaryOutcome,
};
use hook::{CompactOutcome, CompactTrigger, HookContext, HookRunner};
use session::{FileFingerprint, SessionLocator};
use tokio::task;
use tokio_util::sync::CancellationToken;

use crate::{
    error::{TurnLoopError, map_llm_error},
    event::TurnEvent,
    port::{TurnDeps, TurnPort},
    turn::StepRuntime,
};

const fn hook_trigger(trigger: CompactionTrigger) -> CompactTrigger {
    match trigger {
        CompactionTrigger::Auto => CompactTrigger::Auto,
        CompactionTrigger::Forced => CompactTrigger::Manual,
    }
}

async fn after_summary(
    hooks: &HookRunner,
    context: &HookContext<'_>,
    trigger: CompactionTrigger,
    outcome: SummaryOutcome,
) -> Option<String> {
    let status = match outcome {
        SummaryOutcome::Committed => CompactOutcome::Committed,
        SummaryOutcome::Skipped => CompactOutcome::Skipped,
        SummaryOutcome::Cancelled => CompactOutcome::Cancelled,
        SummaryOutcome::Failed => CompactOutcome::Failed,
    };
    // 中断也需要向脚本交付终态，收尾仍受单条规则的超时约束。
    let cleanup = HookContext {
        cancel: &CancellationToken::new(),
        ..*context
    };
    hooks
        .post_compact(&cleanup, hook_trigger(trigger), status)
        .await
}

/// 空闲压缩返回的窗口、最近一次取得的文件指纹，以及压缩结果。
pub struct IdleCompactionOutput {
    /// 归还的上下文，可能包含提交时重读的新记录。
    pub window: ContextWindow,
    /// 最近一次确认的文件指纹。若未取得新指纹，则保留原值。
    pub fingerprint: Option<FileFingerprint>,
    /// 本次压缩执行结果。
    pub result: Result<CompactionOutcome, TurnLoopError>,
}

/// 回合运行期压缩宿主：当前回合已持续独占旁路 `.lock`，推送 `Compress`/`Executing` 相位并经 `TurnPort::append` 落盘后吸收。
pub(crate) struct TurnCompactionHost<'a, P: TurnPort> {
    port: &'a mut P,
    rt: &'a StepRuntime<'a>,
}

impl<'a, P: TurnPort> TurnCompactionHost<'a, P> {
    pub(crate) const fn new(port: &'a mut P, rt: &'a StepRuntime<'a>) -> Self {
        Self { port, rt }
    }
}

impl<P: TurnPort> CompactionHost for TurnCompactionHost<'_, P> {
    async fn compaction_started(&mut self, trigger: CompactionTrigger) {
        self.port.emit(TurnEvent::Compress).await;
        let grant = self
            .port
            .execution_policy(self.rt.input.locator.cwd().as_path());
        self.rt
            .deps
            .hooks()
            .pre_compact(&self.rt.hook_context(&grant), hook_trigger(trigger))
            .await;
    }

    async fn persist_record(
        &mut self,
        window: &mut ContextWindow,
        commit: CompactionCommit,
    ) -> Result<PersistOutcome, PersistError> {
        window
            .commit_in_locked_turn(commit, |record| self.port.append(record))
            .await
            .map_err(|err| {
                PersistError::new("actor failed to persist compaction record", Box::new(err))
            })
    }

    async fn compaction_finished(
        &mut self,
        trigger: CompactionTrigger,
        outcome: SummaryOutcome,
    ) -> Option<String> {
        let grant = self
            .port
            .execution_policy(self.rt.input.locator.cwd().as_path());
        let extra = after_summary(
            self.rt.deps.hooks(),
            &self.rt.hook_context(&grant),
            trigger,
            outcome,
        )
        .await;
        self.port.emit(TurnEvent::Executing { usage: None }).await;
        extra
    }
}

/// 空闲手动压缩宿主：按值移交源窗口进入单次 `spawn_blocking` 排他锁操作，直接逐条比对覆盖区间并原地归还合并后窗口。
struct IdleCompactionHost<'a> {
    deps: &'a TurnDeps,
    locator: &'a SessionLocator,
    grant: &'a (dyn Fn(&Path) -> ExecutionGrant + Sync),
    cancel: &'a CancellationToken,
    last_fp: Option<FileFingerprint>,
}

impl IdleCompactionHost<'_> {
    fn hook_context<'a>(&'a self, grant: &'a ExecutionGrant) -> HookContext<'a> {
        HookContext {
            session_id: self.locator.session_id().as_str(),
            turn_id: None,
            policy: grant.policy(),
            cancel: self.cancel,
        }
    }
}

impl CompactionHost for IdleCompactionHost<'_> {
    async fn compaction_started(&mut self, trigger: CompactionTrigger) {
        let grant = (self.grant)(self.locator.cwd().as_path());
        self.deps
            .hooks()
            .pre_compact(&self.hook_context(&grant), hook_trigger(trigger))
            .await;
    }

    async fn persist_record(
        &mut self,
        window: &mut ContextWindow,
        commit: CompactionCommit,
    ) -> Result<PersistOutcome, PersistError> {
        let source = mem::take(window);
        let store = self.deps.store().clone();
        let locator = self.locator.clone();
        let (returned_window, persist_res) = task::spawn_blocking(move || {
            let opened = match store.open_turn_writer(&locator) {
                Ok(opened) => opened,
                Err(err) => return (source, Err(err)),
            };
            let mut writer = opened.writer;
            let (live_window, outcome_res) =
                source.commit_reconciled_with_disk(commit, opened.session.records, |record| {
                    writer.append_after_turn(record)
                });
            let res = outcome_res.and_then(|outcome| writer.fingerprint().map(|fp| (outcome, fp)));
            (live_window, res)
        })
        .await
        .map_err(|err| {
            PersistError::new(
                "blocking task failed while persisting idle compaction record",
                Box::new(err),
            )
        })?;

        *window = returned_window;
        let (outcome, fp) = persist_res.map_err(|err| {
            PersistError::new(
                "session writer failed to persist idle compaction record",
                Box::new(err),
            )
        })?;
        self.last_fp = Some(fp);
        Ok(outcome)
    }

    async fn compaction_finished(
        &mut self,
        trigger: CompactionTrigger,
        outcome: SummaryOutcome,
    ) -> Option<String> {
        let grant = (self.grant)(self.locator.cwd().as_path());
        after_summary(
            self.deps.hooks(),
            &self.hook_context(&grant),
            trigger,
            outcome,
        )
        .await
    }
}

/// 空闲时主动压缩历史。生成摘要期间不持有写锁，提交时短暂持锁核对并合并最新记录。
///
/// 若回滚已改变待压缩的记录，则跳过过期结果。即使取消或失败，
/// 调用方也应接收 [`IdleCompactionOutput`] 中的窗口。已经提交的压缩记录仍然生效。
pub async fn compact_idle(
    mut window: ContextWindow,
    base_fingerprint: Option<FileFingerprint>,
    locator: SessionLocator,
    model_id: &str,
    deps: &TurnDeps,
    cancel: CancellationToken,
    grant: impl Fn(&Path) -> ExecutionGrant + Send + Sync,
) -> IdleCompactionOutput {
    if cancel.is_cancelled() {
        return IdleCompactionOutput {
            window,
            fingerprint: base_fingerprint,
            result: Err(TurnLoopError::Cancelled),
        };
    }
    let model = match deps.catalog().resolve_model(model_id) {
        Ok(model) => model,
        Err(err) => {
            return IdleCompactionOutput {
                window,
                fingerprint: base_fingerprint,
                result: Err(map_llm_error(err)),
            };
        }
    };
    let budget = ContextBudget {
        model_id: model.id.clone(),
        compaction_model_id: deps.compaction_model().map(str::to_owned),
        context_window: model.context_window,
    };
    let mut host = IdleCompactionHost {
        deps,
        locator: &locator,
        grant: &grant,
        cancel: &cancel,
        last_fp: base_fingerprint,
    };
    let result = window
        .compact_now(deps.model_client(), &budget, &mut host, &cancel)
        .await
        .map_err(map_context_error);

    IdleCompactionOutput {
        window,
        fingerprint: host.last_fp,
        result,
    }
}

pub(crate) fn map_context_error(err: context::ContextError) -> TurnLoopError {
    match err {
        context::ContextError::Cancelled => TurnLoopError::Cancelled,
        other @ (context::ContextError::Persist(_)
        | context::ContextError::Llm(_)
        | context::ContextError::Asset(_)) => TurnLoopError::Context(other),
    }
}
