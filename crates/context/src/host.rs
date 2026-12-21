//! 上下文压缩宿主端口（由调用方 `turn-loop` 或空闲压缩路径实现，隔离发帧与落盘）。

use std::future::Future;

use crate::{
    error::PersistError,
    window::{CompactionCommit, ContextWindow},
};

/// 上下文压缩触发模式（闭合枚举）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompactionTrigger {
    /// 自动阈值触发（微压缩 25% / 摘要压缩 85%）。
    Auto,
    /// 用户显式触发强制压缩。
    Forced,
}

/// 压缩记录持久化提交结果（闭合枚举）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PersistOutcome {
    /// 源输入区间仍有效且记录已成功落盘并同步至 `window`。
    Committed,
    /// 外部并发修改（如回滚或并发摘要）已使本次压缩的源输入失效，宿主已拒绝落盘并将 `window` 刷新为磁盘最新状态。
    SkippedStale,
}

/// 一次摘要尝试的最终结果。微压缩和无待摘要的历史均不产生此事件。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SummaryOutcome {
    /// 摘要已持久化并进入窗口。
    Committed,
    /// 模型返回空摘要，或提交时原历史已过期。
    Skipped,
    /// 模型或存储调用失败。
    Failed,
    /// 摘要任务被中止。
    Cancelled,
}

/// 由宿主保存压缩记录并接收摘要通知。只有实际尝试摘要时才调用开始和结束回调。
pub trait CompactionHost: Send {
    /// 二级摘要压缩开始前触发（用于向订阅者推送压缩相位事件）。
    fn compaction_started(&mut self, trigger: CompactionTrigger)
    -> impl Future<Output = ()> + Send;

    /// 持锁回合通过 `commit_in_locked_turn` 提交，空闲时通过 `commit_reconciled_with_disk` 核对并合并最新历史。
    fn persist_record(
        &mut self,
        window: &mut ContextWindow,
        commit: CompactionCommit,
    ) -> impl Future<Output = Result<PersistOutcome, PersistError>> + Send;

    /// 每次开始均有一次对应结束。仅已提交的摘要接收宿主提供的额外上下文。
    fn compaction_finished(
        &mut self,
        trigger: CompactionTrigger,
        outcome: SummaryOutcome,
    ) -> impl Future<Output = Option<String>> + Send;
}
