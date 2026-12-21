//! 可选会话生命周期观察端口（`agent` 不感知具体外部产物，未注入时完全无副作用）。

use std::{error::Error, future::Future, pin::Pin};

use session::{SessionLocator, TurnId};

use crate::error::AgentError;

/// 回合结束时的消费式收尾回调（仅在 `on_turn_start` 返回 `Some` 时执行）。
pub type TurnEndFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

/// 生命周期清理回调返回的动态错误对象（保留原始 `#[source]` 错误链）。
pub type LifecycleError = Box<dyn Error + Send + Sync>;

/// 由顶层组合根可选注入的会话生命周期观察者；未注入时 `agent` 完全不受影响。
pub trait SessionLifecycleHook: Send + Sync {
    /// 回合开始前通知外部观察者；仅返回 `Some(finish)` 时才在回合结束后执行收尾。
    fn on_turn_start<'a>(
        &'a self,
        locator: &'a SessionLocator,
        turn_id: TurnId,
    ) -> Pin<Box<dyn Future<Output = Option<TurnEndFuture>> + Send + 'a>>;

    /// 该成员的转录已删除，通知观察者清理关联资源。整棵树只删除了一部分时也会通知已删成员。
    fn on_session_deleted<'a>(
        &'a self,
        locator: &'a SessionLocator,
    ) -> Pin<Box<dyn Future<Output = Result<(), LifecycleError>> + Send + 'a>>;
}

/// 前置动作与转录提交的阶段错误。
#[derive(Debug, thiserror::Error)]
pub enum RollbackWithError<E> {
    /// 在执行外部动作之前，会话准备失败。
    #[error("cannot prepare rollback: {0}")]
    Prepare(#[source] AgentError),
    /// 外部动作执行失败，不追加回滚事件。
    #[error("rollback action failed: {0}")]
    BeforePersist(#[source] E),
    /// 外部动作已成功，转录提交失败。
    #[error("cannot commit rollback: {0}")]
    Commit(#[source] AgentError),
}
