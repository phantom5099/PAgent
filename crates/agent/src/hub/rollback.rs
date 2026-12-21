//! 把普通回滚和带外部恢复动作的回滚交给目标 Actor，由它持有唯一提交权。

use std::{future::Future, pin::Pin};

use session::{SessionLocator, TurnId};
use tokio::sync::oneshot;

use super::SessionHub;
use crate::{
    command::{BeforePersistOutcome, Command, RollbackOp, RollbackResult},
    error::AgentError,
    lifecycle::RollbackWithError,
};

impl SessionHub {
    /// 停止目标会话的活动任务，回到 `through_turn_id` 开始前的对话状态。
    ///
    /// 该轮及已有的后续回合从有效历史中隐藏，编号不复用。操作无法撤销，
    /// 不会恢复工作区文件。需要协调外部恢复时使用 [`rollback_context_with`]。
    pub async fn rollback_context(
        &self,
        locator: &SessionLocator,
        through_turn_id: TurnId,
        reason: String,
    ) -> Result<RollbackResult, AgentError> {
        self.dispatch(locator, |reply| Command::RollbackContext {
            through_turn_id,
            reason,
            op: Box::new(PlainRollbackOp { reply }),
        })
        .await
    }
}

/// 在目标会话的写锁内准备回滚，执行一次外部动作，成功后追加回滚事件并发布新窗口。
///
/// 动作开始前检查调用方是否已取消。开始后即使调用方断开，仍继续结算。
/// [`RollbackWithError::BeforePersist`] 表示动作失败，可能已产生部分副作用。
/// [`RollbackWithError::Commit`] 表示动作成功但转录追加失败，外部修改不会自动撤销。
pub async fn rollback_context_with<T, E, F, Fut>(
    hub: &SessionHub,
    locator: &SessionLocator,
    through_turn_id: TurnId,
    reason: String,
    before_persist: F,
) -> Result<(T, RollbackResult), RollbackWithError<E>>
where
    T: Send + 'static,
    E: Send + 'static,
    F: FnOnce(SessionLocator, TurnId) -> Fut + Send + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
{
    hub.ensure_actor(locator, &hub.generation())
        .await
        .map_err(RollbackWithError::Prepare)?
        .request(|reply| {
            let locator = locator.clone();
            Command::RollbackContext {
                through_turn_id,
                reason,
                op: Box::new(ActionRollbackOp {
                    action: move || before_persist(locator, through_turn_id),
                    reply,
                }),
            }
        })
        .await
        .map_err(RollbackWithError::Prepare)?
}

struct PlainRollbackOp {
    reply: oneshot::Sender<Result<RollbackResult, AgentError>>,
}

impl RollbackOp for PlainRollbackOp {
    fn is_cancelled(&self) -> bool {
        self.reply.is_closed()
    }

    fn fail_before_run(self: Box<Self>, err: AgentError) {
        drop(self.reply.send(Err(err)));
    }

    fn run_before_persist(
        self: Box<Self>,
    ) -> Pin<Box<dyn Future<Output = BeforePersistOutcome> + Send>> {
        let reply = self.reply;
        Box::pin(async move {
            BeforePersistOutcome::Proceed(Box::new(move |res| drop(reply.send(res))))
        })
    }
}

struct ActionRollbackOp<T, E, F> {
    action: F,
    reply: oneshot::Sender<Result<(T, RollbackResult), RollbackWithError<E>>>,
}

impl<T, E, F, Fut> RollbackOp for ActionRollbackOp<T, E, F>
where
    T: Send + 'static,
    E: Send + 'static,
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
{
    fn is_cancelled(&self) -> bool {
        self.reply.is_closed()
    }

    fn fail_before_run(self: Box<Self>, err: AgentError) {
        drop(self.reply.send(Err(RollbackWithError::Prepare(err))));
    }

    fn run_before_persist(
        self: Box<Self>,
    ) -> Pin<Box<dyn Future<Output = BeforePersistOutcome> + Send>> {
        let Self { action, reply } = *self;
        Box::pin(async move {
            match action().await {
                Ok(value) => BeforePersistOutcome::Proceed(Box::new(move |res| {
                    let mapped = match res {
                        Ok(rollback) => Ok((value, rollback)),
                        Err(err) => Err(RollbackWithError::Commit(err)),
                    };
                    drop(reply.send(mapped));
                })),
                Err(err) => BeforePersistOutcome::Aborted(Box::new(move || {
                    drop(reply.send(Err(RollbackWithError::BeforePersist(err))));
                })),
            }
        })
    }
}
