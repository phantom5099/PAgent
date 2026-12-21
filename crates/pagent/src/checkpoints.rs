//! 按会话查询回合起点，或依次恢复工作区和回滚有效历史。两个写入步骤可能分别失败。

use std::{future::Future, pin::Pin};

use agent::{
    AgentError, LifecycleError, RollbackWithError, SessionHub, SessionLifecycleHook, TurnEndFuture,
    rollback_context_with,
};
use checkpoint::CheckpointStore;
pub use checkpoint::{CheckpointDiff, CheckpointEntry, CheckpointError};
use session::{SessionLocator, TurnId};
use thiserror::Error;

/// 恢复指定回合代码快照并同步回滚会话转录的结果（HTTP 与 Rust SDK 共用同一恢复用例）。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestoreCheckpointOutcome {
    /// 该回合及此前记录的后续回合已从有效历史中隐藏。
    pub turn_id: TurnId,
    /// 对应 Shadow Git 提交哈希。
    pub commit_id: String,
    /// 回滚后上下文估算 token 数。
    pub prompt_estimate: u64,
}

/// 恢复失败时，调用者可以区分文件操作和转录提交阶段。
#[derive(Debug, Error)]
pub enum RestoreError {
    /// 会话尚未准备好，文件恢复未开始。
    #[error("cannot prepare session rollback: {0}")]
    Prepare(#[source] AgentError),
    /// 快照恢复失败，工作区可能已部分修改，未提交回滚事件。
    #[error("checkpoint restore failed: {0}")]
    Checkpoint(#[source] CheckpointError),
    /// 文件已恢复，转录追加失败。原上下文窗口尚未切换，需要核对工作区和转录。
    #[error("workspace restored but transcript rollback failed: {0}")]
    Commit(#[source] AgentError),
}

/// 借用会话定位器和运行时资源，确保查询与恢复使用同一会话。
pub struct Checkpoints<'a> {
    store: &'a CheckpointStore,
    hub: &'a SessionHub,
    locator: &'a SessionLocator,
}

impl<'a> Checkpoints<'a> {
    pub(crate) const fn new(
        store: &'a CheckpointStore,
        hub: &'a SessionHub,
        locator: &'a SessionLocator,
    ) -> Self {
        Self {
            store,
            hub,
            locator,
        }
    }

    /// 按回合号升序列出该会话已保存的起点。未产生文件变化的回合通常没有快照。
    pub async fn list(&self) -> Result<Vec<CheckpointEntry>, CheckpointError> {
        self.store.list_checkpoints(self.locator).await
    }

    /// 比较该轮起点与当前工作区。未跟踪文件相对于当前 Shadow Git 索引列出。
    ///
    /// 预览不会锁定工作区或预留一次恢复。正文可能截断，请检查 `truncated`。
    pub async fn diff(&self, turn_id: TurnId) -> Result<CheckpointDiff, CheckpointError> {
        self.store.diff_checkpoint(self.locator, turn_id).await
    }

    /// 停止目标会话的活跃任务，恢复到本轮开始前，再追加会话回滚事件。
    ///
    /// **可能覆盖或删除文件，回滚无法撤销。** 会话写锁不阻止其他会话或编辑器
    /// 修改同一工作区。文件恢复开始前会检查请求是否已取消。开始后丢弃等待
    /// 不会终止恢复和后续提交。
    ///
    /// [`RestoreError::Prepare`] 表示尚未开始恢复文件，[`RestoreError::Checkpoint`]
    /// 表示工作区可能已部分修改。[`RestoreError::Commit`] 表示文件已恢复，
    /// 但会话转录追加失败。只有转录写入成功后才发布新窗口。
    pub async fn restore(&self, turn_id: TurnId) -> Result<RestoreCheckpointOutcome, RestoreError> {
        let store = self.store.clone();
        let (summary, rollback) = rollback_context_with(
            self.hub,
            self.locator,
            turn_id,
            format!("restored checkpoint for turn {turn_id}"),
            move |locator, id| async move { store.restore_checkpoint(&locator, id).await },
        )
        .await
        .map_err(|error| match error {
            RollbackWithError::Prepare(err) => RestoreError::Prepare(err),
            RollbackWithError::BeforePersist(err) => RestoreError::Checkpoint(err),
            RollbackWithError::Commit(err) => RestoreError::Commit(err),
        })?;
        Ok(RestoreCheckpointOutcome {
            turn_id: summary.turn_id,
            commit_id: summary.commit_id,
            prompt_estimate: rollback.prompt_estimate,
        })
    }
}

pub(crate) struct CheckpointLifecycleHook(pub(crate) CheckpointStore);

impl SessionLifecycleHook for CheckpointLifecycleHook {
    fn on_turn_start<'a>(
        &'a self,
        locator: &'a SessionLocator,
        turn_id: TurnId,
    ) -> Pin<Box<dyn Future<Output = Option<TurnEndFuture>> + Send + 'a>> {
        Box::pin(async move {
            match self.0.begin_turn(locator, turn_id).await {
                Ok(Some(baseline)) => Some(Box::pin(async move {
                    if let Err(err) = baseline.finish().await {
                        tracing::warn!(
                            module = "pagent",
                            turn_id = turn_id.get(),
                            error = %err,
                            "failed to finalize turn shadow git checkpoint"
                        );
                    }
                }) as TurnEndFuture),
                Ok(None) => None,
                Err(err) => {
                    tracing::warn!(
                        module = "pagent",
                        turn_id = turn_id.get(),
                        error = %err,
                        "failed to stage turn start shadow git snapshot"
                    );
                    None
                }
            }
        })
    }

    fn on_session_deleted<'a>(
        &'a self,
        locator: &'a SessionLocator,
    ) -> Pin<Box<dyn Future<Output = Result<(), LifecycleError>> + Send + 'a>> {
        Box::pin(async move {
            self.0
                .remove_session_repo(locator)
                .await
                .map_err(|err| Box::new(err) as LifecycleError)
        })
    }
}
