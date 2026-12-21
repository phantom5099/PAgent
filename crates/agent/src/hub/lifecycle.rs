//! 区分删除、未使用回收和运行时停机。普通空闲卸载只撤销实例，无权释放工具资源。

#[cfg(test)]
mod tests;

use std::{collections::HashSet, fmt::Write as _};

use session::{DeletionOutcome, SessionLocator, SessionMetaRecord};
use tokio::sync::oneshot;
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::TaskTracker,
};

use super::{ActorRegistryGuard, AgentTree, Generation, SessionHub};
use crate::{
    command::Command,
    error::AgentError,
    io::{
        delete_if_untouched_root_async, delete_session_tree_async, list_descendants_bottom_up_async,
    },
};

/// 在调度取消后尝试回收尚未使用的顶层会话。传入创建时返回的元数据。
///
/// 仅当会话空闲、没有待答交互或延迟来信、没有子会话且转录仍只有初始元数据时才允许删除。
/// 成功删除返回 `Ok(true)`。条件不满足、其他写者持锁或会话已不存在时返回 `Ok(false)`。
pub async fn reclaim_untouched_session(
    hub: &SessionHub,
    locator: &SessionLocator,
    expected_initial_meta: SessionMetaRecord,
) -> Result<bool, AgentError> {
    if locator.is_subagent() {
        return Err(AgentError::InvalidInput {
            field: "session_id",
            reason: "conditional untouched session reclaim only applies to root sessions"
                .to_owned(),
        });
    }
    match hub
        .dispatch(locator, |reply| Command::ReclaimIfUntouched {
            expected_meta: expected_initial_meta,
            reply,
        })
        .await
    {
        Ok(reclaimed) => Ok(reclaimed),
        Err(AgentError::SessionNotFound { .. } | AgentError::SessionDeleted { .. }) => Ok(false),
        Err(err) => Err(err),
    }
}

impl SessionHub {
    /// 停止并删除目标会话和全部后代，清理已删除成员的工具与外部资源。
    ///
    /// 删除交给后台任务后，丢弃等待不会中止清理。即使返回错误，部分转录也可能已经删除。
    pub async fn delete_session(&self, locator: &SessionLocator) -> Result<(), AgentError> {
        let mut guard = DeletingSubtreeGuard::new(self.generation());
        // 先禁止目标派生，再等同一临界区中已预留路径的首轮创建完成。后代逐层重复，直到磁盘集合稳定。
        guard.mark(locator).await?;
        loop {
            let current =
                list_descendants_bottom_up_async(self.store().clone(), locator.clone()).await?;
            let mut grew = false;
            for desc in current.into_iter().rev() {
                if guard.locators.contains(&desc) {
                    continue;
                }
                guard.mark(&desc).await?;
                grew = true;
            }
            if !grew {
                break;
            }
        }

        // 停机取消未提交的删除。提交开始后，交给独立任务完成磁盘操作和清理。
        let commit = guard.generation.lock()?.tasks.token();
        let hub = self.clone();
        let target = locator.clone();

        let commit_handle = tokio::spawn(async move {
            let _commit = commit;
            let outcome = delete_session_tree_async(hub.store().clone(), target).await?;
            let res = hub.finalize_deletion(outcome).await;
            drop(guard);
            res
        });
        commit_handle.await.map_err(|err| AgentError::Internal {
            message: format!("delete commit task failed: {err}"),
            source: Box::new(err),
        })?
    }

    // 调用本方法的 Actor 已确认本地空闲，且在本次提交完成前不会接收下一条命令。
    pub(crate) async fn reclaim_idle_root(
        &self,
        locator: &SessionLocator,
        expected: SessionMetaRecord,
    ) -> Result<bool, AgentError> {
        let mut guard = DeletingSubtreeGuard::new(self.generation());
        {
            let mut reg = guard.generation.lock()?;
            if !reg.tree.can_reclaim_root(locator) || !reg.deleting.insert(locator.clone()) {
                return Ok(false);
            }
            guard.locators.insert(locator.clone());
        }
        let outcome =
            delete_if_untouched_root_async(self.store().clone(), locator.clone(), expected).await?;
        let reclaimed = !outcome.deleted.is_empty();
        self.finalize_deletion(outcome).await?;
        Ok(reclaimed)
    }

    async fn finalize_deletion(&self, outcome: DeletionOutcome) -> Result<(), AgentError> {
        let mut hook_errors = Vec::new();
        for member in &outcome.deleted {
            if let Err(source) = self.cleanup_deleted_member_resources(member).await {
                hook_errors.push((member.session_id().as_str().to_owned(), source));
            }
        }

        let mut iter = hook_errors.into_iter();
        if let Some((first_sid, source)) = iter.next() {
            let mut summary = format!("{first_sid}: {source}");
            for (sid, err) in iter {
                let _written = write!(summary, "; {sid}: {err}");
            }
            let cleanup = format!("session lifecycle delete cleanup failed: {summary}");
            return Err(match outcome.result {
                Ok(()) => AgentError::Internal {
                    message: cleanup,
                    source,
                },
                Err(err) => AgentError::Internal {
                    message: format!("{err}; {cleanup}"),
                    source: Box::new(err),
                },
            });
        }
        outcome.result.map_err(AgentError::from_session)
    }

    async fn cleanup_deleted_member_resources(
        &self,
        member: &SessionLocator,
    ) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        let started = {
            let mut reg = self.lock();
            // 先提交删除事实。撤销唯一的注册项会取消实例寿命，唤醒停在删除屏障上的 Actor。
            reg.deleted.insert(member.clone());
            reg.actors.remove(member);
            reg.unregister_agent(member);
            reg.tree.deleted(member);
            reg.tool_sessions.remove(member)
        };
        if started {
            let deps = self.deps().clone();
            let id = member.session_id().clone();
            if let Err(err) =
                tokio::task::spawn_blocking(move || deps.close_session(id.as_str())).await
            {
                tracing::warn!(
                    module = "agent",
                    error = %err,
                    "close_session cleanup worker failed after committed tree delete"
                );
            }
        }
        if let Some(hook) = self.lifecycle() {
            hook.on_session_deleted(member).await?;
        }
        Ok(())
    }

    /// 停止当前全部会话。排空期间暂停注册，清理完成后可以再次加载会话。
    /// 首次轮询即移交独立任务，并发调用等待同一次清理。
    pub async fn shutdown_all(&self) {
        let drained = {
            let mut reg = self.lock();
            if reg.tasks.close() {
                for (_, ready) in reg.loading.drain() {
                    ready.cancel();
                }
                // 注销与停止注册共用一个临界区。通道之外还有在途发送端，不能仅靠关闭通道取消回合。
                for entry in reg.actors.values() {
                    entry.lifetime.cancel();
                }
                let actors = std::mem::take(&mut reg.actors);
                let tasks = reg.tasks.clone();
                let hub = self.clone();
                tokio::spawn(async move {
                    drop(actors);
                    tasks.wait().await;
                    hub.finish_shutdown().await;
                });
            }
            reg.drained.clone()
        };
        drained.cancelled().await;
    }

    async fn finish_shutdown(&self) {
        self.drain_permissions().await;
        let sessions = {
            let mut reg = self.lock();
            reg.tree = AgentTree::default();
            std::mem::take(&mut reg.tool_sessions)
        };
        if !sessions.is_empty() {
            let deps = self.deps().clone();
            if let Err(err) = tokio::task::spawn_blocking(move || {
                for locator in sessions {
                    deps.close_session(locator.session_id().as_str());
                }
            })
            .await
            {
                tracing::warn!(module = "agent", error = %err, "failed to close session tools");
            }
        }
        let mut reg = self.lock();
        reg.deleting.clear();
        reg.tasks = TaskTracker::new();
        std::mem::take(&mut reg.drained).cancel();
    }
}

impl ActorRegistryGuard {
    pub(crate) fn check_target(&self) -> Result<(), AgentError> {
        self.update(|reg| reg.check_target(&self.locator))
            .ok_or(AgentError::Cancelled)?
    }
}

/// 删除失败或请求在提交前取消时，先撤销删除标记，再唤醒仍然存在的会话。
struct DeletingSubtreeGuard {
    generation: Generation,
    locators: HashSet<SessionLocator>,
    resume: DropGuard,
}

impl DeletingSubtreeGuard {
    fn new(generation: Generation) -> Self {
        Self {
            generation,
            locators: HashSet::new(),
            resume: CancellationToken::new().drop_guard(),
        }
    }

    async fn mark(&mut self, locator: &SessionLocator) -> Result<(), AgentError> {
        let (pending, tx) = {
            let mut reg = self.generation.lock()?;
            if !reg.deleting.insert(locator.clone()) {
                return Err(AgentError::TurnStopping {
                    session_id: locator.session_id().as_str().to_owned(),
                });
            }
            self.locators.insert(locator.clone());
            (
                reg.tree.pending_births(locator),
                reg.actors.get(locator).map(|entry| entry.tx.clone()),
            )
        };
        for done in pending {
            done.cancelled().await;
        }
        if let Some(tx) = tx {
            let (reply_tx, reply_rx) = oneshot::channel();
            let command = Command::Quiesce {
                reply: reply_tx,
                resume: self.resume.token().clone(),
            };
            if tx.send(command).await.is_ok()
                && let Ok(res) = reply_rx.await
            {
                return res;
            }
        }
        Ok(())
    }
}

impl Drop for DeletingSubtreeGuard {
    fn drop(&mut self) {
        let Ok(mut reg) = self.generation.lock() else {
            return;
        };
        for loc in &self.locators {
            reg.deleting.remove(loc);
        }
    }
}
