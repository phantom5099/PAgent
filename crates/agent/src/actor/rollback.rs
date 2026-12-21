//! 冲突命令按先后取得后置动作。工作区恢复一旦开始，回滚提交由当前会话负责到底。

use context::ContextWindow;
use session::{TranscriptRecord, TurnId};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::{
    actor::SessionActor,
    command::{BeforePersistOutcome, RollbackOp, RollbackResult},
    error::AgentError,
    io::AsyncWriter,
    state::{ActorState, AfterStop, TurnPhase},
};

impl SessionActor {
    pub(super) async fn handle_rollback(
        &mut self,
        through_turn_id: TurnId,
        reason: String,
        op: Box<dyn RollbackOp>,
    ) {
        if op.is_cancelled() {
            return;
        }
        match &self.state {
            ActorState::Idle { .. } => {
                self.execute_rollback_idle(through_turn_id, reason, op)
                    .await;
            }
            ActorState::Turn(turn) if matches!(turn.phase, TurnPhase::Stopping(_)) => {
                op.fail_before_run(self.stopping_error());
            }
            ActorState::Admitting { .. } | ActorState::Compacting(_) | ActorState::Turn(_) => {
                if self.has_stop_action() {
                    op.fail_before_run(self.stopping_error());
                    return;
                }
                self.stop_for(AfterStop::RollbackContext {
                    through_turn_id,
                    reason,
                    op,
                });
            }
        }
    }

    pub(super) async fn handle_quiesce(
        &mut self,
        reply: oneshot::Sender<Result<(), AgentError>>,
        resume: CancellationToken,
    ) {
        if reply.is_closed() {
            return;
        }
        if self.has_stop_action() {
            drop(reply.send(Err(self.stopping_error())));
            return;
        }
        let after = AfterStop::Quiesce { reply, resume };
        if matches!(self.state, ActorState::Idle { .. }) {
            self.execute_after_stop(after).await;
        } else {
            self.stop_for(after);
        }
    }

    fn has_stop_action(&self) -> bool {
        matches!(
            self.state.after_stop(),
            Some(AfterStop::RollbackContext { .. } | AfterStop::Quiesce { .. })
        )
    }

    fn stop_for(&mut self, after: AfterStop) {
        match &mut self.state {
            ActorState::Admitting { job, .. } => {
                job.cancel.cancel();
                job.after = after;
            }
            ActorState::Compacting(job) => {
                job.cancel.work.cancel();
                job.after = after;
            }
            ActorState::Turn(turn) => match &mut turn.phase {
                TurnPhase::Running(running) => {
                    running.cancel.work.cancel();
                    self.close_running_turn(after);
                }
                TurnPhase::Stopping(current) => *current = after,
            },
            ActorState::Idle { .. } => {}
        }
    }

    pub(super) async fn execute_after_stop(&mut self, after: AfterStop) {
        match after {
            AfterStop::StopOnly => {}
            AfterStop::RollbackContext {
                through_turn_id,
                reason,
                op,
            } => {
                // 调用方在等待停止期间已取消请求时严禁执行破坏性恢复或清理
                if self.registry_guard.lifetime.is_cancelled() || op.is_cancelled() {
                    return;
                }
                self.execute_rollback_idle(through_turn_id, reason, op)
                    .await;
            }
            AfterStop::Quiesce { reply, resume } => {
                // 磁盘删除期间，已取到发送端的命令也不能再写入。停机不依赖删除方继续轮询。
                drop(reply.send(Ok(())));
                tokio::select! {
                    () = resume.cancelled() => {}
                    () = self.registry_guard.lifetime.cancelled() => {}
                }
            }
        }
    }

    async fn execute_rollback_idle(
        &mut self,
        through_turn_id: TurnId,
        reason: String,
        op: Box<dyn RollbackOp>,
    ) {
        // 先在写锁内准备候选窗口，避免文件已恢复后才发现转录无法读取。
        let (mut writer, mut loaded, _) =
            match AsyncWriter::open_for_turn(self.store.clone(), self.locator.clone()).await {
                Ok(opened) => opened,
                Err(err) => {
                    op.fail_before_run(err);
                    return;
                }
            };
        let event = TranscriptRecord::Rollback {
            through_turn_id,
            reason,
        };
        loaded.records.push(event.clone());
        let window = ContextWindow::from_records(loaded.records);
        let prompt_estimate = window.estimate_tokens();

        // 外部动作开始后由 Actor 完成提交，即使调用者已经断开。
        if self.registry_guard.lifetime.is_cancelled() || op.is_cancelled() {
            writer.close().await;
            return;
        }
        let complete = match op.run_before_persist().await {
            BeforePersistOutcome::Proceed(complete) => complete,
            BeforePersistOutcome::Aborted(reply) => {
                writer.close().await;
                reply();
                return;
            }
        };
        if let Err(err) = writer.append(event).await {
            writer.close().await;
            complete(Err(AgentError::from_session(err)));
            return;
        }

        self.meta = loaded.meta;
        self.state = ActorState::Idle { window };
        self.last_fingerprint = writer.close().await;
        complete(Ok(RollbackResult { prompt_estimate }));
    }
}
