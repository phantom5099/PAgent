//! 独立压缩借走窗口，回合内压缩仅在下个模型请求边界执行。

use std::mem;

use hook::HookContext;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use turn_loop::{IdleCompactionOutput, TurnLoopError, compact_idle};

use crate::{
    actor::SessionActor,
    command::CompactResult,
    error::AgentError,
    port::execution_grant,
    state::{ActorState, AfterStop, CompactingJob, TaskCancellation, TurnPhase},
};

impl SessionActor {
    pub(super) async fn handle_compact(
        &mut self,
        reply: oneshot::Sender<Result<CompactResult, AgentError>>,
    ) {
        match &mut self.state {
            ActorState::Admitting { .. } => drop(reply.send(Err(AgentError::AdmissionPending))),
            ActorState::Compacting(_) => drop(reply.send(Err(self.stopping_error()))),
            ActorState::Turn(turn) => match &mut turn.phase {
                TurnPhase::Stopping(_) => drop(reply.send(Err(self.stopping_error()))),
                TurnPhase::Running(running) => {
                    running.force_compact = true;
                    drop(reply.send(Ok(CompactResult::ScheduledForNextStep {
                        turn_id: turn.turn_id,
                    })));
                }
            },
            ActorState::Idle { window } => {
                if let Err(err) = Self::refresh_if_disk_changed(
                    &self.store,
                    &self.locator,
                    &mut self.meta,
                    &mut self.last_fingerprint,
                    window,
                )
                .await
                {
                    drop(reply.send(Err(err)));
                    return;
                }
                let window = mem::take(window);
                let base_fp = self.last_fingerprint;
                let cancel = TaskCancellation::new(&self.registry_guard.lifetime);
                let child_cancel = cancel.clone();
                let locator = self.locator.clone();
                let model_id = self.meta.model.clone();
                let mode = self.registry_guard.mode.clone();
                let deps = self.deps.clone();
                let join = tokio::spawn(async move {
                    let grant = |cwd: &std::path::Path| execution_grant(*mode.borrow(), cwd);
                    let output = compact_idle(
                        window,
                        base_fp,
                        locator.clone(),
                        &model_id,
                        &deps,
                        child_cancel.work.clone(),
                        grant,
                    )
                    .await;
                    if child_cancel.interrupted() {
                        let cwd = locator.cwd().as_path();
                        deps.hooks()
                            .interrupt(&HookContext {
                                session_id: locator.session_id().as_str(),
                                turn_id: None,
                                policy: grant(cwd).policy(),
                                cancel: &CancellationToken::new(),
                            })
                            .await;
                    }
                    output
                });
                self.state = ActorState::Compacting(CompactingJob {
                    cancel,
                    join,
                    reply,
                    after: AfterStop::StopOnly,
                });
            }
        }
    }

    pub(super) async fn settle_compact(
        mut self,
        join_res: Result<IdleCompactionOutput, tokio::task::JoinError>,
    ) -> Self {
        let ActorState::Compacting(job) = self.state else {
            return self;
        };
        let (window, reply_val) = match join_res {
            Ok(IdleCompactionOutput {
                window,
                fingerprint,
                result,
            }) => {
                self.last_fingerprint = fingerprint;
                let mapped = result
                    .map(CompactResult::Completed)
                    .map_err(crate::error::AgentError::from);
                (window, mapped)
            }
            Err(join_err) => {
                self.last_fingerprint = None;
                let rebuilt = Self::reload_window_after_panic(
                    &self.store,
                    &self.locator,
                    &mut self.last_fingerprint,
                )
                .await;
                (
                    rebuilt,
                    Err(TurnLoopError::Internal(format!("compact task failed: {join_err}")).into()),
                )
            }
        };

        self.state = ActorState::Idle { window };
        drop(job.reply.send(reply_val));
        self.resume_inbox(job.after).await;
        self
    }
}
