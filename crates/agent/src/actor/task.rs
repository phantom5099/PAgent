//! 独立回合任务负责推理、开场和收尾。脚本执行期间会话仍能接收命令。

use std::sync::Arc;

use approval::ExecutionGrant;
use context::ContextWindow;
use hook::{HookContext, HookRunner, TurnStatus};
use session::{
    AgentPath, SessionLocator, SessionMetaRecord, SettlementKind, TranscriptRecord, TurnId,
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use turn_loop::{PortError, TurnDeps, TurnInput, TurnLoopError, TurnOutcome, TurnPort, run_turn};

use crate::{
    actor::{OpenedTurn, settlement_kind},
    hub::ActorRegistryGuard,
    lifecycle::SessionLifecycleHook,
    port::ActorTurnPort,
    state::{
        ActorState, ParentDelivery, RunningTurn, TaskCancellation, TurnExecution, TurnInbox,
        TurnPhase,
    },
};

impl OpenedTurn {
    pub(super) fn launch(
        self,
        mut window: ContextWindow,
        registration: &ActorRegistryGuard,
        meta: &SessionMetaRecord,
        deps: &TurnDeps,
        lifecycle: Option<Arc<dyn SessionLifecycleHook>>,
    ) -> ActorState {
        let Self {
            turn_id,
            writer,
            activation,
        } = self;
        let first_start = meta.is_first_local_turn(turn_id);
        activation.started(meta.lineage.as_ref(), first_start);
        let (port_tx, port_rx) = mpsc::channel(64);
        let permissions_rx = registration.mode.clone();
        let cancel = TaskCancellation::new(&registration.lifetime);
        let locator = registration.locator.clone();
        let frozen_model = meta.model.clone();
        let turn_input = TurnInput {
            locator: locator.clone(),
            turn_id,
            model_id: frozen_model.clone(),
        };
        let remaining_stop_continuations = deps.max_stop_continuations();
        let deps = deps.clone();
        let child_path = meta
            .lineage
            .as_ref()
            .map(|lineage| lineage.full_path.clone());
        let child_cancel = cancel.clone();
        let join = tokio::spawn(async move {
            let on_turn_end = if child_cancel.work.is_cancelled() {
                None
            } else if let Some(hook) = &lifecycle {
                hook.on_turn_start(&locator, turn_id).await
            } else {
                None
            };
            let mut port = ActorTurnPort::new(port_tx, permissions_rx);
            let hooks = TurnHooks {
                runner: deps.hooks(),
                locator: &locator,
                turn_id,
                child_path: child_path.as_ref(),
            };
            let start = if first_start {
                hooks
                    .start(&mut window, &mut port, &child_cancel.work)
                    .await
            } else {
                Ok(())
            };
            let outcome = match start {
                Ok(()) => {
                    run_turn(
                        window,
                        turn_input,
                        &deps,
                        &mut port,
                        child_cancel.work.clone(),
                    )
                    .await
                }
                Err(error) => TurnOutcome::Failed {
                    window,
                    error: error.into(),
                },
            };
            // 结束协商的两种终态都已在 Actor 侧关闭入口。
            if !matches!(
                outcome,
                TurnOutcome::Completed { .. }
                    | TurnOutcome::Failed {
                        error: TurnLoopError::StopLimitExceeded { .. },
                        ..
                    }
            ) {
                port.seal().await;
            }
            hooks
                .finish(
                    &port,
                    &settlement_kind(&outcome),
                    child_cancel.interrupted(),
                )
                .await;
            if let Some(finish) = on_turn_end {
                finish.await;
            }
            outcome
        });
        ActorState::Turn(TurnExecution {
            turn_id,
            writer,
            join,
            port_rx,
            activation,
            inbox: TurnInbox::default(),
            phase: TurnPhase::Running(RunningTurn {
                model_id: frozen_model,
                cancel,
                force_compact: false,
                remaining_stop_continuations,
                parent_delivery: ParentDelivery::None,
            }),
        })
    }
}

struct TurnHooks<'a> {
    runner: &'a HookRunner,
    locator: &'a SessionLocator,
    turn_id: TurnId,
    child_path: Option<&'a AgentPath>,
}

impl TurnHooks<'_> {
    async fn start(
        &self,
        window: &mut ContextWindow,
        port: &mut ActorTurnPort,
        cancel: &CancellationToken,
    ) -> Result<(), PortError> {
        let cwd = self.locator.cwd().as_path();
        let session = self
            .runner
            .session_start(&self.context(&port.execution_policy(cwd), cancel))
            .await;
        let child = match self.child_path {
            Some(path) => {
                self.runner
                    .subagent_start(
                        &self.context(&port.execution_policy(cwd), cancel),
                        path.as_str(),
                    )
                    .await
            }
            None => None,
        };
        for text in [session, child].into_iter().flatten() {
            let record = TranscriptRecord::AdditionalContext {
                turn_id: self.turn_id,
                text,
            };
            port.commit(window, record).await?;
        }
        Ok(())
    }

    async fn finish(&self, port: &ActorTurnPort, kind: &SettlementKind, interrupted: bool) {
        let status = match kind {
            SettlementKind::Completed => TurnStatus::Completed,
            SettlementKind::Interrupted => TurnStatus::Interrupted,
            SettlementKind::Failed { .. } => TurnStatus::Failed,
        };
        // 回合取消后仍需执行收尾脚本，超时由运行器按规则控制。
        let cleanup = CancellationToken::new();
        let grant = || port.execution_policy(self.locator.cwd().as_path());
        if interrupted {
            self.runner
                .interrupt(&self.context(&grant(), &cleanup))
                .await;
        }
        self.runner
            .turn_end(&self.context(&grant(), &cleanup), status)
            .await;
        if let Some(path) = self.child_path {
            self.runner
                .subagent_stop(&self.context(&grant(), &cleanup), path.as_str(), status)
                .await;
        }
    }

    fn context<'a>(
        &'a self,
        grant: &'a ExecutionGrant,
        cancel: &'a CancellationToken,
    ) -> HookContext<'a> {
        HookContext {
            session_id: self.locator.session_id().as_str(),
            turn_id: Some(self.turn_id.get()),
            policy: grant.policy(),
            cancel,
        }
    }
}
