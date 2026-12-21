//! `turn_loop::TurnPort` 的 Actor 通道适配器（含热更新权限 `watch` 通道与独立类型化审批通道）。

use approval::{ApprovalOutcome, ExecutionGrant};
use hook::StopDecision;
use session::{PermissionMode, StoredToolCall, TranscriptRecord};
use tokio::sync::{mpsc, oneshot, watch};
use turn_loop::{FinishDecision, PortError, TurnEvent, TurnInputs, TurnPort};
use uuid::Uuid;

use crate::interaction::ApprovalRequest;

pub(crate) enum PortRequest {
    Append {
        record: TranscriptRecord,
        ack: oneshot::Sender<Result<Vec<TranscriptRecord>, PortError>>,
    },
    TakePermissionChanges(oneshot::Sender<Result<Vec<TranscriptRecord>, PortError>>),
    Emit(TurnEvent),
    TakeInputs {
        reply: oneshot::Sender<Result<TurnInputs, PortError>>,
    },
    RequestFinish {
        decision: StopDecision,
        reply: oneshot::Sender<Result<FinishDecision, PortError>>,
    },
    Seal(oneshot::Sender<()>),
    Approval {
        request: ApprovalRequest,
        reply: oneshot::Sender<ApprovalOutcome>,
    },
}

pub(crate) struct ActorTurnPort {
    tx: mpsc::Sender<PortRequest>,
    perms_rx: watch::Receiver<PermissionMode>,
}

impl ActorTurnPort {
    pub(crate) const fn new(
        tx: mpsc::Sender<PortRequest>,
        perms_rx: watch::Receiver<PermissionMode>,
    ) -> Self {
        Self { tx, perms_rx }
    }

    /// 模型失败直接退出时也要在终态脚本前关闭消息入口。
    pub(crate) async fn seal(&self) {
        let (tx, rx) = oneshot::channel();
        if self.tx.send(PortRequest::Seal(tx)).await.is_ok() {
            drop(rx.await);
        }
    }
}

impl TurnPort for ActorTurnPort {
    async fn append(
        &mut self,
        record: TranscriptRecord,
    ) -> Result<Vec<TranscriptRecord>, PortError> {
        let (ack_tx, ack_rx) = oneshot::channel();
        self.tx
            .send(PortRequest::Append {
                record,
                ack: ack_tx,
            })
            .await
            .map_err(|_| PortError::message("session actor channel closed"))?;
        ack_rx
            .await
            .map_err(|_| PortError::message("session actor dropped append acknowledgement"))?
    }

    async fn take_permission_changes(&mut self) -> Result<Vec<TranscriptRecord>, PortError> {
        let (tx, rx) = oneshot::channel();
        self.tx
            .send(PortRequest::TakePermissionChanges(tx))
            .await
            .map_err(|_| PortError::message("session actor channel closed"))?;
        rx.await
            .map_err(|_| PortError::message("session actor dropped permission changes"))?
    }

    async fn emit(&mut self, event: TurnEvent) {
        drop(self.tx.send(PortRequest::Emit(event)).await);
    }

    async fn take_inputs(&mut self) -> Result<TurnInputs, PortError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(PortRequest::TakeInputs { reply: reply_tx })
            .await
            .map_err(|_| PortError::message("session actor channel closed"))?;
        reply_rx
            .await
            .map_err(|_| PortError::message("session actor dropped take_inputs reply"))?
    }

    async fn request_finish(
        &mut self,
        decision: StopDecision,
    ) -> Result<FinishDecision, PortError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(PortRequest::RequestFinish {
                decision,
                reply: reply_tx,
            })
            .await
            .map_err(|_| PortError::message("session actor channel closed"))?;
        reply_rx
            .await
            .map_err(|_| PortError::message("session actor dropped request_finish reply"))?
    }

    async fn request_approval(&self, call: &StoredToolCall) -> ApprovalOutcome {
        let request = ApprovalRequest {
            id: Uuid::new_v4().to_string(),
            call: call.clone(),
        };
        let (reply_tx, reply_rx) = oneshot::channel();
        if self
            .tx
            .send(PortRequest::Approval {
                request,
                reply: reply_tx,
            })
            .await
            .is_err()
        {
            return ApprovalOutcome::Unavailable;
        }
        reply_rx.await.unwrap_or(ApprovalOutcome::Unavailable)
    }

    fn execution_policy(&self, cwd: &std::path::Path) -> ExecutionGrant {
        execution_grant(*self.perms_rx.borrow(), cwd)
    }
}

pub(crate) fn execution_grant(mode: PermissionMode, cwd: &std::path::Path) -> ExecutionGrant {
    match mode {
        PermissionMode::ReadOnly => ExecutionGrant::read_only(cwd),
        PermissionMode::Workspace => ExecutionGrant::workspace(cwd),
        PermissionMode::FullAccess => ExecutionGrant::full_access(cwd),
    }
}
