//! 会话活动状态决定可接受的命令，回合执行资源持续到最后一条写入完成。

use context::ContextWindow;
use session::{TranscriptRecord, TurnId};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use turn_loop::{IdleCompactionOutput, TurnOutcome};

use crate::{
    command::{AbortSource, CompactResult, IncomingPart, RollbackOp, SendMessageOutcome},
    error::AgentError,
    frame::SessionRuntimeState,
    hub::ActivationPermit,
    interaction::WaitOutcome,
    io::AsyncWriter,
    port::PortRequest,
};

/// 尚未被吸收落盘的待处理 steer 条目。
pub(crate) struct PendingSteer {
    pub(crate) id: String,
    pub(crate) parts: Vec<IncomingPart>,
    pub(crate) additional_context: Option<String>,
}

/// 冲突命令中止当前回合或空闲压缩后需顺次执行的后置动作。
pub(crate) enum AfterStop {
    /// 仅中止当前活动任务。
    StopOnly,
    /// 结算后执行上下文回滚（由 `RollbackOp` 独占前置动作与唯一应答通道）。
    RollbackContext {
        through_turn_id: TurnId,
        reason: String,
        op: Box<dyn RollbackOp>,
    },
    /// 结算后通知删除方已释放写锁，暂停接收命令直到删除方完成。
    Quiesce {
        reply: oneshot::Sender<Result<(), AgentError>>,
        resume: CancellationToken,
    },
}

/// 任务随注册实例退出而取消，仅用户主动中断时记录中断来源。
#[derive(Clone)]
pub(crate) struct TaskCancellation {
    user: CancellationToken,
    pub(crate) work: CancellationToken,
}

impl TaskCancellation {
    pub(crate) fn new(lifetime: &CancellationToken) -> Self {
        Self {
            user: CancellationToken::new(),
            work: lifetime.child_token(),
        }
    }

    pub(crate) fn abort(&self, source: AbortSource) {
        match source {
            AbortSource::User => self.user.cancel(),
            AbortSource::Ancestor => {}
        }
        self.work.cancel();
    }

    pub(crate) fn interrupted(&self) -> bool {
        self.user.is_cancelled()
    }
}

/// 空闲手动压缩后台任务态（可取消、不阻塞 actor 循环、不跨 LLM `.await` 持写锁，归还与窗口严格配对的磁盘版本结果）。
pub(crate) struct CompactingJob {
    pub(crate) cancel: TaskCancellation,
    pub(crate) join: JoinHandle<IdleCompactionOutput>,
    pub(crate) reply: oneshot::Sender<Result<CompactResult, AgentError>>,
    pub(crate) after: AfterStop,
}

pub(crate) type MessageReply = oneshot::Sender<Result<SendMessageOutcome, AgentError>>;

pub(crate) type AdmissionResult = Result<(Vec<IncomingPart>, Option<String>), AgentError>;

/// 队首准入期间保留直接请求的应答权，已排队的请求则通过帧报告结果。
pub(crate) struct Admission {
    pub(crate) id: String,
    pub(crate) reply: Option<MessageReply>,
    pub(crate) cancel: CancellationToken,
    pub(crate) join: JoinHandle<AdmissionResult>,
    pub(crate) after: AfterStop,
}

pub(crate) enum ActorState {
    Idle {
        window: ContextWindow,
    },
    Admitting {
        window: ContextWindow,
        job: Admission,
    },
    Compacting(CompactingJob),
    Turn(TurnExecution),
}

impl ActorState {
    pub(crate) fn after_stop(&self) -> Option<&AfterStop> {
        match self {
            Self::Turn(turn) => match &turn.phase {
                TurnPhase::Running(_) => None,
                TurnPhase::Stopping(after) => Some(after),
            },
            Self::Admitting { job, .. } => Some(&job.after),
            Self::Compacting(job) => Some(&job.after),
            Self::Idle { .. } => None,
        }
    }

    pub(crate) fn runtime_state(&self) -> SessionRuntimeState {
        match self {
            Self::Turn(turn) => {
                let turn_id = turn.turn_id;
                match turn.phase {
                    TurnPhase::Running(_) => SessionRuntimeState::Running { turn_id },
                    TurnPhase::Stopping(_) => SessionRuntimeState::Stopping { turn_id },
                }
            }
            Self::Idle { .. } | Self::Admitting { .. } | Self::Compacting(_) => {
                SessionRuntimeState::Idle
            }
        }
    }
}

/// 关闭本轮入口时只切换阶段。写柄、名额与收件箱均由同一轮持有至结算。
pub(crate) struct TurnExecution {
    pub(crate) turn_id: TurnId,
    pub(crate) writer: AsyncWriter,
    pub(crate) join: JoinHandle<TurnOutcome>,
    pub(crate) port_rx: mpsc::Receiver<PortRequest>,
    pub(crate) inbox: TurnInbox,
    pub(crate) activation: ActivationPermit,
    pub(crate) phase: TurnPhase,
}

pub(crate) enum TurnPhase {
    Running(RunningTurn),
    Stopping(AfterStop),
}

pub(crate) struct RunningTurn {
    pub(crate) model_id: String,
    pub(crate) cancel: TaskCancellation,
    pub(crate) force_compact: bool,
    pub(crate) remaining_stop_continuations: usize,
    pub(crate) parent_delivery: ParentDelivery,
}

/// 仅最后成功提交的工具结果可以授予空结尾资格。
pub(crate) enum ParentDelivery {
    None,
    AwaitingToolResult { call_id: String },
    Delivered,
}

#[derive(Default)]
pub(crate) struct TurnInbox {
    pub(crate) steers: Vec<PendingSteer>,
    pub(crate) received: Vec<TranscriptRecord>,
    pub(crate) waiter: Option<oneshot::Sender<WaitOutcome>>,
}
