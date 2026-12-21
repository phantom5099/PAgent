//! 单会话的命令和任务完成顺序由同一事件循环裁决。

mod commands;
mod compact;
mod completion;
mod inbox;
mod interaction;
mod messages;
mod meta;
mod port;
mod rollback;
mod task;
mod turn;

use std::{sync::Arc, time::Duration};

use context::ContextWindow;
use inbox::SessionInbox;
use session::{
    FileFingerprint, LoadedSession, PermissionMode, SessionLocator, SessionMetaRecord,
    SessionStore, SettlementKind, TranscriptRecord, TurnId,
};
use tokio::{sync::mpsc, task::JoinError};
use turn::FirstInput;
use turn_loop::{IdleCompactionOutput, TurnDeps, TurnLoopError, TurnOutcome};

use crate::{
    command::{AbortSource, Command},
    hub::{ActivationPermit, ActorRegistryGuard, WeakSessionHub},
    interaction::PendingInteractions,
    io::AsyncWriter,
    lifecycle::SessionLifecycleHook,
    port::PortRequest,
    state::{ActorState, AdmissionResult, AfterStop, MessageReply},
    subscribers::SubscriberSet,
};

const IDLE_GRACE: Duration = Duration::from_secs(60);

pub(crate) struct SessionActor {
    locator: SessionLocator,
    store: SessionStore,
    deps: TurnDeps,
    lifecycle: Option<Arc<dyn SessionLifecycleHook>>,
    meta: SessionMetaRecord,
    last_fingerprint: Option<FileFingerprint>,
    /// 已向订阅者报告、尚未成功写入转录的权限变化。
    unsaved_modes: Vec<PermissionMode>,
    /// 回合借走窗口期间，由 Actor 先写入转录的权限变化。
    pending_permissions: Vec<TranscriptRecord>,
    subscribers: SubscriberSet,
    state: ActorState,
    registry_guard: ActorRegistryGuard,
    hub: WeakSessionHub,
    pending_interactions: PendingInteractions,
    inbox: SessionInbox,
}

pub(crate) struct ActorInit {
    pub(crate) store: SessionStore,
    pub(crate) deps: TurnDeps,
    pub(crate) lifecycle: Option<Arc<dyn SessionLifecycleHook>>,
    pub(crate) registry_guard: ActorRegistryGuard,
    pub(crate) hub: WeakSessionHub,
}

/// 首条输入提交后，回合号、写柄和名额一起交给本轮任务。
pub(crate) struct OpenedTurn {
    pub(crate) turn_id: TurnId,
    pub(crate) writer: AsyncWriter,
    pub(crate) activation: ActivationPermit,
}

impl SessionActor {
    pub(crate) fn start(init: ActorInit, loaded: LoadedSession, first: Option<OpenedTurn>) {
        let window = ContextWindow::from_records(loaded.records);
        let state = match first {
            Some(turn) => turn.launch(
                window,
                &init.registry_guard,
                &loaded.meta,
                &init.deps,
                init.lifecycle.clone(),
            ),
            None => ActorState::Idle { window },
        };
        let (unsub_tx, unsub_rx) = mpsc::unbounded_channel();
        let actor = Self {
            locator: init.registry_guard.locator.clone(),
            store: init.store,
            deps: init.deps,
            lifecycle: init.lifecycle,
            meta: loaded.meta,
            last_fingerprint: Some(loaded.fingerprint),
            unsaved_modes: Vec::new(),
            pending_permissions: Vec::new(),
            subscribers: SubscriberSet::new(unsub_tx),
            state,
            registry_guard: init.registry_guard,
            hub: init.hub,
            pending_interactions: PendingInteractions::default(),
            inbox: SessionInbox::default(),
        };
        tokio::spawn(actor.run(unsub_rx));
    }

    async fn run(mut self, mut unsub_rx: mpsc::UnboundedReceiver<u64>) {
        self.sync_permission_mode().await;
        let mut closing = false;
        while !(closing && matches!(self.state, ActorState::Idle { .. })) {
            let can_unload = self.subscribers.is_empty()
                && self.pending_interactions.is_empty()
                && self.inbox.is_empty()
                && self.unsaved_modes.is_empty()
                && self.pending_permissions.is_empty();
            let event = tokio::select! {
                command = self.registry_guard.next_command(), if !closing => StepEvent::Command(command),
                Some(id) = unsub_rx.recv() => StepEvent::Unsubscribe(id),
                event = self.state.next(can_unload) => event,
            };
            match event {
                StepEvent::Command(Some(cmd)) => self.handle_command(cmd).await,
                StepEvent::Command(None) => {
                    closing = true;
                    self.cancel_all_pending_interactions();
                    self.handle_abort(AbortSource::Ancestor);
                }
                StepEvent::Unsubscribe(id) => self.handle_unsubscribe(id),
                StepEvent::Port(req) => self.handle_port_request(req).await,
                StepEvent::TurnFinished(result) => self = self.settle_turn(result).await,
                StepEvent::CompactFinished(result) => self = self.settle_compact(result).await,
                StepEvent::Admitted {
                    id,
                    reply,
                    after,
                    result,
                } => self.settle_admission(id, reply, after, result).await,
                StepEvent::IdleDeadline => {
                    if self.registry_guard.try_unload() {
                        break;
                    }
                }
            }
        }
        self.registry_guard.return_unsaved(self.unsaved_modes);
    }
}

enum StepEvent {
    Command(Option<Command>),
    Unsubscribe(u64),
    Port(PortRequest),
    Admitted {
        id: String,
        reply: Option<MessageReply>,
        after: AfterStop,
        result: AdmissionResult,
    },
    TurnFinished(Result<TurnOutcome, JoinError>),
    CompactFinished(Result<IdleCompactionOutput, JoinError>),
    IdleDeadline,
}

impl ActorState {
    async fn next(&mut self, can_unload: bool) -> StepEvent {
        match self {
            Self::Idle { .. } if can_unload => {
                tokio::time::sleep(IDLE_GRACE).await;
                StepEvent::IdleDeadline
            }
            Self::Idle { .. } => std::future::pending().await,
            Self::Admitting { job, window } => {
                // 等待阶段只借用任务。只有脚本已返回时才移交应答权，其他命令先到时继续等待同一个任务。
                let admitted = (&mut job.join).await;
                let result = if job.cancel.is_cancelled() {
                    Err(crate::error::AgentError::Cancelled)
                } else {
                    admitted
                        .map_err(|err| crate::error::AgentError::Internal {
                            message: "follow-up admission failed".to_owned(),
                            source: Box::new(err),
                        })
                        .and_then(std::convert::identity)
                };
                let event = StepEvent::Admitted {
                    id: std::mem::take(&mut job.id),
                    reply: job.reply.take(),
                    after: std::mem::replace(&mut job.after, AfterStop::StopOnly),
                    result,
                };
                *self = Self::Idle {
                    window: std::mem::take(window),
                };
                event
            }
            Self::Compacting(job) => StepEvent::CompactFinished((&mut job.join).await),
            // 回合独占端口发送端。先排空端口，再接收任务结果，避免末尾帧丢失。
            Self::Turn(turn) => match turn.port_rx.recv().await {
                Some(req) => StepEvent::Port(req),
                None => StepEvent::TurnFinished((&mut turn.join).await),
            },
        }
    }
}

fn settlement_kind(outcome: &TurnOutcome) -> SettlementKind {
    match outcome {
        TurnOutcome::Completed { .. } => SettlementKind::Completed,
        TurnOutcome::Interrupted { .. } => SettlementKind::Interrupted,
        TurnOutcome::Failed { error, .. } => match error {
            TurnLoopError::Cancelled => SettlementKind::Interrupted,
            TurnLoopError::Port(_)
            | TurnLoopError::Context(_)
            | TurnLoopError::Llm(_)
            | TurnLoopError::EmptyResponse
            | TurnLoopError::StopLimitExceeded { .. }
            | TurnLoopError::Internal(_) => SettlementKind::Failed {
                reason: error.to_string(),
            },
        },
    }
}
