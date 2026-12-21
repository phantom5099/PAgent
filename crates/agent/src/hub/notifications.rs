//! 人工交互和子会话的有序通知。两个 Actor 不在各自事件循环里相互等待。

use std::{
    collections::VecDeque,
    future::Future,
    sync::{Arc, Mutex, Weak},
    time::Duration,
};

use session::{SessionId, SessionLocator, SubagentLineage, TurnId};
use tokio::sync::{
    mpsc::{self, error::TrySendError},
    oneshot,
};
use tokio_util::sync::CancellationToken;

use super::{Registry, SessionHub, WeakSessionHub};
use crate::{
    command::Command,
    error::AgentError,
    frame::ChildSessionStatus,
    interaction::{ExternalInteraction, InteractionReply, PendingInteractionSlot, WaitOutcome},
};

/// 将一次工具交互交给发起会话，在等待方意外退出时向根会话撤回。
pub async fn request_external_interaction<T>(
    hub: &WeakSessionHub,
    locator: &SessionLocator,
    id: String,
    call_id: String,
    interaction: Box<dyn ExternalInteraction>,
    wait: impl Future<Output = Option<T>>,
) -> Option<T> {
    // 析构顺序与声明顺序相反。必须先关闭等待端，迟到的转发才不会在撤回之后重新挂起。
    let mut guard = PendingRegistration {
        hub,
        locator,
        pending: None,
    };
    tokio::pin!(wait);
    {
        let Some(tx) = hub.upgrade().and_then(|hub| hub.loaded_actor_tx(locator)) else {
            interaction.unavailable();
            return wait.await;
        };
        let permit = tokio::select! {
            biased;
            outcome = &mut wait => return outcome,
            permit = tx.reserve_owned() => permit,
        };
        let Ok(permit) = permit else {
            interaction.unavailable();
            return wait.await;
        };
        let tx = permit.send(Command::RegisterInteraction(
            PendingInteractionSlot::External {
                id: id.clone(),
                call_id,
                interaction,
            },
        ));
        guard.pending = Some((id, tx));
    }
    let outcome = wait.await;
    if outcome.is_some() {
        guard.pending = None;
    }
    outcome
}

struct PendingRegistration<'a> {
    hub: &'a WeakSessionHub,
    locator: &'a SessionLocator,
    pending: Option<(String, mpsc::Sender<Command>)>,
}

impl Drop for PendingRegistration<'_> {
    fn drop(&mut self) {
        if let Some((interaction_id, tx)) = self.pending.take()
            && let Some(hub) = self.hub.upgrade()
        {
            hub.withdraw(
                self.locator,
                &tx,
                &self.locator.root_locator(),
                Command::CancelInteraction { interaction_id },
            );
        }
    }
}

/// 在目标会话中按交互标识提交一次答复，类型和内容的错误均允许重试。
pub async fn resolve_interaction(
    hub: &SessionHub,
    locator: &SessionLocator,
    interaction_id: String,
    answer: InteractionReply,
) -> Result<(), AgentError> {
    let generation = hub.generation();
    let actor = hub
        .existing_actor(locator, &generation)
        .await?
        .ok_or_else(|| AgentError::InteractionNotFound {
            interaction_id: interaction_id.clone(),
        })?;
    actor
        .dispatch(|reply| Command::ResolveInteraction {
            interaction_id,
            answer,
            reply,
        })
        .await
}

/// 等待当前运行中会话的收件箱收到新成员消息、子智能体结算通知或用户 steer（单截止时间跨越入队与等待，取消统一返回 `WaitOutcome::Cancelled`）。
pub async fn wait_for_input(
    hub: &SessionHub,
    locator: &SessionLocator,
    timeout: Duration,
    cancel: &CancellationToken,
) -> WaitOutcome {
    if cancel.is_cancelled() {
        return WaitOutcome::Cancelled;
    }
    let deadline = tokio::time::Instant::now() + timeout;
    let Some(tx) = hub.loaded_actor_tx(locator) else {
        return WaitOutcome::Cancelled;
    };
    let (reply_tx, mut reply_rx) = oneshot::channel();
    tokio::select! {
        biased;
        () = cancel.cancelled() => return WaitOutcome::Cancelled,
        () = tokio::time::sleep_until(deadline) => return WaitOutcome::TimedOut,
        sent = tx.send(Command::WaitForInput { reply: reply_tx }) => {
            if sent.is_err() {
                return WaitOutcome::Cancelled;
            }
        }
    }
    let outcome = tokio::select! {
        biased;
        () = cancel.cancelled() => WaitOutcome::Cancelled,
        res = &mut reply_rx => return res.unwrap_or(WaitOutcome::Cancelled),
        () = tokio::time::sleep_until(deadline) => WaitOutcome::TimedOut,
    };
    drop(reply_rx);
    hub.withdraw(locator, &tx, locator, Command::CancelWait);
    outcome
}

impl SessionHub {
    fn loaded_actor_tx(&self, locator: &SessionLocator) -> Option<mpsc::Sender<Command>> {
        self.lock()
            .actors
            .get(locator)
            .map(|entry| entry.tx.clone())
    }

    // 撤回只对发起等待的实例有效，超时后重新加载的会话可能已有自己的等待。
    fn withdraw(
        &self,
        source: &SessionLocator,
        tx: &mpsc::Sender<Command>,
        target: &SessionLocator,
        cmd: Command,
    ) {
        let mut reg = self.lock();
        if reg
            .actors
            .get(source)
            .is_some_and(|entry| entry.tx.same_channel(tx))
        {
            reg.notify(&Arc::downgrade(self.registry()), target, cmd);
        }
    }

    pub(crate) fn forward_interaction_to_root(
        &self,
        root: &SessionLocator,
        from_session_id: SessionId,
        turn_id: TurnId,
        cancel: CancellationToken,
        slot: PendingInteractionSlot,
    ) {
        let mut reg = self.lock();
        if reg.actors.contains_key(root) {
            reg.notify(
                &Arc::downgrade(self.registry()),
                root,
                Command::ForwardInteraction {
                    from_session_id,
                    turn_id,
                    cancel,
                    slot,
                },
            );
        } else {
            drop(reg);
            slot.close_unavailable();
        }
    }

    pub(crate) fn cancel_forwarded_interactions_from_on_root(
        &self,
        root: &SessionLocator,
        from_session_id: SessionId,
        turn_id: TurnId,
    ) {
        self.lock().notify(
            &Arc::downgrade(self.registry()),
            root,
            Command::CancelForwardedInteractionsFrom {
                from_session_id,
                turn_id,
            },
        );
    }
}

impl Registry {
    pub(super) fn notify_child_session(
        &mut self,
        owner: &Weak<Mutex<Self>>,
        source: &SessionLocator,
        lineage: &SubagentLineage,
        status: ChildSessionStatus,
    ) {
        self.notify(
            owner,
            &source.root_locator(),
            Command::EmitChildSession {
                session_id: source.session_id().clone(),
                full_path: lineage.full_path.clone(),
                parent_session_id: lineage.parent_session_id.clone(),
                status,
            },
        );
    }

    pub(super) fn notify(
        &mut self,
        owner: &Weak<Mutex<Registry>>,
        target: &SessionLocator,
        cmd: Command,
    ) {
        let Some(entry) = self.actors.get_mut(target) else {
            return;
        };
        if let Some(pending) = entry.overflow.as_mut() {
            pending.push_back(cmd);
            return;
        }
        let Err(TrySendError::Full(first)) = entry.tx.try_send(cmd) else {
            return;
        };
        // 一次拥塞只创建一项受跟踪的排空任务。已经恢复的通道也不能让后来的通知插队。
        entry.overflow = Some(VecDeque::new());
        let tx = entry.tx.clone();
        let owner = Weak::clone(owner);
        let target = target.clone();
        self.tasks.spawn(async move {
            let mut next = first;
            while tx.send(next).await.is_ok() {
                let Some(inner) = owner.upgrade() else { return };
                let mut reg = inner
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(entry) = reg
                    .actors
                    .get_mut(&target)
                    .filter(|entry| entry.tx.same_channel(&tx))
                else {
                    return;
                };
                let Some(cmd) = entry.overflow.as_mut().and_then(VecDeque::pop_front) else {
                    entry.overflow = None;
                    return;
                };
                next = cmd;
            }
        });
    }
}
