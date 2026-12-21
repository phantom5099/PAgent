//! 每个子会话按结算顺序向直接父级报告。只在尚有投递的期间保留来源实例。

use std::{collections::VecDeque, sync::Arc};

use session::{SessionLocator, SettlementKind, SubagentLineage};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

use crate::{
    command::{Command, DeferredDelivery, PendingInboxItem},
    error::AgentError,
    frame::ChildSessionStatus,
    hub::SessionHub,
};

impl SessionHub {
    pub(crate) fn dispatch_settlement(
        &self,
        source: &SessionLocator,
        lineage: &SubagentLineage,
        outcome: SettlementKind,
        closing_text: Option<String>,
    ) {
        let parent = SessionLocator::for_session(
            source.cwd().clone(),
            source.root_session_id().clone(),
            lineage.parent_session_id.clone(),
        );
        let mut reg = self.lock();
        // 删除中的会话不能反向唤醒父级。状态通知与投递登记共用同一临界区。
        if reg.check_target(source).is_err() || reg.check_target(&parent).is_err() {
            return;
        }
        let Some(entry) = reg.actors.get_mut(source) else {
            return;
        };
        let item = PendingInboxItem::AgentSettlement {
            from_path: lineage.full_path.clone(),
            outcome: outcome.clone(),
            closing_text,
        };
        if let Some(queue) = entry.settlements.as_mut() {
            queue.push_back(item);
        } else {
            entry.settlements = Some(VecDeque::new());
            let keep_alive = entry.tx.clone();
            let lifetime = entry.lifetime.clone();
            let hub = self.clone();
            let source = source.clone();
            reg.tasks.spawn(async move {
                hub.deliver_settlements(&source, &parent, item, &lifetime, &keep_alive)
                    .await;
            });
        }
        reg.notify_child_session(
            &Arc::downgrade(self.registry()),
            source,
            lineage,
            ChildSessionStatus::Idle { outcome },
        );
    }

    async fn deliver_settlements(
        &self,
        source: &SessionLocator,
        parent: &SessionLocator,
        mut item: PendingInboxItem,
        lifetime: &CancellationToken,
        keep_alive: &mpsc::Sender<Command>,
    ) {
        loop {
            let delivery = self.dispatch(parent, |reply| {
                Command::DeliverInbox(DeferredDelivery { item, reply })
            });
            match lifetime.run_until_cancelled(delivery).await {
                None => return,
                Some(
                    Ok(_)
                    | Err(
                        AgentError::SessionNotFound { .. }
                        | AgentError::SessionDeleted { .. }
                        | AgentError::Cancelled,
                    ),
                ) => {}
                Some(Err(error)) => {
                    tracing::warn!(
                        module = "agent",
                        parent_session_id = %parent.session_id(),
                        %error,
                        "failed to deliver subagent settlement to direct parent"
                    );
                }
            }
            let mut reg = self.lock();
            let Some(entry) = reg
                .actors
                .get_mut(source)
                .filter(|e| e.tx.same_channel(keep_alive))
            else {
                return;
            };
            let Some(next) = entry.settlements.as_mut().and_then(VecDeque::pop_front) else {
                entry.settlements = None;
                return;
            };
            item = next;
        }
    }
}
