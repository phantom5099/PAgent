//! 每次开局持有一份启动许可。首条记录写入失败由 Drop 归还，正常结算同时交还名额和发布结果。

use std::sync::{Mutex, Weak};

use session::{AgentPath, SessionLocator, SettlementKind, SubagentLineage};
use tokio_util::sync::CancellationToken;

use super::AgentTree;
use crate::{
    command::PendingInboxItem,
    error::AgentError,
    frame::ChildSessionStatus,
    hub::{ActorRegistryGuard, Registry},
};

const MAX_RUNNING_CHILDREN_PER_PARENT: usize = 4;

pub(crate) struct ActivationPermit {
    registry: Weak<Mutex<Registry>>,
    locator: SessionLocator,
    parent: Option<SessionLocator>,
    lifetime: CancellationToken,
}

impl ActorRegistryGuard {
    pub(crate) fn activate(
        &self,
        inbox: Option<&PendingInboxItem>,
    ) -> Result<ActivationPermit, AgentError> {
        self.update(|reg| {
            reg.check_target(&self.locator)?;
            let (path, parent) = reg.registered_lineage(&self.locator)?;
            if let Some(parent) = &parent {
                reg.check_target(parent)?;
                reg.tree
                    .reserve_child(parent, &self.locator, inbox, &path)?;
            }
            Ok(ActivationPermit {
                registry: Weak::clone(&self.registry),
                locator: self.locator.clone(),
                parent,
                lifetime: self.lifetime.clone(),
            })
        })
        .ok_or(AgentError::Cancelled)?
    }
}

impl AgentTree {
    fn reserve_child(
        &mut self,
        parent: &SessionLocator,
        child: &SessionLocator,
        inbox: Option<&PendingInboxItem>,
        path: &AgentPath,
    ) -> Result<(), AgentError> {
        // 祖先必须能接到结果。被唤醒的祖先仍计入自己的直接父级，后续普通唤醒继续受限。
        let reporting = match inbox {
            Some(PendingInboxItem::AgentMessage { from_path, .. }) => {
                path.is_ancestor_of(from_path)
            }
            Some(PendingInboxItem::AgentSettlement { .. }) => true,
            None => false,
        };
        let children = self.running_children.entry(parent.clone()).or_default();
        if !reporting && children.len() >= MAX_RUNNING_CHILDREN_PER_PARENT {
            return Err(AgentError::SubagentCapacityExceeded {
                parent_path: path
                    .parent_path()
                    .unwrap_or_else(AgentPath::lead)
                    .as_str()
                    .to_owned(),
                limit: MAX_RUNNING_CHILDREN_PER_PARENT,
            });
        }
        children.insert(child.clone());
        Ok(())
    }
}

impl Drop for ActivationPermit {
    fn drop(&mut self) {
        self.release(None);
    }
}

impl ActivationPermit {
    pub(crate) fn started(&self, lineage: Option<&SubagentLineage>, first_start: bool) {
        if let Some(registry) = self.registry.upgrade() {
            let mut reg = registry
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            reg.tool_sessions.insert(self.locator.clone());
            reg.tree.active_sessions.insert(self.locator.clone());
            if let Some(lineage) = lineage
                && !self.lifetime.is_cancelled()
            {
                let status = if first_start {
                    ChildSessionStatus::Spawned
                } else {
                    ChildSessionStatus::Running
                };
                reg.notify_child_session(&self.registry, &self.locator, lineage, status);
            }
        }
    }

    pub(crate) fn settle(mut self, kind: &SettlementKind) -> bool {
        self.release(Some(kind))
    }

    fn release(&mut self, outcome: Option<&SettlementKind>) -> bool {
        // 取走弱引用使正常结算后的 Drop 不再重复归还同一名额。
        let Some(registry) = std::mem::take(&mut self.registry).upgrade() else {
            return false;
        };
        let mut reg = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tree = &mut reg.tree;
        tree.active_sessions.remove(&self.locator);
        if let Some(parent) = &self.parent {
            if let Some(children) = tree.running_children.get_mut(parent) {
                children.remove(&self.locator);
                if children.is_empty() {
                    tree.running_children.remove(parent);
                }
            }
            if let Some(kind) = outcome {
                tree.last_settlements
                    .insert(self.locator.clone(), kind.clone());
            }
        }
        !self.lifetime.is_cancelled()
    }
}
