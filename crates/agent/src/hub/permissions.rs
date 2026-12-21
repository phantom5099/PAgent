//! 会话树按根登记成员。权限切换在同树串行，空闲卸载不丢失收紧顺序。

use std::{
    collections::HashMap,
    sync::{Arc, Mutex, Weak},
};

use session::{
    AgentPath, PermissionMode, SessionLocator, SessionMetaRecord, SessionStore, TranscriptRecord,
};
use tokio::sync::{Semaphore, watch};

use super::{ActorRegistryGuard, Registry, SessionHub};
use crate::{
    command::Command,
    error::AgentError,
    io::{ancestor_permission_modes_async, append_one_shot_async, read_session_meta_async},
};

pub(super) struct RegisteredTree {
    writer: Arc<Semaphore>,
    members: HashMap<SessionLocator, RegisteredAgent>,
}

struct RegisteredAgent {
    parent: Option<SessionLocator>,
    path: AgentPath,
    mode: watch::Sender<PermissionMode>,
    changes: Vec<PermissionMode>,
}

impl SessionHub {
    /// 调用方断开后，处理命令的 Actor 仍驱动整个切换。等待许可和写盘时均不持注册锁。
    pub(crate) async fn change_permission_mode(
        &self,
        locator: &SessionLocator,
        requested: PermissionMode,
        persist: impl AsyncFnOnce(PermissionMode) -> Result<(), AgentError>,
    ) -> Result<(PermissionMode, PermissionMode), AgentError> {
        let root = locator.root_locator();
        let (writer, path, parent) = {
            let reg = self.lock();
            let tree = reg.registered_tree(&root)?;
            let (path, parent) = tree.lineage(locator)?;
            (Arc::clone(&tree.writer), path, parent)
        };
        let _permit = writer.acquire().await.map_err(|_| AgentError::Cancelled)?;
        let disk = constrain_by_ancestors(self.store(), parent.as_ref(), &path, requested).await?;
        let effective = self.lock().registered_tree(&root)?.constrain(&path, disk);
        persist(effective).await?;
        let previous =
            self.lock()
                .publish_mode(&Arc::downgrade(self.registry()), locator, effective)?;
        Ok((previous, effective))
    }
}

pub(super) async fn constrain_by_ancestors(
    store: &SessionStore,
    parent: Option<&SessionLocator>,
    path: &AgentPath,
    requested: PermissionMode,
) -> Result<PermissionMode, AgentError> {
    let Some(parent) = parent else {
        return Ok(requested);
    };
    let limits =
        ancestor_permission_modes_async(store.clone(), parent.clone(), path.clone()).await?;
    Ok(limits.into_iter().fold(requested, PermissionMode::min))
}

impl Registry {
    // 本会话已经写入，不再回送给自己。后代只合并唤醒信号，不合并权限变更。
    pub(super) fn publish_mode(
        &mut self,
        registry: &Weak<Mutex<Self>>,
        locator: &SessionLocator,
        effective: PermissionMode,
    ) -> Result<PermissionMode, AgentError> {
        let tree = self
            .registrations
            .get_mut(&locator.root_locator())
            .ok_or(AgentError::Cancelled)?;
        let owner = tree.members.get(locator).ok_or(AgentError::Cancelled)?;
        let previous = *owner.mode.borrow();
        if previous == effective {
            return Ok(previous);
        }
        owner.mode.send_replace(effective);
        let path = owner.path.clone();
        let mut changed = Vec::new();
        for (child, agent) in &mut tree.members {
            if path.is_ancestor_of(&agent.path) && agent.tighten(effective) {
                changed.push(child.clone());
            }
        }
        for child in changed {
            self.notify(registry, &child, Command::PersistPermissionMode);
        }
        Ok(previous)
    }

    pub(super) fn register_agent(
        &mut self,
        locator: &SessionLocator,
        parent: Option<&SessionLocator>,
        path: AgentPath,
        persisted: PermissionMode,
        requested: PermissionMode,
    ) -> watch::Receiver<PermissionMode> {
        let tree = self
            .registrations
            .entry(locator.root_locator())
            .or_default();
        let effective = tree.constrain(&path, requested);
        let member = tree
            .members
            .entry(locator.clone())
            .or_insert_with(|| RegisteredAgent {
                parent: parent.cloned(),
                path,
                mode: watch::Sender::new(persisted),
                changes: Vec::new(),
            });
        member.tighten(effective);
        member.mode.subscribe()
    }

    pub(super) fn unregister_agent(&mut self, locator: &SessionLocator) {
        let root = locator.root_locator();
        if let Some(tree) = self.registrations.get_mut(&root) {
            tree.members.remove(locator);
            if tree.members.is_empty() {
                self.registrations.remove(&root);
            }
        }
    }

    pub(super) fn registered_paths(&self, root: &SessionLocator) -> impl Iterator<Item = &str> {
        self.registrations
            .get(root)
            .into_iter()
            .flat_map(|tree| tree.members.values().map(|agent| agent.path.as_str()))
    }

    pub(super) fn registered_lineage(
        &self,
        locator: &SessionLocator,
    ) -> Result<(AgentPath, Option<SessionLocator>), AgentError> {
        self.registered_tree(&locator.root_locator())?
            .lineage(locator)
    }

    fn registered_tree(&self, root: &SessionLocator) -> Result<&RegisteredTree, AgentError> {
        self.registrations.get(root).ok_or(AgentError::Cancelled)
    }

    pub(super) fn has_pending_modes(&self, locator: &SessionLocator) -> bool {
        self.registrations
            .get(&locator.root_locator())
            .and_then(|tree| tree.members.get(locator))
            .is_some_and(|owner| !owner.changes.is_empty())
    }

    fn member_mut(&mut self, locator: &SessionLocator) -> Option<&mut RegisteredAgent> {
        self.registrations
            .get_mut(&locator.root_locator())?
            .members
            .get_mut(locator)
    }
}

impl Default for RegisteredTree {
    // 子级可能先于根会话加载。首个登记成员决定这棵树的许可寿命。
    fn default() -> Self {
        Self {
            writer: Arc::new(Semaphore::new(1)),
            members: HashMap::new(),
        }
    }
}

impl RegisteredTree {
    fn constrain(&self, path: &AgentPath, requested: PermissionMode) -> PermissionMode {
        self.members
            .values()
            .filter(|agent| agent.path.is_ancestor_of(path))
            .fold(requested, |mode, agent| mode.min(*agent.mode.borrow()))
    }

    fn lineage(
        &self,
        locator: &SessionLocator,
    ) -> Result<(AgentPath, Option<SessionLocator>), AgentError> {
        let member = self.members.get(locator).ok_or(AgentError::Cancelled)?;
        Ok((member.path.clone(), member.parent.clone()))
    }
}

impl RegisteredAgent {
    // watch 只保存最新值；首条待写变化需要唤醒已加载的成员。
    fn tighten(&mut self, limit: PermissionMode) -> bool {
        if limit >= *self.mode.borrow() {
            return false;
        }
        self.mode.send_replace(limit);
        self.changes.push(limit);
        self.changes.len() == 1
    }
}

impl ActorRegistryGuard {
    pub(crate) fn permission_mode(&self) -> PermissionMode {
        *self.mode.borrow()
    }
    // 与发布共用注册锁。watch 只保存最新值，快速连续的收紧仍需逐次交给会话。
    pub(crate) fn take_mode_changes(
        &self,
    ) -> Result<(Vec<PermissionMode>, PermissionMode), AgentError> {
        self.with_registration(|reg| {
            let owner = reg.member_mut(&self.locator)?;
            Some((std::mem::take(&mut owner.changes), *owner.mode.borrow()))
        })
    }

    // 停机先注销命令入口，后等所有 Actor 交还尚未成功保存的变化。
    pub(crate) fn return_unsaved(&self, mut modes: Vec<PermissionMode>) {
        if modes.is_empty() {
            return;
        }
        let _returned = self.with_registration(|reg| {
            let owner = reg.member_mut(&self.locator)?;
            modes.append(&mut owner.changes);
            owner.changes = modes;
            Some(())
        });
    }

    pub(super) fn with_registration<T>(
        &self,
        apply: impl FnOnce(&mut Registry) -> Option<T>,
    ) -> Result<T, AgentError> {
        // 停机先关闭命令入口，但已提交的权限仍须送达。当前 Actor 的任务凭据
        // 会阻止注册表换代，直到处理完成并交还未写入的变化。
        let registry = self.registry.upgrade().ok_or(AgentError::Cancelled)?;
        let mut reg = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        apply(&mut reg).ok_or_else(|| AgentError::SessionDeleted {
            session_id: self.locator.session_id().as_str().to_owned(),
        })
    }
}

impl SessionHub {
    /// 已排空所有 Actor。先保存离线成员的变更，失败时保留约束，避免下一次加载错误放权。
    pub(super) async fn drain_permissions(&self) {
        let trees = std::mem::take(&mut self.lock().registrations);
        for (locator, agent) in trees.into_values().flat_map(|tree| tree.members) {
            if !agent.changes.is_empty()
                && let Err(error) = self.persist_changes(&locator, &agent.changes).await
            {
                tracing::warn!(module="agent",session_id=%locator.session_id(),%error,"failed to persist permission changes at shutdown");
                self.lock()
                    .registrations
                    .entry(locator.root_locator())
                    .or_default()
                    .members
                    .insert(locator, agent);
            }
        }
    }

    async fn persist_changes(
        &self,
        locator: &SessionLocator,
        changes: &[PermissionMode],
    ) -> Result<(), AgentError> {
        let meta = read_session_meta_async(self.store().clone(), locator.clone()).await?;
        let records = permission_records(&meta, changes.iter().copied());
        if !records.is_empty() {
            append_one_shot_async(self.store().clone(), locator.clone(), records).await?;
        }
        Ok(())
    }
}

/// 在线保存和停机排空使用相同的变更顺序，只记录与上次不同的模式。
pub(crate) fn permission_records(
    meta: &SessionMetaRecord,
    changes: impl IntoIterator<Item = PermissionMode>,
) -> Vec<TranscriptRecord> {
    let mut records = Vec::new();
    let mut current = meta.permission_mode;
    for mode in changes {
        if mode != current {
            let mut next = meta.clone();
            next.permission_mode = mode;
            next.updated_at_ms = SessionStore::now_ms();
            records.push(TranscriptRecord::SessionMeta(next));
            current = mode;
        }
    }
    records
}
