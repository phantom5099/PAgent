//! 会话用例入口。所有跨会话变更共用一次注册临界区，持久化和用户脚本在锁外执行。

mod directory;
mod lifecycle;
mod notifications;
mod permissions;
mod rollback;
mod submission;
mod tree;

#[cfg(test)]
mod tests;

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, Weak},
};

pub(crate) use directory::ActorRegistryGuard;
use directory::{ActorEntry, ActorRef};
pub use lifecycle::reclaim_untouched_session;
pub use notifications::{request_external_interaction, resolve_interaction, wait_for_input};
pub(crate) use permissions::permission_records;
use permissions::{RegisteredTree, constrain_by_ancestors};
pub use rollback::rollback_context_with;
use session::{
    CreateSessionInput, PermissionMode, SessionInteraction, SessionLocator, SessionMetaRecord,
    SessionStore, TurnId,
};
pub(crate) use submission::admit_prompt;
pub use submission::start_automation;
use tokio_util::{sync::CancellationToken, task::TaskTracker};
pub(crate) use tree::ActivationPermit;
use tree::AgentTree;
pub use tree::send_agent_message_from_tool;
use turn_loop::TurnDeps;

use crate::{
    command::{AbortSource, Command, CompactResult, ForkResult},
    error::AgentError,
    lifecycle::SessionLifecycleHook,
    subscribers::{SubscriberKind, Subscription},
};

struct HubInner {
    store: SessionStore,
    deps: TurnDeps,
    lifecycle: Option<Arc<dyn SessionLifecycleHook>>,
    registry: Arc<Mutex<Registry>>,
}

/// [`SessionHub`] 的弱引用句柄（供 `subagent` 工具与 `SessionActor` 持有，打破循环引用）。
#[derive(Clone)]
pub struct WeakSessionHub {
    inner: Weak<HubInner>,
}

impl WeakSessionHub {
    /// 尝试升级为强引用 [`SessionHub`]（宿主运行时已关闭时返回 `None`）。
    #[must_use]
    pub fn upgrade(&self) -> Option<SessionHub> {
        self.inner.upgrade().map(|inner| SessionHub { inner })
    }
}

/// 进程内会话 Actor 注册中心与全部意图级写命令入口。
#[derive(Clone)]
pub struct SessionHub {
    inner: Arc<HubInner>,
}

impl SessionHub {
    /// 构造会话调度中心（无需自引用工具回调与快照端口时的便捷构造器）。
    #[must_use]
    pub fn new(store: SessionStore, deps: TurnDeps) -> Self {
        Self::new_cyclic(store, None, |_| deps)
    }

    /// 经循环弱引用回调构造会话调度中心（可选注入会话生命周期观察者；未注入时全部回调为空操作）。
    #[must_use]
    pub fn new_cyclic<F>(
        store: SessionStore,
        lifecycle: Option<Arc<dyn SessionLifecycleHook>>,
        build_deps: F,
    ) -> Self
    where
        F: FnOnce(WeakSessionHub) -> TurnDeps,
    {
        let inner = Arc::new_cyclic(|weak: &Weak<HubInner>| {
            let deps = build_deps(WeakSessionHub {
                inner: Weak::clone(weak),
            });
            HubInner {
                store,
                deps,
                lifecycle,
                registry: Arc::new(Mutex::new(Registry::default())),
            }
        });
        Self { inner }
    }

    /// 获取指向本调度中心的弱引用句柄。
    #[must_use]
    pub fn downgrade(&self) -> WeakSessionHub {
        WeakSessionHub {
            inner: Arc::downgrade(&self.inner),
        }
    }

    /// 校验模型并同步保存新顶层会话，返回可用于构造定位器的元数据。
    ///
    /// 新会话允许交互，首次发送消息时才启动回合。无人值守场景可用 [`Self::create_session_with_interaction`]。
    pub fn create_session(
        &self,
        input: CreateSessionInput,
    ) -> Result<SessionMetaRecord, AgentError> {
        self.create_session_with_interaction(input, SessionInteraction::Interactive)
    }

    /// 创建指定交互资格的会话。无人值守会话允许附着观察者，不能由观察者批准提权。
    pub fn create_session_with_interaction(
        &self,
        input: CreateSessionInput,
        interaction: SessionInteraction,
    ) -> Result<SessionMetaRecord, AgentError> {
        turn_loop::validate_model(&self.inner.deps, &input.model)?;
        let (_locator, meta) = self
            .inner
            .store
            .create_session(input, interaction)
            .map_err(AgentError::from_session)?;
        Ok(meta)
    }

    /// 从当前状态快照开始接收事件，跨回合保持订阅，不重放已结束的回合。
    ///
    /// 首个待答项包含在快照里，其余按顺序补发。丢弃订阅不会中止回合，
    /// 但最后一个可交互订阅者离开会使待答交互变为不可用。
    pub async fn subscribe_events(
        &self,
        locator: &SessionLocator,
        kind: SubscriberKind,
    ) -> Result<Subscription, AgentError> {
        self.dispatch(locator, |reply| Command::Subscribe { kind, reply })
            .await
    }

    /// 请求中止活动回合或空闲压缩。返回时回合可能仍在收尾，已发生的文件修改不会撤销。
    pub async fn abort_turn(&self, locator: &SessionLocator) -> Result<(), AgentError> {
        let generation = self.generation();
        let Some(actor) = self.existing_actor(locator, &generation).await? else {
            return Ok(());
        };
        actor
            .dispatch(|reply| Command::Abort {
                source: AbortSource::User,
                reply,
            })
            .await
    }

    /// 保存并返回受祖先约束的实际权限。下一波工具使用新模式，已执行中的调用不受影响。
    /// 收紧时同步限制已注册后代，放宽时不会自动提升后代。
    pub async fn set_permission_mode(
        &self,
        locator: &SessionLocator,
        permission_mode: PermissionMode,
    ) -> Result<PermissionMode, AgentError> {
        self.dispatch(locator, |reply| Command::SetPermissionMode {
            permission_mode,
            reply,
        })
        .await
    }

    /// 修改目标会话模型（落盘元数据，不中断当前回合，下一回合生效）。
    pub async fn set_model(
        &self,
        locator: &SessionLocator,
        model: String,
    ) -> Result<String, AgentError> {
        self.dispatch(locator, |reply| Command::SetModel { model, reply })
            .await
    }

    /// 重命名目标会话标题。
    pub async fn rename_session(
        &self,
        locator: &SessionLocator,
        title: String,
    ) -> Result<String, AgentError> {
        self.dispatch(locator, |reply| Command::Rename { title, reply })
            .await
    }

    /// 从目标会话分叉出新顶层会话。
    pub async fn fork_session(
        &self,
        locator: &SessionLocator,
        at_turn_id: Option<TurnId>,
    ) -> Result<ForkResult, AgentError> {
        self.dispatch(locator, |reply| Command::Fork { at_turn_id, reply })
            .await
    }

    /// 触发目标会话手动压缩（空闲后台可取消执行，运行中安排在下一步边界执行）。
    pub async fn compact_session(
        &self,
        locator: &SessionLocator,
    ) -> Result<CompactResult, AgentError> {
        self.dispatch(locator, |reply| Command::Compact { reply })
            .await
    }

    /// 包内底层会话存储句柄（不向外部公开，杜绝绕过 Hub 生命周期裸写或裸删）。
    #[must_use]
    fn store(&self) -> &SessionStore {
        &self.inner.store
    }

    fn deps(&self) -> &TurnDeps {
        &self.inner.deps
    }

    fn lifecycle(&self) -> Option<&Arc<dyn SessionLifecycleHook>> {
        self.inner.lifecycle.as_ref()
    }

    fn generation(&self) -> Generation {
        Generation::new(self.registry())
    }

    fn lock(&self) -> MutexGuard<'_, Registry> {
        self.registry()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn registry(&self) -> &Arc<Mutex<Registry>> {
        &self.inner.registry
    }
}

/// 只有跨会话的原子变更共享此锁。实例、权限登记和工具资源分别按自身生命周期撤销。
#[derive(Default)]
struct Registry {
    tasks: TaskTracker,
    drained: CancellationToken,
    actors: HashMap<SessionLocator, ActorEntry>,
    loading: HashMap<SessionLocator, CancellationToken>,
    registrations: HashMap<SessionLocator, RegisteredTree>,
    tree: AgentTree,
    tool_sessions: HashSet<SessionLocator>,
    deleting: HashSet<SessionLocator>,
    deleted: HashSet<SessionLocator>,
}

/// 读盘等准备工作只记住当时的任务组，不占用停机等待的名额。
/// 停机会永久关闭这一组。重新查表和提交时在同一临界区核对，旧请求不能进入新实例。
struct Generation {
    registry: Arc<Mutex<Registry>>,
    tasks: TaskTracker,
}

impl Generation {
    fn new(registry: &Arc<Mutex<Registry>>) -> Self {
        let tasks = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .tasks
            .clone();
        Self {
            registry: Arc::clone(registry),
            tasks,
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, Registry>, AgentError> {
        let reg = self
            .registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.tasks.is_closed() {
            return Err(AgentError::Cancelled);
        }
        Ok(reg)
    }
}

impl Registry {
    fn check_target(&self, locator: &SessionLocator) -> Result<(), AgentError> {
        if self.deleted.contains(locator) || self.deleting.contains(locator) {
            return Err(AgentError::SessionDeleted {
                session_id: locator.session_id().as_str().to_owned(),
            });
        }
        Ok(())
    }
}
