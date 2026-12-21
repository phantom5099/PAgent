//! 命令持有本次调用的注册代次和发送端。停机后，即使同一会话已重新加载，旧命令也不会改投。

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, Weak},
};

use session::{AgentPath, PermissionMode, SessionLocator};
use tokio::sync::{mpsc, oneshot};
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::task_tracker::TaskTrackerToken,
};

use super::{Generation, Registry, SessionHub, constrain_by_ancestors};
use crate::{
    actor::{ActorInit, SessionActor},
    command::{Command, PendingInboxItem},
    error::AgentError,
    io::{load_session_async, read_session_meta_async},
};

pub(super) struct ActorEntry {
    pub(super) tx: mpsc::Sender<Command>,
    pub(super) overflow: Option<VecDeque<Command>>,
    pub(super) settlements: Option<VecDeque<PendingInboxItem>>,
    pub(super) lifetime: CancellationToken,
    _cancel: DropGuard,
}

/// 随 Actor 退出而撤销本次注册，已卸载或因停机失效的旧守卫不能修改新实例。
pub(crate) struct ActorRegistryGuard {
    commands: mpsc::Receiver<Command>,
    pub(crate) mode: tokio::sync::watch::Receiver<PermissionMode>,
    pub(crate) lifetime: CancellationToken,
    pub(crate) locator: SessionLocator,
    pub(super) registry: Weak<Mutex<Registry>>,
    _task: TaskTrackerToken,
}

pub(super) struct ActorRef<'a> {
    generation: &'a Generation,
    locator: &'a SessionLocator,
    tx: mpsc::Sender<Command>,
}

impl SessionHub {
    pub(super) async fn dispatch<T>(
        &self,
        locator: &SessionLocator,
        build_cmd: impl FnOnce(oneshot::Sender<Result<T, AgentError>>) -> Command,
    ) -> Result<T, AgentError> {
        self.ensure_actor(locator, &self.generation())
            .await?
            .dispatch(build_cmd)
            .await
    }

    /// 中止、定向追加和交互答复只作用于当前实例。未加载时仍区分不存在和空闲。
    pub(super) async fn existing_actor<'a>(
        &self,
        locator: &'a SessionLocator,
        generation: &'a Generation,
    ) -> Result<Option<ActorRef<'a>>, AgentError> {
        if let Some(actor) = generation.loaded_actor(locator)? {
            return Ok(Some(actor));
        }
        let meta = read_session_meta_async(self.store().clone(), locator.clone()).await;
        generation.lock()?.check_target(locator)?;
        meta?;
        Ok(None)
    }

    pub(super) async fn ensure_actor<'a>(
        &self,
        locator: &'a SessionLocator,
        generation: &'a Generation,
    ) -> Result<ActorRef<'a>, AgentError> {
        // 每个 locator 同时只有一个读取者。取消或失败会交还位置，等待者再按当时状态决定是否加载。
        let _loading = loop {
            let ready = {
                let mut reg = generation.lock()?;
                reg.check_target(locator)?;
                if let Some(entry) = reg.actors.get(locator) {
                    return Ok(ActorRef {
                        generation,
                        locator,
                        tx: entry.tx.clone(),
                    });
                }
                if let Some(ready) = reg.loading.get(locator) {
                    ready.clone()
                } else {
                    reg.loading
                        .insert(locator.clone(), CancellationToken::new());
                    break Loading {
                        generation,
                        locator,
                    };
                }
            };
            ready.cancelled().await;
        };
        let loaded = load_session_async(self.store().clone(), locator.clone()).await?;
        let parent_locator = loaded.meta.lineage.as_ref().map(|l| {
            SessionLocator::for_session(
                locator.cwd().clone(),
                locator.root_session_id().clone(),
                l.parent_session_id.clone(),
            )
        });
        let full_path = loaded
            .meta
            .lineage
            .as_ref()
            .map_or_else(AgentPath::lead, |l| l.full_path.clone());
        let mode = constrain_by_ancestors(
            self.store(),
            parent_locator.as_ref(),
            &full_path,
            loaded.meta.permission_mode,
        )
        .await?;
        let (actor, registration) = generation.register(
            locator,
            parent_locator.as_ref(),
            full_path,
            loaded.meta.permission_mode,
            mode,
        )?;
        SessionActor::start(self.actor_init(registration), loaded, None);
        Ok(actor)
    }

    pub(super) fn actor_init(&self, registry_guard: ActorRegistryGuard) -> ActorInit {
        ActorInit {
            store: self.store().clone(),
            deps: self.deps().clone(),
            lifecycle: self.lifecycle().cloned(),
            registry_guard,
            hub: self.downgrade(),
        }
    }
}

impl ActorRef<'_> {
    pub(super) async fn dispatch<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<Result<T, AgentError>>) -> Command,
    ) -> Result<T, AgentError> {
        self.request(build).await?
    }

    pub(super) async fn request<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<T>) -> Command,
    ) -> Result<T, AgentError> {
        let permit = self
            .tx
            .reserve()
            .await
            .map_err(|err| self.closed_error(err))?;
        let (reply, response) = oneshot::channel();
        permit.send(build(reply));
        response.await.map_err(|err| self.closed_error(err))
    }

    fn closed_error(&self, source: impl std::error::Error + Send + Sync + 'static) -> AgentError {
        match self
            .generation
            .lock()
            .and_then(|reg| reg.check_target(self.locator))
        {
            Err(error) => error,
            Ok(()) => AgentError::Internal {
                message: "session actor stopped before replying".to_owned(),
                source: Box::new(source),
            },
        }
    }
}

impl Generation {
    pub(super) fn loaded_actor<'a>(
        &'a self,
        locator: &'a SessionLocator,
    ) -> Result<Option<ActorRef<'a>>, AgentError> {
        let reg = self.lock()?;
        reg.check_target(locator)?;
        Ok(reg.actors.get(locator).map(|entry| ActorRef {
            generation: self,
            locator,
            tx: entry.tx.clone(),
        }))
    }

    pub(super) fn register<'a>(
        &'a self,
        locator: &'a SessionLocator,
        parent: Option<&SessionLocator>,
        path: AgentPath,
        persisted: PermissionMode,
        requested: PermissionMode,
    ) -> Result<(ActorRef<'a>, ActorRegistryGuard), AgentError> {
        let (tx, commands) = mpsc::channel(64);
        let mut reg = self.lock()?;
        reg.check_target(locator)?;
        if let Some(parent) = parent {
            reg.check_target(parent)?;
        }
        let mode = reg.register_agent(locator, parent, path, persisted, requested);
        let lifetime = CancellationToken::new();
        reg.actors.insert(
            locator.clone(),
            ActorEntry {
                tx: tx.clone(),
                overflow: None,
                settlements: None,
                lifetime: lifetime.clone(),
                _cancel: lifetime.clone().drop_guard(),
            },
        );
        let registration = ActorRegistryGuard {
            commands,
            mode,
            lifetime,
            locator: locator.clone(),
            registry: Arc::downgrade(&self.registry),
            _task: reg.tasks.token(),
        };
        Ok((
            ActorRef {
                generation: self,
                locator,
                tx,
            },
            registration,
        ))
    }
}

struct Loading<'a> {
    generation: &'a Generation,
    locator: &'a SessionLocator,
}

impl Drop for Loading<'_> {
    fn drop(&mut self) {
        if let Ok(mut reg) = self.generation.lock()
            && let Some(ready) = reg.loading.remove(self.locator)
        {
            ready.cancel();
        }
    }
}

impl ActorRegistryGuard {
    pub(crate) async fn next_command(&mut self) -> Option<Command> {
        tokio::select! {
            biased;
            () = self.lifetime.cancelled() => None,
            cmd = self.commands.recv() => cmd,
        }
    }

    pub(crate) fn try_unload(&self) -> bool {
        self.update(|reg| {
            // 与克隆发送端共用注册锁。先检查强端再检查队列，覆盖一次发送完成并释放资格的交错。
            if reg.deleting.contains(&self.locator)
                || self.commands.sender_strong_count() != 1
                || !self.commands.is_empty()
                || reg.has_pending_modes(&self.locator)
            {
                return false;
            }
            reg.actors.remove(&self.locator);
            true
        })
        .unwrap_or(false)
    }

    pub(super) fn update<T>(&self, apply: impl FnOnce(&mut Registry) -> T) -> Option<T> {
        let registry = self.registry.upgrade()?;
        let mut reg = registry
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // 旧任务收尾时同一会话可能已有新实例，只有当前注册者能修改运行状态。
        (!self.lifetime.is_cancelled()).then(|| apply(&mut reg))
    }
}

impl Drop for ActorRegistryGuard {
    fn drop(&mut self) {
        let _removed = self.update(|reg| {
            reg.actors.remove(&self.locator);
        });
    }
}
