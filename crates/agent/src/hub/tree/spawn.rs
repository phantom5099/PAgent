//! 预留路径并同步注册子会话。首条 `NewTask` 在存储层原子创建，之后才开放命令处理。

use std::collections::HashSet;

use session::{
    AgentName, AgentPath, CreateSubagentSessionInput, SessionId, SessionLocator, SessionMetaRecord,
};
use tokio_util::sync::{CancellationToken, DropGuard};

use super::{meta_agent_path, validate_non_empty};
use crate::{
    actor::{OpenedTurn, SessionActor},
    command::{Command, SpawnSubagentInput, SpawnedSubagent},
    error::AgentError,
    hub::{ActorRegistryGuard, Generation, SessionHub},
    io::{create_subagent_first_turn_async, list_subagent_metas_async},
};

impl SessionHub {
    /// 在调用方会话下派生一个新子智能体（受每父级最多 4 个运行中直接子代约束，继承父级会话级权限）。
    pub async fn spawn_subagent(
        &self,
        caller: &SessionLocator,
        input: SpawnSubagentInput,
    ) -> Result<SpawnedSubagent, AgentError> {
        let description = validate_non_empty("description", &input.description)?;
        let prompt = validate_non_empty("prompt", &input.prompt)?;
        let generation = self.generation();
        let caller_meta = self
            .ensure_actor(caller, &generation)
            .await?
            .dispatch(|reply| Command::GetMeta { reply })
            .await?;
        let caller_path = meta_agent_path(&caller_meta);

        let model = match input.model {
            Some(ref m) => {
                let trimmed = validate_non_empty("model", m)?;
                turn_loop::validate_model(self.deps(), &trimmed)?;
                trimmed
            }
            None => caller_meta.model,
        };

        let existing = list_subagent_metas_async(
            self.store().clone(),
            caller.cwd().clone(),
            caller.root_session_id().clone(),
        )
        .await?;
        // 名称预留持续到首轮启动或创建失败，避免并发派生选中同一路径。
        let (full_path, path_guard) = generation.reserve_agent_path(
            caller,
            &caller_path,
            input.name.as_deref(),
            &existing,
        )?;
        let child_id = SessionId::generate();
        let child_locator = SessionLocator::for_session(
            caller.cwd().clone(),
            caller.root_session_id().clone(),
            child_id.clone(),
        );
        let create_input = CreateSubagentSessionInput {
            session_id: child_id.clone(),
            cwd: caller.cwd().clone(),
            root_session_id: caller.root_session_id().clone(),
            parent_session_id: caller.session_id().clone(),
            full_path: full_path.clone(),
            description,
            model: model.clone(),
            permission_mode: caller_meta.permission_mode,
            interaction: caller_meta.interaction,
        };
        self.launch_child(
            caller,
            &child_locator,
            create_input,
            caller_path,
            prompt,
            path_guard,
        )
        .await?;
        Ok(SpawnedSubagent {
            session_id: child_id,
            full_path,
            model,
        })
    }

    async fn launch_child(
        &self,
        caller: &SessionLocator,
        child_locator: &SessionLocator,
        mut create_input: CreateSubagentSessionInput,
        caller_path: AgentPath,
        prompt: String,
        path_guard: ReservedPathGuard,
    ) -> Result<(), AgentError> {
        let (_, registration) = path_guard.generation.register(
            child_locator,
            Some(caller),
            create_input.full_path.clone(),
            create_input.permission_mode,
            create_input.permission_mode,
        )?;
        let activation = match registration.activate(None) {
            Ok(permit) => permit,
            Err(error) => {
                registration.discard_birth();
                return Err(error);
            }
        };
        create_input.permission_mode = registration.permission_mode();
        let init = self.actor_init(registration);

        // 调用方断开后仍由本任务完成首轮落盘和启动。命令只能在 NewTask 成为首条任务后执行。
        tokio::spawn(async move {
            let _reservation = path_guard;
            match create_subagent_first_turn_async(
                init.store.clone(),
                create_input,
                caller_path,
                prompt,
            )
            .await
            {
                Ok((writer, loaded, turn_id)) => {
                    SessionActor::start(
                        init,
                        loaded,
                        Some(OpenedTurn {
                            turn_id,
                            writer,
                            activation,
                        }),
                    );
                    Ok(())
                }
                Err(err) => {
                    drop(activation);
                    init.registry_guard.discard_birth();
                    Err(err)
                }
            }
        })
        .await
        .map_err(|err| AgentError::Internal {
            message: "subagent creation task failed".to_owned(),
            source: Box::new(err),
        })?
    }
}

impl Generation {
    pub(in crate::hub) fn reserve_agent_path(
        self,
        parent: &SessionLocator,
        caller_path: &AgentPath,
        explicit_name: Option<&str>,
        existing: &[SessionMetaRecord],
    ) -> Result<(AgentPath, ReservedPathGuard), AgentError> {
        let root = parent.root_locator();
        let mut occupied: HashSet<&str> = existing
            .iter()
            .filter_map(|meta| meta.lineage.as_ref().map(|l| l.full_path.as_str()))
            .collect();
        let mut reg = self.lock()?;
        reg.check_target(&root)?;
        reg.check_target(parent)?;
        occupied.extend(reg.registered_paths(&root));
        if let Some(pending) = reg.tree.reserved_paths.get(parent) {
            occupied.extend(pending.keys().map(String::as_str));
        }
        let candidate = if let Some(raw_name) = explicit_name {
            let name = AgentName::parse(raw_name).map_err(|err| AgentError::InvalidInput {
                field: "name",
                reason: err.to_string(),
            })?;
            let path = caller_path
                .child(&name)
                .map_err(|err| AgentError::InvalidInput {
                    field: "name",
                    reason: err.to_string(),
                })?;
            if occupied.contains(path.as_str()) {
                return Err(AgentError::InvalidInput {
                    field: "name",
                    reason: format!("agent path '{path}' already exists"),
                });
            }
            path
        } else {
            let mut chosen = None;
            for n in 1u64.. {
                let raw = format!("agent-{n}");
                let Ok(name) = AgentName::parse(&raw) else {
                    break;
                };
                let path = caller_path
                    .child(&name)
                    .map_err(|err| AgentError::InvalidInput {
                        field: "name",
                        reason: err.to_string(),
                    })?;
                if !occupied.contains(path.as_str()) {
                    chosen = Some(path);
                    break;
                }
            }
            chosen.ok_or_else(|| AgentError::InvalidInput {
                field: "name",
                reason: "exhausted automatic subagent name sequence".to_owned(),
            })?
        };

        let path_str = candidate.as_str().to_owned();
        let done = CancellationToken::new();
        reg.tree
            .reserved_paths
            .entry(parent.clone())
            .or_default()
            .insert(path_str.clone(), done.clone());
        drop(reg);
        Ok((
            candidate,
            ReservedPathGuard {
                parent: parent.clone(),
                path: path_str,
                generation: self,
                _done: done.drop_guard(),
            },
        ))
    }
}

impl ActorRegistryGuard {
    pub(in crate::hub) fn discard_birth(self) {
        // 停机可能已经关闭命令入口。任务凭据释放前仍需撤销未落盘的成员登记。
        let _removed = self.with_registration(|reg| {
            reg.actors.remove(&self.locator);
            reg.unregister_agent(&self.locator);
            Some(())
        });
    }
}

/// 名称预留随创建结束释放。即使停机已经撤销登记，等待中的删除仍会被唤醒。
pub(in crate::hub) struct ReservedPathGuard {
    parent: SessionLocator,
    path: String,
    generation: Generation,
    _done: DropGuard,
}

impl Drop for ReservedPathGuard {
    fn drop(&mut self) {
        let Ok(mut reg) = self.generation.lock() else {
            return;
        };
        if let Some(set) = reg.tree.reserved_paths.get_mut(&self.parent) {
            set.remove(&self.path);
            if set.is_empty() {
                reg.tree.reserved_paths.remove(&self.parent);
            }
        }
    }
}
