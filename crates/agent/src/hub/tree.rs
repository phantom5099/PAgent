//! 树内投递、成员查询与祖先中止。父级名额在目标由空闲变为活跃时统一申请。

mod activation;
mod settlement;
mod spawn;

use std::collections::{HashMap, HashSet};

pub(crate) use activation::ActivationPermit;
use session::{AgentPath, SessionLocator, SessionMetaRecord, SettlementKind};
use tokio_util::sync::CancellationToken;

use super::{ActorRef, SessionHub};
use crate::{
    command::{
        AbortSource, AgentMessageDelivery, Command, DeferredDelivery, PendingInboxItem,
        TreeAgentStatus, TreeAgentView,
    },
    error::AgentError,
    io::{list_subagent_metas_async, read_session_meta_async},
};

#[derive(Default)]
pub(super) struct AgentTree {
    active_sessions: HashSet<SessionLocator>,
    running_children: HashMap<SessionLocator, HashSet<SessionLocator>>,
    last_settlements: HashMap<SessionLocator, SettlementKind>,
    reserved_paths: HashMap<SessionLocator, HashMap<String, CancellationToken>>,
}

struct ResolvedTreeTarget {
    locator: SessionLocator,
    full_path: AgentPath,
}

/// 由 `send_message` 工具调用发起同树成员消息投递，并在目标为直接父会话时精确关联当前 `tool_call_id` 以支撑紧随其后的合法空响应收尾。
pub async fn send_agent_message_from_tool(
    hub: &SessionHub,
    caller: &SessionLocator,
    tool_call_id: &str,
    target_ref: &str,
    message: String,
) -> Result<AgentMessageDelivery, AgentError> {
    hub.send_agent_message_impl(caller, target_ref, message, Some(tool_call_id))
        .await
}
impl SessionHub {
    /// 向同根会话树内的任意成员（含根、祖先、兄弟、后代）发送消息（运行中入队，空闲则唤醒开新回合）。
    pub async fn send_agent_message(
        &self,
        caller: &SessionLocator,
        target_ref: &str,
        message: String,
    ) -> Result<AgentMessageDelivery, AgentError> {
        self.send_agent_message_impl(caller, target_ref, message, None)
            .await
    }

    async fn send_agent_message_impl(
        &self,
        caller: &SessionLocator,
        target_ref: &str,
        message: String,
        tool_call_id: Option<&str>,
    ) -> Result<AgentMessageDelivery, AgentError> {
        let content = validate_non_empty("message", &message)?;
        let generation = self.generation();
        let source = generation.loaded_actor(caller)?;
        let caller_meta = self.current_session_meta(caller, source.as_ref()).await?;
        let caller_path = meta_agent_path(&caller_meta);
        let direct_parent_id = caller_meta
            .lineage
            .as_ref()
            .map(|l| l.parent_session_id.clone());

        let target = self.resolve_tree_target(caller, target_ref).await?;
        if target.locator.session_id() == caller.session_id() {
            return Err(AgentError::InvalidInput {
                field: "agent",
                reason: "cannot send_message to self".to_owned(),
            });
        }

        let is_direct_parent = direct_parent_id
            .as_ref()
            .is_some_and(|pid| pid == target.locator.session_id());

        let actor = self.ensure_actor(&target.locator, &generation).await?;
        let delivery = actor
            .dispatch(|reply| {
                Command::DeliverInbox(DeferredDelivery {
                    item: PendingInboxItem::AgentMessage {
                        from_path: caller_path,
                        to_path: target.full_path.clone(),
                        content,
                    },
                    reply,
                })
            })
            .await?;

        if is_direct_parent && let (Some(call_id), Some(source)) = (tool_call_id, source) {
            // 父级已经收信。来源退出时无须再登记本轮空回复资格，也不能让工具误报发送失败。
            drop(
                source
                    .request(|reply| Command::RecordDirectParentMessage {
                        call_id: call_id.to_owned(),
                        reply,
                    })
                    .await,
            );
        }

        Ok(AgentMessageDelivery {
            target_path: target.full_path,
            target_session_id: target.locator.session_id().clone(),
            delivery,
        })
    }

    /// 列出调用方所属整棵会话树的全部成员（持久元数据与实时运行状态合并，可选按路径前缀过滤）。
    pub async fn list_tree_agents(
        &self,
        caller: &SessionLocator,
        path_prefix: Option<&str>,
    ) -> Result<Vec<TreeAgentView>, AgentError> {
        let root_locator = caller.root_locator();
        let generation = self.generation();
        let actor = generation.loaded_actor(&root_locator)?;
        let root_meta = self
            .current_session_meta(&root_locator, actor.as_ref())
            .await?;
        let sub_metas = list_subagent_metas_async(
            self.store().clone(),
            caller.cwd().clone(),
            caller.root_session_id().clone(),
        )
        .await?;

        let mut entries = Vec::with_capacity(1 + sub_metas.len());
        {
            // 按本树节点直接查表，避免克隆全进程所有树的注册状态
            let reg = generation.lock()?;
            let root_running = reg.tree.active_sessions.contains(&root_locator);
            entries.push(TreeAgentView {
                session_id: root_meta.session_id.clone(),
                full_path: AgentPath::lead(),
                is_self: &root_meta.session_id == caller.session_id(),
                status: if root_running {
                    TreeAgentStatus::Running
                } else {
                    TreeAgentStatus::Idle
                },
                description: root_meta.title,
                last_outcome: None,
            });

            for meta in sub_metas {
                let Some(lineage) = meta.lineage else {
                    continue;
                };
                let sub_locator = SessionLocator::for_session(
                    caller.cwd().clone(),
                    caller.root_session_id().clone(),
                    meta.session_id.clone(),
                );
                let is_running = reg.tree.active_sessions.contains(&sub_locator);
                let last_outcome = if is_running {
                    None
                } else {
                    reg.tree.last_settlements.get(&sub_locator).cloned()
                };
                entries.push(TreeAgentView {
                    session_id: meta.session_id.clone(),
                    full_path: lineage.full_path,
                    is_self: &meta.session_id == caller.session_id(),
                    status: if is_running {
                        TreeAgentStatus::Running
                    } else {
                        TreeAgentStatus::Idle
                    },
                    description: lineage.description,
                    last_outcome,
                });
            }
        }

        if let Some(prefix) = path_prefix.map(str::trim).filter(|p| !p.is_empty()) {
            entries.retain(|entry| entry.full_path.matches_prefix(prefix));
        }
        Ok(entries)
    }

    /// 中止同树中某个后代子智能体的当前回合（仅允许祖先调用，保留目标排队收件箱）。
    pub async fn interrupt_subagent(
        &self,
        caller: &SessionLocator,
        target_ref: &str,
    ) -> Result<AgentPath, AgentError> {
        let generation = self.generation();
        let source = generation.loaded_actor(caller)?;
        let caller_meta = self.current_session_meta(caller, source.as_ref()).await?;
        let caller_path = meta_agent_path(&caller_meta);
        let target = self.resolve_tree_target(caller, target_ref).await?;

        if !caller_path.is_ancestor_of(&target.full_path) {
            return Err(AgentError::Forbidden {
                reason: format!(
                    "agent '{}' is not an ancestor of '{}'",
                    caller_path, target.full_path
                ),
            });
        }

        if let Some(actor) = generation.loaded_actor(&target.locator)? {
            actor
                .dispatch(|reply| Command::Abort {
                    source: AbortSource::Ancestor,
                    reply,
                })
                .await?;
        }
        Ok(target.full_path)
    }

    async fn current_session_meta(
        &self,
        locator: &SessionLocator,
        actor: Option<&ActorRef<'_>>,
    ) -> Result<SessionMetaRecord, AgentError> {
        if let Some(actor) = actor {
            return actor.dispatch(|reply| Command::GetMeta { reply }).await;
        }
        read_session_meta_async(self.store().clone(), locator.clone()).await
    }

    async fn resolve_tree_target(
        &self,
        caller: &SessionLocator,
        raw_ref: &str,
    ) -> Result<ResolvedTreeTarget, AgentError> {
        let trimmed = raw_ref.trim();
        if trimmed.is_empty() {
            return Err(AgentError::InvalidInput {
                field: "agent",
                reason: "target agent reference must be non-empty".to_owned(),
            });
        }
        let root_locator =
            SessionLocator::root(caller.cwd().clone(), caller.root_session_id().clone());
        if trimmed == AgentPath::lead().as_str() {
            return Ok(ResolvedTreeTarget {
                locator: root_locator,
                full_path: AgentPath::lead(),
            });
        }

        let sub_metas = list_subagent_metas_async(
            self.store().clone(),
            caller.cwd().clone(),
            caller.root_session_id().clone(),
        )
        .await?;

        // 含斜杠的引用严格按层级路径匹配，绝不回退为 SessionId
        if trimmed.contains('/') {
            let Ok(target_path) = AgentPath::parse(trimmed) else {
                return Err(AgentError::SessionNotFound {
                    session_id: trimmed.to_owned(),
                });
            };
            return find_subagent_by_path(&sub_metas, caller, &target_path).ok_or_else(|| {
                AgentError::SessionNotFound {
                    session_id: trimmed.to_owned(),
                }
            });
        }

        if let Ok(target_path) = AgentPath::parse(trimmed)
            && let Some(found) = find_subagent_by_path(&sub_metas, caller, &target_path)
        {
            return Ok(found);
        }

        if trimmed == caller.root_session_id().as_str() {
            return Ok(ResolvedTreeTarget {
                locator: root_locator,
                full_path: AgentPath::lead(),
            });
        }

        for meta in &sub_metas {
            if meta.session_id.as_str() == trimmed
                && let Some(lineage) = &meta.lineage
            {
                return Ok(ResolvedTreeTarget {
                    locator: SessionLocator::for_session(
                        caller.cwd().clone(),
                        caller.root_session_id().clone(),
                        meta.session_id.clone(),
                    ),
                    full_path: lineage.full_path.clone(),
                });
            }
        }

        Err(AgentError::SessionNotFound {
            session_id: trimmed.to_owned(),
        })
    }
}

fn find_subagent_by_path(
    sub_metas: &[SessionMetaRecord],
    caller: &SessionLocator,
    target_path: &AgentPath,
) -> Option<ResolvedTreeTarget> {
    for meta in sub_metas {
        if let Some(lineage) = &meta.lineage
            && &lineage.full_path == target_path
        {
            return Some(ResolvedTreeTarget {
                locator: SessionLocator::for_session(
                    caller.cwd().clone(),
                    caller.root_session_id().clone(),
                    meta.session_id.clone(),
                ),
                full_path: lineage.full_path.clone(),
            });
        }
    }
    None
}

fn meta_agent_path(meta: &SessionMetaRecord) -> AgentPath {
    meta.lineage
        .as_ref()
        .map_or_else(AgentPath::lead, |l| l.full_path.clone())
}

fn validate_non_empty(field: &'static str, raw: &str) -> Result<String, AgentError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(AgentError::InvalidInput {
            field,
            reason: format!("{field} must be non-empty"),
        });
    }
    Ok(trimmed.to_owned())
}

impl AgentTree {
    pub(super) fn can_reclaim_root(&self, locator: &SessionLocator) -> bool {
        !self.active_sessions.contains(locator)
            && !self.running_children.contains_key(locator)
            && !self.reserved_paths.contains_key(locator)
    }

    pub(super) fn pending_births(&self, parent: &SessionLocator) -> Vec<CancellationToken> {
        self.reserved_paths
            .get(parent)
            .into_iter()
            .flat_map(|paths| paths.values().cloned())
            .collect()
    }

    pub(super) fn deleted(&mut self, locator: &SessionLocator) {
        self.last_settlements.remove(locator);
    }
}
