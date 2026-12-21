//! 串行提交任务配置和分钟认领记录，按快照向无人值守会话派发任务。

use std::{
    collections::HashMap,
    fmt,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use agent::SessionHub;
use serde::{Deserialize, Serialize, Serializer};
use session::{
    CreateSessionInput, PermissionMode, SessionInteraction, SessionLocator, WorkspacePath,
};
use tokio::task;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    cron::CronExpr,
    error::SchedulerError,
    store::{load_automations_file, save_automations_file},
};

const MAX_ID_LEN: usize = 64;
const TICK_INTERVAL: Duration = Duration::from_secs(15);

/// 定时任务标识，包含 1 至 64 个 ASCII 字母、数字、连字符或下划线。
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Deserialize)]
#[serde(try_from = "String")]
pub struct AutomationId(Arc<str>);

impl AutomationId {
    pub(crate) fn generate() -> Self {
        let mut buf = Uuid::encode_buffer();
        let text = Uuid::new_v4().hyphenated().encode_lower(&mut buf);
        Self(Arc::from(text as &str))
    }

    /// 校验并解析定时任务标识。
    pub fn parse(raw: &str) -> Result<Self, SchedulerError> {
        let trimmed = raw.trim();
        if trimmed.is_empty()
            || trimmed.len() > MAX_ID_LEN
            || !trimmed
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        {
            return Err(SchedulerError::InvalidInput {
                field: "id",
                reason: "automation id must be 1..=64 ASCII [A-Za-z0-9_-] characters".to_owned(),
            });
        }
        Ok(Self(Arc::from(trimmed)))
    }

    /// 返回只读字符串切片。
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Serialize for AutomationId {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl fmt::Display for AutomationId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for AutomationId {
    type Error = SchedulerError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

/// 单条持久化定时自动化任务定义。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutomationEntry {
    /// 任务唯一标识。
    pub id: AutomationId,
    /// 展示名称。
    pub name: String,
    /// 5 段 UTC Cron 表达式。
    pub cron: CronExpr,
    /// 执行所属工作区路径。
    pub cwd: WorkspacePath,
    /// 每次触发发送给新会话的提示词正文。
    pub prompt: String,
    /// 可选模型覆盖（省略时使用全局默认模型）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// 任务创建会话时使用的权限模式。
    pub permission_mode: PermissionMode,
    /// 是否启用定时触发。
    pub enabled: bool,
    /// 最近记录投递结果的时间（Unix 毫秒）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_run_at_ms: Option<u64>,
    /// 最近记录的会话 ID。新一轮创建失败时保留先前的值。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_session_id: Option<String>,
    /// 最近一次触发错误摘要（成功时清空）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// 最近一次由定时巡检触发的 UTC 分钟桶（`unix_secs / 60`），用于跨进程重启同分钟幂等去重（不与手动触发混用）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) last_fired_minute: Option<u64>,
}

/// 创建定时任务的输入参数。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateAutomationInput {
    /// 展示名称。
    pub name: String,
    /// 5 段 UTC Cron 表达式。
    pub cron: CronExpr,
    /// 目标工作区路径。
    pub cwd: WorkspacePath,
    /// 触发提示词。
    pub prompt: String,
    /// 可选模型 ID。
    pub model: Option<String>,
    /// 任务创建会话时使用的权限模式。
    pub permission_mode: PermissionMode,
    /// 初始启停状态。
    pub enabled: bool,
}

/// 更新定时任务的输入参数。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateAutomationInput {
    /// 新展示名称。
    pub name: String,
    /// 新 Cron 表达式。
    pub cron: CronExpr,
    /// 新工作区路径。
    pub cwd: WorkspacePath,
    /// 新触发提示词。
    pub prompt: String,
    /// 可选模型覆盖。
    pub model: Option<String>,
    /// 任务创建会话时使用的权限模式。
    pub permission_mode: PermissionMode,
    /// 启停状态。
    pub enabled: bool,
}

/// 首条任务消息投递成功后返回的标识。后续回合结果由对应会话记录。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TriggerAutomationResult {
    /// 所属定时任务 ID。
    pub automation_id: AutomationId,
    /// 新创建的无头会话 ID。
    pub session_id: String,
}

struct SchedulerState {
    entries: HashMap<AutomationId, AutomationEntry>,
}

/// 持久化计划并向新会话派发任务。克隆共享同一份任务表和写锁。
/// 创建、更新、启停和删除会同步写盘，异步调用方应将这些操作交给阻塞线程。
#[derive(Clone)]
pub struct SchedulerManager {
    data_dir: Arc<Path>,
    hub: SessionHub,
    default_model: Arc<str>,
    state: Arc<Mutex<SchedulerState>>,
    io_lock: Arc<Mutex<()>>,
}

impl SchedulerManager {
    /// 同步读取 `<data_dir>/automations.json`。文件缺失或为空时从空表开始，构造时不启动巡检。
    pub fn new(
        data_dir: impl AsRef<Path>,
        hub: SessionHub,
        default_model: impl Into<String>,
    ) -> Result<Self, SchedulerError> {
        let dir = data_dir.as_ref();
        let loaded = load_automations_file(dir)?;
        let mut entries = HashMap::with_capacity(loaded.len());
        for entry in loaded {
            entries.insert(entry.id.clone(), entry);
        }
        Ok(Self {
            data_dir: Arc::from(dir),
            hub,
            default_model: Arc::from(default_model.into()),
            state: Arc::new(Mutex::new(SchedulerState { entries })),
            io_lock: Arc::new(Mutex::new(())),
        })
    }

    /// 列出全部定时任务（按名称与 ID 确定性排序；仅短持内存锁，永不被磁盘写阻塞）。
    #[must_use]
    pub fn list_automations(&self) -> Vec<AutomationEntry> {
        let state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        sorted_entries(&state.entries)
    }

    /// 创建新定时任务并原子落盘（先写盘再提交内存，受独立 `io_lock` 串行化）。
    pub fn create_automation(
        &self,
        input: CreateAutomationInput,
    ) -> Result<AutomationEntry, SchedulerError> {
        let name = validate_non_empty("name", &input.name)?;
        let prompt = validate_non_empty("prompt", &input.prompt)?;
        let model = input
            .model
            .map(|m| m.trim().to_owned())
            .filter(|m| !m.is_empty());

        let entry = AutomationEntry {
            id: AutomationId::generate(),
            name,
            cron: input.cron,
            cwd: input.cwd,
            prompt,
            model,
            permission_mode: input.permission_mode,
            enabled: input.enabled,
            last_run_at_ms: None,
            last_session_id: None,
            last_error: None,
            last_fired_minute: None,
        };

        let _io_guard = self
            .io_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut snapshot = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            sorted_entries(&state.entries)
        };
        snapshot.push(entry.clone());
        sort_entry_vec(&mut snapshot);
        save_automations_file(&self.data_dir, &snapshot)?;

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.entries.insert(entry.id.clone(), entry.clone());
        Ok(entry)
    }

    /// 替换指定任务的设置，保留最近投递结果和上次定时认领的分钟。
    pub fn update_automation(
        &self,
        id: &AutomationId,
        input: UpdateAutomationInput,
    ) -> Result<AutomationEntry, SchedulerError> {
        let name = validate_non_empty("name", &input.name)?;
        let prompt = validate_non_empty("prompt", &input.prompt)?;
        let model = input
            .model
            .map(|m| m.trim().to_owned())
            .filter(|m| !m.is_empty());

        let _io_guard = self
            .io_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (updated, mut snapshot) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(existing) = state.entries.get(id) else {
                return Err(SchedulerError::NotFound {
                    id: id.as_str().to_owned(),
                });
            };
            let updated = AutomationEntry {
                id: existing.id.clone(),
                name,
                cron: input.cron,
                cwd: input.cwd,
                prompt,
                model,
                permission_mode: input.permission_mode,
                enabled: input.enabled,
                last_run_at_ms: existing.last_run_at_ms,
                last_session_id: existing.last_session_id.clone(),
                last_error: existing.last_error.clone(),
                last_fired_minute: existing.last_fired_minute,
            };
            let list: Vec<AutomationEntry> = state
                .entries
                .values()
                .filter(|e| &e.id != id)
                .cloned()
                .chain(std::iter::once(updated.clone()))
                .collect();
            (updated, list)
        };
        sort_entry_vec(&mut snapshot);
        save_automations_file(&self.data_dir, &snapshot)?;

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.entries.insert(updated.id.clone(), updated.clone());
        Ok(updated)
    }

    /// 切换定时触发。暂停后仍可手动触发，也不会取消已经认领的任务。
    pub fn set_enabled(
        &self,
        id: &AutomationId,
        enabled: bool,
    ) -> Result<AutomationEntry, SchedulerError> {
        let _io_guard = self
            .io_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (updated, mut snapshot) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(existing) = state.entries.get(id) else {
                return Err(SchedulerError::NotFound {
                    id: id.as_str().to_owned(),
                });
            };
            let mut updated = existing.clone();
            updated.enabled = enabled;
            let list: Vec<AutomationEntry> = state
                .entries
                .values()
                .filter(|e| &e.id != id)
                .cloned()
                .chain(std::iter::once(updated.clone()))
                .collect();
            (updated, list)
        };
        sort_entry_vec(&mut snapshot);
        save_automations_file(&self.data_dir, &snapshot)?;

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.entries.insert(updated.id.clone(), updated.clone());
        Ok(updated)
    }

    /// 删除任务配置。已经派发的会话继续运行。
    pub fn delete_automation(&self, id: &AutomationId) -> Result<(), SchedulerError> {
        let _io_guard = self
            .io_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut snapshot = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state.entries.contains_key(id) {
                return Err(SchedulerError::NotFound {
                    id: id.as_str().to_owned(),
                });
            }
            state
                .entries
                .values()
                .filter(|e| &e.id != id)
                .cloned()
                .collect::<Vec<_>>()
        };
        sort_entry_vec(&mut snapshot);
        save_automations_file(&self.data_dir, &snapshot)?;

        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.entries.remove(id);
        Ok(())
    }

    /// 立即向新的无人值守会话投递任务，不受启停状态限制，也不占用定时触发机会。
    ///
    /// 任务不存在时返回 [`SchedulerError::NotFound`]。成功只表示消息已投递。
    /// 丢弃等待中的 Future 会通知后台任务取消。如果在投递前观察到取消，
    /// 后台只回收尚未使用的空会话。投递一旦开始就继续完成并尝试保存结果。
    pub async fn trigger_now(
        &self,
        id: &AutomationId,
    ) -> Result<TriggerAutomationResult, SchedulerError> {
        self.trigger_manual(id, CancellationToken::new()).await
    }

    /// 与 [`Self::trigger_now`] 一样手动触发任务，并接收调用方的取消信号。
    ///
    /// 投递前观察到取消时跳过派发，等待未使用的会话完成条件回收后返回取消错误。
    /// 若回收失败则返回对应错误。投递开始后继续等待实际结果。不会取消调用方的令牌。
    pub async fn trigger_now_with_cancel(
        &self,
        id: &AutomationId,
        cancel: &CancellationToken,
    ) -> Result<TriggerAutomationResult, SchedulerError> {
        self.trigger_manual(id, cancel.child_token()).await
    }

    async fn trigger_manual(
        &self,
        id: &AutomationId,
        cancel: CancellationToken,
    ) -> Result<TriggerAutomationResult, SchedulerError> {
        let entry = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            state
                .entries
                .get(id)
                .cloned()
                .ok_or_else(|| SchedulerError::NotFound {
                    id: id.as_str().to_owned(),
                })?
        };
        let _cancel_on_drop = cancel.clone().drop_guard();
        let mgr = self.clone();
        let data_dir = self.data_dir.to_path_buf();
        let outcome = tokio::spawn(async move { mgr.execute_entry(entry, Some(cancel)).await })
            .await
            .map_err(|err| SchedulerError::Io {
                path: data_dir,
                source: std::io::Error::other(err),
            })?;
        outcome.unwrap_or(Err(SchedulerError::Agent(agent::AgentError::Cancelled)))
    }

    /// 启动后台巡检。调用方应保留 `shutdown` 的克隆，在停机时取消令牌并等待返回的句柄。
    /// 已认领的任务会继续派发，巡检退出前会等待本批投递完成。仅丢弃句柄不会停止巡检。
    #[must_use]
    pub fn spawn_background_loop(&self, shutdown: CancellationToken) -> task::JoinHandle<()> {
        let mgr = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(TICK_INTERVAL);
            loop {
                tokio::select! {
                    biased;
                    () = shutdown.cancelled() => break,
                    _ = ticker.tick() => {
                        let now_secs = now_unix_secs();
                        if let Err(err) = mgr.dispatch_due_at(now_secs, &shutdown).await {
                            tracing::warn!(
                                module = "scheduler",
                                error = %err,
                                "failed to persist scheduled minute claim; skipping dispatch"
                            );
                        }
                    }
                }
            }
        })
    }

    /// 先落盘认领分钟，再派发任务。认领后停止巡检也要完成本批派发，否则同分钟重启会跳过这些任务。
    async fn dispatch_due_at(
        &self,
        unix_secs: u64,
        shutdown: &CancellationToken,
    ) -> Result<Vec<AutomationId>, SchedulerError> {
        if shutdown.is_cancelled() {
            return Ok(Vec::new());
        }
        let bg_mgr = self.clone();
        let claim_shutdown = shutdown.clone();
        let due = task::spawn_blocking(move || bg_mgr.claim_due_at(unix_secs, &claim_shutdown))
            .await
            .map_err(|err| SchedulerError::Io {
                path: self.data_dir.to_path_buf(),
                source: std::io::Error::other(err),
            })??;
        Ok(self.spawn_claimed_entries(due).await)
    }

    fn claim_due_at(
        &self,
        unix_secs: u64,
        shutdown: &CancellationToken,
    ) -> Result<Vec<AutomationEntry>, SchedulerError> {
        if shutdown.is_cancelled() {
            return Ok(Vec::new());
        }
        let minute_bucket = unix_secs / 60;
        let _io_guard = self
            .io_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if shutdown.is_cancelled() {
            return Ok(Vec::new());
        }
        let (due, mut snapshot) = {
            let state = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if !state
                .entries
                .values()
                .any(|e| is_due_at(e, unix_secs, minute_bucket))
            {
                return Ok(Vec::new());
            }
            let mut claimed = Vec::new();
            let mut snapshot = Vec::with_capacity(state.entries.len());
            for entry in state.entries.values() {
                let mut next = entry.clone();
                if is_due_at(&next, unix_secs, minute_bucket) {
                    next.last_fired_minute = Some(minute_bucket);
                    claimed.push(next.clone());
                }
                snapshot.push(next);
            }
            (claimed, snapshot)
        };
        if shutdown.is_cancelled() {
            return Ok(Vec::new());
        }
        sort_entry_vec(&mut snapshot);
        save_automations_file(&self.data_dir, &snapshot)?;

        let next_map: HashMap<AutomationId, AutomationEntry> = snapshot
            .into_iter()
            .map(|entry| (entry.id.clone(), entry))
            .collect();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.entries = next_map;
        Ok(due)
    }

    async fn spawn_claimed_entries(&self, due: Vec<AutomationEntry>) -> Vec<AutomationId> {
        let mut triggered_ids = Vec::with_capacity(due.len());
        let mut handles = Vec::with_capacity(due.len());
        for entry in due {
            triggered_ids.push(entry.id.clone());
            let mgr = self.clone();
            handles.push(tokio::spawn(async move {
                if let Some(Err(err)) = mgr.execute_entry(entry, None).await {
                    tracing::warn!(
                        module = "scheduler",
                        error = %err,
                        "scheduled automation execution failed"
                    );
                }
            }));
        }
        for handle in handles {
            drop(handle.await);
        }
        triggered_ids
    }

    async fn execute_entry(
        &self,
        entry: AutomationEntry,
        cancel: Option<CancellationToken>,
    ) -> Option<Result<TriggerAutomationResult, SchedulerError>> {
        let create_res = match self.create_automation_session(&entry, cancel.clone()).await {
            Ok(Some(res)) => res,
            Ok(None) => return None,
            Err(err) => return Some(Err(err)),
        };

        let meta = match create_res {
            Ok(meta) => meta,
            Err(err) => {
                if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
                    return None;
                }
                self.record_run_outcome(&entry.id, None, Some(err.to_string()))
                    .await;
                return Some(Err(SchedulerError::Agent(err)));
            }
        };

        let sid = meta.session_id.as_str().to_owned();
        let locator = SessionLocator::root(entry.cwd.clone(), meta.session_id.clone());
        if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
            if let Err(err) = agent::reclaim_untouched_session(&self.hub, &locator, meta).await {
                tracing::warn!(
                    module = "scheduler",
                    automation_id = %entry.id,
                    session_id = %sid,
                    error = %err,
                    "failed to reclaim cancelled untouched automation session"
                );
                self.record_run_outcome(&entry.id, Some(sid), Some(err.to_string()))
                    .await;
                return Some(Err(SchedulerError::Agent(err)));
            }
            return None;
        }

        match agent::start_automation(&self.hub, &locator, entry.prompt).await {
            Ok(()) => {
                self.record_run_outcome(&entry.id, Some(sid.clone()), None)
                    .await;
                Some(Ok(TriggerAutomationResult {
                    automation_id: entry.id,
                    session_id: sid,
                }))
            }
            Err(err) => {
                self.record_run_outcome(&entry.id, Some(sid), Some(err.to_string()))
                    .await;
                Some(Err(SchedulerError::Agent(err)))
            }
        }
    }

    async fn create_automation_session(
        &self,
        entry: &AutomationEntry,
        cancel: Option<CancellationToken>,
    ) -> Result<Option<Result<session::SessionMetaRecord, agent::AgentError>>, SchedulerError> {
        if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
            return Ok(None);
        }
        let model = entry
            .model
            .clone()
            .unwrap_or_else(|| self.default_model.as_ref().to_owned());
        let permission_mode = entry.permission_mode;
        let hub = self.hub.clone();
        let cwd = entry.cwd.clone();
        let title = format!("[auto] {}", entry.name);
        task::spawn_blocking(move || {
            if cancel.as_ref().is_some_and(CancellationToken::is_cancelled) {
                return None;
            }
            Some(hub.create_session_with_interaction(
                CreateSessionInput {
                    cwd,
                    title,
                    model,
                    permission_mode,
                },
                SessionInteraction::Unattended,
            ))
        })
        .await
        .map_err(|err| SchedulerError::Io {
            path: self.data_dir.to_path_buf(),
            source: std::io::Error::other(err),
        })
    }

    async fn record_run_outcome(
        &self,
        id: &AutomationId,
        session_id: Option<String>,
        error: Option<String>,
    ) {
        let now_ms = now_unix_ms();
        let id = id.clone();
        let data_dir = Arc::clone(&self.data_dir);
        let state_arc = Arc::clone(&self.state);
        let io_lock = Arc::clone(&self.io_lock);

        // 派发期间配置可能已变更，写回结果前需在写锁内取得最新快照，避免覆盖并发编辑。
        let persist_res = task::spawn_blocking(move || -> Result<(), SchedulerError> {
            let _io_guard = io_lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let snapshot = {
                let mut state = state_arc
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let Some(entry) = state.entries.get_mut(&id) else {
                    return Ok(());
                };
                entry.last_run_at_ms = Some(now_ms);
                if let Some(sid) = session_id {
                    entry.last_session_id = Some(sid);
                }
                entry.last_error = error;
                sorted_entries(&state.entries)
            };
            save_automations_file(&data_dir, &snapshot)
        })
        .await;

        match persist_res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::warn!(
                    module = "scheduler",
                    error = %err,
                    "failed to persist automation run outcome to disk"
                );
            }
            Err(join_err) => {
                tracing::warn!(
                    module = "scheduler",
                    error = %join_err,
                    "automation persistence worker task panicked or was cancelled"
                );
            }
        }
    }
}

fn is_due_at(entry: &AutomationEntry, unix_secs: u64, minute_bucket: u64) -> bool {
    entry.enabled
        && entry.cron.matches_utc(unix_secs)
        && entry.last_fired_minute != Some(minute_bucket)
}

fn sorted_entries(map: &HashMap<AutomationId, AutomationEntry>) -> Vec<AutomationEntry> {
    let mut list: Vec<AutomationEntry> = map.values().cloned().collect();
    sort_entry_vec(&mut list);
    list
}

fn sort_entry_vec(list: &mut [AutomationEntry]) {
    list.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
}

fn validate_non_empty(field: &'static str, raw: &str) -> Result<String, SchedulerError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SchedulerError::InvalidInput {
            field,
            reason: format!("{field} must be non-empty"),
        });
    }
    Ok(trimmed.to_owned())
}

fn now_unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}
