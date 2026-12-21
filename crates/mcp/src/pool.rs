//! 按工作区和服务器名管理连接，合并同一配置下的并发握手，在配置变更时撤销旧连接。

#[cfg(test)]
mod tests;

use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use sandbox::ExecutionPolicy;
use serde_json::Value;
use tokio::sync::{OnceCell, Semaphore};
use tokio_util::sync::CancellationToken;
use tool::{Access, ToolContext};

use crate::{
    config::McpConfigStore,
    error::McpError,
    http::HttpMcpClient,
    stdio::{StdioConnectSpec, StdioMcpClient},
    types::{
        McpConnectionState, McpRemoteTool, McpScope, McpServerConfig, McpServerEntry,
        McpServerName, McpSource, McpTransport,
    },
};

enum LiveTransport {
    Stdio(Arc<StdioMcpClient>),
    Http(Arc<HttpMcpClient>),
}

pub(crate) struct LiveServer {
    transport: LiveTransport,
    tools: Vec<McpRemoteTool>,
    semaphore: Semaphore,
    slot_cancel: CancellationToken,
}

impl LiveServer {
    fn is_closed(&self) -> bool {
        match &self.transport {
            LiveTransport::Stdio(client) => client.is_closed(),
            LiveTransport::Http(_) => false,
        }
    }

    fn disconnect_blocking(&self) {
        match &self.transport {
            LiveTransport::Stdio(client) => client.disconnect_blocking(),
            LiveTransport::Http(_) => {}
        }
    }

    async fn disconnect(&self) {
        match &self.transport {
            LiveTransport::Stdio(client) => client.disconnect().await,
            LiveTransport::Http(_) => {}
        }
    }

    pub(crate) fn tools(&self) -> &[McpRemoteTool] {
        &self.tools
    }

    pub(crate) fn find_tool(&self, tool_name: &str) -> Option<&McpRemoteTool> {
        self.tools.iter().find(|t| t.name == tool_name)
    }

    pub(crate) async fn invoke_tool(
        self: Arc<Self>,
        server_name: &McpServerName,
        tool_name: &str,
        arguments: Value,
        cancel: &CancellationToken,
    ) -> Result<String, McpError> {
        let _permit = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(McpError::Cancelled),
            () = self.slot_cancel.cancelled() => return Err(McpError::Cancelled),
            permit = self.semaphore.acquire() => {
                permit.map_err(|_| McpError::Transport {
                    server: server_name.as_str().to_owned(),
                    message: "MCP concurrency semaphore closed".to_owned(),
                    source: None,
                })?
            }
        };

        match &self.transport {
            LiveTransport::Stdio(client) => client.call_tool(tool_name, arguments, cancel).await,
            LiveTransport::Http(client) => client.call_tool(tool_name, arguments, cancel).await,
        }
    }
}

/// Stdio 的进程隔离边界在启动时固定。会话 ID 参与平台的隔离身份。
#[derive(PartialEq, Eq)]
struct ProcessScope {
    policy: ExecutionPolicy,
    session_id: String,
}

/// 单飞连接槽：以 `Arc<McpServerConfig>` 共享绑定建槽时的配置与来源，支持槽位级取消防孤儿逃逸。
struct PoolSlot {
    config: Arc<McpServerConfig>,
    source: McpSource,
    process: Option<ProcessScope>,
    prior_disconnected: bool,
    cell: OnceCell<Arc<LiveServer>>,
    slot_cancel: CancellationToken,
}

impl PoolSlot {
    fn new(
        config: Arc<McpServerConfig>,
        source: McpSource,
        process: Option<ProcessScope>,
        prior_disconnected: bool,
        slot_cancel: CancellationToken,
    ) -> Arc<Self> {
        Arc::new(Self {
            config,
            source,
            process,
            prior_disconnected,
            cell: OnceCell::new(),
            slot_cancel,
        })
    }

    fn cancel_and_disconnect_blocking(&self) {
        self.slot_cancel.cancel();
        if let Some(live) = self.cell.get() {
            live.disconnect_blocking();
        }
    }

    async fn cancel_and_disconnect(&self) {
        self.slot_cancel.cancel();
        if let Some(live) = self.cell.get() {
            live.disconnect().await;
        }
    }
}

/// 连接建立意图（严格区分 `mcp_call` 隐式按需连接与 `manage_mcp` 显式连接/重连）。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ConnectIntent {
    /// `mcp_call` 隐式按需连接：首次未连接时懒启动；曾连接后退出或被显式 `disconnect` 后受 `autoReconnect` 门控。
    ImplicitCall,
    /// `manage_mcp connect` 显式连接：已有存活连接直接复用；未连接或已断连（含 `autoReconnect=false`）均建立新连接。
    ExplicitConnect,
    /// 显式重连建立新连接。HTTP 在本次联网获批后才替换原连接。
    ExplicitReconnect,
}

/// 一次连接尝试绑定已选定的传输和槽位，等待期间不重新解析到另一台服务器。
pub(crate) struct PendingConnection<'a> {
    manager: &'a McpManager,
    slot: Arc<PoolSlot>,
    intent: ConnectIntent,
}

impl PendingConnection<'_> {
    pub(crate) fn access(&self) -> Access {
        match self.slot.config.transport() {
            McpTransport::Stdio { .. } => Access::Plain,
            McpTransport::Http { .. } => Access::Network,
        }
    }

    pub(crate) async fn connect(self, ctx: &ToolContext<'_>) -> Result<Arc<LiveServer>, McpError> {
        let mut slot = self.slot;
        if self.intent == ConnectIntent::ExplicitReconnect
            && matches!(slot.config.transport(), McpTransport::Http { .. })
        {
            slot = self.manager.renew_http_slot(ctx.cwd(), &slot)?;
        }
        let init_cancel = slot.slot_cancel.child_token();
        let init = slot.cell.get_or_try_init(|| async {
            let live = connect_live_server(&slot.config, ctx, &init_cancel).await?;
            if init_cancel.is_cancelled() {
                live.disconnect().await;
                return Err(McpError::Cancelled);
            }
            Ok::<_, McpError>(live)
        });

        // 复用已连通的槽不会再执行初始化器，等待审批或排队期间也可能发生配置变更。
        tokio::select! {
            biased;
            () = ctx.cancel().cancelled() => Err(McpError::Cancelled),
            () = slot.slot_cancel.cancelled() => Err(McpError::Cancelled),
            result = init => result.map(Arc::clone),
        }
    }
}

/// 工作区连接池槽位状态：显式保留 `autoReconnect=false` 或显式 `disconnect` 的已断连标记。
enum PoolEntry {
    Slot(Arc<PoolSlot>),
    Disconnected {
        config: Arc<McpServerConfig>,
        source: McpSource,
    },
}

impl PoolEntry {
    fn config(&self) -> &McpServerConfig {
        match self {
            Self::Slot(slot) => &slot.config,
            Self::Disconnected { config, .. } => config,
        }
    }

    fn source(&self) -> McpSource {
        match self {
            Self::Slot(slot) => slot.source,
            Self::Disconnected { source, .. } => *source,
        }
    }

    fn live_open(&self) -> Option<&Arc<LiveServer>> {
        match self {
            Self::Slot(slot) => slot.cell.get().filter(|live| !live.is_closed()),
            Self::Disconnected { .. } => None,
        }
    }

    fn into_slot(self) -> Option<Arc<PoolSlot>> {
        match self {
            Self::Slot(slot) => Some(slot),
            Self::Disconnected { .. } => None,
        }
    }
}

enum SlotAcquireOutcome {
    Claimed {
        slot: Arc<PoolSlot>,
        dead: Option<Arc<PoolSlot>>,
    },
    DisconnectedNoReconnect {
        dead: Option<Arc<PoolSlot>>,
    },
}

type WorkspacePoolMap = BTreeMap<PathBuf, BTreeMap<McpServerName, PoolEntry>>;

/// 管理全局与项目配置。克隆共享连接池，同名项目配置优先于全局配置。
///
/// 写操作将配置提交和旧连接清理交给同一阻塞任务。
/// 任务开始后，丢弃等待中的 Future 不会撤销写入或中止清理。
#[derive(Clone)]
pub struct McpManager {
    commit_lock: Arc<Mutex<()>>,
    configs: McpConfigStore,
    pool: Arc<Mutex<WorkspacePoolMap>>,
}

impl McpManager {
    /// 绑定全局数据目录。构造时不读取文件、不启动本地进程，也不连接远端。
    #[must_use]
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            commit_lock: Arc::new(Mutex::new(())),
            configs: McpConfigStore::new(data_dir),
            pool: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// 同步读取生效配置并返回状态快照，不发起或撤销连接。
    /// 只有工作区查询才会关联连接池。全局查询中启用项总显示为 [`McpConnectionState::Idle`]。
    pub fn list_servers(&self, scope: &McpScope) -> Result<Vec<McpServerEntry>, McpError> {
        let workspace_key = match scope {
            McpScope::Global => None,
            McpScope::Workspace(cwd) => Some(cwd.as_path()),
        };
        let _commit_guard = self
            .commit_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let rows = self.configs.resolve_effective_servers(scope)?;
        let guard = self
            .pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);

        let mut entries = Vec::with_capacity(rows.len());
        for row in rows {
            let connection = if !row.config.enabled() {
                McpConnectionState::Disabled
            } else if let Some(live) = workspace_key
                .and_then(|cwd| guard.get(cwd))
                .and_then(|servers| servers.get(row.config.name()))
                .filter(|entry| entry.source() == row.source && entry.config() == &row.config)
                .and_then(PoolEntry::live_open)
            {
                McpConnectionState::Connected {
                    tool_count: live.tools.len(),
                }
            } else {
                McpConnectionState::Idle
            };
            entries.push(McpServerEntry {
                config: row.config,
                source: row.source,
                has_project_override: row.has_project_override,
                connection,
            });
        }
        Ok(entries)
    }

    /// 保存配置，同层重名返回 [`McpError::AlreadyExists`]。新增项目覆盖时移除该工作区旧的同名全局连接。
    pub async fn create_server(
        &self,
        scope: &McpScope,
        server: McpServerConfig,
    ) -> Result<(), McpError> {
        let scope_owned = scope.clone();
        let name = server.name().clone();
        self.commit_config_mutation("join mcp create worker", move |configs| {
            configs.create_server(&scope_owned, server)?;
            let evicted = if matches!(scope_owned, McpScope::Workspace(_)) {
                vec![(scope_owned, name)]
            } else {
                Vec::new()
            };
            Ok(evicted)
        })
        .await
    }

    /// 替换指定层的配置，改名时同时移除新旧名称对应的过期连接。同层新名称冲突返回 [`McpError::AlreadyExists`]。
    pub async fn update_server(
        &self,
        scope: &McpScope,
        target: &McpServerName,
        server: McpServerConfig,
    ) -> Result<(), McpError> {
        let scope_owned = scope.clone();
        let old_name = target.clone();
        let new_name = server.name().clone();
        self.commit_config_mutation("join mcp update worker", move |configs| {
            configs.update_server(&scope_owned, &old_name, server)?;
            let mut targets = vec![(scope_owned.clone(), old_name.clone())];
            if new_name != old_name {
                targets.push((scope_owned, new_name));
            }
            Ok(targets)
        })
        .await
    }

    /// 删除指定层的配置并移除相应连接。删除项目覆盖后，下一次查询会重新采用同名全局配置。
    pub async fn delete_server(
        &self,
        scope: &McpScope,
        target: &McpServerName,
    ) -> Result<(), McpError> {
        let scope_owned = scope.clone();
        let name = target.clone();
        self.commit_config_mutation("join mcp delete worker", move |configs| {
            configs.delete_server(&scope_owned, &name)?;
            Ok(vec![(scope_owned, name)])
        })
        .await
    }

    /// 设置启停状态。工作区仅继承全局项时，会将完整配置复制到项目文件并设置状态。
    /// 禁用或创建覆盖会移除原连接，启用本身不会发起握手。
    pub async fn set_server_enabled(
        &self,
        scope: &McpScope,
        target: &McpServerName,
        enabled: bool,
    ) -> Result<(), McpError> {
        let scope_owned = scope.clone();
        let name = target.clone();
        self.commit_config_mutation("join mcp toggle worker", move |configs| {
            let should_evict = configs.set_server_enabled(&scope_owned, &name, enabled)?;
            let targets = if should_evict {
                vec![(scope_owned, name)]
            } else {
                Vec::new()
            };
            Ok(targets)
        })
        .await
    }

    async fn commit_config_mutation<F>(
        &self,
        context: &'static str,
        mutate: F,
    ) -> Result<(), McpError>
    where
        F: FnOnce(&McpConfigStore) -> Result<Vec<(McpScope, McpServerName)>, McpError>
            + Send
            + 'static,
    {
        let commit_lock = Arc::clone(&self.commit_lock);
        let configs = self.configs.clone();
        let pool = Arc::clone(&self.pool);
        tokio::task::spawn_blocking(move || {
            let evicted = {
                let _commit_guard = commit_lock
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let targets = mutate(&configs)?;
                let mut doomed = Vec::new();
                for (scope, name) in &targets {
                    doomed.extend(take_matching_slots(&pool, scope, name));
                }
                doomed
            };
            reap_evicted_slots_blocking(evicted);
            Ok(())
        })
        .await
        .map_err(|err| McpError::Io {
            context,
            source: std::io::Error::other(err),
        })?
    }

    /// 同步生成工作区已启用服务器的摘要。没有启用项或配置读取失败时返回 `None`，失败时记录告警。
    #[must_use]
    pub fn format_prompt_summary(&self, cwd: &Path) -> Option<String> {
        let entries = match self.list_servers(&McpScope::Workspace(cwd.to_path_buf())) {
            Ok(list) => list,
            Err(err) => {
                tracing::warn!(module = "mcp", error = %err, "failed to load MCP summary for prompt");
                return None;
            }
        };
        let enabled: Vec<McpServerEntry> =
            entries.into_iter().filter(|e| e.config.enabled()).collect();
        if enabled.is_empty() {
            return None;
        }
        let mut lines = Vec::with_capacity(enabled.len() + 2);
        lines.push("## Configured MCP Servers".to_owned());
        lines.push(
            "Use `manage_mcp` to connect or inspect tools, `mcp_search` to filter large catalogs, and `mcp_call` to invoke a tool."
                .to_owned(),
        );
        for entry in enabled {
            let kind = match entry.config.transport() {
                McpTransport::Stdio { .. } => "stdio",
                McpTransport::Http { .. } => "http",
            };
            let state = match entry.connection {
                McpConnectionState::Disabled => "disabled".to_owned(),
                McpConnectionState::Idle => "idle (lazy connect)".to_owned(),
                McpConnectionState::Connected { tool_count } => {
                    format!("connected, {tool_count} tools")
                }
            };
            lines.push(format!("- `{}` ({kind}, {state})", entry.config.name()));
        }
        Some(lines.join("\n"))
    }

    /// 移出池中现有连接，通知握手取消并等待已连接的 Stdio 客户端清理。
    /// 此方法不永久关闭管理器，停机时调用方应先停止提交新调用。
    pub async fn shutdown_all(&self) {
        let slots: Vec<Arc<PoolSlot>> = {
            let mut guard = self
                .pool
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            std::mem::take(&mut *guard)
                .into_values()
                .flat_map(BTreeMap::into_values)
                .filter_map(PoolEntry::into_slot)
                .collect()
        };
        for slot in slots {
            slot.cancel_and_disconnect().await;
        }
    }

    pub(crate) async fn disconnect_server(&self, cwd: &Path, server_name: &McpServerName) -> bool {
        let evicted_slot = {
            let mut guard = self
                .pool
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let Some(ws_map) = guard.get_mut(cwd) else {
                return false;
            };
            let Some(entry) = ws_map.get_mut(server_name) else {
                return false;
            };
            match entry {
                PoolEntry::Slot(slot) => {
                    let next = PoolEntry::Disconnected {
                        config: Arc::clone(&slot.config),
                        source: slot.source,
                    };
                    let prev = std::mem::replace(entry, next);
                    prev.into_slot()
                }
                PoolEntry::Disconnected { .. } => None,
            }
        };
        if let Some(slot) = evicted_slot {
            let was_connected = slot.cell.get().is_some_and(|live| !live.is_closed());
            slot.cancel_and_disconnect().await;
            was_connected
        } else {
            false
        }
    }

    pub(crate) fn cached_tool_read_only_hint(
        &self,
        cwd: &Path,
        server_name: &McpServerName,
        tool_name: &str,
    ) -> Option<bool> {
        let guard = self
            .pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let live = guard.get(cwd)?.get(server_name)?.live_open()?;
        live.find_tool(tool_name).map(|t| t.read_only_hint)
    }

    /// 列出工作区内当前仍然存活连接的远端工具（纯只读查询，不驱逐已断连槽位）。
    pub(crate) fn list_connected_tools(&self, cwd: &Path) -> Vec<McpRemoteTool> {
        let guard = self
            .pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut out = Vec::new();
        if let Some(servers) = guard.get(cwd) {
            for entry in servers.values() {
                if let Some(live) = entry.live_open() {
                    out.extend(live.tools.iter().cloned());
                }
            }
        }
        out
    }

    pub(crate) async fn prepare_connection(
        &self,
        server_name: &McpServerName,
        ctx: &ToolContext<'_>,
        intent: ConnectIntent,
    ) -> Result<PendingConnection<'_>, McpError> {
        let slot = self
            .resolve_and_acquire_slot(server_name, ctx, intent)
            .await?;
        Ok(PendingConnection {
            manager: self,
            slot,
            intent,
        })
    }

    fn renew_http_slot(
        &self,
        cwd: &Path,
        previous: &Arc<PoolSlot>,
    ) -> Result<Arc<PoolSlot>, McpError> {
        let mut pool = self
            .pool
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(PoolEntry::Slot(current)) = pool
            .get_mut(cwd)
            .and_then(|servers| servers.get_mut(previous.config.name()))
        else {
            return Err(McpError::Cancelled);
        };
        if !Arc::ptr_eq(current, previous) {
            return Err(McpError::Cancelled);
        }
        let renewed = PoolSlot::new(
            Arc::clone(&previous.config),
            previous.source,
            None,
            previous.cell.initialized() || previous.prior_disconnected,
            CancellationToken::new(),
        );
        *current = Arc::clone(&renewed);
        previous.slot_cancel.cancel();
        Ok(renewed)
    }

    async fn resolve_and_acquire_slot(
        &self,
        server_name: &McpServerName,
        ctx: &ToolContext<'_>,
        intent: ConnectIntent,
    ) -> Result<Arc<PoolSlot>, McpError> {
        if ctx.cancel().is_cancelled() {
            return Err(McpError::Cancelled);
        }
        let commit_lock = Arc::clone(&self.commit_lock);
        let configs = self.configs.clone();
        let pool = Arc::clone(&self.pool);
        let caller = ProcessScope {
            policy: ctx.policy().clone(),
            session_id: ctx.session_id().to_owned(),
        };
        let name = server_name.clone();
        tokio::task::spawn_blocking(move || {
            let (result, dead) = {
                let _commit_guard = commit_lock
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let (cfg, source) =
                    configs.resolve_workspace_server(caller.policy.workspace_root(), &name)?;
                if !cfg.enabled() {
                    return Err(McpError::Disabled {
                        name: cfg.name().as_str().to_owned(),
                    });
                }
                match acquire_slot_in_pool(&pool, caller, &name, Arc::new(cfg), source, intent) {
                    SlotAcquireOutcome::Claimed { slot, dead } => {
                        if let Some(ref old) = dead {
                            old.slot_cancel.cancel();
                        }
                        (Ok(slot), dead)
                    }
                    SlotAcquireOutcome::DisconnectedNoReconnect { dead } => {
                        if let Some(ref old) = dead {
                            old.slot_cancel.cancel();
                        }
                        (
                            Err(McpError::Transport {
                                server: name.as_str().to_owned(),
                                message: "MCP server disconnected and autoReconnect is disabled"
                                    .to_owned(),
                                source: None,
                            }),
                            dead,
                        )
                    }
                }
            };
            if let Some(old) = dead {
                old.cancel_and_disconnect_blocking();
            }
            result
        })
        .await
        .map_err(|err| McpError::Io {
            context: "join mcp config lookup",
            source: std::io::Error::other(err),
        })?
    }
}

fn acquire_slot_in_pool(
    pool: &Mutex<WorkspacePoolMap>,
    caller: ProcessScope,
    server_name: &McpServerName,
    cfg: Arc<McpServerConfig>,
    source: McpSource,
    intent: ConnectIntent,
) -> SlotAcquireOutcome {
    let auto_reconnect = cfg.auto_reconnect();
    let mut guard = pool
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let ws_map = guard
        .entry(caller.policy.workspace_root().to_path_buf())
        .or_default();
    let process = match cfg.transport() {
        McpTransport::Stdio { .. } => Some(caller),
        McpTransport::Http { .. } => None,
    };
    let implicit_blocked = intent == ConnectIntent::ImplicitCall && !auto_reconnect;
    let mut prior_disconnected = false;
    if let Some(entry) = ws_map.get(server_name)
        && entry.source() == source
        && entry.config() == cfg.as_ref()
    {
        match entry {
            PoolEntry::Disconnected { .. } => prior_disconnected = true,
            PoolEntry::Slot(existing) => {
                // 显式恢复等待审批或握手时，隐式调用仍须遵守上次断连状态。
                let waiting = existing.prior_disconnected && !existing.cell.initialized();
                if waiting && implicit_blocked {
                    return SlotAcquireOutcome::DisconnectedNoReconnect { dead: None };
                }
                if existing.cell.get().is_some_and(|live| live.is_closed())
                    || (intent == ConnectIntent::ExplicitReconnect && process.is_some())
                {
                    prior_disconnected = existing.cell.initialized() || waiting;
                } else if existing.process == process {
                    return SlotAcquireOutcome::Claimed {
                        slot: Arc::clone(existing),
                        dead: None,
                    };
                } else {
                    // 身份变化只替换池中引用。旧进程的在途调用可完成，配置撤销仍覆盖所有待发调用。
                    let fresh =
                        PoolSlot::new(cfg, source, process, waiting, existing.slot_cancel.clone());
                    let retired =
                        ws_map.insert(server_name.clone(), PoolEntry::Slot(Arc::clone(&fresh)));
                    drop(guard);
                    drop(retired);
                    return SlotAcquireOutcome::Claimed {
                        slot: fresh,
                        dead: None,
                    };
                }
            }
        }
    }
    if prior_disconnected && implicit_blocked {
        let old = ws_map.insert(
            server_name.clone(),
            PoolEntry::Disconnected {
                config: cfg,
                source,
            },
        );
        return SlotAcquireOutcome::DisconnectedNoReconnect {
            dead: old.and_then(PoolEntry::into_slot),
        };
    }
    let fresh = PoolSlot::new(
        cfg,
        source,
        process,
        prior_disconnected,
        CancellationToken::new(),
    );
    let old = ws_map.insert(server_name.clone(), PoolEntry::Slot(Arc::clone(&fresh)));
    SlotAcquireOutcome::Claimed {
        slot: fresh,
        dead: old.and_then(PoolEntry::into_slot),
    }
}

fn take_matching_slots(
    pool: &Mutex<WorkspacePoolMap>,
    scope: &McpScope,
    server_name: &McpServerName,
) -> Vec<Arc<PoolSlot>> {
    let mut guard = pool
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let slots: Vec<Arc<PoolSlot>> = match scope {
        McpScope::Global => {
            let mut evicted = Vec::new();
            guard.retain(|_, ws_map| {
                let uses_global = ws_map
                    .get(server_name)
                    .is_some_and(|entry| entry.source() == McpSource::Global);
                if uses_global
                    && let Some(slot) = ws_map.remove(server_name).and_then(PoolEntry::into_slot)
                {
                    evicted.push(slot);
                }
                !ws_map.is_empty()
            });
            evicted
        }
        McpScope::Workspace(cwd) => remove_entry_from_map(&mut guard, cwd, server_name)
            .and_then(PoolEntry::into_slot)
            .into_iter()
            .collect(),
    };
    for slot in &slots {
        slot.slot_cancel.cancel();
    }
    slots
}

fn reap_evicted_slots_blocking(slots: Vec<Arc<PoolSlot>>) {
    for slot in slots {
        slot.cancel_and_disconnect_blocking();
    }
}

async fn connect_live_server(
    cfg: &McpServerConfig,
    ctx: &ToolContext<'_>,
    cancel: &CancellationToken,
) -> Result<Arc<LiveServer>, McpError> {
    let name = cfg.name().clone();
    let concurrency = cfg.concurrency();
    let (live_transport, tools) = match cfg.transport() {
        McpTransport::Stdio { command, args, env } => {
            let (client, tools) = StdioMcpClient::connect(
                StdioConnectSpec {
                    server_name: name,
                    command: command.clone(),
                    args: args.clone(),
                    env: env.clone(),
                    cwd: ctx.cwd().to_owned(),
                    policy: ctx.policy().clone(),
                    session_id: ctx.session_id().to_owned(),
                },
                cancel,
            )
            .await?;
            (LiveTransport::Stdio(client), tools)
        }
        McpTransport::Http { url, headers } => {
            let (client, tools) =
                HttpMcpClient::connect(name, url.clone(), headers.clone(), cancel).await?;
            (LiveTransport::Http(client), tools)
        }
    };
    Ok(Arc::new(LiveServer {
        transport: live_transport,
        tools,
        semaphore: Semaphore::new(concurrency.max(1)),
        slot_cancel: cancel.clone(),
    }))
}

fn remove_entry_from_map(
    map: &mut WorkspacePoolMap,
    cwd: &Path,
    server_name: &McpServerName,
) -> Option<PoolEntry> {
    let ws_map = map.get_mut(cwd)?;
    let removed = ws_map.remove(server_name);
    if ws_map.is_empty() {
        map.remove(cwd);
    }
    removed
}
