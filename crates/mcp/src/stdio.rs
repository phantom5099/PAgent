//! 经 `sandbox::spawn_process` 沙箱化启动的 MCP Stdio JSON-RPC 2.0 客户端（RAII 守卫与合并状态锁）。

use std::{
    collections::{BTreeMap, HashMap},
    io::{BufRead, BufReader, ErrorKind, Read, Write},
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use sandbox::{ChildKiller, ExecutionPolicy, SpawnSpec, StdinMode, spawn_process};
use serde_json::{Value, json};
use tokio::sync::{mpsc, oneshot};
use tokio_util::sync::CancellationToken;

use crate::{
    error::McpError,
    jsonrpc::{
        build_notification, build_request, extract_call_tool_text, initialize_params,
        parse_tools_page, unwrap_rpc_result,
    },
    types::{McpRemoteTool, McpServerName},
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);
const CALL_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_TOOL_PAGES: usize = 16;

/// 合并关闭标记与待回复表于同一锁下，彻底消除 `closed` 检查与插入 `pending` 之间的 TOCTOU。
struct PendingState {
    closed: bool,
    waiters: HashMap<u64, oneshot::Sender<Result<Value, String>>>,
}

type SharedPending = Arc<Mutex<PendingState>>;

/// 单次 RPC 请求的 Cancel-Safe 清理守卫：Future 被 drop 时必从 `waiters` 移除条目。
struct PendingGuard<'a> {
    pending: &'a SharedPending,
    id: u64,
    armed: bool,
}

impl<'a> PendingGuard<'a> {
    const fn new(pending: &'a SharedPending, id: u64) -> Self {
        Self {
            pending,
            id,
            armed: true,
        }
    }

    const fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let mut guard = self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            guard.waiters.remove(&self.id);
        }
    }
}

/// 启动沙箱化 Stdio MCP 客户端的聚合输入参数。
pub(crate) struct StdioConnectSpec {
    pub(crate) server_name: McpServerName,
    pub(crate) command: String,
    pub(crate) args: Vec<String>,
    pub(crate) env: BTreeMap<String, String>,
    pub(crate) cwd: PathBuf,
    pub(crate) policy: ExecutionPolicy,
    pub(crate) session_id: String,
}

/// 进程树最终终止守卫：无论通过阻塞线程显式回收还是 Tokio 关停直接丢弃未执行闭包，最后一个所有者析构时必触发整树查杀。
struct StdioKillGuard(ChildKiller);

impl Drop for StdioKillGuard {
    fn drop(&mut self) {
        if let Err(kill_err) = self.0.kill_tree() {
            tracing::debug!(module = "mcp", error = %kill_err, "stdio teardown kill_tree error");
        }
    }
}

struct StdioLifecycle {
    write_tx: mpsc::UnboundedSender<String>,
    kill_guard: StdioKillGuard,
    writer: std::thread::JoinHandle<()>,
    reaper: std::thread::JoinHandle<()>,
}

impl StdioLifecycle {
    fn terminate_and_join(self) {
        let Self {
            write_tx,
            kill_guard,
            writer,
            reaper,
        } = self;
        drop(write_tx);
        drop(kill_guard);
        drop(writer.join());
        drop(reaper.join());
    }
}

/// 沙箱化 MCP Stdio 长连接客户端（单一生命周期槽原子托管写端、读写回收线程与进程树终止顺序）。
pub(crate) struct StdioMcpClient {
    server_name: McpServerName,
    next_id: AtomicU64,
    pending: SharedPending,
    lifecycle: Mutex<Option<StdioLifecycle>>,
}

impl Drop for StdioMcpClient {
    fn drop(&mut self) {
        let Some(lifecycle) = self.take_lifecycle_for_teardown("MCP stdio client dropped") else {
            return;
        };
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            drop(rt.spawn_blocking(move || lifecycle.terminate_and_join()));
        } else {
            lifecycle.terminate_and_join();
        }
    }
}

impl StdioMcpClient {
    /// 在沙箱中启动 MCP Stdio 子进程并完成 `initialize` 与 `tools/list` 握手。
    pub(crate) async fn connect(
        input: StdioConnectSpec,
        cancel: &CancellationToken,
    ) -> Result<(Arc<Self>, Vec<McpRemoteTool>), McpError> {
        if cancel.is_cancelled() {
            return Err(McpError::Cancelled);
        }
        let connect_cancel = cancel.child_token();
        let _drop_guard = connect_cancel.clone().drop_guard();
        let client = spawn_sandboxed_stdio_client(input, connect_cancel).await?;

        let _init_res = client
            .request(
                "initialize",
                &initialize_params(),
                HANDSHAKE_TIMEOUT,
                cancel,
            )
            .await?;
        client.notify("notifications/initialized", &json!({}))?;
        let tools = client.fetch_all_tools(cancel).await?;
        Ok((client, tools))
    }

    pub(crate) fn is_closed(&self) -> bool {
        let guard = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.closed
    }

    pub(crate) async fn call_tool(
        &self,
        tool_name: &str,
        arguments: Value,
        cancel: &CancellationToken,
    ) -> Result<String, McpError> {
        let params = json!({
            "name": tool_name,
            "arguments": arguments,
        });
        let result = self
            .request("tools/call", &params, CALL_TIMEOUT, cancel)
            .await?;
        extract_call_tool_text(self.server_name.as_str(), &result)
    }

    pub(crate) fn disconnect_blocking(&self) {
        if let Some(lifecycle) = self.take_lifecycle_for_teardown("MCP stdio server disconnected") {
            lifecycle.terminate_and_join();
        }
    }

    pub(crate) async fn disconnect(&self) {
        let Some(lifecycle) = self.take_lifecycle_for_teardown("MCP stdio server disconnected")
        else {
            return;
        };
        if let Err(err) = tokio::task::spawn_blocking(move || lifecycle.terminate_and_join()).await
        {
            tracing::debug!(module = "mcp", error = %err, "stdio disconnect join failed");
        }
    }

    fn take_lifecycle_for_teardown(&self, reason: &str) -> Option<StdioLifecycle> {
        close_pending_state(&self.pending, reason);
        self.lifecycle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }

    async fn fetch_all_tools(
        &self,
        cancel: &CancellationToken,
    ) -> Result<Vec<McpRemoteTool>, McpError> {
        let mut all = Vec::new();
        let mut cursor: Option<String> = None;
        for _ in 0..MAX_TOOL_PAGES {
            let params = match &cursor {
                Some(c) => json!({ "cursor": c }),
                None => json!({}),
            };
            let result = self
                .request("tools/list", &params, HANDSHAKE_TIMEOUT, cancel)
                .await?;
            let (page, next) = parse_tools_page(&self.server_name, &result)?;
            all.extend(page);
            match next {
                Some(next_cursor) => cursor = Some(next_cursor),
                None => break,
            }
        }
        all.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(all)
    }

    fn notify(&self, method: &str, params: &Value) -> Result<(), McpError> {
        let line = build_notification(method, params).to_string();
        self.send_line(line)
    }

    async fn request(
        &self,
        method: &str,
        params: &Value,
        timeout: Duration,
        cancel: &CancellationToken,
    ) -> Result<Value, McpError> {
        if cancel.is_cancelled() {
            return Err(McpError::Cancelled);
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut state = self
                .pending
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if state.closed {
                return Err(McpError::Transport {
                    server: self.server_name.as_str().to_owned(),
                    message: "MCP stdio connection is closed".to_owned(),
                    source: None,
                });
            }
            state.waiters.insert(id, tx);
        }
        let mut guard = PendingGuard::new(&self.pending, id);
        let line = build_request(id, method, params).to_string();
        self.send_line(line)?;

        let response = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(McpError::Cancelled),
            () = tokio::time::sleep(timeout) => {
                return Err(McpError::Timeout {
                    server: self.server_name.as_str().to_owned(),
                });
            }
            res = rx => res,
        };
        guard.disarm();

        let envelope = match response {
            Ok(Ok(val)) => val,
            Ok(Err(reason)) => {
                return Err(McpError::Transport {
                    server: self.server_name.as_str().to_owned(),
                    message: reason,
                    source: None,
                });
            }
            Err(_) => {
                return Err(McpError::Transport {
                    server: self.server_name.as_str().to_owned(),
                    message: "MCP stdio response channel closed".to_owned(),
                    source: None,
                });
            }
        };
        unwrap_rpc_result(self.server_name.as_str(), &envelope)
    }

    fn send_line(&self, line: String) -> Result<(), McpError> {
        let guard = self
            .lifecycle
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let Some(lc) = guard.as_ref() else {
            return Err(McpError::Transport {
                server: self.server_name.as_str().to_owned(),
                message: "MCP stdio writer is closed".to_owned(),
                source: None,
            });
        };
        lc.write_tx.send(line).map_err(|_| McpError::Transport {
            server: self.server_name.as_str().to_owned(),
            message: "MCP stdio writer thread exited".to_owned(),
            source: None,
        })
    }
}

fn map_stdio_spawn_error(server_name: &McpServerName, err: sandbox::SandboxError) -> McpError {
    if err.is_unavailable() {
        McpError::SandboxUnavailable {
            reason: err.to_string(),
        }
    } else {
        McpError::Transport {
            server: server_name.as_str().to_owned(),
            message: err.to_string(),
            source: Some(Box::new(err)),
        }
    }
}

/// 在同一阻塞工作线程内完成子进程派生、读写线程挂载与回收线程接管，确保 `ConfinedChild` 永不跨 `.await` 逃逸到异步调度线程。
async fn spawn_sandboxed_stdio_client(
    input: StdioConnectSpec,
    cancel: CancellationToken,
) -> Result<Arc<StdioMcpClient>, McpError> {
    let server_name = input.server_name.clone();
    tokio::task::spawn_blocking(move || start_stdio_client_blocking(input, &cancel))
        .await
        .map_err(|err| McpError::Transport {
            server: server_name.as_str().to_owned(),
            message: format!("spawn worker failed: {err}"),
            source: None,
        })?
}

fn start_stdio_client_blocking(
    input: StdioConnectSpec,
    cancel: &CancellationToken,
) -> Result<Arc<StdioMcpClient>, McpError> {
    if cancel.is_cancelled() {
        return Err(McpError::Cancelled);
    }
    let StdioConnectSpec {
        server_name,
        command,
        args,
        env,
        cwd,
        policy,
        session_id,
    } = input;
    let spec = SpawnSpec {
        program: command,
        args,
        cwd,
        env_overrides: env,
        stdin: StdinMode::Piped,
    };
    let mut child = spawn_process(&spec, &policy, &session_id)
        .map_err(|err| map_stdio_spawn_error(&server_name, err))?;
    if cancel.is_cancelled() {
        return Err(McpError::Cancelled);
    }

    let Some(stdin) = child.take_stdin() else {
        return Err(McpError::Transport {
            server: server_name.as_str().to_owned(),
            message: "sandboxed stdio child missing piped stdin".to_owned(),
            source: None,
        });
    };
    let Some(stdout) = child.take_stdout() else {
        return Err(McpError::Transport {
            server: server_name.as_str().to_owned(),
            message: "sandboxed stdio child missing piped stdout".to_owned(),
            source: None,
        });
    };
    let stderr = child.take_stderr();
    let (write_tx, write_rx) = mpsc::unbounded_channel::<String>();
    let pending: SharedPending = Arc::new(Mutex::new(PendingState {
        closed: false,
        waiters: HashMap::new(),
    }));
    let lifecycle = attach_stdio_threads(
        child,
        stdin,
        stdout,
        stderr,
        write_tx,
        write_rx,
        Arc::clone(&pending),
    )?;

    let client = Arc::new(StdioMcpClient {
        server_name,
        next_id: AtomicU64::new(1),
        pending,
        lifecycle: Mutex::new(Some(lifecycle)),
    });
    if cancel.is_cancelled() {
        if let Some(lifecycle) = client.take_lifecycle_for_teardown("MCP stdio spawn cancelled") {
            lifecycle.terminate_and_join();
        }
        return Err(McpError::Cancelled);
    }
    Ok(client)
}

fn attach_stdio_threads(
    child: sandbox::ConfinedChild,
    stdin: Box<dyn Write + Send>,
    stdout: Box<dyn Read + Send>,
    stderr: Option<Box<dyn Read + Send>>,
    write_tx: mpsc::UnboundedSender<String>,
    write_rx: mpsc::UnboundedReceiver<String>,
    pending: SharedPending,
) -> Result<StdioLifecycle, McpError> {
    let writer_handle = spawn_writer_thread(stdin, write_rx, Arc::clone(&pending))?;
    let stdout_handle = match spawn_stdout_reader_thread(stdout, Arc::clone(&pending)) {
        Ok(handle) => handle,
        Err(err) => {
            drop(write_tx);
            drop(child);
            drop(writer_handle.join());
            return Err(err);
        }
    };
    let stderr_handle = match spawn_stderr_drain_thread(stderr) {
        Ok(handle) => handle,
        Err(err) => {
            drop(write_tx);
            drop(child);
            drop(writer_handle.join());
            drop(stdout_handle.join());
            return Err(err);
        }
    };
    let kill_guard = StdioKillGuard(child.killer());
    let reaper_handle = match spawn_reaper_thread(child, stdout_handle, stderr_handle, pending) {
        Ok(handle) => handle,
        Err(err) => {
            drop(write_tx);
            drop(kill_guard);
            drop(writer_handle.join());
            return Err(err);
        }
    };
    Ok(StdioLifecycle {
        write_tx,
        kill_guard,
        writer: writer_handle,
        reaper: reaper_handle,
    })
}

fn spawn_writer_thread(
    mut stdin: Box<dyn Write + Send>,
    mut rx: mpsc::UnboundedReceiver<String>,
    pending: SharedPending,
) -> Result<std::thread::JoinHandle<()>, McpError> {
    std::thread::Builder::new()
        .name("pagent-mcp-stdin".to_owned())
        .spawn(move || {
            while let Some(line) = rx.blocking_recv() {
                if stdin.write_all(line.as_bytes()).is_err()
                    || stdin.write_all(b"\n").is_err()
                    || stdin.flush().is_err()
                {
                    close_pending_state(&pending, "MCP stdio stdin write failed");
                    break;
                }
            }
        })
        .map_err(|source| McpError::Io {
            context: "spawn mcp stdin thread",
            source,
        })
}

fn spawn_stdout_reader_thread(
    stdout: Box<dyn Read + Send>,
    pending: SharedPending,
) -> Result<std::thread::JoinHandle<()>, McpError> {
    std::thread::Builder::new()
        .name("pagent-mcp-stdout".to_owned())
        .spawn(move || {
            let mut reader = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                match reader.read_line(&mut line) {
                    Ok(0) => break,
                    Ok(_) => {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }
                        if let Ok(val) = serde_json::from_str::<Value>(trimmed)
                            && let Some(id) = val.get("id").and_then(Value::as_u64)
                        {
                            let sender = {
                                let mut state = pending
                                    .lock()
                                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                                state.waiters.remove(&id)
                            };
                            if let Some(tx) = sender {
                                drop(tx.send(Ok(val)));
                            }
                        }
                    }
                    Err(err) if err.kind() == ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
            close_pending_state(&pending, "MCP stdio stdout reached EOF");
        })
        .map_err(|source| McpError::Io {
            context: "spawn mcp stdout thread",
            source,
        })
}

fn spawn_stderr_drain_thread(
    stderr: Option<Box<dyn Read + Send>>,
) -> Result<Option<std::thread::JoinHandle<()>>, McpError> {
    let Some(mut pipe) = stderr else {
        return Ok(None);
    };
    std::thread::Builder::new()
        .name("pagent-mcp-stderr".to_owned())
        .spawn(move || {
            let mut buf = [0u8; 4096];
            loop {
                match pipe.read(&mut buf) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(err) if err.kind() == ErrorKind::Interrupted => {}
                    Err(_) => break,
                }
            }
        })
        .map(Some)
        .map_err(|source| McpError::Io {
            context: "spawn mcp stderr thread",
            source,
        })
}

fn spawn_reaper_thread(
    mut child: sandbox::ConfinedChild,
    stdout_handle: std::thread::JoinHandle<()>,
    stderr_handle: Option<std::thread::JoinHandle<()>>,
    pending: SharedPending,
) -> Result<std::thread::JoinHandle<()>, McpError> {
    std::thread::Builder::new()
        .name("pagent-mcp-reaper".to_owned())
        .spawn(move || {
            drop(stdout_handle.join());
            if let Some(err_handle) = stderr_handle {
                drop(err_handle.join());
            }
            if let Err(wait_err) = child.wait_exit_code() {
                tracing::debug!(module = "mcp", error = %wait_err, "mcp stdio reaper wait error");
            }
            close_pending_state(&pending, "MCP stdio server process exited");
        })
        .map_err(|source| McpError::Io {
            context: "spawn mcp reaper thread",
            source,
        })
}

fn close_pending_state(pending: &SharedPending, reason: &str) {
    let drained: Vec<oneshot::Sender<Result<Value, String>>> = {
        let mut state = pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.closed = true;
        state.waiters.drain().map(|(_, tx)| tx).collect()
    };
    for tx in drained {
        drop(tx.send(Err(reason.to_owned())));
    }
}
