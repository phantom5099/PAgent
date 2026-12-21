//! 在 `127.0.0.1` 上由系统分配监听端口，持有数据目录租约直至服务排空。

use std::{
    fmt,
    future::Future,
    io,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    pin::pin,
};

use pagent::AssembledRuntime;
use thiserror::Error;
use tokio::{net::TcpListener, task};
use tokio_util::{sync::CancellationToken, task::TaskTracker};

use crate::{
    lease::{DaemonLock, LeaseGuard, LockError, SERVER_INFO_FILE, SERVER_LOCK_FILE},
    routes::build_router,
};

#[cfg(test)]
static ENTERED_DRAIN_WAIT: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
pub(crate) fn arm_entered_drain_wait_notice(tx: tokio::sync::oneshot::Sender<()>) {
    *ENTERED_DRAIN_WAIT.lock().unwrap() = Some(tx);
}

/// 本地回环服务绑定或运行期错误（`Display` 保留底层 OS 错误链）。
#[derive(Debug, Error)]
pub enum ServerError {
    /// 同一数据目录下已有另一个活跃 `pagent` 守护进程持有 `server.lock`。
    #[error("another PAgent server instance is already running for '{}'", lock_path.display())]
    DataDirLocked {
        /// 冲突的锁文件路径。
        lock_path: PathBuf,
    },
    /// 创建数据目录、获取 `server.lock` 或租约持久化阻塞任务异常失败。
    #[error("failed to acquire server lock '{}': {source}", lock_path.display())]
    LockFailed {
        /// 目标锁文件路径。
        lock_path: PathBuf,
        /// 底层文件系统或阻塞任务错误。
        #[source]
        source: io::Error,
    },
    /// 绑定回环 TCP 监听器失败。
    #[error("failed to bind loopback TCP listener: {0}")]
    BindFailed(#[source] io::Error),
    /// 读取已绑定套接字本地地址失败。
    #[error("failed to read bound listener local address: {0}")]
    LocalAddrFailed(#[source] io::Error),
    /// 原子落盘 `server.json` 服务发现租约失败。
    #[error("failed to persist server lease '{}': {source}", lease_path.display())]
    LeasePersistFailed {
        /// 目标租约文件路径。
        lease_path: PathBuf,
        /// 底层文件系统错误。
        #[source]
        source: io::Error,
    },
    /// `axum::serve` 异常退出。
    #[error("HTTP server terminated with I/O error: {0}")]
    ServeFailed(#[source] io::Error),
}

impl From<LockError> for ServerError {
    fn from(err: LockError) -> Self {
        match err {
            LockError::AlreadyLocked { lock_path } => Self::DataDirLocked { lock_path },
            LockError::Io { lock_path, source } => Self::LockFailed { lock_path, source },
        }
    }
}

/// 已取得数据目录锁、绑定监听器并发布 `server.json` 的服务。
///
/// 进入 [`Self::serve_until`] 前可读取端口。若直接丢弃此句柄，将关闭监听器并释放租约。
pub struct RunningServer {
    runtime: AssembledRuntime,
    listener: TcpListener,
    local_addr: SocketAddr,
    lease_guard: LeaseGuard,
}

impl fmt::Debug for RunningServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunningServer")
            .field("local_addr", &self.local_addr)
            .field("lease_guard", &self.lease_guard)
            .finish_non_exhaustive()
    }
}

impl RunningServer {
    /// 返回实际监听的回环 TCP 端口（在进入服务循环前即可用于 `PAGENT_SERVER_READY:<port>` 握手）。
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.local_addr.port()
    }

    /// 启动 HTTP 服务和定时巡检。`shutdown` 完成后，结束事件流并等待巡检和已受理的请求退出。
    ///
    /// 正常返回时目录锁已释放。已启动的后台回合可以继续运行，
    /// 调用方仍可通过保留的 [`AssembledRuntime`] 管理会话和 MCP 连接。
    ///
    /// 在服务启动后取消等待也会触发停机，但释放目录锁可能晚于取消时刻。
    /// 若需要在同一目录重新绑定，应发送停机信号并等待本方法返回。
    pub async fn serve_until<F>(self, shutdown: F) -> Result<(), ServerError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let stop_signal = CancellationToken::new();
        let _stop_on_caller_drop = stop_signal.clone().drop_guard();
        let mut lifecycle_task = task::spawn(run_server_lifecycle(self, stop_signal.clone()));

        let mut shutdown = pin!(shutdown);
        tokio::select! {
            biased;
            res = &mut lifecycle_task => join_lifecycle_result(res),
            () = &mut shutdown => {
                stop_signal.cancel();
                join_lifecycle_result(lifecycle_task.await)
            }
        }
    }
}

async fn run_server_lifecycle(
    running: RunningServer,
    stop_signal: CancellationToken,
) -> Result<(), ServerError> {
    let RunningServer {
        runtime: deps,
        listener,
        local_addr: _,
        lease_guard,
    } = running;

    let shutdown_token = CancellationToken::new();
    let _cancel_guard = shutdown_token.clone().drop_guard();
    let cron_loop = deps
        .scheduler()
        .spawn_background_loop(shutdown_token.clone());
    let sse_shutdown = shutdown_token.clone();
    let signal_shutdown = shutdown_token.clone();
    let tracker = TaskTracker::new();

    let graceful_shutdown = async move {
        stop_signal.cancelled().await;
        signal_shutdown.cancel();
    };

    let app = build_router(deps, sse_shutdown, tracker.clone());
    let result = axum::serve(listener, app)
        .with_graceful_shutdown(graceful_shutdown)
        .await
        .map_err(ServerError::ServeFailed);

    // 客户端断开后仍可能有写入在进行，提前放锁会让新实例与旧请求同时修改数据。
    shutdown_token.cancel();
    tracker.close();
    drop(cron_loop.await);
    #[cfg(test)]
    if let Some(tx) = ENTERED_DRAIN_WAIT.lock().unwrap().take() {
        let _sent = tx.send(());
    }
    tracker.wait().await;

    if let Err(err) = task::spawn_blocking(move || drop(lease_guard)).await {
        tracing::warn!(
            module = "server",
            error = %err,
            "blocking task failed while releasing server lease guard"
        );
    }
    result
}

fn join_lifecycle_result(
    res: Result<Result<(), ServerError>, task::JoinError>,
) -> Result<(), ServerError> {
    match res {
        Ok(inner) => inner,
        Err(err) => Err(ServerError::ServeFailed(io::Error::other(err))),
    }
}

/// 锁定 `runtime.data_dir()`，在 `127.0.0.1` 上绑定系统分配的端口，将实际地址写入 `server.json`。
///
/// 同一目录已被占用时返回 [`ServerError::DataDirLocked`]。成功后需调用
/// [`RunningServer::serve_until`] 才开始处理请求。取消绑定时，已开始的租约写入可能仍在持锁。
///
/// # 示例
///
/// 用临时目录运行服务并触发停机。实际应用可将关闭信号发送端交给窗口或进程的退出处理函数。
///
/// ```
/// use pagent::{assemble_runtime, load_app_config};
/// use pagent_app_server::bind_loopback;
/// use tokio::sync::oneshot;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let data = tempfile::tempdir()?;
/// let runtime = assemble_runtime(&load_app_config(Some(data.path()))?)?;
/// let running = bind_loopback(runtime).await?;
/// let port = running.port();
/// let endpoint = format!("http://127.0.0.1:{port}/api/health");
/// # drop(endpoint);
/// let (stop, stopped) = oneshot::channel::<()>();
/// let task = tokio::spawn(running.serve_until(async move {
///     drop(stopped.await);
/// }));
/// stop.send(()).map_err(|()| "服务已退出")?;
/// task.await??;
/// # Ok(())
/// # }
/// ```
pub async fn bind_loopback(runtime: AssembledRuntime) -> Result<RunningServer, ServerError> {
    let data_dir = runtime.data_dir().root().to_path_buf();
    let lock_dir = data_dir.clone();
    let daemon_lock = task::spawn_blocking(move || DaemonLock::acquire(&lock_dir))
        .await
        .map_err(|err| ServerError::LockFailed {
            lock_path: data_dir.join(SERVER_LOCK_FILE),
            source: io::Error::other(err),
        })??;

    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
        .await
        .map_err(ServerError::BindFailed)?;
    let local_addr = listener
        .local_addr()
        .map_err(ServerError::LocalAddrFailed)?;

    // 租约写入交给阻塞线程，取消等待后它仍需持锁完成写入和清理。
    let lease_dir = data_dir.clone();
    let lease_guard =
        task::spawn_blocking(move || LeaseGuard::persist(daemon_lock, &lease_dir, local_addr))
            .await
            .map_err(|err| ServerError::LeasePersistFailed {
                lease_path: data_dir.join(SERVER_INFO_FILE),
                source: io::Error::other(err),
            })?
            .map_err(|source| ServerError::LeasePersistFailed {
                lease_path: data_dir.join(SERVER_INFO_FILE),
                source,
            })?;

    Ok(RunningServer {
        runtime,
        listener,
        local_addr,
        lease_guard,
    })
}
