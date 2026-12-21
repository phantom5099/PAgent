//! `pagent` 纯 HTTP/SSE 守护进程入口（启动即装配并监听本地回环，无多余 CLI 子命令）。

use std::{
    io::{self, Write},
    process::ExitCode,
};

use pagent::{AssembledRuntime, assemble_runtime, init_stderr_telemetry, load_app_config};
use pagent_app_server::bind_loopback;

fn main() -> ExitCode {
    let app_config = match load_app_config(None) {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("configuration error: {err}");
            return ExitCode::from(78);
        }
    };

    if let Err(err) = init_stderr_telemetry(app_config.log_filter()) {
        eprintln!("warning: {err}");
    }

    let assembled = match assemble_runtime(&app_config) {
        Ok(rt) => rt,
        Err(err) => {
            tracing::error!(module = "pagent", error = %err, "Failed to assemble PAgent runtime");
            return ExitCode::from(err.exit_code());
        }
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            tracing::error!(module = "pagent", error = %err, "Failed to build Tokio runtime");
            return ExitCode::FAILURE;
        }
    };

    runtime.block_on(run_server(assembled))
}

async fn run_server(assembled: AssembledRuntime) -> ExitCode {
    let running = match bind_loopback(assembled.clone()).await {
        Ok(srv) => srv,
        Err(err) => {
            tracing::error!(module = "pagent", error = %err, "Failed to bind loopback server");
            return ExitCode::FAILURE;
        }
    };

    // 在向 stdout 刷盘就绪握手行之前同步完成 OS 停机信号注册（注册失败立即报错退出，绝不静默退化为 pending 挂死）
    let shutdown_handle = match prepare_shutdown_signal() {
        Ok(sig) => sig,
        Err(err) => {
            tracing::error!(
                module = "pagent",
                error = %err,
                "Failed to register OS shutdown signal handlers"
            );
            return ExitCode::FAILURE;
        }
    };
    let ready_line = format!("PAGENT_SERVER_READY:{}", running.port());

    {
        let mut stdout = io::stdout().lock();
        if let Err(err) = writeln!(stdout, "{ready_line}").and_then(|()| stdout.flush()) {
            tracing::error!(
                module = "pagent",
                error = %err,
                "Failed to flush PAGENT_SERVER_READY line to stdout"
            );
            return ExitCode::FAILURE;
        }
    }

    let serve_res = running.serve_until(shutdown_handle.wait()).await;
    // 独立守护进程作为整机唯一拥有者，在 HTTP 服务排空释锁后统一关闭进程内会话与 MCP 子进程
    assembled.hub().shutdown_all().await;
    assembled.mcp().shutdown_all().await;
    if let Err(err) = serve_res {
        tracing::error!(module = "pagent", error = %err, "Server stopped unexpectedly");
        return ExitCode::FAILURE;
    }

    ExitCode::SUCCESS
}

#[cfg(unix)]
struct ShutdownSignal {
    sigterm: tokio::signal::unix::Signal,
    sigint: tokio::signal::unix::Signal,
}

#[cfg(windows)]
struct ShutdownSignal {
    ctrl_c: tokio::signal::windows::CtrlC,
    ctrl_break: tokio::signal::windows::CtrlBreak,
}

fn prepare_shutdown_signal() -> io::Result<ShutdownSignal> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        let sigterm = signal(SignalKind::terminate())?;
        let sigint = signal(SignalKind::interrupt())?;
        Ok(ShutdownSignal { sigterm, sigint })
    }

    #[cfg(windows)]
    {
        let ctrl_c = tokio::signal::windows::ctrl_c()?;
        let ctrl_break = tokio::signal::windows::ctrl_break()?;
        Ok(ShutdownSignal { ctrl_c, ctrl_break })
    }
}

impl ShutdownSignal {
    async fn wait(mut self) {
        #[cfg(unix)]
        tokio::select! {
            _ = self.sigterm.recv() => {}
            _ = self.sigint.recv() => {}
        }

        #[cfg(windows)]
        tokio::select! {
            _ = self.ctrl_c.recv() => {}
            _ = self.ctrl_break.recv() => {}
        }
    }
}
