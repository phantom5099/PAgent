//! 将等待退出和请求终止分给不同句柄，使阻塞等待期间仍能响应取消。

use std::io::{Read, Write};
#[cfg(not(windows))]
use std::{
    process::{Child, Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use tempfile::TempDir;

#[cfg(not(windows))]
use crate::types::{SpawnSpec, StdinMode};
use crate::{error::ProcessSandboxError, types::Enforcement};

pub(crate) enum ChildBackend {
    #[cfg(not(windows))]
    Std {
        child: Child,
        reaped: Arc<AtomicBool>,
    },
    #[cfg(windows)]
    WindowsJob(crate::windows::WindowsChildHandle),
}

/// 可脱离 [`ConfinedChild`] 独立跨线程调用的整树终止句柄（不与 `wait_exit_code` 竞争互斥锁）。
#[derive(Clone)]
pub struct ChildKiller {
    #[cfg(not(windows))]
    pid: u32,
    #[cfg(not(windows))]
    reaped: Arc<AtomicBool>,
    #[cfg(windows)]
    windows: crate::windows::WindowsChildKiller,
}

impl ChildKiller {
    /// 请求终止 Unix 进程组或 Windows 作业，可与 [`ConfinedChild::wait_exit_code`] 并发。
    ///
    /// Unix 上观察到直接子进程已回收时直接返回成功。组信号发送失败且尚未回收时，
    /// 退回到只终止直接子进程。此方法不等待子进程退出。
    pub fn kill_tree(&self) -> Result<(), ProcessSandboxError> {
        #[cfg(not(windows))]
        {
            if self.reaped.load(Ordering::Acquire) {
                return Ok(());
            }
            let pgid_arg = format!("-{}", self.pid);
            let group_ok = Command::new("kill")
                .args(["-9", "--", &pgid_arg])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|s| s.success());
            if group_ok || self.reaped.load(Ordering::Acquire) {
                return Ok(());
            }
            let status = Command::new("kill")
                .args(["-9", &self.pid.to_string()])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .map_err(|source| ProcessSandboxError::Io {
                    context: "kill unix child process",
                    source,
                })?;
            if status.success() || self.reaped.load(Ordering::Acquire) {
                Ok(())
            } else {
                Err(ProcessSandboxError::Io {
                    context: "kill unix child process",
                    source: std::io::Error::other("kill command returned non-zero status"),
                })
            }
        }
        #[cfg(windows)]
        {
            self.windows.terminate_tree()
        }
    }
}

/// 持有子进程、尚未取走的管道和平台创建的私有临时目录。
///
/// Unix 上丢弃未回收的句柄会尝试终止进程组并阻塞等待直接子进程。
/// Windows 上 [`ChildKiller`] 的克隆也持有作业句柄，最后一个句柄关闭时才触发系统清理。
pub struct ConfinedChild {
    backend: ChildBackend,
    stdin: Option<Box<dyn Write + Send>>,
    stdout: Option<Box<dyn Read + Send>>,
    stderr: Option<Box<dyn Read + Send>>,
    enforcement: Enforcement,
    _temp_dir: Option<TempDir>,
}

impl ConfinedChild {
    #[cfg(not(windows))]
    pub(crate) fn from_std(
        mut child: Child,
        enforcement: Enforcement,
        temp_dir: Option<TempDir>,
    ) -> Self {
        let stdin = child
            .stdin
            .take()
            .map(|s| Box::new(s) as Box<dyn Write + Send>);
        let stdout = child
            .stdout
            .take()
            .map(|s| Box::new(s) as Box<dyn Read + Send>);
        let stderr = child
            .stderr
            .take()
            .map(|s| Box::new(s) as Box<dyn Read + Send>);
        Self {
            backend: ChildBackend::Std {
                child,
                reaped: Arc::new(AtomicBool::new(false)),
            },
            stdin,
            stdout,
            stderr,
            enforcement,
            _temp_dir: temp_dir,
        }
    }

    #[cfg(windows)]
    pub(crate) fn from_windows(
        handle: crate::windows::WindowsChildHandle,
        stdin: Option<std::fs::File>,
        stdout: std::fs::File,
        stderr: std::fs::File,
        enforcement: Enforcement,
        temp_dir: Option<TempDir>,
    ) -> Self {
        Self {
            backend: ChildBackend::WindowsJob(handle),
            stdin: stdin.map(|s| Box::new(s) as Box<dyn Write + Send>),
            stdout: Some(Box::new(stdout)),
            stderr: Some(Box::new(stderr)),
            enforcement,
            _temp_dir: temp_dir,
        }
    }

    /// 返回当前子进程实际生效的沙箱隔离强度。
    #[must_use]
    pub const fn enforcement(&self) -> Enforcement {
        self.enforcement
    }

    /// 取走同步写端。仅在管道模式下首次返回 `Some`，写完后关闭它才能让子进程读到 EOF。
    pub fn take_stdin(&mut self) -> Option<Box<dyn Write + Send>> {
        self.stdin.take()
    }

    /// 取走标准输出的同步读端，后续调用返回 `None`。
    pub fn take_stdout(&mut self) -> Option<Box<dyn Read + Send>> {
        self.stdout.take()
    }

    /// 取走标准错误的同步读端，后续调用返回 `None`。
    pub fn take_stderr(&mut self) -> Option<Box<dyn Read + Send>> {
        self.stderr.take()
    }

    /// 派生可跨线程无锁调用的整树终止句柄（供超时、取消与 RAII 守卫使用）。
    #[must_use]
    pub fn killer(&self) -> ChildKiller {
        match &self.backend {
            #[cfg(not(windows))]
            ChildBackend::Std { child, reaped } => ChildKiller {
                pid: child.id(),
                reaped: Arc::clone(reaped),
            },
            #[cfg(windows)]
            ChildBackend::WindowsJob(handle) => ChildKiller {
                windows: handle.killer(),
            },
        }
    }

    /// 按 [`ChildKiller::kill_tree`] 的平台规则请求终止，仍需等待直接子进程退出。
    pub fn kill_tree(&mut self) -> Result<(), ProcessSandboxError> {
        self.killer().kill_tree()
    }

    /// 阻塞等待直接子进程。Unix 信号退出时返回 `1`，Windows 保留退出码的 32 位模式。
    ///
    /// 本方法不负责排空输出管道或关闭输入写端。调用者应安排并发读取，避免进程因输出管道写满而无法退出。
    /// Unix 上成功回收后，已有的 [`ChildKiller`] 将停止向该进程组发送信号。
    pub fn wait_exit_code(&mut self) -> Result<i32, ProcessSandboxError> {
        match &mut self.backend {
            #[cfg(not(windows))]
            ChildBackend::Std { child, reaped } => {
                let status = child.wait().map_err(|source| ProcessSandboxError::Io {
                    context: "wait child process",
                    source,
                })?;
                reaped.store(true, Ordering::Release);
                Ok(status.code().unwrap_or(1))
            }
            #[cfg(windows)]
            ChildBackend::WindowsJob(handle) => handle.wait_exit_code(),
        }
    }
}

impl Drop for ConfinedChild {
    fn drop(&mut self) {
        drop(self.stdin.take());
        drop(self.stdout.take());
        drop(self.stderr.take());

        #[cfg(not(windows))]
        {
            let killer = self.killer();
            let ChildBackend::Std { child, reaped } = &mut self.backend;
            if !reaped.load(Ordering::Acquire) {
                drop(killer.kill_tree());
                if child.wait().is_ok() {
                    reaped.store(true, Ordering::Release);
                }
            }
        }
    }
}

#[cfg(not(windows))]
pub(crate) fn spawn_std_unconfined(spec: &SpawnSpec) -> Result<ConfinedChild, ProcessSandboxError> {
    spawn_unix_command(
        &spec.program,
        &spec.args,
        spec,
        &[],
        Enforcement::Full,
        None,
    )
}

#[cfg(all(not(windows), any(target_os = "linux", target_os = "macos")))]
pub(crate) fn spawn_wrapped_command(
    program: &str,
    args: &[String],
    spec: &SpawnSpec,
    extra_env: &[(&str, &str)],
    enforcement: Enforcement,
    temp_dir: Option<TempDir>,
) -> Result<ConfinedChild, ProcessSandboxError> {
    spawn_unix_command(program, args, spec, extra_env, enforcement, temp_dir)
}

#[cfg(not(windows))]
fn spawn_unix_command(
    program: &str,
    args: &[String],
    spec: &SpawnSpec,
    extra_env: &[(&str, &str)],
    enforcement: Enforcement,
    temp_dir: Option<TempDir>,
) -> Result<ConfinedChild, ProcessSandboxError> {
    use std::os::unix::process::CommandExt;

    let stdin_stdio = match spec.stdin {
        StdinMode::Null => Stdio::null(),
        StdinMode::Piped => Stdio::piped(),
    };
    let mut cmd = Command::new(program);
    cmd.args(args)
        .current_dir(&spec.cwd)
        .stdin(stdin_stdio)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    for (k, v) in &spec.env_overrides {
        cmd.env(k, v);
    }
    for &(k, v) in extra_env {
        cmd.env(k, v);
    }
    let child = cmd.spawn().map_err(|source| ProcessSandboxError::Io {
        context: "spawn unix child",
        source,
    })?;
    Ok(ConfinedChild::from_std(child, enforcement, temp_dir))
}
