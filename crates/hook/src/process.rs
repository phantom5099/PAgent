//! 沙箱命令执行与三个管道的并发收发。管道可能由后代继承，排空前保留整树终止能力。

use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    path::Path,
    sync::Arc,
    thread,
    time::Duration,
};

use sandbox::{ChildKiller, ConfinedChild, SpawnSpec, StdinMode, spawn_process};
use thiserror::Error;
use tokio::sync::oneshot;

use crate::{HookContext, config::Rule};

const MAX_OUTPUT_BYTES: u64 = 8 * 1024;
const REAP_GRACE: Duration = Duration::from_millis(1_500);

struct KillOnDrop(Option<ChildKiller>);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        if let Some(killer) = self.0.take()
            && killer.kill_tree().is_err()
        {
            tracing::warn!("failed to terminate hook process tree");
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum Failure {
    #[error("hook cancelled")]
    Cancelled,
    #[error("hook timed out")]
    Timeout,
    #[error("hook exited with status {0}")]
    Exit(i32),
    #[error("hook process failed")]
    Process,
    #[error("invalid hook input")]
    Input,
    #[error("invalid hook output")]
    Output,
}

pub(crate) async fn execute(
    rule: &Rule,
    ctx: &HookContext<'_>,
    input: Arc<[u8]>,
) -> Result<Vec<u8>, Failure> {
    // 守卫的所有权随发送从工作线程移入当前 future。接收端消失时由持有者直接执行回收。
    let (killer_tx, mut killer_rx) = oneshot::channel::<KillOnDrop>();
    let (done_tx, mut done_rx) = oneshot::channel();
    let policy = ctx.policy.clone();
    let spec = spawn_spec(ctx.policy.workspace_root(), &rule.command);
    let session_id = ctx.session_id.to_owned();
    let worker_cancel = ctx.cancel.clone();
    thread::Builder::new()
        .name("pagent-hook".to_owned())
        .spawn(move || {
            if killer_tx.is_closed() || worker_cancel.is_cancelled() {
                return;
            }
            let result = spawn_process(&spec, &policy, &session_id)
                .map_err(|_| Failure::Process)
                .and_then(|mut child| {
                    if killer_tx.send(KillOnDrop(Some(child.killer()))).is_err() {
                        return Err(Failure::Cancelled);
                    }
                    exchange(&mut child, &input)
                });
            drop(done_tx.send(result));
        })
        .map_err(|_| Failure::Process)?;

    let failure = tokio::select! {
        biased;
        () = ctx.cancel.cancelled() => Failure::Cancelled,
        () = tokio::time::sleep(rule.timeout) => Failure::Timeout,
        result = &mut done_rx => {
            if let Ok(mut guard) = killer_rx.try_recv() {
                guard.0 = None;
            }
            return result.map_err(|_| Failure::Process)?;
        }
    };
    // 常规取消或超时走阻塞池，避免在异步线程等待 Unix kill 命令。
    killer_rx.close();
    tokio::task::spawn_blocking(move || drop(killer_rx));
    drop(tokio::time::timeout(REAP_GRACE, done_rx).await);
    Err(failure)
}

fn spawn_spec(cwd: &Path, command: &str) -> SpawnSpec {
    #[cfg(windows)]
    let (program, flag) = ("cmd.exe", "/C");
    #[cfg(not(windows))]
    let (program, flag) = ("/bin/sh", "-c");

    SpawnSpec {
        program: program.to_owned(),
        args: vec![flag.to_owned(), command.to_owned()],
        cwd: cwd.to_owned(),
        env_overrides: BTreeMap::new(),
        stdin: StdinMode::Piped,
    }
}

fn exchange(child: &mut ConfinedChild, input: &[u8]) -> Result<Vec<u8>, Failure> {
    let mut stdin = child.take_stdin().ok_or(Failure::Process)?;
    let mut stdout = child.take_stdout().ok_or(Failure::Process)?;
    let mut stderr = child.take_stderr().ok_or(Failure::Process)?;
    let out = thread::Builder::new()
        .spawn(move || read_output(&mut stdout))
        .map_err(|_| Failure::Process)?;
    let err = thread::Builder::new()
        .spawn(move || io::copy(&mut stderr, &mut io::sink()))
        .map_err(|_| Failure::Process)?;
    let written = stdin.write_all(input);
    drop(stdin);
    let output = out.join().map_err(|_| Failure::Process)?;
    err.join()
        .map_err(|_| Failure::Process)?
        .map_err(|_| Failure::Process)?;
    let code = child.wait_exit_code().map_err(|_| Failure::Process)?;
    if code != 0 {
        return Err(Failure::Exit(code));
    }
    // 无需载荷的纯观察命令可以提前关闭输入端。
    if written.is_err_and(|e| e.kind() != io::ErrorKind::BrokenPipe) {
        return Err(Failure::Process);
    }
    output
}

fn read_output(reader: &mut dyn Read) -> Result<Vec<u8>, Failure> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_OUTPUT_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| Failure::Process)?;
    if bytes.len() as u64 > MAX_OUTPUT_BYTES {
        io::copy(reader, &mut io::sink()).map_err(|_| Failure::Process)?;
        return Err(Failure::Output);
    }
    Ok(bytes)
}
