//! 准备进程权限请求，执行前台命令或向任务管理器提交后台命令，并格式化退出结果。

use std::{
    collections::BTreeMap,
    fmt::Write as _,
    io::{ErrorKind, Read},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use sandbox::{
    ChildKiller, DenialAttribution, ExecutionPolicy, SandboxMode, SpawnSpec, StdinMode,
    attribute_exit, spawn_process,
};
use serde::Deserialize;
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tool::{Access, PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolSpec};

use crate::{
    buffer::{OutputBuffer, OutputStream},
    jobs::{JobSnapshot, JobStatus, ShellJobManager},
};

const DEFAULT_TIMEOUT_MS: u64 = 60_000;
const MAX_TIMEOUT_MS: u64 = 600_000;
const KILL_REAP_GRACE_MS: u64 = 1_500;

const EXECUTE_COMMAND_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["command"],
  "properties": {
    "command": { "type": "string" },
    "cwd": { "type": "string" },
    "timeoutMs": { "type": "integer", "minimum": 1, "maximum": 600000 },
    "background": { "type": "boolean" },
    "sandboxPermissions": { "type": "string", "enum": ["workspace_write", "full_access"] }
  }
}"#;

const READ_JOB_OUTPUT_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["jobId"],
  "properties": {
    "jobId": { "type": "string" },
    "waitMs": { "type": "integer", "minimum": 0, "maximum": 60000 }
  }
}"#;

const STOP_JOB_SCHEMA: &str = r#"{
  "type": "object",
  "required": ["jobId"],
  "properties": {
    "jobId": { "type": "string" }
  }
}"#;

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum RequestedSandboxPermission {
    WorkspaceWrite,
    FullAccess,
}

impl RequestedSandboxPermission {
    const fn to_sandbox_mode(&self) -> SandboxMode {
        match self {
            Self::WorkspaceWrite => SandboxMode::WorkspaceWrite,
            Self::FullAccess => SandboxMode::FullAccess,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecuteCommandArgs {
    command: String,
    #[serde(default)]
    cwd: Option<String>,
    #[serde(default)]
    timeout_ms: Option<u64>,
    #[serde(default)]
    background: bool,
    #[serde(default)]
    sandbox_permissions: Option<RequestedSandboxPermission>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ReadJobOutputArgs {
    job_id: String,
    #[serde(default)]
    wait_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StopJobArgs {
    job_id: String,
}

/// 在本次获准的策略下运行命令。权限不足时交由调用者决定是否重新申请。
pub(crate) struct ExecuteCommandTool {
    jobs: Arc<ShellJobManager>,
}

impl ExecuteCommandTool {
    #[must_use]
    pub(crate) const fn new(jobs: Arc<ShellJobManager>) -> Self {
        Self { jobs }
    }
}

impl Tool for ExecuteCommandTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "execute_command",
            description: "Run a shell command under the current sandbox. Request workspace_write for workspace writes or full_access to run without filesystem or network isolation.",
            parameters_schema_json: EXECUTE_COMMAND_SCHEMA,
            parallel_safe: false,
            modifies_files: true,
            accesses_network: true,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        Box::pin(async move {
            let args: ExecuteCommandArgs = serde_json::from_str(arguments_json).map_err(|err| {
                ToolOutcome::err(format!("invalid execute_command arguments: {err}"))
            })?;
            if args.command.trim().is_empty() {
                return Err(ToolOutcome::err(
                    "execute_command command must be non-empty",
                ));
            }

            let cwd = resolve_cwd(ctx.cwd(), args.cwd.as_deref());
            let spec = build_shell_spec(args.command, cwd);
            let access = Access::Process {
                requested: args
                    .sandbox_permissions
                    .as_ref()
                    .map(RequestedSandboxPermission::to_sandbox_mode),
            };
            Ok(PreparedCall::new(access, move |ctx| async move {
                let session_id = ctx.session_id();
                let cancel = ctx.cancel();
                let effective = ctx.into_policy();
                // 后台模式先原子预留槽位再启动子进程，避免超限命令先执行再事后查杀
                let reservation = if args.background {
                    match self.jobs.reserve_slot(session_id) {
                        Ok(slot) => Some(slot),
                        Err(msg) => return ToolOutcome::err(msg),
                    }
                } else {
                    None
                };

                if cancel.is_cancelled() {
                    return ToolOutcome::err("shell command cancelled");
                }

                let spill_dir = self.jobs.session_spill_dir(session_id);

                if let Some(slot) = reservation {
                    return match slot
                        .spawn_and_commit(spec, effective, &spill_dir, cancel)
                        .await
                    {
                        Ok(job_id) => ToolOutcome::ok(format!("started background job {job_id}")),
                        Err(msg) => ToolOutcome::err(msg),
                    };
                }

                let timeout_ms = args
                    .timeout_ms
                    .unwrap_or(DEFAULT_TIMEOUT_MS)
                    .clamp(1, MAX_TIMEOUT_MS);
                run_foreground_command(&self.jobs, spec, effective, session_id, cancel, timeout_ms)
                    .await
            }))
        })
    }

    fn on_session_closed(&self, session_id: &str) {
        self.jobs.close_session(session_id);
    }
}

/// 读取后台任务输出与运行状态（使用 `watch` 防丢唤醒，支持受回合取消打断的短暂等待）。
pub(crate) struct ReadJobOutputTool {
    jobs: Arc<ShellJobManager>,
}

impl ReadJobOutputTool {
    #[must_use]
    pub(crate) const fn new(jobs: Arc<ShellJobManager>) -> Self {
        Self { jobs }
    }
}

impl Tool for ReadJobOutputTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "read_job_output",
            description: "Inspect status and recent output of a background shell job.",
            parameters_schema_json: READ_JOB_OUTPUT_SCHEMA,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            let args: ReadJobOutputArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => {
                    return ToolOutcome::err(format!("invalid read_job_output arguments: {err}"));
                }
            };
            let wait_ms = args.wait_ms.unwrap_or(0).min(60_000);
            match self
                .jobs
                .read_job_output(ctx.session_id(), &args.job_id, wait_ms, ctx.cancel())
                .await
            {
                Ok(snap) => format_job_snapshot(&args.job_id, &snap),
                Err(msg) => ToolOutcome::err(msg),
            }
        })
    }
}

/// 立即终止后台任务及其整棵子进程树（进程查杀卸载至阻塞线程池）。
pub(crate) struct StopJobTool {
    jobs: Arc<ShellJobManager>,
}

impl StopJobTool {
    #[must_use]
    pub(crate) const fn new(jobs: Arc<ShellJobManager>) -> Self {
        Self { jobs }
    }
}

impl Tool for StopJobTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "stop_job",
            description: "Terminate a running background shell job and its process tree.",
            parameters_schema_json: STOP_JOB_SCHEMA,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move {
            let args: StopJobArgs = match serde_json::from_str(arguments_json) {
                Ok(v) => v,
                Err(err) => return ToolOutcome::err(format!("invalid stop_job arguments: {err}")),
            };
            match self.jobs.stop_job(ctx.session_id(), &args.job_id).await {
                Ok(()) => ToolOutcome::ok(format!("stopped job {}", args.job_id)),
                Err(msg) => ToolOutcome::err(msg),
            }
        })
    }
}

struct ForegroundWorkerInput {
    spec: SpawnSpec,
    effective: ExecutionPolicy,
    session_id: String,
    wait_buf: Arc<Mutex<OutputBuffer>>,
    worker_cancel: CancellationToken,
    child_done_token: CancellationToken,
    killer_tx: oneshot::Sender<ChildKiller>,
    done_tx: oneshot::Sender<Result<(i32, sandbox::Enforcement), sandbox::SandboxError>>,
}

/// 用独立线程等待前台进程，避免占用终止进程所需的阻塞线程池名额。
fn spawn_foreground_worker(req: ForegroundWorkerInput) -> std::io::Result<oneshot::Receiver<()>> {
    let (exited_tx, exited_rx) = oneshot::channel();
    std::thread::Builder::new()
        .name("pagent-shell-fg".to_owned())
        .spawn(move || {
            run_foreground_worker_body(req);
            exited_tx.send(()).ok();
        })?;
    Ok(exited_rx)
}

fn run_foreground_worker_body(req: ForegroundWorkerInput) {
    if req.worker_cancel.is_cancelled() {
        return;
    }
    let mut child = match spawn_process(&req.spec, &req.effective, &req.session_id) {
        Ok(c) => c,
        Err(err) => {
            drop(req.done_tx.send(Err(err)));
            return;
        }
    };
    if req.worker_cancel.is_cancelled() {
        drop(child.kill_tree());
        drop(child.wait_exit_code());
        return;
    }
    let enforcement = child.enforcement();
    drop(req.killer_tx.send(child.killer()));
    if req.worker_cancel.is_cancelled() {
        drop(child.kill_tree());
    }
    let stdout = child.take_stdout();
    let stderr = child.take_stderr();
    let out_b = Arc::clone(&req.wait_buf);
    let err_b = Arc::clone(&req.wait_buf);
    let t_out = std::thread::Builder::new()
        .name("pagent-shell-fg-out".to_owned())
        .spawn(move || pump_foreground_pipe(stdout, OutputStream::Stdout, &out_b))
        .ok();
    let t_err = std::thread::Builder::new()
        .name("pagent-shell-fg-err".to_owned())
        .spawn(move || pump_foreground_pipe(stderr, OutputStream::Stderr, &err_b))
        .ok();
    if let Some(h) = t_out {
        drop(h.join());
    }
    if let Some(h) = t_err {
        drop(h.join());
    }
    let res = child
        .wait_exit_code()
        .map(|code| (code, enforcement))
        .map_err(sandbox::SandboxError::from);
    req.child_done_token.cancel();
    req.wait_buf
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .finalize_spill();
    drop(req.done_tx.send(res));
}

/// 单独监听取消，确保前台调用被丢弃后仍能向阻塞线程池提交进程树终止请求。
fn spawn_foreground_cancel_watcher(
    killer_rx: oneshot::Receiver<ChildKiller>,
    child_done_watch: CancellationToken,
    fg_cancel_watch: CancellationToken,
    kill_buf: Arc<Mutex<OutputBuffer>>,
) {
    tokio::spawn(async move {
        let Ok(killer) = killer_rx.await else {
            return;
        };
        tokio::select! {
            biased;
            () = child_done_watch.cancelled() => {}
            () = fg_cancel_watch.cancelled() => {
                kill_buf
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .close_and_disable_spill();
                tokio::task::spawn_blocking(move || {
                    drop(killer.kill_tree());
                });
            }
        }
    });
}

async fn run_foreground_command(
    jobs: &ShellJobManager,
    spec: SpawnSpec,
    effective: ExecutionPolicy,
    session_id: &str,
    cancel: &CancellationToken,
    timeout_ms: u64,
) -> ToolOutcome {
    let mode = effective.mode();
    let fg_cancel = cancel.child_token();
    let _drop_guard = fg_cancel.clone().drop_guard();
    let shared_buf = Arc::new(Mutex::new(OutputBuffer::new(
        jobs.next_foreground_spill_path(session_id),
    )));
    let (killer_tx, killer_rx) = oneshot::channel::<ChildKiller>();
    let (done_tx, done_rx) =
        oneshot::channel::<Result<(i32, sandbox::Enforcement), sandbox::SandboxError>>();

    let child_done_token = CancellationToken::new();
    spawn_foreground_cancel_watcher(
        killer_rx,
        child_done_token.clone(),
        fg_cancel.clone(),
        Arc::clone(&shared_buf),
    );

    let worker_exited_rx = match spawn_foreground_worker(ForegroundWorkerInput {
        spec,
        effective,
        session_id: session_id.to_owned(),
        wait_buf: Arc::clone(&shared_buf),
        worker_cancel: fg_cancel.clone(),
        child_done_token,
        killer_tx,
        done_tx,
    }) {
        Ok(rx) => rx,
        Err(err) => {
            return ToolOutcome::err(format!("failed to start foreground shell worker: {err}"));
        }
    };

    let wait_result = tokio::select! {
        biased;
        () = cancel.cancelled() => {
            fg_cancel.cancel();
            tokio::time::timeout(Duration::from_millis(KILL_REAP_GRACE_MS), worker_exited_rx).await.ok();
            return ToolOutcome::err("command cancelled by user");
        }
        () = tokio::time::sleep(Duration::from_millis(timeout_ms)) => {
            fg_cancel.cancel();
            tokio::time::timeout(Duration::from_millis(KILL_REAP_GRACE_MS), worker_exited_rx).await.ok();
            return ToolOutcome::err(format!("command timed out after {timeout_ms}ms"));
        }
        res = done_rx => res,
    };
    worker_exited_rx.await.ok();

    let (exit_code, enforcement) = match wait_result {
        Ok(Ok(pair)) => pair,
        Ok(Err(err)) => {
            if cancel.is_cancelled() {
                return ToolOutcome::err("shell command cancelled");
            }
            if err.is_unavailable() {
                return ToolOutcome::err(format!("SANDBOX_UNAVAILABLE: {err}"));
            }
            return ToolOutcome::err(format!("failed to start or wait for shell command: {err}"));
        }
        Err(_) => {
            return ToolOutcome::err("command wait channel closed unexpectedly");
        }
    };

    let mut guard = shared_buf
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let attribution = match mode {
        SandboxMode::FullAccess => DenialAttribution::Normal,
        SandboxMode::ReadOnly | SandboxMode::WorkspaceWrite => {
            let stderr_only = guard.stderr_utf8();
            attribute_exit(exit_code, &stderr_only, enforcement)
        }
    };
    let retained_spill = guard.take_spill_for_retention();
    let (tail, spill, total) = guard.inline_tail_snapshot();
    let spill_owned = spill.map(PathBuf::from);
    drop(guard);
    if let Some(retained_path) = retained_spill {
        jobs.retain_spill_file(session_id, retained_path);
    }

    format_exit_outcome(
        exit_code,
        attribution,
        mode,
        &tail,
        spill_owned.as_deref(),
        total,
    )
}

fn pump_foreground_pipe(
    pipe: Option<Box<dyn Read + Send>>,
    stream: OutputStream,
    shared: &Mutex<OutputBuffer>,
) {
    let Some(mut reader) = pipe else {
        return;
    };
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk) {
            Err(err) if err.kind() == ErrorKind::Interrupted => {}
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if let Some(slice) = chunk.get(..n) {
                    let mut buf = shared
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    buf.push_bytes(stream, slice);
                }
            }
        }
    }
}

fn format_exit_outcome(
    exit_code: i32,
    attribution: DenialAttribution,
    mode: SandboxMode,
    tail: &str,
    spill_path: Option<&Path>,
    total_bytes: usize,
) -> ToolOutcome {
    let mut body = format!("exit_code: {exit_code}\n");
    if !tail.is_empty() {
        body.push_str(tail);
        if !tail.ends_with('\n') {
            body.push('\n');
        }
    }
    if let Some(path) = spill_path
        && writeln!(
            body,
            "[output truncated to 16 KiB of {total_bytes} bytes; full log: {}]",
            path.display()
        )
        .is_err()
    {
        // String::write_fmt 永不失败
    }

    // 命令和它调用的程序也可能输出运行器或权限错误，不能据此认定命令尚未执行。
    match attribution {
        DenialAttribution::RunnerFailure => {
            body.push_str("[Possible sandbox runner failure] ");
        }
        DenialAttribution::SandboxDenied => {
            body.push_str("[Possible sandbox denial in ");
            body.push_str(mode.as_str());
            body.push_str(" mode] ");
        }
        DenialAttribution::Normal => {
            return if exit_code == 0 {
                ToolOutcome::ok(body)
            } else {
                ToolOutcome::err(body)
            };
        }
    }
    body.push_str("The command may have made changes. Check for side effects before retrying.");
    ToolOutcome::err(body)
}

fn format_job_snapshot(job_id: &str, snap: &JobSnapshot) -> ToolOutcome {
    match &snap.status {
        JobStatus::Running => {
            let mut text = format!("job {job_id}: running\n");
            text.push_str(&snap.output_tail);
            if let Some(ref spill) = snap.spill_path
                && write!(
                    text,
                    "\n[full log ({} bytes): {}]",
                    snap.total_bytes,
                    spill.display()
                )
                .is_err()
            {
                // String::write_fmt 永不失败
            }
            ToolOutcome::ok(text)
        }
        JobStatus::Exited {
            exit_code,
            attribution,
        } => format_exit_outcome(
            *exit_code,
            *attribution,
            snap.mode,
            &snap.output_tail,
            snap.spill_path.as_deref(),
            snap.total_bytes,
        ),
        JobStatus::Failed(err) => ToolOutcome::err(format!("job {job_id} failed: {err}")),
    }
}

fn resolve_cwd(base: &Path, override_cwd: Option<&str>) -> PathBuf {
    match override_cwd {
        Some(raw) if !raw.trim().is_empty() => {
            let p = Path::new(raw);
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                base.join(p)
            }
        }
        _ => base.to_path_buf(),
    }
}

fn build_shell_spec(command: String, cwd: PathBuf) -> SpawnSpec {
    #[cfg(windows)]
    let (program, args) = ("cmd.exe".to_owned(), vec!["/C".to_owned(), command]);
    #[cfg(not(windows))]
    let (program, args) = ("/bin/sh".to_owned(), vec!["-c".to_owned(), command]);
    SpawnSpec {
        program,
        args,
        cwd,
        env_overrides: BTreeMap::new(),
        stdin: StdinMode::Null,
    }
}
