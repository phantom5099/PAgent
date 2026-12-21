//! 按会话预留后台任务名额并交付 ID。自然退出的记录保留供查询，直到显式停止或会话关闭。

use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};

use sandbox::{
    ChildKiller, ConfinedChild, DenialAttribution, Enforcement, ExecutionPolicy, SandboxMode,
    SpawnSpec, attribute_exit, spawn_process,
};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::buffer::{OutputBuffer, OutputStream, remove_owned_file_and_prune_empty_parent};

/// 单个会话同时允许追踪的后台任务上限。
pub(crate) const MAX_JOBS_PER_SESSION: usize = 8;

/// 单个后台任务的生命周期快照。
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum JobStatus {
    Running,
    Exited {
        exit_code: i32,
        attribution: DenialAttribution,
    },
    Failed(String),
}

/// 单个后台任务的只读查询结果。
pub(crate) struct JobSnapshot {
    pub(crate) status: JobStatus,
    pub(crate) output_tail: String,
    pub(crate) spill_path: Option<PathBuf>,
    pub(crate) total_bytes: usize,
    pub(crate) mode: SandboxMode,
}

enum SlotEntry {
    Reserved { session_id: String },
    Active(Arc<JobRecord>),
}

impl SlotEntry {
    fn session_id(&self) -> &str {
        match self {
            Self::Reserved { session_id } => session_id,
            Self::Active(rec) => &rec.session_id,
        }
    }
}

struct JobRecord {
    session_id: String,
    mode: SandboxMode,
    killer: ChildKiller,
    state: Arc<Mutex<JobInner>>,
    status_rx: watch::Receiver<bool>,
    collector: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl JobRecord {
    /// 禁绝后续溢出落盘、查杀整棵子进程树、汇合后台管道收集线程并原地删除该作业已建的溢出文件。
    fn terminate_and_join_collector(&self) {
        let spill_to_remove = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .buffer
            .disable_and_take_spill_path();
        drop(self.killer.kill_tree());
        if let Some(handle) = self
            .collector
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            drop(handle.join());
        }
        if let Some(path) = spill_to_remove {
            remove_owned_file_and_prune_empty_parent(&path);
        }
    }
}

struct JobInner {
    status: JobStatus,
    buffer: OutputBuffer,
}

/// 启动子进程前预留的后台任务槽位 RAII 守卫（绑定唯一会话与作业 ID，若启动失败或取消则自动释放槽位）。
pub(crate) struct JobSlotReservation {
    manager: Arc<ShellJobManager>,
    session_id: String,
    job_id: String,
    committed: bool,
}

impl JobSlotReservation {
    #[cfg(test)]
    pub(crate) fn job_id(&self) -> &str {
        &self.job_id
    }

    /// 校验预留名额，启动进程并等待调用者领取任务 ID。
    /// 领取前取消或丢弃调用时，由阻塞线程回收任务，避免在异步调度线程等待退出。
    pub(crate) fn spawn_and_commit(
        mut self,
        spec: SpawnSpec,
        policy: ExecutionPolicy,
        jobs_dir: &Path,
        cancel: &CancellationToken,
    ) -> impl std::future::Future<Output = Result<String, String>> + Send + use<> {
        self.committed = true;
        let wait_cancel = cancel.clone();
        let attempt_cancel = cancel.child_token();
        let drop_guard = attempt_cancel.clone().drop_guard();
        let (res_tx, res_rx) = oneshot::channel::<Result<(String, oneshot::Sender<()>), String>>();
        let manager = Arc::clone(&self.manager);
        let session_id = self.session_id.clone();
        let job_id = self.job_id.clone();
        let spill_path = jobs_dir.join(format!("{}.log", self.job_id));

        tokio::task::spawn_blocking(move || {
            if !is_reservation_live(&manager, &session_id, &job_id, &attempt_cancel, &res_tx) {
                return;
            }
            let child = match spawn_process(&spec, &policy, &session_id) {
                Ok(child) => child,
                Err(err) => {
                    revoke_reserved_slot(&manager, &session_id, &job_id);
                    let msg = if attempt_cancel.is_cancelled() {
                        "shell command cancelled".to_owned()
                    } else if err.is_unavailable() {
                        format!("SANDBOX_UNAVAILABLE: {err}")
                    } else {
                        format!("failed to start shell command: {err}")
                    };
                    drop(res_tx.send(Err(msg)));
                    return;
                }
            };
            run_commit_worker(CommitWorkerInput {
                manager,
                session_id,
                job_id,
                spill_path,
                mode: policy.mode(),
                child,
                cancel: attempt_cancel,
                res_tx,
            });
        });

        await_commit_delivery(res_rx, wait_cancel, drop_guard)
    }

    #[cfg(test)]
    pub(crate) fn commit(
        mut self,
        mode: SandboxMode,
        child: ConfinedChild,
        jobs_dir: &Path,
        cancel: &CancellationToken,
    ) -> impl std::future::Future<Output = Result<String, String>> + Send + use<> {
        self.committed = true;
        let wait_cancel = cancel.clone();
        let attempt_cancel = cancel.child_token();
        let drop_guard = attempt_cancel.clone().drop_guard();
        let (res_tx, res_rx) = oneshot::channel::<Result<(String, oneshot::Sender<()>), String>>();
        let req = CommitWorkerInput {
            manager: Arc::clone(&self.manager),
            session_id: self.session_id.clone(),
            job_id: self.job_id.clone(),
            spill_path: jobs_dir.join(format!("{}.log", self.job_id)),
            mode,
            child,
            cancel: attempt_cancel,
            res_tx,
        };
        tokio::task::spawn_blocking(move || run_commit_worker(req));
        await_commit_delivery(res_rx, wait_cancel, drop_guard)
    }
}

async fn await_commit_delivery(
    res_rx: oneshot::Receiver<Result<(String, oneshot::Sender<()>), String>>,
    wait_cancel: CancellationToken,
    _drop_guard: tokio_util::sync::DropGuard,
) -> Result<String, String> {
    let received = tokio::select! {
        biased;
        () = wait_cancel.cancelled() => return Err("shell command cancelled".to_owned()),
        res = res_rx => res,
    };
    let (committed_id, ack_tx) = received
        .map_err(|_| "background job commit worker terminated unexpectedly".to_owned())??;
    if wait_cancel.is_cancelled() {
        return Err("shell command cancelled".to_owned());
    }
    ack_tx
        .send(())
        .map_err(|()| "background job commit worker terminated unexpectedly".to_owned())?;
    Ok(committed_id)
}

fn is_reservation_live<T>(
    manager: &ShellJobManager,
    session_id: &str,
    job_id: &str,
    cancel: &CancellationToken,
    res_tx: &oneshot::Sender<Result<T, String>>,
) -> bool {
    let mut guard = manager
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let is_cancelled = res_tx.is_closed() || cancel.is_cancelled();
    let reserved_intact = matches!(
        guard.jobs.get(job_id),
        Some(SlotEntry::Reserved { session_id: sid }) if sid == session_id
    );
    if is_cancelled || !reserved_intact {
        if reserved_intact {
            guard.jobs.remove(job_id);
        }
        return false;
    }
    true
}

fn revoke_reserved_slot(manager: &ShellJobManager, session_id: &str, job_id: &str) {
    let mut guard = manager
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if matches!(
        guard.jobs.get(job_id),
        Some(SlotEntry::Reserved { session_id: sid }) if sid == session_id
    ) {
        guard.jobs.remove(job_id);
    }
}

struct CommitWorkerInput {
    manager: Arc<ShellJobManager>,
    session_id: String,
    job_id: String,
    spill_path: PathBuf,
    mode: SandboxMode,
    child: ConfinedChild,
    cancel: CancellationToken,
    res_tx: oneshot::Sender<Result<(String, oneshot::Sender<()>), String>>,
}

fn run_commit_worker(mut req: CommitWorkerInput) {
    let record = {
        let mut guard = req
            .manager
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let is_cancelled = req.res_tx.is_closed() || req.cancel.is_cancelled();
        let reserved_intact = matches!(
            guard.jobs.get(&req.job_id),
            Some(SlotEntry::Reserved { session_id: sid }) if sid == &req.session_id
        );
        if is_cancelled || !reserved_intact {
            if reserved_intact {
                guard.jobs.remove(&req.job_id);
            }
            drop(guard);
            drop(req.child.killer().kill_tree());
            drop(req.child.wait_exit_code());
            let msg = if is_cancelled {
                "shell command cancelled".to_owned()
            } else {
                "session closed while starting background job".to_owned()
            };
            drop(req.res_tx.send(Err(msg)));
            return;
        }

        let killer = req.child.killer();
        let enforcement = req.child.enforcement();
        let stdout = req.child.take_stdout();
        let stderr = req.child.take_stderr();
        let state = Arc::new(Mutex::new(JobInner {
            status: JobStatus::Running,
            buffer: OutputBuffer::new(req.spill_path),
        }));
        let (status_tx, status_rx) = watch::channel(false);

        match spawn_child_collector(
            req.child,
            stdout,
            stderr,
            req.mode,
            enforcement,
            Arc::clone(&state),
            status_tx,
        ) {
            Ok(collector_handle) => {
                let rec = Arc::new(JobRecord {
                    session_id: req.session_id,
                    mode: req.mode,
                    killer,
                    state,
                    status_rx,
                    collector: Mutex::new(Some(collector_handle)),
                });
                guard
                    .jobs
                    .insert(req.job_id.clone(), SlotEntry::Active(Arc::clone(&rec)));
                rec
            }
            Err(err) => {
                guard.jobs.remove(&req.job_id);
                drop(guard);
                state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .buffer
                    .close_and_disable_spill();
                drop(killer.kill_tree());
                drop(req.res_tx.send(Err(format!(
                    "failed to start background job collector: {err}"
                ))));
                return;
            }
        }
    };

    let (ack_tx, ack_rx) = oneshot::channel::<()>();
    if req.res_tx.send(Ok((req.job_id.clone(), ack_tx))).is_err() || ack_rx.blocking_recv().is_err()
    {
        reap_unclaimed_job(&req.manager, &req.job_id, &record);
    }
}

fn reap_unclaimed_job(manager: &ShellJobManager, job_id: &str, record: &Arc<JobRecord>) {
    manager
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .jobs
        .remove(job_id);
    record.terminate_and_join_collector();
}

impl Drop for JobSlotReservation {
    fn drop(&mut self) {
        if !self.committed {
            let mut guard = self
                .manager
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if matches!(
                guard.jobs.get(&self.job_id),
                Some(SlotEntry::Reserved { .. })
            ) {
                guard.jobs.remove(&self.job_id);
            }
        }
    }
}

#[derive(Default)]
struct ManagerState {
    jobs: HashMap<String, SlotEntry>,
    owned_spills: HashMap<String, HashSet<PathBuf>>,
}

/// 三个工具共用的任务管理器。只回收本实例拥有的进程树与日志文件。
pub(crate) struct ShellJobManager {
    jobs_root: PathBuf,
    state: Mutex<ManagerState>,
}

impl ShellJobManager {
    #[must_use]
    pub(crate) fn new(jobs_root: impl Into<PathBuf>) -> Self {
        Self {
            jobs_root: jobs_root.into(),
            state: Mutex::new(ManagerState::default()),
        }
    }

    /// 计算指定会话的私有输出溢出目录（校验段名无路径穿越）。
    pub(crate) fn session_spill_dir(&self, session_id: &str) -> PathBuf {
        let safe_segment: String = session_id
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || matches!(c, '-' | '_') {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        let segment = if safe_segment.is_empty() {
            "default".to_owned()
        } else {
            safe_segment
        };
        self.jobs_root.join(segment)
    }

    /// 生成本管理器实例下一次前台命令的预定溢出日志路径（磁盘不预先建文件，亦不预注册）。
    pub(crate) fn next_foreground_spill_path(&self, session_id: &str) -> PathBuf {
        self.session_spill_dir(session_id)
            .join(format!("fg-{}.log", Uuid::new_v4().simple()))
    }

    /// 将已落盘并完成交付的溢出文件路径登记至当前实例的会话保留表（随会话关闭或管理器析构统一清理）。
    pub(crate) fn retain_spill_file(&self, session_id: &str, path: PathBuf) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .owned_spills
            .entry(session_id.to_owned())
            .or_default()
            .insert(path);
    }

    /// 在真正 `spawn_process` 前原子预留 1 个后台任务槽位，防止超限命令先被启动执行再事后查杀。
    pub(crate) fn reserve_slot(
        self: &Arc<Self>,
        session_id: &str,
    ) -> Result<JobSlotReservation, String> {
        let mut guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let active_count = guard
            .jobs
            .values()
            .filter(|entry| entry.session_id() == session_id)
            .count();
        if active_count >= MAX_JOBS_PER_SESSION {
            return Err(format!(
                "background job limit reached ({MAX_JOBS_PER_SESSION} jobs per session); stop an existing job first"
            ));
        }
        let job_id = format!("job-{}", Uuid::new_v4().simple());
        let owned_session = session_id.to_owned();
        guard.jobs.insert(
            job_id.clone(),
            SlotEntry::Reserved {
                session_id: owned_session.clone(),
            },
        );
        Ok(JobSlotReservation {
            manager: Arc::clone(self),
            session_id: owned_session,
            job_id,
            committed: false,
        })
    }

    /// 等待结束、超时或取消后重取快照。取消等待不会终止任务或移除记录。
    pub(crate) async fn read_job_output(
        &self,
        session_id: &str,
        job_id: &str,
        wait_ms: u64,
        cancel: &CancellationToken,
    ) -> Result<JobSnapshot, String> {
        let record = self.lookup_active_record(session_id, job_id)?;
        let mut snap = snapshot_from_record(&record);
        if wait_ms > 0 && snap.status == JobStatus::Running {
            let mut watcher = record.status_rx.clone();
            if !*watcher.borrow() {
                tokio::select! {
                    biased;
                    () = cancel.cancelled() => {}
                    _ = watcher.changed() => {}
                    () = tokio::time::sleep(Duration::from_millis(wait_ms)) => {}
                }
            }
            snap = snapshot_from_record(&record);
        }
        Ok(snap)
    }

    /// 终止进程树并等待输出收集结束。释放跟踪名额，已建日志移交会话保留。
    pub(crate) async fn stop_job(&self, session_id: &str, job_id: &str) -> Result<(), String> {
        let record = self.lookup_active_record(session_id, job_id)?;
        let rec_for_stop = Arc::clone(&record);
        let kill_res = tokio::task::spawn_blocking(move || -> Result<Option<PathBuf>, String> {
            if let Err(err) = rec_for_stop.killer.kill_tree() {
                let still_running = rec_for_stop
                    .state
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .status
                    == JobStatus::Running;
                if still_running {
                    return Err(err.to_string());
                }
            }
            if let Some(handle) = rec_for_stop
                .collector
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
            {
                drop(handle.join());
            }
            let retained = rec_for_stop
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .buffer
                .take_spill_for_retention();
            Ok(retained)
        })
        .await
        .map_err(|err| format!("stop_job worker failed: {err}"))?;

        let retained_spill = match kill_res {
            Ok(spill) => spill,
            Err(err) => return Err(format!("failed to terminate job '{job_id}': {err}")),
        };

        let orphan_spill = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let was_present = guard.jobs.remove(job_id).is_some();
            match (was_present, retained_spill) {
                (true, Some(path)) => {
                    guard
                        .owned_spills
                        .entry(session_id.to_owned())
                        .or_default()
                        .insert(path);
                    None
                }
                (false, Some(path)) => Some(path),
                (_, None) => None,
            }
        };
        if let Some(path) = orphan_spill {
            tokio::task::spawn_blocking(move || {
                remove_owned_file_and_prune_empty_parent(&path);
            })
            .await
            .ok();
        }
        Ok(())
    }

    fn lookup_active_record(
        &self,
        session_id: &str,
        job_id: &str,
    ) -> Result<Arc<JobRecord>, String> {
        let guard = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match guard.jobs.get(job_id) {
            Some(SlotEntry::Active(rec)) if rec.session_id == session_id => Ok(Arc::clone(rec)),
            Some(SlotEntry::Active(_)) => {
                Err(format!("job '{job_id}' does not belong to current session"))
            }
            Some(SlotEntry::Reserved { .. }) | None => Err(format!("unknown job_id '{job_id}'")),
        }
    }

    /// 会话删除时禁用溢出落盘、查杀整棵子进程树并汇合全部后台收集线程，仅删除本管理器在该会话下登记的溢出文件并在目录已空时回收会话子目录。
    pub(crate) fn close_session(&self, session_id: &str) {
        let doomed = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let ids: Vec<String> = guard
                .jobs
                .iter()
                .filter(|(_, entry)| entry.session_id() == session_id)
                .map(|(id, _)| id.clone())
                .collect();
            ids.into_iter()
                .filter_map(|id| match guard.jobs.remove(&id) {
                    Some(SlotEntry::Active(rec)) => Some(rec),
                    Some(SlotEntry::Reserved { .. }) | None => None,
                })
                .collect::<Vec<_>>()
        };
        for rec in doomed {
            rec.terminate_and_join_collector();
        }
        let owned_files = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .owned_spills
            .remove(session_id)
            .unwrap_or_default();
        for file in &owned_files {
            remove_owned_file_and_prune_empty_parent(file);
        }
        let spill_dir = self.session_spill_dir(session_id);
        drop(fs::remove_dir(&spill_dir));
    }
}

fn reap_owned_jobs_and_files(doomed: &[Arc<JobRecord>], owned_files: &[PathBuf], jobs_root: &Path) {
    for rec in doomed {
        rec.terminate_and_join_collector();
    }
    for file in owned_files {
        remove_owned_file_and_prune_empty_parent(file);
    }
    if !jobs_root.as_os_str().is_empty() {
        // 仅使用非递归 remove_dir：同配置并存的其他运行时实例若有在用日志，严禁误删对方文件或非空目录
        drop(fs::remove_dir(jobs_root));
    }
}

impl Drop for ShellJobManager {
    fn drop(&mut self) {
        let (doomed, owned_files) = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let active: Vec<Arc<JobRecord>> = guard
                .jobs
                .drain()
                .filter_map(|(_, entry)| match entry {
                    SlotEntry::Active(rec) => Some(rec),
                    SlotEntry::Reserved { .. } => None,
                })
                .collect();
            let files: Vec<PathBuf> = guard
                .owned_spills
                .drain()
                .flat_map(|(_, set)| set)
                .collect();
            (active, files)
        };
        if doomed.is_empty() && owned_files.is_empty() {
            return;
        }
        let jobs_root = std::mem::take(&mut self.jobs_root);
        // 严禁在调用方（可能是单线程 Tokio 异步调度线程）同步触碰 JobInner 锁或做进程/磁盘 I/O，完整回收统一交由同一阻塞执行者
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            drop(handle.spawn_blocking(move || {
                reap_owned_jobs_and_files(&doomed, &owned_files, &jobs_root);
            }));
        } else {
            reap_owned_jobs_and_files(&doomed, &owned_files, &jobs_root);
        }
    }
}

fn snapshot_from_record(record: &JobRecord) -> JobSnapshot {
    let inner = record
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let (tail, spill, total) = inner.buffer.inline_tail_snapshot();
    JobSnapshot {
        status: inner.status.clone(),
        output_tail: tail,
        spill_path: spill.map(PathBuf::from),
        total_bytes: total,
        mode: record.mode,
    }
}

fn spawn_child_collector(
    mut child: ConfinedChild,
    stdout: Option<Box<dyn Read + Send>>,
    stderr: Option<Box<dyn Read + Send>>,
    mode: SandboxMode,
    enforcement: Enforcement,
    state: Arc<Mutex<JobInner>>,
    status_tx: watch::Sender<bool>,
) -> io::Result<std::thread::JoinHandle<()>> {
    let out_state = Arc::clone(&state);
    let err_state = Arc::clone(&state);
    std::thread::Builder::new()
        .name("pagent-shell-bg".to_owned())
        .spawn(move || {
            let t_out = std::thread::Builder::new()
                .name("pagent-shell-bg-out".to_owned())
                .spawn(move || pump_pipe(stdout, OutputStream::Stdout, &out_state))
                .ok();
            let t_err = std::thread::Builder::new()
                .name("pagent-shell-bg-err".to_owned())
                .spawn(move || pump_pipe(stderr, OutputStream::Stderr, &err_state))
                .ok();
            if let Some(h) = t_out {
                drop(h.join());
            }
            if let Some(h) = t_err {
                drop(h.join());
            }
            let wait_res = child.wait_exit_code();

            let mut inner = state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            inner.buffer.finalize_spill();
            inner.status = match wait_res {
                Ok(code) => {
                    let attribution = match mode {
                        SandboxMode::FullAccess => DenialAttribution::Normal,
                        SandboxMode::ReadOnly | SandboxMode::WorkspaceWrite => {
                            let stderr_only = inner.buffer.stderr_utf8();
                            attribute_exit(code, &stderr_only, enforcement)
                        }
                    };
                    JobStatus::Exited {
                        exit_code: code,
                        attribution,
                    }
                }
                Err(err) => JobStatus::Failed(err.to_string()),
            };
            drop(inner);
            status_tx.send_replace(true);
        })
}

fn pump_pipe(pipe: Option<Box<dyn Read + Send>>, stream: OutputStream, state: &Mutex<JobInner>) {
    let Some(mut reader) = pipe else {
        return;
    };
    let mut chunk = [0u8; 4096];
    loop {
        match reader.read(&mut chunk) {
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => {}
            Ok(0) | Err(_) => break,
            Ok(n) => {
                if let Some(slice) = chunk.get(..n) {
                    let mut inner = state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    inner.buffer.push_bytes(stream, slice);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        io::{self, Read},
        sync::{Arc, Mutex, mpsc},
        time::Duration,
    };

    use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode, SpawnSpec, StdinMode};
    use tempfile::tempdir;
    use tokio::sync::watch;

    use super::{
        JobInner, JobRecord, JobStatus, OutputBuffer, ShellJobManager, SlotEntry,
        spawn_child_collector,
    };

    struct LatchedOverflowPipe {
        step: usize,
        arrived_tx: Option<mpsc::Sender<()>>,
        release_rx: Option<mpsc::Receiver<()>>,
    }

    impl Read for LatchedOverflowPipe {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let fill = buf.len().min(4096);
            match self.step {
                0 => {
                    // 第 1 段 4 KiB：使收集器处于活跃运行态且仍在 16 KiB 首次 spill 开文件之前（Pending）
                    self.step = 1;
                    if let Some(slice) = buf.get_mut(..fill) {
                        slice.fill(b'A');
                    }
                    Ok(fill)
                }
                1 => {
                    // 通知测试主线程收集器已到达门闩，随后阻塞直至 close_session 已进入汇合等待
                    self.step = 2;
                    if let Some(tx) = self.arrived_tx.take() {
                        tx.send(()).unwrap();
                    }
                    if let Some(rx) = self.release_rx.take() {
                        rx.recv().unwrap();
                    }
                    if let Some(slice) = buf.get_mut(..fill) {
                        slice.fill(b'B');
                    }
                    Ok(fill)
                }
                2..=6 => {
                    // 门闩放行后连续涌出 5 * 4 KiB = 20 KiB（累计 28 KiB > 16 KiB），专门检验迟到首次 spill 是否被禁绝
                    self.step += 1;
                    if let Some(slice) = buf.get_mut(..fill) {
                        slice.fill(b'C');
                    }
                    Ok(fill)
                }
                _ => Ok(0),
            }
        }
    }

    #[test]
    fn close_session_waits_for_latched_collector_and_blocks_post_close_first_spill() {
        let ws = tempdir().unwrap();
        let data = tempdir().unwrap();
        let manager = Arc::new(ShellJobManager::new(data.path().join("jobs")));
        let policy =
            ExecutionPolicy::new(ws.path(), SandboxMode::FullAccess, NetworkAccess::Disabled);
        let (program, args) = if cfg!(windows) {
            ("cmd.exe", vec!["/C".to_owned(), "exit /b 0".to_owned()])
        } else {
            ("sh", vec!["-c".to_owned(), "exit 0".to_owned()])
        };
        let mut child = sandbox::spawn_process(
            &SpawnSpec {
                program: program.to_owned(),
                args,
                cwd: ws.path().to_path_buf(),
                env_overrides: BTreeMap::new(),
                stdin: StdinMode::Null,
            },
            &policy,
            "s-latched",
        )
        .unwrap();
        drop(child.take_stdout());
        drop(child.take_stderr());

        let (arrived_tx, arrived_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let latched_stdout: Box<dyn Read + Send> = Box::new(LatchedOverflowPipe {
            step: 0,
            arrived_tx: Some(arrived_tx),
            release_rx: Some(release_rx),
        });

        let spill_dir = manager.session_spill_dir("s-latched");
        let spill_path = spill_dir.join("job-latched.log");
        let killer = child.killer();
        let enforcement = child.enforcement();
        let state = Arc::new(Mutex::new(JobInner {
            status: JobStatus::Running,
            buffer: OutputBuffer::new(spill_path),
        }));
        let (status_tx, status_rx) = watch::channel(false);
        let collector = spawn_child_collector(
            child,
            Some(latched_stdout),
            None,
            SandboxMode::FullAccess,
            enforcement,
            Arc::clone(&state),
            status_tx,
        )
        .unwrap();

        {
            let mut mgr_state = manager.state.lock().unwrap();
            mgr_state.jobs.insert(
                "job-latched".to_owned(),
                SlotEntry::Active(Arc::new(JobRecord {
                    session_id: "s-latched".to_owned(),
                    mode: SandboxMode::FullAccess,
                    killer,
                    state,
                    status_rx,
                    collector: Mutex::new(Some(collector)),
                })),
            );
        }

        // 1. 确认收集线程已到达首次 spill 开文件之前的门闩，且磁盘尚未创建 spill_dir
        arrived_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(!spill_dir.exists());

        // 2. 启动 close_session，并观测到其在门闩放行前确实阻塞等待 collector 汇合（旧非汇合实现在此直接提前返回失败）
        let (close_done_tx, close_done_rx) = mpsc::channel();
        let mgr_for_close = Arc::clone(&manager);
        let close_thread = std::thread::spawn(move || {
            mgr_for_close.close_session("s-latched");
            close_done_tx.send(()).unwrap();
        });
        assert!(
            matches!(
                close_done_rx.recv_timeout(Duration::from_millis(50)),
                Err(mpsc::RecvTimeoutError::Timeout)
            ),
            "close_session must wait for active pipe collector before returning"
        );

        // 3. 放行门闩使管道继续涌出 >16 KiB 数据：close_session 汇合完成且绝不落盘新建 job-latched.log
        release_tx.send(()).unwrap();
        close_done_rx.recv_timeout(Duration::from_secs(3)).unwrap();
        close_thread.join().unwrap();
        assert!(!spill_dir.exists());
    }

    fn insert_spilled_sleeping_job(
        manager: &ShellJobManager,
        ws: &std::path::Path,
        session_id: &str,
    ) -> Arc<Mutex<JobInner>> {
        let policy = ExecutionPolicy::new(ws, SandboxMode::FullAccess, NetworkAccess::Disabled);
        let (program, args) = if cfg!(windows) {
            (
                "cmd.exe",
                vec!["/C".to_owned(), "ping -n 3 127.0.0.1 >nul".to_owned()],
            )
        } else {
            ("sh", vec!["-c".to_owned(), "sleep 1.5".to_owned()])
        };
        let mut child = sandbox::spawn_process(
            &SpawnSpec {
                program: program.to_owned(),
                args,
                cwd: ws.to_path_buf(),
                env_overrides: BTreeMap::new(),
                stdin: StdinMode::Null,
            },
            &policy,
            session_id,
        )
        .unwrap();
        let stdout = child.take_stdout();
        let stderr = child.take_stderr();
        let killer = child.killer();
        let enforcement = child.enforcement();
        let spill_path = manager.session_spill_dir(session_id).join("job-stall.log");
        let mut buffer = OutputBuffer::new(spill_path.clone());
        buffer.push_bytes(crate::buffer::OutputStream::Stdout, &vec![b'X'; 24 * 1024]);
        assert!(spill_path.exists());

        let state = Arc::new(Mutex::new(JobInner {
            status: JobStatus::Running,
            buffer,
        }));
        let (status_tx, status_rx) = watch::channel(false);
        let collector = spawn_child_collector(
            child,
            stdout,
            stderr,
            SandboxMode::FullAccess,
            enforcement,
            Arc::clone(&state),
            status_tx,
        )
        .unwrap();
        manager.state.lock().unwrap().jobs.insert(
            "job-stall".to_owned(),
            SlotEntry::Active(Arc::new(JobRecord {
                session_id: session_id.to_owned(),
                mode: SandboxMode::FullAccess,
                killer,
                state: Arc::clone(&state),
                status_rx,
                collector: Mutex::new(Some(collector)),
            })),
        );
        state
    }

    #[test]
    fn dropping_manager_on_single_thread_tokio_while_collector_holds_job_inner_does_not_stall_heartbeats()
     {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();

        rt.block_on(async {
            let ws = tempdir().unwrap();
            let data = tempdir().unwrap();
            let jobs_root = data.path().join("jobs");
            let manager = Arc::new(ShellJobManager::new(&jobs_root));
            let state = insert_spilled_sleeping_job(&manager, ws.path(), "s-drop-stall");

            // 模拟后台线程正持有 JobInner 锁执行耗时 250ms 的首次文件写入
            let (locked_tx, locked_rx) = mpsc::channel();
            let held_state = Arc::clone(&state);
            std::thread::spawn(move || {
                let _guard = held_state.lock().unwrap();
                locked_tx.send(()).unwrap();
                std::thread::sleep(Duration::from_millis(250));
            });
            locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

            let heartbeats = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let hb_counter = Arc::clone(&heartbeats);
            let hb_task = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(15)).await;
                    hb_counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            });

            let drop_started = std::time::Instant::now();
            drop(manager);
            let drop_elapsed = drop_started.elapsed();
            assert!(
                drop_elapsed < Duration::from_millis(50),
                "Drop on single-thread Tokio must not block on JobInner lock (took {drop_elapsed:?})"
            );

            tokio::time::sleep(Duration::from_millis(250)).await;
            hb_task.abort();
            let ticks = heartbeats.load(std::sync::atomic::Ordering::SeqCst);
            assert!(
                ticks >= 5,
                "single-thread Tokio heartbeats must keep firing while JobInner is held (got {ticks})"
            );

            let clean_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
            while jobs_root.exists() {
                assert!(tokio::time::Instant::now() < clean_deadline);
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        });
    }
}
