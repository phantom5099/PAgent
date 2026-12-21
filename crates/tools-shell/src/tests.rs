use std::sync::Arc;

use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use tool::{CallProgress, Tool, ToolContext, ToolOutcome};

use crate::{
    exec::{ExecuteCommandTool, ReadJobOutputTool, StopJobTool},
    jobs::ShellJobManager,
};

fn shell_context<'a>(
    cwd: &std::path::Path,
    mode: SandboxMode,
    cancel: &'a CancellationToken,
) -> ToolContext<'a> {
    ToolContext::new(
        "s-shell",
        "s-shell",
        "c-shell",
        std::borrow::Cow::Owned(ExecutionPolicy::new(cwd, mode, NetworkAccess::Disabled)),
        cancel,
    )
}

async fn run(tool: &dyn Tool, args: &str, ctx: &ToolContext<'_>) -> ToolOutcome {
    let call = tool.prepare(args, ctx).await.unwrap();
    let CallProgress::Complete(outcome) = call.execute(ctx.clone()).await else {
        panic!("unexpected second process stage");
    };
    outcome
}

#[tokio::test]
async fn execute_command_runs_sandboxed_and_handles_background_jobs() {
    let ws = tempdir().unwrap();
    let data = tempdir().unwrap();
    let manager = Arc::new(ShellJobManager::new(data.path().join("jobs")));
    let exec_tool = ExecuteCommandTool::new(Arc::clone(&manager));
    let read_tool = ReadJobOutputTool::new(Arc::clone(&manager));
    let stop_tool = StopJobTool::new(Arc::clone(&manager));

    let cancel = CancellationToken::new();
    {
        let ctx = shell_context(ws.path(), SandboxMode::ReadOnly, &cancel);
        let ok = run(&exec_tool, r#"{"command":"echo pagent-shell-ok"}"#, &ctx).await;
        assert!(!ok.is_error);
        assert!(ok.text.contains("pagent-shell-ok"));
    }

    {
        let ctx = shell_context(ws.path(), SandboxMode::FullAccess, &cancel);
        let bg = run(
            &exec_tool,
            r#"{"command":"echo bg-done","background":true}"#,
            &ctx,
        )
        .await;
        assert!(!bg.is_error);
        let job_id = bg
            .text
            .trim()
            .strip_prefix("started background job ")
            .unwrap();
        let read = run(
            &read_tool,
            &serde_json::json!({ "jobId": job_id, "waitMs": 3000 }).to_string(),
            &ctx,
        )
        .await;
        assert!(!read.is_error);
        assert!(read.text.contains("bg-done"));

        let stop = run(
            &stop_tool,
            &serde_json::json!({ "jobId": job_id }).to_string(),
            &ctx,
        )
        .await;
        assert!(!stop.is_error);

        // 停止后再次读取或跨会话访问必须明确拒绝
        let after_stop = run(
            &read_tool,
            &serde_json::json!({ "jobId": job_id }).to_string(),
            &ctx,
        )
        .await;
        assert!(after_stop.is_error);
    }
}

#[tokio::test]
async fn close_session_revokes_reserved_slot_and_rejects_resurrection_on_commit() {
    let ws = tempdir().unwrap();
    let data = tempdir().unwrap();
    let manager = Arc::new(ShellJobManager::new(data.path().join("jobs")));

    // 先占满 MAX_JOBS_PER_SESSION (8) 个预留槽位，证实第 9 个被拒绝；随后 close_session 必须真正释放全部 8 个预留槽位
    let mut initial_slots = Vec::new();
    for _ in 0..crate::jobs::MAX_JOBS_PER_SESSION {
        initial_slots.push(manager.reserve_slot("s-closing").unwrap());
    }
    assert!(manager.reserve_slot("s-closing").is_err());

    let doomed_slot = initial_slots.pop().unwrap();
    let doomed_id = doomed_slot.job_id().to_owned();
    manager.close_session("s-closing");

    // 预留槽位已被 close_session 真正清除：同会话可立即重新预留，且旧句柄 commit 必须拒绝把作业复活进活动表
    let fresh_after_close = manager.reserve_slot("s-closing").unwrap();
    drop(fresh_after_close);
    drop(initial_slots);

    let flood_cmd = if cfg!(windows) {
        "(for /L %i in (1,1,700) do @echo 0123456789abcdef0123456789abcdef0123456789abcdef) & ping -n 2 127.0.0.1 >nul"
    } else {
        "i=0; while [ $i -lt 700 ]; do echo 0123456789abcdef0123456789abcdef0123456789abcdef; i=$((i+1)); done; sleep 0.2"
    };
    let spec = sandbox::SpawnSpec {
        program: if cfg!(windows) {
            "cmd.exe".to_owned()
        } else {
            "sh".to_owned()
        },
        args: if cfg!(windows) {
            vec!["/C".to_owned(), flood_cmd.to_owned()]
        } else {
            vec!["-c".to_owned(), flood_cmd.to_owned()]
        },
        cwd: ws.path().to_path_buf(),
        env_overrides: std::collections::BTreeMap::new(),
        stdin: sandbox::StdinMode::Null,
    };
    let policy = ExecutionPolicy::new(ws.path(), SandboxMode::FullAccess, NetworkAccess::Enabled);
    // 子进程在预留已撤销后已向管道灌入 >24 KiB 输出：commit 必须在启动 collector 前拒绝并在阻塞池回收，绝不在已关闭目录落地 job.log
    let child = sandbox::spawn_process(&spec, &policy, "s-closing").unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    let spill_dir = manager.session_spill_dir("s-closing");
    let commit_err = doomed_slot
        .commit(
            SandboxMode::FullAccess,
            child,
            &spill_dir,
            &CancellationToken::new(),
        )
        .await
        .unwrap_err();
    assert!(commit_err.contains("session closed"));
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    assert!(
        !spill_dir.exists(),
        "revoked reservation commit must never start collector or write >16 KiB job.log into closed session spill_dir"
    );
    assert!(
        manager
            .read_job_output("s-closing", &doomed_id, 0, &CancellationToken::new())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn dropping_registered_shell_tools_on_tokio_thread_reaps_spilled_logs_without_blocking_runtime()
 {
    let ws = tempdir().unwrap();
    let data = tempdir().unwrap();
    let jobs_root = data.path().join("jobs");
    let payload_path = ws.path().join("spilled_24k.txt");
    std::fs::write(&payload_path, "L".repeat(24 * 1024)).unwrap();

    let mut builder = tool::ToolRegistry::builder();
    crate::register_shell_tools(&mut builder, data.path());
    let registry = builder.build();

    let cancel = CancellationToken::new();
    let ctx = shell_context(ws.path(), SandboxMode::FullAccess, &cancel);

    let cmd = if cfg!(windows) {
        format!(
            "type \"{}\" & ping -n 3 127.0.0.1 >nul",
            payload_path.display()
        )
    } else {
        format!("cat '{}' && sleep 1", payload_path.display())
    };
    let started = run(
        registry.get("execute_command").unwrap(),
        &serde_json::json!({ "command": cmd, "background": true }).to_string(),
        &ctx,
    )
    .await;
    assert!(!started.is_error);
    let job_id = started
        .text
        .trim()
        .strip_prefix("started background job ")
        .unwrap()
        .to_owned();

    // 确认 24576 字节溢出日志已真实落盘，随后直接在 Tokio 异步工作线程上同步 drop(registry)
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let out = run(
            registry.get("read_job_output").unwrap(),
            &serde_json::json!({ "jobId": job_id }).to_string(),
            &ctx,
        )
        .await;
        if out.text.contains("full log") {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
    assert!(jobs_root.exists());

    drop(registry);

    let clean_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while jobs_root.exists() {
        assert!(
            tokio::time::Instant::now() < clean_deadline,
            "dropping ShellJobManager / registered shell tools must reap collectors and clean jobs_root"
        );
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
}

#[tokio::test]
async fn dropping_unclaimed_commit_future_before_or_after_worker_publish_reaps_job_and_process() {
    let ws = tempdir().unwrap();
    let data = tempdir().unwrap();
    let manager = Arc::new(ShellJobManager::new(data.path().join("jobs")));
    let policy = ExecutionPolicy::new(ws.path(), SandboxMode::FullAccess, NetworkAccess::Enabled);

    let delayed_marker = ws.path().join("unclaimed_should_not_exist.txt");
    let cmd = if cfg!(windows) {
        format!(
            "ping -n 3 127.0.0.1 >nul & echo leaked > \"{}\"",
            delayed_marker.display()
        )
    } else {
        format!("sleep 1.2 && echo leaked > '{}'", delayed_marker.display())
    };
    let (program, flag) = if cfg!(windows) {
        ("cmd.exe", "/C")
    } else {
        ("sh", "-c")
    };
    let make_spec = || sandbox::SpawnSpec {
        program: program.to_owned(),
        args: vec![flag.to_owned(), cmd.clone()],
        cwd: ws.path().to_path_buf(),
        env_overrides: std::collections::BTreeMap::new(),
        stdin: sandbox::StdinMode::Null,
    };

    // 场景 A：阻塞线程已完成 Active 发布，但调用方未再次 poll 领取 ID 即直接析构 Future
    let slot_published = manager.reserve_slot("s-unclaimed").unwrap();
    let published_id = slot_published.job_id().to_owned();
    let child_a = sandbox::spawn_process(&make_spec(), &policy, "s-unclaimed").unwrap();
    let spill_unclaimed = manager.session_spill_dir("s-unclaimed");
    let fut_a = slot_published.commit(
        SandboxMode::FullAccess,
        child_a,
        &spill_unclaimed,
        &CancellationToken::new(),
    );
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    drop(fut_a);

    // 场景 B：Future 零轮询直接丢弃（无 cancel 信号亦必须自动回收槽位与子进程）
    let slot_unpolled = manager.reserve_slot("s-unclaimed").unwrap();
    let unpolled_id = slot_unpolled.job_id().to_owned();
    let child_b = sandbox::spawn_process(&make_spec(), &policy, "s-unclaimed").unwrap();
    drop(slot_unpolled.commit(
        SandboxMode::FullAccess,
        child_b,
        &spill_unclaimed,
        &CancellationToken::new(),
    ));

    // 等待异步回收线程完成整树查杀与表项清理，确认无残留 Running 作业且子进程未写出延迟标记
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    loop {
        let gone_a = manager
            .read_job_output("s-unclaimed", &published_id, 0, &CancellationToken::new())
            .await
            .is_err();
        let gone_b = manager
            .read_job_output("s-unclaimed", &unpolled_id, 0, &CancellationToken::new())
            .await
            .is_err();
        if gone_a && gone_b {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "unclaimed background jobs were not automatically reaped"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    tokio::time::sleep(std::time::Duration::from_millis(1350)).await;
    assert!(
        !delayed_marker.exists(),
        "unclaimed background child process must be killed before writing workspace marker"
    );
}

#[tokio::test]
async fn peer_shell_registries_sharing_jobs_root_preserve_live_instance_spill_logs_on_drop() {
    let ws = tempdir().unwrap();
    let data = tempdir().unwrap();
    let shared_jobs_root = data.path().join("jobs");
    let payload_path = ws.path().join("spilled_peer_24k.txt");
    std::fs::write(&payload_path, "M".repeat(24 * 1024)).unwrap();

    let build_reg = || {
        let mut b = tool::ToolRegistry::builder();
        crate::register_shell_tools(&mut b, data.path());
        b.build()
    };
    let reg_a = build_reg();
    let reg_b = build_reg();
    let reg_idle = build_reg();

    let cancel = CancellationToken::new();
    let ctx = shell_context(ws.path(), SandboxMode::FullAccess, &cancel);
    let cmd = if cfg!(windows) {
        format!("type \"{}\"", payload_path.display())
    } else {
        format!("cat '{}'", payload_path.display())
    };

    // A 与 B 在共享 jobs_root 与同会话 ID 下各自产生 24576 字节前台溢出日志
    let out_a = run(
        reg_a.get("execute_command").unwrap(),
        &serde_json::json!({ "command": cmd }).to_string(),
        &ctx,
    )
    .await;
    let out_b = run(
        reg_b.get("execute_command").unwrap(),
        &serde_json::json!({ "command": cmd }).to_string(),
        &ctx,
    )
    .await;
    let extract_log = |text: &str| -> std::path::PathBuf {
        let marker = "full log: ";
        let start = text.find(marker).unwrap() + marker.len();
        let end = text[start..].find(']').unwrap() + start;
        std::path::PathBuf::from(&text[start..end])
    };
    let log_a = extract_log(&out_a.text);
    let log_b = extract_log(&out_b.text);
    assert_eq!(std::fs::metadata(&log_a).unwrap().len(), 24 * 1024);
    assert_eq!(std::fs::metadata(&log_b).unwrap().len(), 24 * 1024);

    // 1. 空闲实例析构：不得影响 A 与 B 的在用日志
    drop(reg_idle);
    tokio::time::sleep(std::time::Duration::from_millis(80)).await;
    assert!(log_a.exists());
    assert!(log_b.exists());

    // 2. B 实例析构：仅回收 B 自身拥有的 log_b，A 的在用 log_a 必须完好保留
    drop(reg_b);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while log_b.exists() {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(60)).await;
    assert_eq!(std::fs::metadata(&log_a).unwrap().len(), 24 * 1024);

    // 3. A 最后析构：log_a 与已空的会话目录/jobs_root 一并回收干净
    drop(reg_a);
    let final_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
    while shared_jobs_root.exists() {
        assert!(tokio::time::Instant::now() < final_deadline);
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
}

#[test]
fn single_blocking_thread_runtime_kills_cancelled_foreground_command_immediately() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap();

    rt.block_on(async {
        let ws = tempdir().unwrap();
        let data = tempdir().unwrap();
        let mut builder = tool::ToolRegistry::builder();
        crate::register_shell_tools(&mut builder, data.path());
        let registry = builder.build();
        let exec_tool = registry.get("execute_command").unwrap();

        let started_flag = ws.path().join("fg_started.flag");
        let late_flag = ws.path().join("fg_after_700ms.flag");
        let cmd = if cfg!(windows) {
            format!(
                "echo go > \"{}\" & ping -n 2 127.0.0.1 >nul & echo late > \"{}\"",
                started_flag.display(),
                late_flag.display()
            )
        } else {
            format!(
                "echo go > '{}' && sleep 0.7 && echo late > '{}'",
                started_flag.display(),
                late_flag.display()
            )
        };

            let cancel = CancellationToken::new();
        let ctx = shell_context(ws.path(),SandboxMode::FullAccess,&cancel);

        let cancel_trigger = cancel.clone();
        let started_watch = started_flag.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
            while !started_watch.exists() {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
            cancel_trigger.cancel();
        });

        let out = run(exec_tool,
                &serde_json::json!({ "command": cmd }).to_string(),
                &ctx,
            )
            .await;
        assert!(out.is_error);

        tokio::time::sleep(std::time::Duration::from_millis(1_150)).await;
        assert!(
            !late_flag.exists(),
            "foreground child must be terminated immediately on cancel even under max_blocking_threads(1)"
        );
    });
}

#[tokio::test]
async fn dropping_foreground_command_future_after_spill_kills_child_and_reaps_unclaimed_log() {
    let ws = tempdir().unwrap();
    let data = tempdir().unwrap();
    let jobs_root = data.path().join("jobs");
    let payload_path = ws.path().join("fg_drop_24k.txt");
    std::fs::write(&payload_path, "D".repeat(24 * 1024)).unwrap();

    let mut builder = tool::ToolRegistry::builder();
    crate::register_shell_tools(&mut builder, data.path());
    let registry = builder.build();
    let exec_tool = registry.get("execute_command").unwrap();

    let late_flag = ws.path().join("fg_drop_late.flag");
    let cmd = if cfg!(windows) {
        format!(
            "type \"{}\" & ping -n 3 127.0.0.1 >nul & echo leaked > \"{}\"",
            payload_path.display(),
            late_flag.display()
        )
    } else {
        format!(
            "cat '{}' && sleep 1.2 && echo leaked > '{}'",
            payload_path.display(),
            late_flag.display()
        )
    };

    let cancel = CancellationToken::new();
    let ctx = shell_context(ws.path(), SandboxMode::FullAccess, &cancel);
    let spill_dir = jobs_root.join("s-shell");

    let args = serde_json::json!({ "command": cmd }).to_string();
    {
        let mut fut = Box::pin(run(exec_tool, &args, &ctx));
        let wait_for_spill = async {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(4);
            loop {
                let has_log = std::fs::read_dir(&spill_dir)
                    .ok()
                    .into_iter()
                    .flatten()
                    .flatten()
                    .any(|entry| entry.path().is_file());
                if has_log {
                    break;
                }
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        };
        tokio::select! {
            _ = &mut fut => panic!("foreground command should still be sleeping when dropped"),
            () = wait_for_spill => {}
        }
        // 不触发 ctx.cancel()，直接析构 execute_command Future：必须自动查杀进程树并清理未移交的 fg-*.log
    }

    let clean_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(4);
    while spill_dir.exists() {
        assert!(
            tokio::time::Instant::now() < clean_deadline,
            "unclaimed foreground spill file and empty session spill directory must be cleaned on Future drop"
        );
        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(1_350)).await;
    assert!(
        !late_flag.exists(),
        "dropping foreground execute_command Future must kill child tree before delayed write"
    );
}
