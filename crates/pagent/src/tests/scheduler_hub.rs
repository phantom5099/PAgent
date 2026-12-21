use std::{
    fs,
    future::Future,
    path::Path,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use agent::{Frame, SpawnSubagentInput, SubscriberKind};
use llm::{CompletionRequest, CompletionResponse, DeltaSink, LlmError, ModelClient, StreamDelta};
use scheduler::{CreateAutomationInput, CronExpr, UpdateAutomationInput};
use session::{
    PermissionMode, SessionLocator, SessionStore, StoredPart, TranscriptRecord, TurnId, UserSource,
    WorkspacePath,
};
use tempfile::tempdir;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::{
    config::load_app_config,
    runtime::{AssembledRuntime, assemble_runtime_with_model},
};

struct CountingAutoModel {
    completed: AtomicUsize,
    notify: Notify,
    gate_enabled: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl CountingAutoModel {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            completed: AtomicUsize::new(0),
            notify: Notify::new(),
            gate_enabled: AtomicBool::new(false),
            entered: Notify::new(),
            release: Notify::new(),
        })
    }

    async fn wait_for_count(&self, target: usize) {
        loop {
            let notified = self.notify.notified();
            if self.completed.load(Ordering::SeqCst) >= target {
                return;
            }
            tokio::time::timeout(Duration::from_secs(5), notified)
                .await
                .expect("timed out waiting for scheduled headless turn completion");
        }
    }
}

impl ModelClient for CountingAutoModel {
    fn stream_completion<'a>(
        &'a self,
        _request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let gated = self.gate_enabled.load(Ordering::SeqCst);
        Box::pin(async move {
            if gated {
                self.entered.notify_waiters();
                tokio::select! {
                    () = cancel.cancelled() => return Err(LlmError::Cancelled),
                    () = self.release.notified() => {}
                }
            }
            on_delta(StreamDelta::Text("automated ok".to_owned()));
            self.completed.fetch_add(1, Ordering::SeqCst);
            self.notify.notify_waiters();
            Ok(CompletionResponse {
                text: "automated ok".to_owned(),
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
        })
    }
}

fn build_runtime(data_dir: &Path, model: Arc<CountingAutoModel>) -> AssembledRuntime {
    let cfg = load_app_config(Some(data_dir)).unwrap();
    assemble_runtime_with_model(&cfg, model).unwrap()
}

async fn align_away_from_utc_minute_boundary() {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let rem = secs % 60;
    if rem >= 53 {
        tokio::time::sleep(Duration::from_secs(60 - rem) + Duration::from_millis(100)).await;
    }
}

async fn run_one_background_tick(assembled: &AssembledRuntime) {
    let shutdown = CancellationToken::new();
    let loop_handle = assembled
        .scheduler()
        .spawn_background_loop(shutdown.clone());
    tokio::time::sleep(Duration::from_millis(50)).await;
    shutdown.cancel();
    loop_handle.await.unwrap();
}

#[tokio::test]
async fn scheduler_persists_crud_dedupes_same_minute_and_triggers_headless_session() {
    align_away_from_utc_minute_boundary().await;
    let data = tempdir().unwrap();
    fs::write(
        data.path().join("hooks.yaml"),
        "hooks:\n  - event: user_prompt_submit\n    command: exit 2\n",
    )
    .unwrap();
    let ws = tempdir().unwrap();
    let store = SessionStore::new(data.path());
    let model = CountingAutoModel::new();
    let assembled = build_runtime(data.path(), Arc::clone(&model));
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

    let created = assembled
        .scheduler()
        .create_automation(CreateAutomationInput {
            name: "daily-check".to_owned(),
            cron: CronExpr::parse("* * * * *").unwrap(),
            cwd: cwd.clone(),
            prompt: "check repository health".to_owned(),
            model: None,
            permission_mode: PermissionMode::ReadOnly,
            enabled: true,
        })
        .unwrap();

    // 重新通过生产组合根装载磁盘文件后任务持久化完整
    let reloaded = build_runtime(data.path(), Arc::clone(&model));
    assert_eq!(reloaded.scheduler().list_automations().len(), 1);
    assert_eq!(reloaded.scheduler().list_automations()[0].id, created.id);
    reloaded.hub().shutdown_all().await;

    // 同一实例在同一 UTC 分钟内连续启动多次后台巡检只自动执行一次
    let shutdown1 = CancellationToken::new();
    let loop1 = assembled
        .scheduler()
        .spawn_background_loop(shutdown1.clone());
    model.wait_for_count(1).await;
    shutdown1.cancel();
    loop1.await.unwrap();

    run_one_background_tick(&assembled).await;
    assert_eq!(store.reader().list(&cwd).unwrap().len(), 1);

    // 手动触发创建无人值守会话并更新元数据
    let triggered = assembled
        .scheduler()
        .trigger_now(&created.id)
        .await
        .unwrap();
    assert_ne!(triggered.session_id, "");
    model.wait_for_count(2).await;
    let sessions = store.reader().list(&cwd).unwrap();
    assert_eq!(sessions.len(), 2);
    for summary in &sessions {
        assert_eq!(summary.title, "[auto] daily-check");
        assert_eq!(summary.permission_mode, created.permission_mode);
        assert_eq!(summary.model, assembled.default_model());
        let loc = SessionLocator::root(cwd.clone(), summary.session_id.clone());
        assert_eq!(
            store.load_session(&loc).unwrap().meta.interaction,
            session::SessionInteraction::Unattended
        );
    }

    let updated = assembled
        .scheduler()
        .update_automation(
            &created.id,
            UpdateAutomationInput {
                name: "daily-check-v2".to_owned(),
                cron: CronExpr::parse("0 9 * * 1-5").unwrap(),
                cwd,
                prompt: "updated prompt".to_owned(),
                model: Some("openai/gpt-5.4".to_owned()),
                permission_mode: PermissionMode::Workspace,
                enabled: true,
            },
        )
        .unwrap();
    assert_eq!(updated.name, "daily-check-v2");
    assert!(
        !assembled
            .scheduler()
            .set_enabled(&created.id, false)
            .unwrap()
            .enabled
    );
    assembled
        .scheduler()
        .delete_automation(&created.id)
        .unwrap();
    assert_eq!(assembled.scheduler().list_automations().len(), 0);
    assembled.hub().shutdown_all().await;
}

#[tokio::test]
async fn scheduler_deduplicates_same_utc_minute_across_restart_and_fires_next_matching_day() {
    align_away_from_utc_minute_boundary().await;
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let store = SessionStore::new(data.path());
    let model = CountingAutoModel::new();
    let assembled = build_runtime(data.path(), Arc::clone(&model));
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

    let created = assembled
        .scheduler()
        .create_automation(CreateAutomationInput {
            name: "restart-dedup".to_owned(),
            cron: CronExpr::parse("* * * * *").unwrap(),
            cwd: cwd.clone(),
            prompt: "scheduled check".to_owned(),
            model: Some("deepseek/deepseek-flash".to_owned()),
            permission_mode: PermissionMode::ReadOnly,
            enabled: true,
        })
        .unwrap();

    // 手动触发不得占据同一分钟的定时去重槽位
    let manual = assembled
        .scheduler()
        .trigger_now(&created.id)
        .await
        .unwrap();
    model.wait_for_count(1).await;

    let shutdown1 = CancellationToken::new();
    let loop1 = assembled
        .scheduler()
        .spawn_background_loop(shutdown1.clone());
    model.wait_for_count(2).await;
    shutdown1.cancel();
    loop1.await.unwrap();

    let scheduled_sid = assembled.scheduler().list_automations()[0]
        .last_session_id
        .clone()
        .unwrap();
    assert_ne!(scheduled_sid, manual.session_id);

    // 本实例及模拟进程重启后的新实例在同一 UTC 分钟内均不再重复触发
    run_one_background_tick(&assembled).await;
    assembled.hub().shutdown_all().await;
    drop(assembled);

    let restarted = build_runtime(data.path(), Arc::clone(&model));
    run_one_background_tick(&restarted).await;
    assert_eq!(store.reader().list(&cwd).unwrap().len(), 2);
    restarted.hub().shutdown_all().await;
    drop(restarted);

    // 将落盘认领回拨一个自然日（1440 分钟）后重启，下一个匹配日正常恢复自动触发
    let file_path = data.path().join("automations.json");
    let mut doc: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&file_path).unwrap()).unwrap();
    let prev_minute = doc["automations"][0]["lastFiredMinute"].as_u64().unwrap();
    doc["automations"][0]["lastFiredMinute"] = serde_json::json!(prev_minute.saturating_sub(1440));
    fs::write(&file_path, serde_json::to_string_pretty(&doc).unwrap()).unwrap();

    let next_day = build_runtime(data.path(), Arc::clone(&model));
    let shutdown3 = CancellationToken::new();
    let loop3 = next_day
        .scheduler()
        .spawn_background_loop(shutdown3.clone());
    model.wait_for_count(3).await;
    shutdown3.cancel();
    loop3.await.unwrap();
    let sessions = store.reader().list(&cwd).unwrap();
    assert_eq!(sessions.len(), 3);
    for session in &sessions {
        assert_eq!(Some(&session.model), created.model.as_ref());
    }
    next_day.hub().shutdown_all().await;
}

#[test]
fn shutdown_while_due_worker_is_queued_never_persists_unfired_claim_and_drains_claimed_job() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        align_away_from_utc_minute_boundary().await;
        let data = tempdir().unwrap();
        let ws = tempdir().unwrap();
        let store = SessionStore::new(data.path());
        let model = CountingAutoModel::new();
        let assembled = build_runtime(data.path(), Arc::clone(&model));
        let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

        assembled
            .scheduler()
            .create_automation(CreateAutomationInput {
                name: "queued-shutdown".to_owned(),
                cron: CronExpr::parse("* * * * *").unwrap(),
                cwd: cwd.clone(),
                prompt: "run on restart".to_owned(),
                model: None,
                permission_mode: PermissionMode::ReadOnly,
                enabled: true,
            })
            .unwrap();

        // 占满唯一阻塞线程，启动后台循环并在 FIFO 阻塞队列后插入栅栏，证明到期认领已入队但尚未写盘
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            locked_tx.send(()).unwrap();
            release_rx.blocking_recv().unwrap();
        });
        locked_rx.await.unwrap();

        let shutdown = CancellationToken::new();
        let queued_loop = assembled
            .scheduler()
            .spawn_background_loop(shutdown.clone());
        tokio::time::sleep(Duration::from_millis(30)).await;
        let fifo_barrier = tokio::task::spawn_blocking(|| {});

        shutdown.cancel();
        release_tx.send(()).unwrap();
        blocker.await.unwrap();
        fifo_barrier.await.unwrap();
        queued_loop.await.unwrap();

        assert_eq!(store.reader().list(&cwd).unwrap().len(), 0);
        let raw_before = fs::read_to_string(data.path().join("automations.json")).unwrap();
        assert!(!raw_before.contains("lastFiredMinute"));
        assembled.hub().shutdown_all().await;
        drop(assembled);

        // 同分钟重启未留下幽灵认领，且已认领作业在收到关停后仍完整落盘并跑完
        model.gate_enabled.store(true, Ordering::SeqCst);
        let restarted = build_runtime(data.path(), Arc::clone(&model));
        let shutdown2 = CancellationToken::new();
        let entered_fut = model.entered.notified();
        let restarted_loop = restarted
            .scheduler()
            .spawn_background_loop(shutdown2.clone());
        tokio::time::timeout(Duration::from_secs(5), entered_fut)
            .await
            .unwrap();

        shutdown2.cancel();
        restarted_loop.await.unwrap();
        model.release.notify_waiters();
        model.wait_for_count(1).await;

        assert_eq!(store.reader().list(&cwd).unwrap().len(), 1);
        assert!(
            restarted.scheduler().list_automations()[0]
                .last_session_id
                .is_some()
        );
        restarted.hub().shutdown_all().await;
    });
}

#[test]
fn manual_trigger_cancel_when_queued_or_after_session_file_write_leaves_zero_orphan_sessions() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let data = tempdir().unwrap();
        let ws = tempdir().unwrap();
        let store = SessionStore::new(data.path());
        let model = CountingAutoModel::new();
        let assembled = build_runtime(data.path(), Arc::clone(&model));
        let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

        let created = assembled
            .scheduler()
            .create_automation(CreateAutomationInput {
                name: "manual-cancel".to_owned(),
                cron: CronExpr::parse("0 0 1 1 *").unwrap(),
                cwd: cwd.clone(),
                prompt: "manual check".to_owned(),
                model: None,
                permission_mode: PermissionMode::ReadOnly,
                enabled: false,
            })
            .unwrap();

        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            locked_tx.send(()).unwrap();
            release_rx.blocking_recv().unwrap();
        });
        locked_rx.await.unwrap();

        let mut queued_fut = Box::pin(assembled.scheduler().trigger_now(&created.id));
        tokio::select! {
            biased;
            _ = &mut queued_fut => panic!("trigger_now must stay pending while blocking pool is full"),
            () = async {
                tokio::task::yield_now().await;
                tokio::task::yield_now().await;
            } => {}
        }
        drop(queued_fut);
        let fifo_barrier = tokio::task::spawn_blocking(|| {});
        release_tx.send(()).unwrap();
        blocker.await.unwrap();
        fifo_barrier.await.unwrap();
        tokio::task::yield_now().await;
        assert_eq!(store.reader().list(&cwd).unwrap().len(), 0);

        let mut mid_fut = Box::pin(assembled.scheduler().trigger_now(&created.id));
        tokio::select! {
            biased;
            _ = &mut mid_fut => panic!("trigger_now must yield while spawn_blocking creates session"),
            () = tokio::task::yield_now() => {}
        }
        let create_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while store.reader().list(&cwd).unwrap().is_empty() {
            assert!(std::time::Instant::now() < create_deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        assert_eq!(store.reader().list(&cwd).unwrap().len(), 1);
        drop(mid_fut);

        let clean_deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        while !store.reader().list(&cwd).unwrap().is_empty() {
            assert!(tokio::time::Instant::now() < clean_deadline);
            tokio::task::yield_now().await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(model.completed.load(Ordering::SeqCst), 0);
        assert!(
            assembled.scheduler().list_automations()[0]
                .last_session_id
                .is_none()
        );
        assembled.hub().shutdown_all().await;
    });
}

#[test]
fn manual_trigger_cancel_after_external_write_preserves_session_without_sending_task() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let data = tempdir().unwrap();
        let ws = tempdir().unwrap();
        let store = SessionStore::new(data.path());
        let second_store = SessionStore::new(data.path());
        let model = CountingAutoModel::new();
        let assembled = build_runtime(data.path(), Arc::clone(&model));
        let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

        let created = assembled
            .scheduler()
            .create_automation(CreateAutomationInput {
                name: "preserve-touched-on-cancel".to_owned(),
                cron: CronExpr::parse("0 0 1 1 *").unwrap(),
                cwd: cwd.clone(),
                prompt: "automation prompt must not fire".to_owned(),
                model: None,
                permission_mode: PermissionMode::ReadOnly,
                enabled: false,
            })
            .unwrap();

        let mut mid_fut = Box::pin(assembled.scheduler().trigger_now(&created.id));
        tokio::select! {
            biased;
            _ = &mut mid_fut => panic!("trigger_now must yield while spawn_blocking creates session"),
            () = tokio::task::yield_now() => {}
        }
        let create_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while store.reader().list(&cwd).unwrap().is_empty() {
            assert!(std::time::Instant::now() < create_deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        let sessions = store.reader().list(&cwd).unwrap();
        assert_eq!(sessions.len(), 1);
        let locator = SessionLocator::root(cwd.clone(), sessions[0].session_id.clone());

        // 另一调用方在会话已发布到磁盘后立即写入用户记录并刷盘，随后原 trigger_now 被取消
        {
            let mut writer = second_store.open_writer(&locator).unwrap();
            writer
                .append(&TranscriptRecord::User {
                    turn_id: TurnId::FIRST,
                    source: UserSource::User,
                    content: vec![StoredPart::Text {
                        text: "written by external caller".to_owned(),
                    }],
                })
                .unwrap();
        }
        assert_eq!(second_store.load_session(&locator).unwrap().records.len(), 2);

        drop(mid_fut);
        for _ in 0..6 {
            tokio::task::yield_now().await;
            tokio::task::spawn_blocking(|| {}).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
        tokio::task::spawn_blocking(|| {}).await.unwrap();

        assert_eq!(model.completed.load(Ordering::SeqCst), 0);
        assert_eq!(second_store.reader().list(&cwd).unwrap().len(), 1);
        let loaded = second_store.load_session(&locator).unwrap();
        assert!(loaded.records.iter().any(|rec| matches!(
            rec,
            TranscriptRecord::User { content, .. }
                if content == &[StoredPart::Text {
                    text: "written by external caller".to_owned(),
                }]
        )));
        let renamed = assembled
            .hub()
            .rename_session(&locator, "still-live".to_owned())
            .await
            .unwrap();
        assert_eq!(renamed, "still-live");
        assembled.hub().shutdown_all().await;
    });
}

#[tokio::test]
async fn reclaim_untouched_session_reclaims_purely_subscribed_empty_session_and_preserves_spawned_child_tree()
 {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let store = SessionStore::new(data.path());
    let model = CountingAutoModel::new();
    model.gate_enabled.store(true, Ordering::SeqCst);
    let assembled = build_runtime(data.path(), Arc::clone(&model));
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

    // 1. 仅附着事件观察订阅但未发生任何转录写入或子会话预留的未发任务空会话仍必须被回收
    let observed_meta = assembled
        .hub()
        .create_session(session::CreateSessionInput {
            cwd: cwd.clone(),
            title: "purely-subscribed-empty".to_owned(),
            model: assembled.default_model().to_owned(),
            permission_mode: session::PermissionMode::ReadOnly,
        })
        .unwrap();
    let observed_locator = SessionLocator::root(cwd.clone(), observed_meta.session_id.clone());
    let mut sub = assembled
        .hub()
        .subscribe_events(&observed_locator, SubscriberKind::Interactive)
        .await
        .unwrap();
    assert!(matches!(sub.recv().await, Some(Frame::Snapshot { .. })));
    assert!(
        agent::reclaim_untouched_session(assembled.hub(), &observed_locator, observed_meta)
            .await
            .unwrap()
    );
    assert!(sub.recv().await.is_none());
    assert_eq!(store.reader().list(&cwd).unwrap().len(), 0);

    // 2. 对照：已派生子会话（或已有持久化写入）的会话在附着订阅时必须被完整保留
    let parent_meta = assembled
        .hub()
        .create_session(session::CreateSessionInput {
            cwd: cwd.clone(),
            title: "parent-with-child".to_owned(),
            model: assembled.default_model().to_owned(),
            permission_mode: session::PermissionMode::ReadOnly,
        })
        .unwrap();
    let parent_locator = SessionLocator::root(cwd, parent_meta.session_id.clone());
    let _parent_sub = assembled
        .hub()
        .subscribe_events(&parent_locator, SubscriberKind::Interactive)
        .await
        .unwrap();
    let spawned = assembled
        .hub()
        .spawn_subagent(
            &parent_locator,
            SpawnSubagentInput {
                name: Some("worker".to_owned()),
                description: "child job".to_owned(),
                prompt: "inspect repo".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();

    assert!(
        !agent::reclaim_untouched_session(assembled.hub(), &parent_locator, parent_meta)
            .await
            .unwrap()
    );
    let tree = assembled
        .hub()
        .list_tree_agents(&parent_locator, None)
        .await
        .unwrap();
    assert_eq!(tree.len(), 2);
    assert!(
        tree.iter()
            .any(|node| node.session_id == spawned.session_id)
    );
    model.release.notify_waiters();
    assembled.hub().shutdown_all().await;
}

#[test]
fn manual_trigger_send_message_writer_lock_failure_persists_session_id_and_error_across_reload() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let data = tempdir().unwrap();
        let ws = tempdir().unwrap();
        let store = SessionStore::new(data.path());
        let model = CountingAutoModel::new();
        let assembled = build_runtime(data.path(), Arc::clone(&model));
        let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

        let created = assembled
            .scheduler()
            .create_automation(CreateAutomationInput {
                name: "writer-locked-send-err".to_owned(),
                cron: CronExpr::parse("0 0 1 1 *").unwrap(),
                cwd: cwd.clone(),
                prompt: "check health".to_owned(),
                model: None,
                permission_mode: PermissionMode::ReadOnly,
                enabled: false,
            })
            .unwrap();

        let mut trigger_fut = Box::pin(assembled.scheduler().trigger_now(&created.id));
        tokio::select! {
            biased;
            _ = &mut trigger_fut => panic!("trigger_now must yield while spawn_blocking creates session"),
            () = tokio::task::yield_now() => {}
        }
        let create_deadline = std::time::Instant::now() + Duration::from_secs(3);
        while store.reader().list(&cwd).unwrap().is_empty() {
            assert!(std::time::Instant::now() < create_deadline);
            std::thread::sleep(Duration::from_millis(2));
        }
        let sessions = store.reader().list(&cwd).unwrap();
        assert_eq!(sessions.len(), 1);
        let created_sid = sessions[0].session_id.as_str().to_owned();
        let locator = SessionLocator::root(cwd.clone(), sessions[0].session_id.clone());

        // 持有真实排他旁路锁，迫使紧随其后的首条 send_message 因 WriterLocked 失败
        let held_writer = store.open_writer(&locator).unwrap();
        let err = trigger_fut.await.unwrap_err();
        drop(held_writer);
        assert!(matches!(
            err,
            scheduler::SchedulerError::Agent(agent::AgentError::SessionLocked { ref session_id })
                if session_id == &created_sid
        ));
        assert_eq!(model.completed.load(Ordering::SeqCst), 0);

        assembled.hub().shutdown_all().await;
        drop(assembled);

        // 从磁盘重新装载运行态，断言已创建会话 ID 与错误详情均已持久化
        let reloaded = build_runtime(data.path(), Arc::clone(&model));
        let recorded = &reloaded.scheduler().list_automations()[0];
        assert_eq!(recorded.last_session_id.as_deref(), Some(created_sid.as_str()));
        assert!(recorded.last_error.is_some());
        assert!(recorded.last_run_at_ms.is_some());
        reloaded.hub().shutdown_all().await;
    });
}
