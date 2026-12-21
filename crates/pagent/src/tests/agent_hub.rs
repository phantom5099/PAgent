use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use agent::{
    AgentError, CompactResult, EndOutcome, Frame, IncomingPart, MessageDelivery,
    PendingInteractionNotice, SendMessageInput, SendMessageOutcome, SessionHub,
    SessionRuntimeState, SubscriberKind, TurnDeps, TurnDepsInit, TurnFrame,
};
use approval::ApprovalOutcome;
use hook::HookRunner;
use llm::{
    CompletionRequest, CompletionResponse, DeltaSink, LlmError, ModelCatalog, ModelClient,
    StreamDelta, ToolCallRequest,
};
use session::{
    CreateSessionInput, PermissionMode, SessionLocator, SessionStore, StoredPart, TranscriptRecord,
    TurnId, UserSource, WorkspacePath,
};
use tempfile::tempdir;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tool::{PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistry, ToolSpec};

use super::auto_message;
use crate::interactions::{self, InteractionAnswer};

#[tokio::test]
async fn hot_permission_next_turn_model_switch_and_running_fork_do_not_interrupt_turn() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (model, started, gate) = GatedModel::blocking_first();
    let hub = build_hub(data.path(), model.clone());

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "Main".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let mut sub = start_headless_turn(&hub, &locator, "hi").await;
    started.notified().await;

    let scheduled = schedule_follow_ups(&hub, &locator, ["second", "third"]).await;
    let updates = [PermissionMode::Workspace, PermissionMode::ReadOnly];
    // 回合进行中改权限（热更新）、改模型（下一回合生效）与分叉会话均不得中断本回合
    for mode in updates {
        hub.set_permission_mode(&locator, mode).await.unwrap();
    }
    let next_model = "deepseek/deepseek-flash";
    hub.set_model(&locator, next_model.to_owned())
        .await
        .unwrap();
    let forked = hub.fork_session(&locator, None).await.unwrap();
    assert_ne!(forked.meta.session_id, *locator.session_id());
    assert_eq!(forked.meta.model, next_model);

    gate.notify_one();

    let mut changes = Vec::new();
    let mut queued = Vec::new();
    loop {
        let frame = next_frame(&mut sub).await;
        if let Frame::PermissionChanged { permission_mode } = frame {
            changes.push(permission_mode);
        } else if let Frame::InputScheduled { id } = frame {
            queued.push(id);
        } else if let Frame::End { outcome, .. } = frame {
            assert_eq!(outcome, EndOutcome::Completed);
            break;
        }
    }
    assert_eq!(changes, updates);
    assert_eq!(queued, scheduled);

    // 两项都在切换模型前排队，但分别在轮到自己时按新模型开局。
    let mut turn_id = TurnId::FIRST;
    for input_id in scheduled {
        turn_id = turn_id.next();
        assert_eq!(
            next_frame(&mut sub).await,
            Frame::Start {
                turn_id,
                input_id: Some(input_id)
            }
        );
        wait_for_completion(&mut sub, turn_id).await;
    }
    assert_eq!(
        *model.requests.lock().unwrap(),
        vec![
            (meta.model, 1),
            (next_model.to_owned(), 3),
            (next_model.to_owned(), 3)
        ]
    );
    let records = SessionStore::new(data.path())
        .load_session(&locator)
        .unwrap()
        .records;
    let users: Vec<_> = records
        .iter()
        .filter_map(|record| {
            if let TranscriptRecord::User {
                turn_id, content, ..
            } = record
                && let [StoredPart::Text { text }] = content.as_slice()
            {
                Some((turn_id.get(), text.as_str()))
            } else {
                None
            }
        })
        .collect();
    assert_eq!(users, [(1, "hi"), (2, "second"), (3, "third")]);
    hub.shutdown_all().await;
}

#[tokio::test]
async fn subscriber_disconnect_does_not_abort_turn_and_idle_refreshes_external_writes() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (model, started, gate) = GatedModel::blocking_first();
    let hub = build_hub(data.path(), model);

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "Disconnect".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let SendMessageOutcome::Started {
        subscription: Some(sub),
        ..
    } = hub
        .send_message(
            &locator,
            auto_message("turn 1", Some(SubscriberKind::Interactive)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };

    started.notified().await;
    // 丢弃订阅句柄（模拟前端断连），随后添加观察者并放行模型，验证回合正常完成而非被中止
    drop(sub);
    let mut observer = hub
        .subscribe_events(&locator, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(matches!(
        observer.recv().await,
        Some(Frame::Snapshot {
            state: SessionRuntimeState::Running { .. },
            permission_mode: PermissionMode::ReadOnly,
            pending_interaction: None,
            ..
        })
    ));

    gate.notify_one();
    let mut completed = false;
    while let Some(frame) = observer.recv().await {
        if let Frame::End { outcome, .. } = frame {
            assert_eq!(outcome, EndOutcome::Completed);
            completed = true;
            break;
        }
    }
    assert!(completed);

    // 模拟外部离线进程在 Idle 期间追加一条 Turn 2 记录
    {
        let mut ext_writer = SessionStore::new(data.path())
            .open_writer(&locator)
            .unwrap();
        ext_writer
            .append(&TranscriptRecord::User {
                turn_id: TurnId::FIRST.next(),
                content: vec![StoredPart::Text {
                    text: "offline turn 2".to_owned(),
                }],
                source: UserSource::User,
            })
            .unwrap();
    }

    // 先执行重命名再发新消息：必须先刷新外部指纹，分配 Turn 3 而非碰撞 Turn 2
    hub.rename_session(&locator, "Renamed After Offline".to_owned())
        .await
        .unwrap();
    let SendMessageOutcome::Started {
        turn_id,
        subscription: Some(mut sub3),
        ..
    } = hub
        .send_message(
            &locator,
            auto_message("turn 3", Some(SubscriberKind::Headless)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started for turn 3");
    };
    assert_eq!(turn_id, TurnId::FIRST.next().next());
    while let Some(frame) = sub3.recv().await {
        if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
}

#[tokio::test]
async fn abort_discards_unabsorbed_steers_and_conflict_rollback_stops_first() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (model, started, _gate) = GatedModel::blocking_first();
    let hub = build_hub(data.path(), model);

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "Steer & Rollback".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let mut observer = hub
        .subscribe_events(&locator, SubscriberKind::Interactive)
        .await
        .unwrap();
    assert_eq!(
        observer.recv().await,
        Some(Frame::Snapshot {
            state: SessionRuntimeState::Idle,
            permission_mode: PermissionMode::ReadOnly,
            pending_interaction: None,
            scheduled_ids: Vec::new(),
        })
    );

    let outcome = hub
        .send_message(&locator, auto_message("turn 1", None))
        .await
        .unwrap();
    assert!(matches!(outcome, SendMessageOutcome::Started { .. }));
    started.notified().await;

    let queued = hub
        .send_message(
            &locator,
            SendMessageInput {
                parts: vec![IncomingPart::Text("queued steer".to_owned())],
                input_id: Some("steer-1".to_owned()),
                delivery: MessageDelivery::Steer {
                    expected_turn_id: TurnId::FIRST,
                },
            },
        )
        .await
        .unwrap();
    assert!(
        matches!(queued, SendMessageOutcome::Queued { turn_id: TurnId::FIRST, input_id, .. } if input_id=="steer-1")
    );
    let scheduled = schedule_follow_ups(&hub, &locator, ["next"]).await;

    hub.rollback_context(&locator, TurnId::FIRST, "user rollback".to_owned())
        .await
        .unwrap();
    assert_eq!(
        SessionStore::new(data.path())
            .reader()
            .read_ui_turns(&locator)
            .unwrap(),
        []
    );

    let mut discarded = Vec::new();
    let mut saw_interrupted = false;
    while let Some(frame) = observer.recv().await {
        match frame {
            Frame::InputDiscarded { ids } => discarded.extend(ids),
            Frame::End { outcome, .. } => {
                assert_eq!(outcome, EndOutcome::Interrupted);
                saw_interrupted = true;
                break;
            }
            Frame::Snapshot { .. }
            | Frame::Start { .. }
            | Frame::InputScheduled { .. }
            | Frame::Turn(_)
            | Frame::InteractionRequested(_)
            | Frame::InteractionResolved { .. }
            | Frame::UserInput { .. }
            | Frame::PermissionChanged { .. }
            | Frame::ChildSession { .. } => {}
        }
    }
    assert_eq!(discarded.len(), 2);
    assert!(discarded.contains(&scheduled[0]));
    assert!(discarded.iter().any(|id| id == "steer-1"));
    assert!(saw_interrupted);

    let _writer = SessionStore::new(data.path())
        .open_writer(&locator)
        .unwrap();
}

#[tokio::test]
async fn idle_compaction_uses_configured_model_and_deleted_session_rejects_commands() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    std::fs::write(
        data.path().join("config.yaml"),
        "compactionModel: deepseek/deepseek-flash\n",
    )
    .unwrap();
    let cfg = crate::load_app_config(Some(data.path())).unwrap();
    let (model, _started, gate) = GatedModel::blocking_first();
    gate.notify_one();
    let runtime = crate::runtime::assemble_runtime_with_model(&cfg, model.clone()).unwrap();
    let hub = runtime.hub();

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "Compact & Delete".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let compact = hub.compact_session(&locator).await.unwrap();
    assert!(matches!(compact, CompactResult::Completed(_)));

    run_turn_to_end(hub, &locator, "first").await;
    run_turn_to_end(hub, &locator, "second").await;
    hub.compact_session(&locator).await.unwrap();
    {
        let requests = model.requests.lock().unwrap();
        let ids: Vec<_> = requests.iter().map(|(id, _)| id.as_str()).collect();
        let session_model = meta.model.as_str();
        assert_eq!(
            ids,
            [
                session_model,
                session_model,
                cfg.compaction_model().unwrap()
            ]
        );
    }

    hub.delete_session(&locator).await.unwrap();
    let err = hub
        .rename_session(&locator, "after delete".to_owned())
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::SessionDeleted { .. }));
}

#[tokio::test]
async fn blank_message_is_rejected_without_starting_turn() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (model, _started, gate) = GatedModel::blocking_first();
    gate.notify_one();
    let hub = build_hub(data.path(), model);

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "Blank".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let err = hub
        .send_message(&locator, auto_message("   \t\n ", None))
        .await
        .unwrap_err();
    assert!(matches!(err, AgentError::InvalidInput { .. }));
}

#[tokio::test]
async fn interaction_fails_closed_for_headless_and_resolves_for_interactive_subscriber() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    std::fs::write(
        data.path().join("hooks.yaml"),
        "hooks:\n  - event: permission_request\n    command: echo seen >> approvals.log && exit 2\n",
    ).unwrap();
    let mut tb = ToolRegistry::builder();
    tb.register(ApprovalRequestTool);
    let model = Arc::new(TwoStepToolModel {
        step: Mutex::new(0),
    });
    let hub = build_hub_with_tools(data.path(), model, tb.build());

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "Interact".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::Workspace,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    // 1. 仅 Headless 订阅者时立即 Fail-Closed 返回 Unavailable，绝不挂起
    let mut headless_sub = start_headless_turn(&hub, &locator, "headless run").await;
    let mut saw_unavailable_output = false;
    while let Some(frame) = headless_sub.recv().await {
        if let Frame::Turn(TurnFrame::ToolResult { output, .. }) = frame {
            assert_ne!(output, "call-0");
            saw_unavailable_output = true;
        } else if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
    assert!(saw_unavailable_output);

    // 2. Interactive 订阅者在线时收到 InteractionRequested，答复 AllowedOnce 后继续完成
    let SendMessageOutcome::Started {
        subscription: Some(mut ui_sub),
        ..
    } = hub
        .send_message(
            &locator,
            auto_message("interactive run", Some(SubscriberKind::Interactive)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };
    let mut saw_allowed_output = false;
    while let Some(frame) = ui_sub.recv().await {
        match frame {
            Frame::InteractionRequested(PendingInteractionNotice::Approval(req)) => {
                interactions::resolve(
                    &hub,
                    &locator,
                    req.id,
                    InteractionAnswer::Approval(ApprovalOutcome::AllowedOnce),
                )
                .await
                .unwrap();
            }
            Frame::Turn(TurnFrame::ToolResult { output, .. }) => {
                assert_eq!(output, "call-2");
                saw_allowed_output = true;
            }
            Frame::End { outcome, .. } => {
                assert_eq!(outcome, EndOutcome::Completed);
                break;
            }
            Frame::Snapshot { .. }
            | Frame::Start { .. }
            | Frame::InputScheduled { .. }
            | Frame::Turn(_)
            | Frame::InteractionRequested(PendingInteractionNotice::External { .. })
            | Frame::InteractionResolved { .. }
            | Frame::UserInput { .. }
            | Frame::InputDiscarded { .. }
            | Frame::PermissionChanged { .. }
            | Frame::ChildSession { .. } => {}
        }
    }
    assert!(saw_allowed_output);
    assert_eq!(
        std::fs::read_to_string(ws.path().join("approvals.log"))
            .unwrap()
            .lines()
            .count(),
        2
    );
}

#[tokio::test]
async fn lifecycle_skips_end_on_start_failure_and_cancelled_rollback_does_not_mutate() {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let started = Arc::new(Notify::new());
    let cancel_seen = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let model: Arc<dyn ModelClient> = Arc::new(HandshakeCancelModel {
        started: Arc::clone(&started),
        cancel_seen: Arc::clone(&cancel_seen),
        release: Arc::clone(&release),
        hold_first: AtomicBool::new(true),
    });
    let end_count = Arc::new(AtomicUsize::new(0));
    let hook = Arc::new(CountingLifecycleHook {
        fail_start: AtomicBool::new(true),
        end_count: Arc::clone(&end_count),
        deleted_ids: Arc::new(Mutex::new(Vec::new())),
    });
    let (_store, hub) = build_hub_with_hook(data.path(), &model, hook.clone());
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "CancelRollback".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let mut sub = start_headless_turn(&hub, &locator, "turn-1").await;
    started.notified().await;

    let before_ran = Arc::new(AtomicBool::new(false));
    let before_flag = Arc::clone(&before_ran);
    let rollback_hub = hub.clone();
    let rollback_loc = locator.clone();
    let rollback_handle = tokio::spawn(async move {
        agent::rollback_context_with(
            &rollback_hub,
            &rollback_loc,
            TurnId::FIRST,
            "cancelled restore".to_owned(),
            move |_, _| async move {
                before_flag.store(true, Ordering::SeqCst);
                Ok::<&'static str, &'static str>("commit-x")
            },
        )
        .await
    });
    cancel_seen.notified().await;
    rollback_handle.abort();
    assert!(rollback_handle.await.unwrap_err().is_cancelled());
    release.notify_one();
    while let Some(frame) = sub.recv().await {
        if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
    assert_eq!(end_count.load(Ordering::SeqCst), 0);
    assert!(!before_ran.load(Ordering::SeqCst));

    hook.fail_start.store(false, Ordering::SeqCst);
    let mut sub2 = start_headless_turn(&hub, &locator, "turn-2").await;
    while let Some(frame) = sub2.recv().await {
        if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
    assert_eq!(end_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn rollback_commits_after_caller_disconnects_and_preserves_monotonic_turn_ids() {
    use agent::RollbackWithError;

    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (gated, _started, gate) = GatedModel::blocking_first();
    gate.notify_one();
    let model: Arc<dyn ModelClient> = gated;
    let hub = build_hub(data.path(), Arc::clone(&model));
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "RollbackMonotonic".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let before_err = agent::rollback_context_with(
        &hub,
        &locator,
        TurnId::FIRST,
        "missing checkpoint".to_owned(),
        |_, _| async { Err::<String, &'static str>("checkpoint-missing") },
    )
    .await;
    assert!(matches!(
        before_err,
        Err(RollbackWithError::BeforePersist("checkpoint-missing"))
    ));

    // 连续运行 1、2、3 三个回合，随后回滚到回合 2，新回合在驻留 Hub 与冷重建 Hub 均严格从 4 起发号
    for expected in [1u64, 2, 3] {
        assert_eq!(
            run_turn_to_end(&hub, &locator, &format!("t-{expected}"))
                .await
                .get(),
            expected
        );
    }

    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (resume, released) = tokio::sync::oneshot::channel();
    let caller_hub = hub.clone();
    let caller_locator = locator.clone();
    let caller = tokio::spawn(async move {
        agent::rollback_context_with(
            &caller_hub,
            &caller_locator,
            TurnId::parse(2).unwrap(),
            "rollback to 2".to_owned(),
            move |_, _| async move {
                entered.send(()).unwrap();
                released.await
            },
        )
        .await
    });
    waiting.await.unwrap();
    let store = SessionStore::new(data.path());
    assert!(matches!(
        store.open_writer(&locator),
        Err(session::SessionError::WriterLocked { .. })
    ));
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    resume.send(()).unwrap();

    assert_eq!(run_turn_to_end(&hub, &locator, "t-4").await.get(), 4);
    hub.shutdown_all().await;

    let cold_hub = build_hub(data.path(), model);
    assert_eq!(run_turn_to_end(&cold_hub, &locator, "t-5").await.get(), 5);
    let turns = store.reader().read_ui_turns(&locator).unwrap();
    assert_eq!(
        turns
            .iter()
            .map(|turn| turn.turn_id.get())
            .collect::<Vec<_>>(),
        [1, 4, 5]
    );
    cold_hub.shutdown_all().await;
}

#[cfg(windows)]
#[tokio::test]
async fn rollback_commit_failure_preserves_hot_history_after_restoring_files() {
    use std::fs;

    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(SummaryGatedModel {
        summary_entered: Arc::new(Notify::new()),
        summary_release: Arc::new(Notify::new()),
        last_user_texts: Mutex::new(Vec::new()),
    });
    let hub = build_hub(data.path(), model.clone());
    let store = SessionStore::new(data.path());
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let (locator, _) = store
        .create_session(
            CreateSessionInput {
                cwd,
                title: "RollbackCommit".to_owned(),
                model: "openai/gpt-5.4".to_owned(),
                permission_mode: PermissionMode::Workspace,
            },
            session::SessionInteraction::Interactive,
        )
        .unwrap();
    let checkpoints = checkpoint::CheckpointStore::new(store.clone());
    let tracked = ws.path().join("app.txt");
    fs::write(&tracked, "before").unwrap();
    let baseline = checkpoints
        .begin_turn(&locator, TurnId::FIRST)
        .await
        .unwrap()
        .unwrap();
    run_turn_to_end(&hub, &locator, "retained").await;
    fs::write(&tracked, "after").unwrap();
    assert!(baseline.finish().await.unwrap());
    let transcript = store
        .project_root_dir(locator.cwd())
        .join("sessions")
        .join(format!("{}.jsonl", locator.session_id()));

    let result = agent::rollback_context_with(
        &hub,
        &locator,
        TurnId::FIRST,
        "restore".to_owned(),
        move |loc, id| async move {
            checkpoints.restore_checkpoint(&loc, id).await?;
            // Windows 强制执行数据文件锁。让锁随成功值活到转录提交结束。
            let lock = fs::File::open(transcript).unwrap();
            lock.try_lock().unwrap();
            Ok::<_, checkpoint::CheckpointError>(lock)
        },
    )
    .await;
    assert!(matches!(
        result,
        Err(agent::RollbackWithError::Commit(AgentError::Session(
            session::SessionError::Io { .. }
        )))
    ));
    assert_eq!(fs::read_to_string(tracked).unwrap(), "before");
    drop(store.open_writer(&locator).unwrap());
    assert_eq!(store.reader().read_ui_turns(&locator).unwrap().len(), 1);
    run_turn_to_end(&hub, &locator, "next").await;
    assert_eq!(*model.last_user_texts.lock().unwrap(), ["retained", "next"]);
}

#[tokio::test]
async fn locked_root_delete_preserves_subagents_and_lifecycle_artifacts() {
    use std::sync::atomic::{AtomicBool, AtomicUsize};

    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (model, _, _) = GatedModel::blocking_first();
    let model: Arc<dyn ModelClient> = model;
    let deleted_ids = Arc::new(Mutex::new(Vec::new()));
    let hook = Arc::new(CountingLifecycleHook {
        fail_start: AtomicBool::new(false),
        end_count: Arc::new(AtomicUsize::new(0)),
        deleted_ids: Arc::clone(&deleted_ids),
    });
    let (store, hub) = build_hub_with_hook(data.path(), &model, hook);
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "LockedDelete".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locked_loc = SessionLocator::root(cwd, meta.session_id);
    let child_loc = create_worker(&store, &locked_loc);

    // 子会话 ID 不代表同名的根会话，误删不能触发子会话的快照清理。
    let wrong_root = SessionLocator::root(child_loc.cwd().clone(), child_loc.session_id().clone());
    hub.delete_session(&wrong_root).await.unwrap();
    assert_eq!(*deleted_ids.lock().unwrap(), Vec::<String>::new());
    let writer_guard = store.open_writer(&locked_loc).unwrap();
    assert!(matches!(
        hub.delete_session(&locked_loc).await,
        Err(AgentError::SessionLocked { .. })
    ));
    assert_eq!(deleted_ids.lock().unwrap().len(), 0);
    assert!(store.load_session(&locked_loc).is_ok());
    assert!(store.load_session(&child_loc).is_ok());

    let mut sub = hub
        .subscribe_events(&locked_loc, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(matches!(next_frame(&mut sub).await, Frame::Snapshot { .. }));
    assert!(matches!(
        hub.delete_session(&locked_loc).await,
        Err(AgentError::SessionLocked { .. })
    ));
    assert_eq!(deleted_ids.lock().unwrap().len(), 0);
    assert!(store.load_session(&child_loc).is_ok());

    drop(writer_guard);
    // 删除未提交，旧订阅必须继续收到该会话成功写入的变更。
    let mode = PermissionMode::Workspace;
    let change = hub.set_permission_mode(&locked_loc, mode);
    tokio::time::timeout(Duration::from_secs(5), change)
        .await
        .unwrap()
        .unwrap();
    let event = next_frame(&mut sub).await;
    assert!(
        matches!(event, Frame::PermissionChanged { permission_mode } if permission_mode == mode)
    );
    let saved = store.load_session(&locked_loc).unwrap().meta;
    assert_eq!(saved.permission_mode, mode);
    #[cfg(windows)]
    {
        let path = store
            .project_root_dir(locked_loc.cwd())
            .join("sessions")
            .join(format!("{}.jsonl", locked_loc.session_id()));
        let _held = block_deletion(&path);
        let _child_sub = hub
            .subscribe_events(&child_loc, SubscriberKind::Headless)
            .await
            .unwrap();
        assert!(matches!(
            hub.delete_session(&locked_loc).await,
            Err(AgentError::Session(session::SessionError::Io { .. }))
        ));
        assert_eq!(
            *deleted_ids.lock().unwrap(),
            [child_loc.session_id().as_str()]
        );
        assert!(matches!(
            hub.rename_session(&child_loc, "gone".to_owned()).await,
            Err(AgentError::SessionDeleted { .. })
        ));
        assert!(store.load_session(&locked_loc).is_ok());
    }
    hub.delete_session(&locked_loc).await.unwrap();
    assert_eq!(
        *deleted_ids.lock().unwrap(),
        vec![
            child_loc.session_id().as_str().to_owned(),
            locked_loc.session_id().as_str().to_owned(),
        ]
    );
    assert!(store.load_session(&locked_loc).is_err());
    assert!(store.load_session(&child_loc).is_err());
}

#[cfg(windows)]
#[tokio::test]
async fn reclaim_notifies_once_even_if_removing_the_sidecar_fails() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let store = SessionStore::new(data.path());
    let (locator, meta) = store
        .create_session(
            CreateSessionInput {
                cwd: WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap(),
                title: "reclaim".to_owned(),
                model: "openai/gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            session::SessionInteraction::Interactive,
        )
        .unwrap();
    let (model, _, _) = GatedModel::blocking_first();
    let model: Arc<dyn ModelClient> = model;
    let deleted_ids = Arc::new(Mutex::new(Vec::new()));
    let hook = Arc::new(FailOneDeleteHook {
        fail_id: locator.session_id().as_str().to_owned(),
        seen: Arc::clone(&deleted_ids),
    });
    let (_, hub) = build_hub_with_hook(data.path(), &model, hook);
    drop(store.open_writer(&locator).unwrap());
    let path = store
        .project_root_dir(locator.cwd())
        .join("sessions")
        .join(format!("{}.lock", locator.session_id()));
    let held = block_deletion(&path);
    let result = agent::reclaim_untouched_session(&hub, &locator, meta).await;
    assert!(matches!(
        result,
        Err(AgentError::Internal { source, .. })
            if matches!(source.downcast_ref::<session::SessionError>(), Some(session::SessionError::Io { path: failed, .. }) if failed == &path)
    ));
    assert!(matches!(
        hub.rename_session(&locator, "gone".to_owned()).await,
        Err(AgentError::SessionDeleted { .. })
    ));
    assert_eq!(
        *deleted_ids.lock().unwrap(),
        [locator.session_id().as_str()]
    );
    drop(held);
    hub.delete_session(&locator).await.unwrap();
    assert!(!path.exists());
    assert_eq!(
        *deleted_ids.lock().unwrap(),
        [locator.session_id().as_str()]
    );
}

#[tokio::test]
async fn parallel_safe_tools_request_real_approvals_online_in_call_order() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let mut tb = ToolRegistry::builder();
    tb.register(ParallelApprovalTool);
    let model = Arc::new(TwoParallelCallsModel {
        step: Mutex::new(0),
    });
    let hub = build_hub_with_tools(data.path(), model, tb.build());

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "ParallelApprovalOnline".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let SendMessageOutcome::Started {
        subscription: Some(mut ui_sub),
        ..
    } = hub
        .send_message(
            &locator,
            auto_message("parallel online", Some(SubscriberKind::Interactive)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };

    let mut pending = Vec::new();
    let mut online_results = Vec::new();
    while let Some(frame) = ui_sub.recv().await {
        match frame {
            Frame::InteractionRequested(PendingInteractionNotice::Approval(req)) => {
                pending.push(req);
                if pending.len() == 2 {
                    let second = pending.remove(1);
                    let first = pending.remove(0);
                    let decision = |call_id: &str| {
                        if call_id.starts_with("p2-") {
                            ApprovalOutcome::Rejected
                        } else {
                            ApprovalOutcome::AllowedOnce
                        }
                    };
                    interactions::resolve(
                        &hub,
                        &locator,
                        second.id,
                        InteractionAnswer::Approval(decision(&second.call.id)),
                    )
                    .await
                    .unwrap();
                    interactions::resolve(
                        &hub,
                        &locator,
                        first.id,
                        InteractionAnswer::Approval(decision(&first.call.id)),
                    )
                    .await
                    .unwrap();
                }
            }
            Frame::Turn(TurnFrame::ToolResult {
                call_id, output, ..
            }) => {
                let executed = output == call_id;
                online_results.push((call_id, executed));
            }
            Frame::End { outcome, .. } => {
                assert_eq!(outcome, EndOutcome::Completed);
                break;
            }
            Frame::Snapshot { .. }
            | Frame::Start { .. }
            | Frame::InputScheduled { .. }
            | Frame::Turn(_)
            | Frame::InteractionRequested(PendingInteractionNotice::External { .. })
            | Frame::InteractionResolved { .. }
            | Frame::UserInput { .. }
            | Frame::InputDiscarded { .. }
            | Frame::PermissionChanged { .. }
            | Frame::ChildSession { .. } => {}
        }
    }
    assert_eq!(
        online_results,
        vec![("p1-0".to_owned(), true), ("p2-0".to_owned(), false)]
    );
}

#[tokio::test]
async fn parallel_safe_tools_fail_closed_offline_in_call_order() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let mut tb = ToolRegistry::builder();
    tb.register(ParallelApprovalTool);
    let model = Arc::new(TwoParallelCallsModel {
        step: Mutex::new(0),
    });
    let hub = build_hub_with_tools(data.path(), model, tb.build());

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "ParallelApprovalOffline".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let mut headless_sub = start_headless_turn(&hub, &locator, "parallel offline").await;
    let mut offline_results = Vec::new();
    while let Some(frame) = headless_sub.recv().await {
        if let Frame::Turn(TurnFrame::ToolResult {
            call_id, output, ..
        }) = frame
        {
            let executed = output == call_id;
            offline_results.push((call_id, executed));
        } else if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
    assert_eq!(
        offline_results,
        vec![("p1-0".to_owned(), false), ("p2-0".to_owned(), false)]
    );
}

#[tokio::test]
async fn late_joining_subscriber_receives_all_in_flight_approvals_without_duplicating_first() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let mut tb = ToolRegistry::builder();
    tb.register(ParallelApprovalTool);
    let model = Arc::new(TwoParallelCallsModel {
        step: Mutex::new(0),
    });
    let hub = build_hub_with_tools(data.path(), model, tb.build());

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "LateSubscriberMultiPending".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    let SendMessageOutcome::Started {
        subscription: Some(mut client_a),
        ..
    } = hub
        .send_message(
            &locator,
            auto_message("two pending", Some(SubscriberKind::Interactive)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };

    // 等待客户端 A 收到两条并发审批
    let mut pending = Vec::new();
    while pending.len() < 2 {
        if let Some(Frame::InteractionRequested(PendingInteractionNotice::Approval(req))) =
            client_a.recv().await
        {
            pending.push(req);
        }
    }

    // 客户端 B 此时接入，随后客户端 A 断开；B 必须在首帧 + 后续重放帧中拿到全部 2 条且不重复首项
    let mut client_b = hub
        .subscribe_events(&locator, SubscriberKind::Interactive)
        .await
        .unwrap();
    drop(client_a);

    let first_notice = match client_b.recv().await {
        Some(Frame::Snapshot {
            pending_interaction: Some(PendingInteractionNotice::Approval(req)),
            ..
        }) => req,
        other => panic!("expected Snapshot with first pending approval, got {other:?}"),
    };
    let second_notice = match client_b.recv().await {
        Some(Frame::InteractionRequested(PendingInteractionNotice::Approval(req))) => req,
        other => {
            panic!("expected replayed InteractionRequested for second approval, got {other:?}")
        }
    };
    assert_eq!(first_notice, pending[0]);
    assert_eq!(second_notice, pending[1]);
    assert_eq!(first_notice.call.arguments_json, r#"{ "index": 1 }"#);
    assert_eq!(second_notice.call.arguments_json, r#"{ "index": 2 }"#);

    for (id, outcome) in [
        (first_notice.id, ApprovalOutcome::AllowedOnce),
        (second_notice.id, ApprovalOutcome::Rejected),
    ] {
        interactions::resolve(&hub, &locator, id, InteractionAnswer::Approval(outcome))
            .await
            .unwrap();
    }

    let mut results = Vec::new();
    while let Some(frame) = client_b.recv().await {
        if let Frame::Turn(TurnFrame::ToolResult {
            call_id, output, ..
        }) = frame
        {
            let executed = output == call_id;
            results.push((call_id, executed));
        } else if matches!(
            frame,
            Frame::End {
                outcome: EndOutcome::Completed,
                ..
            }
        ) {
            break;
        }
    }
    assert_eq!(
        results,
        vec![("p1-0".to_owned(), true), ("p2-0".to_owned(), false)]
    );
}

#[tokio::test]
async fn wrong_cwd_cannot_hit_stop_or_delete_resident_session_in_other_workspace() {
    let data = tempdir().unwrap();
    let ws_real = tempdir().unwrap();
    let ws_wrong = tempdir().unwrap();
    let (model, started, gate) = GatedModel::blocking_first();
    let hub = build_hub(data.path(), model);

    let real_cwd = WorkspacePath::parse(ws_real.path().to_str().unwrap()).unwrap();
    let wrong_cwd = WorkspacePath::parse(ws_wrong.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: real_cwd.clone(),
            title: "RealWS".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let real_loc = SessionLocator::root(real_cwd, meta.session_id.clone());
    let wrong_loc = SessionLocator::root(wrong_cwd, meta.session_id);

    let mut sub = start_headless_turn(&hub, &real_loc, "stay running").await;
    started.notified().await;

    // 使用同 session_id 但错误 cwd 的定位器绝不能命中、中止或标记删除原工作区驻留会话
    assert!(matches!(
        hub.rename_session(&wrong_loc, "hijack".to_owned()).await,
        Err(AgentError::SessionNotFound { .. })
    ));
    assert!(matches!(
        hub.abort_turn(&wrong_loc).await,
        Err(AgentError::SessionNotFound { .. })
    ));
    hub.delete_session(&wrong_loc).await.unwrap();

    // 放行原工作区模型：原会话必须正常完成且磁盘文件完好
    gate.notify_one();
    let mut completed = false;
    while let Some(frame) = sub.recv().await {
        if let Frame::End { outcome, .. } = frame {
            assert_eq!(outcome, EndOutcome::Completed);
            completed = true;
            break;
        }
    }
    assert!(completed);
    assert!(
        SessionStore::new(data.path())
            .load_session(&real_loc)
            .is_ok()
    );
    assert_eq!(
        hub.rename_session(&real_loc, "StillAlive".to_owned())
            .await
            .unwrap(),
        "StillAlive"
    );
}

#[tokio::test]
async fn committed_tree_delete_finalizes_all_members_even_when_one_lifecycle_hook_fails() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (model, _, _) = GatedModel::blocking_first();
    let model: Arc<dyn ModelClient> = model;
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

    let pre_store = SessionStore::new(data.path());
    let (root_loc, _) = pre_store
        .create_session(
            CreateSessionInput {
                cwd,
                title: "TreeFailHook".to_owned(),
                model: "openai/gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            session::SessionInteraction::Interactive,
        )
        .unwrap();
    let child_loc = create_worker(&pre_store, &root_loc);

    let seen = Arc::new(Mutex::new(Vec::new()));
    let hook: Arc<dyn agent::SessionLifecycleHook> = Arc::new(FailOneDeleteHook {
        fail_id: child_loc.session_id().as_str().to_owned(),
        seen: Arc::clone(&seen),
    });
    let (_store, hub) = build_hub_with_hook(data.path(), &model, hook);

    // 子节点清理失败时，根节点的 actor 与生命周期清理仍必须全部执行完成
    let err = hub.delete_session(&root_loc).await.unwrap_err();
    assert!(matches!(err, AgentError::Internal { .. }));
    assert_eq!(
        *seen.lock().unwrap(),
        vec![
            child_loc.session_id().as_str().to_owned(),
            root_loc.session_id().as_str().to_owned(),
        ]
    );
    assert!(matches!(
        hub.rename_session(&root_loc, "after".to_owned()).await,
        Err(AgentError::SessionDeleted { .. })
    ));
}

fn create_worker(store: &SessionStore, root: &SessionLocator) -> SessionLocator {
    store
        .create_subagent_first_turn(
            session::CreateSubagentSessionInput {
                interaction: session::SessionInteraction::Interactive,
                session_id: session::SessionId::generate(),
                cwd: root.cwd().clone(),
                root_session_id: root.session_id().clone(),
                parent_session_id: root.session_id().clone(),
                full_path: session::AgentPath::parse("worker").unwrap(),
                description: "worker".to_owned(),
                model: "openai/gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            session::AgentPath::lead(),
            "seed task".to_owned(),
        )
        .unwrap()
        .0
}

#[cfg(windows)]
#[tokio::test]
async fn windows_case_variant_paths_share_same_running_actor() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (model, entered, release) = GatedModel::blocking_first();
    let model: Arc<dyn ModelClient> = model;
    let hub = build_hub(data.path(), model);

    let orig_str = ws.path().to_string_lossy().into_owned();
    let alt_case_str = if orig_str
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_uppercase)
    {
        orig_str.to_ascii_lowercase()
    } else {
        orig_str.to_ascii_uppercase()
    };
    let cwd_orig = WorkspacePath::parse(&orig_str).unwrap();
    let cwd_alt = WorkspacePath::parse(&alt_case_str).unwrap();
    assert_ne!(cwd_orig.as_str(), cwd_alt.as_str());

    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd_orig.clone(),
            title: "WinCase".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let loc_orig = SessionLocator::root(cwd_orig, meta.session_id.clone());
    let loc_alt = SessionLocator::root(cwd_alt, meta.session_id);

    let SendMessageOutcome::Started {
        turn_id,
        subscription: Some(_sub_orig),
        ..
    } = hub
        .send_message(
            &loc_orig,
            auto_message("hi", Some(SubscriberKind::Interactive)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };
    entered.notified().await;

    let mut sub_alt = hub
        .subscribe_events(&loc_alt, SubscriberKind::Headless)
        .await
        .unwrap();
    match sub_alt.recv().await {
        Some(Frame::Snapshot {
            state: SessionRuntimeState::Running { turn_id: got },
            ..
        }) => assert_eq!(got, turn_id),
        other => panic!("expected Running snapshot on Windows case-alias path, got {other:?}"),
    }

    release.notify_one();
    let mut saw_completed = false;
    while let Some(frame) = sub_alt.recv().await {
        if let Frame::End {
            outcome: EndOutcome::Completed,
            ..
        } = frame
        {
            saw_completed = true;
            break;
        }
    }
    assert!(saw_completed);
}

#[tokio::test]
async fn idle_compact_merges_concurrent_turn_written_by_peer_hub() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let summary_entered = Arc::new(Notify::new());
    let summary_release = Arc::new(Notify::new());
    let model_a = Arc::new(SummaryGatedModel {
        summary_entered: Arc::clone(&summary_entered),
        summary_release: Arc::clone(&summary_release),
        last_user_texts: Mutex::new(Vec::new()),
    });
    let hub_a = build_hub(data.path(), Arc::clone(&model_a) as Arc<dyn ModelClient>);
    let (peer_model, _s, peer_gate) = GatedModel::blocking_first();
    peer_gate.notify_one();
    let hub_b = build_hub(data.path(), peer_model);

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub_a
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "PeerCompact".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    run_turn_to_end(&hub_a, &locator, "turn-1-body").await;
    run_turn_to_end(&hub_a, &locator, "turn-2-body").await;

    let compact_task = tokio::spawn({
        let hub = hub_a.clone();
        let loc = locator.clone();
        async move { hub.compact_session(&loc).await.unwrap() }
    });
    summary_entered.notified().await;

    // Hub A 空闲压缩释放磁盘锁期间，Hub B 在同一转录上完成第 3 回合写入
    run_turn_to_end(&hub_b, &locator, "peer-turn-3-must-survive").await;

    summary_release.notify_one();
    let compact_res = compact_task.await.unwrap();
    assert!(matches!(compact_res, CompactResult::Completed(_)));

    // Hub A 结算压缩后不得将最新指纹错贴到旧窗口，第 4 回合必须看到第 3 回合内容
    run_turn_to_end(&hub_a, &locator, "turn-4-on-hub-a").await;
    let seen = model_a.last_user_texts.lock().unwrap().clone();
    assert!(
        seen.iter().any(|t| t.contains("peer-turn-3-must-survive")),
        "expected peer turn 3 to remain visible after concurrent idle compaction, got {seen:?}"
    );
}

#[tokio::test]
async fn idle_compact_rejects_stale_summary_when_peer_hub_rolls_back_covered_turns() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let summary_entered = Arc::new(Notify::new());
    let summary_release = Arc::new(Notify::new());
    let model_a = Arc::new(SummaryGatedModel {
        summary_entered: Arc::clone(&summary_entered),
        summary_release: Arc::clone(&summary_release),
        last_user_texts: Mutex::new(Vec::new()),
    });
    let hub_a = build_hub(data.path(), Arc::clone(&model_a) as Arc<dyn ModelClient>);
    let (peer_model, _s, peer_gate) = GatedModel::blocking_first();
    peer_gate.notify_one();
    let hub_b = build_hub(data.path(), peer_model);

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub_a
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "PeerRollbackDuringCompact".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = SessionLocator::root(cwd, meta.session_id);

    run_turn_to_end(&hub_a, &locator, "rolled-back-secret-decision").await;
    run_turn_to_end(&hub_a, &locator, "turn-2-body").await;

    let compact_task = tokio::spawn({
        let hub = hub_a.clone();
        let loc = locator.clone();
        async move { hub.compact_session(&loc).await.unwrap() }
    });
    summary_entered.notified().await;

    // Hub B 在 Hub A 生成摘要期间回滚 through 1，UI 与磁盘已清空
    let rb = hub_b
        .rollback_context(&locator, TurnId::FIRST, "rollback all".to_owned())
        .await
        .unwrap();

    summary_release.notify_one();
    let CompactResult::Completed(outcome) = compact_task.await.unwrap() else {
        panic!("expected idle Completed");
    };
    assert!(!outcome.did_compress);
    assert_eq!(outcome.prompt_estimate, rb.prompt_estimate);
    let store = SessionStore::new(data.path());
    assert_eq!(store.reader().read_ui_turns(&locator).unwrap(), []);

    // 热 Hub A 与冷新建 Hub C 在下一轮均不得看到已回滚的旧摘要或旧回合，且单调回合号推进至 3/4
    run_turn_to_end(&hub_a, &locator, "fresh-after-rollback").await;
    let hot_seen = model_a.last_user_texts.lock().unwrap().clone();
    assert_eq!(hot_seen, vec!["fresh-after-rollback".to_owned()]);

    let model_c = Arc::new(SummaryGatedModel {
        summary_entered: Arc::new(Notify::new()),
        summary_release: Arc::new(Notify::new()),
        last_user_texts: Mutex::new(Vec::new()),
    });
    let hub_c = build_hub(data.path(), Arc::clone(&model_c) as Arc<dyn ModelClient>);
    run_turn_to_end(&hub_c, &locator, "cold-hub-c-check").await;
    let ui_turns = store.reader().read_ui_turns(&locator).unwrap();
    assert_eq!(ui_turns.len(), 2);
    assert_eq!(ui_turns[0].turn_id.get(), 3);
    assert_eq!(ui_turns[1].turn_id.get(), 4);
    assert!(
        !store
            .load_session(&locator)
            .unwrap()
            .records
            .iter()
            .any(|r| matches!(r, TranscriptRecord::Summary { .. })),
        "stale summary must never be appended after concurrent rollback"
    );
}

struct GatedModel {
    gate: Arc<Notify>,
    started: Arc<Notify>,
    requests: Mutex<Vec<(String, usize)>>,
    block_first: Mutex<bool>,
}

impl GatedModel {
    fn blocking_first() -> (Arc<Self>, Arc<Notify>, Arc<Notify>) {
        let gate = Arc::new(Notify::new());
        let started = Arc::new(Notify::new());
        let model = Arc::new(Self {
            gate: gate.clone(),
            started: started.clone(),
            requests: Mutex::new(Vec::new()),
            block_first: Mutex::new(true),
        });
        (model, started, gate)
    }
}

impl ModelClient for GatedModel {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let modes = request.messages.iter().filter(|message| matches!(message, llm::ModelMessage::System {name: Some(name), ..} if name == "permission_mode")).count();
        self.requests
            .lock()
            .unwrap()
            .push((request.model_id.clone(), modes));
        let should_block = {
            let mut flag = self.block_first.lock().unwrap();
            let v = *flag;
            *flag = false;
            v
        };
        let gate = self.gate.clone();
        let started = self.started.clone();
        let model_name = request.model_id.clone();

        Box::pin(async move {
            if should_block {
                started.notify_one();
                tokio::select! {
                    () = cancel.cancelled() => return Err(LlmError::Cancelled),
                    () = gate.notified() => {}
                }
            }
            if cancel.is_cancelled() {
                return Err(LlmError::Cancelled);
            }
            let reply = format!("reply-from-{model_name}");
            on_delta(StreamDelta::Text(reply.clone()));
            Ok(CompletionResponse {
                text: reply,
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
        })
    }
}

fn build_hub(data_dir: &std::path::Path, model: Arc<dyn ModelClient>) -> SessionHub {
    build_hub_with_tools(data_dir, model, ToolRegistry::default())
}

fn build_hub_with_tools(
    data_dir: &std::path::Path,
    model: Arc<dyn ModelClient>,
    tools: ToolRegistry,
) -> SessionHub {
    let store = SessionStore::new(data_dir);
    let catalog = Arc::new(ModelCatalog::load_builtin().unwrap());
    let deps = TurnDeps::new(TurnDepsInit {
        model_client: model,
        catalog,
        store: store.clone(),
        compaction_model: None,
        tools,
        hooks: HookRunner::load_from_data_dir(data_dir).unwrap(),
        max_stop_continuations: 0,
        prompt_contributors: Vec::new(),
    });
    SessionHub::new(store, deps)
}

async fn wait_for_completion(sub: &mut agent::Subscription, expected: TurnId) {
    loop {
        if let Frame::End { turn_id, outcome } = next_frame(sub).await {
            assert_eq!(turn_id, expected);
            assert_eq!(outcome, EndOutcome::Completed);
            return;
        }
    }
}

async fn next_frame(sub: &mut agent::Subscription) -> Frame {
    tokio::time::timeout(Duration::from_secs(5), sub.recv())
        .await
        .unwrap()
        .unwrap()
}

struct ApprovalRequestTool;

impl Tool for ApprovalRequestTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "need_approval",
            description: "Requests approval once",
            parameters_schema_json: r#"{"type":"object"}"#,
            parallel_safe: false,
            modifies_files: false,
            accesses_network: true,
        }
    }

    fn prepare<'a>(
        &'a self,
        _arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move { ToolOutcome::ok(ctx.call_id()) })
    }
}

struct TwoStepToolModel {
    step: Mutex<usize>,
}

impl ModelClient for TwoStepToolModel {
    fn stream_completion<'a>(
        &'a self,
        _request: &'a CompletionRequest,
        _on_delta: DeltaSink<'a>,
        _cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let mut s = self.step.lock().unwrap();
        let cur = *s;
        *s += 1;
        drop(s);
        Box::pin(async move {
            if cur.is_multiple_of(2) {
                Ok(CompletionResponse {
                    text: String::new(),
                    reasoning: None,
                    tool_calls: vec![ToolCallRequest {
                        id: format!("call-{cur}"),
                        name: "need_approval".to_owned(),
                        arguments_json: "{}".to_owned(),
                    }],
                    usage: None,
                })
            } else {
                Ok(CompletionResponse {
                    text: "done".to_owned(),
                    reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                })
            }
        })
    }
}

struct CountingLifecycleHook {
    fail_start: std::sync::atomic::AtomicBool,
    end_count: Arc<std::sync::atomic::AtomicUsize>,
    deleted_ids: Arc<Mutex<Vec<String>>>,
}

impl agent::SessionLifecycleHook for CountingLifecycleHook {
    fn on_turn_start<'a>(
        &'a self,
        _locator: &'a SessionLocator,
        _turn_id: TurnId,
    ) -> Pin<Box<dyn Future<Output = Option<agent::TurnEndFuture>> + Send + 'a>> {
        let fail = self.fail_start.load(std::sync::atomic::Ordering::SeqCst);
        let end_count = Arc::clone(&self.end_count);
        Box::pin(async move {
            if fail {
                None
            } else {
                Some(Box::pin(async move {
                    end_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }) as agent::TurnEndFuture)
            }
        })
    }

    fn on_session_deleted<'a>(
        &'a self,
        locator: &'a SessionLocator,
    ) -> Pin<Box<dyn Future<Output = Result<(), agent::LifecycleError>> + Send + 'a>> {
        self.deleted_ids
            .lock()
            .unwrap()
            .push(locator.session_id().as_str().to_owned());
        Box::pin(async { Ok(()) })
    }
}

struct HandshakeCancelModel {
    started: Arc<Notify>,
    cancel_seen: Arc<Notify>,
    release: Arc<Notify>,
    hold_first: std::sync::atomic::AtomicBool,
}

impl ModelClient for HandshakeCancelModel {
    fn stream_completion<'a>(
        &'a self,
        _request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let hold = self
            .hold_first
            .swap(false, std::sync::atomic::Ordering::SeqCst);
        let started = Arc::clone(&self.started);
        let cancel_seen = Arc::clone(&self.cancel_seen);
        let release = Arc::clone(&self.release);
        Box::pin(async move {
            if hold {
                started.notify_one();
                cancel.cancelled().await;
                cancel_seen.notify_one();
                release.notified().await;
                return Err(LlmError::Cancelled);
            }
            on_delta(StreamDelta::Text("done".to_owned()));
            Ok(CompletionResponse {
                text: "done".to_owned(),
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
        })
    }
}

fn build_hub_with_hook(
    data_dir: &std::path::Path,
    model: &Arc<dyn ModelClient>,
    hook: Arc<dyn agent::SessionLifecycleHook>,
) -> (SessionStore, SessionHub) {
    let store = SessionStore::new(data_dir);
    let catalog = Arc::new(ModelCatalog::load_builtin().unwrap());
    let hub = SessionHub::new_cyclic(store.clone(), Some(hook), |_| {
        TurnDeps::new(TurnDepsInit {
            model_client: Arc::clone(model),
            catalog: catalog.clone(),
            store: store.clone(),
            compaction_model: None,
            tools: ToolRegistry::default(),
            hooks: HookRunner::default(),
            max_stop_continuations: 0,
            prompt_contributors: Vec::new(),
        })
    });
    (store, hub)
}

async fn start_headless_turn(
    hub: &SessionHub,
    locator: &SessionLocator,
    text: &str,
) -> agent::Subscription {
    let SendMessageOutcome::Started {
        subscription: Some(sub),
        ..
    } = hub
        .send_message(locator, auto_message(text, Some(SubscriberKind::Headless)))
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };
    sub
}

#[cfg(windows)]
fn block_deletion(path: &std::path::Path) -> std::fs::File {
    use std::os::windows::fs::OpenOptionsExt;

    // 允许读写和加锁，仅拒绝删除。
    std::fs::OpenOptions::new()
        .read(true)
        .share_mode(0x3)
        .open(path)
        .unwrap()
}

struct ParallelApprovalTool;

impl Tool for ParallelApprovalTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "parallel_read_approval",
            description: "ParallelSafe tool that requests a real approval",
            parameters_schema_json: r#"{"type":"object"}"#,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: true,
        }
    }

    fn prepare<'a>(
        &'a self,
        _arguments_json: &'a str,
        _ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        PreparedCall::plain(move |ctx| async move { ToolOutcome::ok(ctx.call_id()) })
    }
}

struct TwoParallelCallsModel {
    step: Mutex<usize>,
}

impl ModelClient for TwoParallelCallsModel {
    fn stream_completion<'a>(
        &'a self,
        _request: &'a CompletionRequest,
        _on_delta: DeltaSink<'a>,
        _cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let mut s = self.step.lock().unwrap();
        let cur = *s;
        *s += 1;
        drop(s);
        Box::pin(async move {
            if cur.is_multiple_of(2) {
                Ok(CompletionResponse {
                    text: String::new(),
                    reasoning: None,
                    tool_calls: vec![
                        ToolCallRequest {
                            id: format!("p1-{cur}"),
                            name: "parallel_read_approval".to_owned(),
                            arguments_json: r#"{ "index": 1 }"#.to_owned(),
                        },
                        ToolCallRequest {
                            id: format!("p2-{cur}"),
                            name: "parallel_read_approval".to_owned(),
                            arguments_json: r#"{ "index": 2 }"#.to_owned(),
                        },
                    ],
                    usage: None,
                })
            } else {
                Ok(CompletionResponse {
                    text: "done".to_owned(),
                    reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                })
            }
        })
    }
}

struct FailOneDeleteHook {
    fail_id: String,
    seen: Arc<Mutex<Vec<String>>>,
}

impl agent::SessionLifecycleHook for FailOneDeleteHook {
    fn on_turn_start<'a>(
        &'a self,
        _locator: &'a SessionLocator,
        _turn_id: TurnId,
    ) -> Pin<Box<dyn Future<Output = Option<agent::TurnEndFuture>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn on_session_deleted<'a>(
        &'a self,
        locator: &'a SessionLocator,
    ) -> Pin<Box<dyn Future<Output = Result<(), agent::LifecycleError>> + Send + 'a>> {
        let sid = locator.session_id().as_str().to_owned();
        self.seen.lock().unwrap().push(sid.clone());
        let should_fail = sid == self.fail_id;
        Box::pin(async move {
            if should_fail {
                Err(Box::new(std::io::Error::other("child cleanup boom")) as agent::LifecycleError)
            } else {
                Ok(())
            }
        })
    }
}

struct SummaryGatedModel {
    summary_entered: Arc<Notify>,
    summary_release: Arc<Notify>,
    last_user_texts: Mutex<Vec<String>>,
}

impl ModelClient for SummaryGatedModel {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        _cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let is_summary = request.tools.is_empty() && request.system.contains("summarizing earlier");
        if !is_summary {
            let texts: Vec<String> = request
                .messages
                .iter()
                .filter_map(|m| match m {
                    llm::ModelMessage::User { parts } => Some(parts),
                    llm::ModelMessage::System { .. }
                    | llm::ModelMessage::Assistant { .. }
                    | llm::ModelMessage::Tool { .. } => None,
                })
                .flatten()
                .filter_map(|p| match p {
                    llm::ContentPart::Text(t) => Some(t.clone()),
                    llm::ContentPart::Media { .. } => None,
                })
                .collect();
            *self.last_user_texts.lock().unwrap() = texts;
        }
        let entered = Arc::clone(&self.summary_entered);
        let release = Arc::clone(&self.summary_release);
        Box::pin(async move {
            if is_summary {
                entered.notify_one();
                release.notified().await;
            }
            let reply = if is_summary {
                "compact-summary".to_owned()
            } else {
                "turn-ok".to_owned()
            };
            on_delta(StreamDelta::Text(reply.clone()));
            Ok(CompletionResponse {
                text: reply,
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
        })
    }
}

async fn run_turn_to_end(hub: &SessionHub, locator: &SessionLocator, text: &str) -> TurnId {
    let SendMessageOutcome::Started {
        turn_id,
        subscription: Some(mut sub),
        ..
    } = hub
        .send_message(
            locator,
            auto_message(text, Some(SubscriberKind::Interactive)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };
    while let Some(frame) = sub.recv().await {
        if matches!(
            frame,
            Frame::End {
                outcome: EndOutcome::Completed,
                ..
            }
        ) {
            return turn_id;
        }
    }
    panic!("subscription closed before Completed");
}

async fn schedule_follow_ups<const N: usize>(
    hub: &SessionHub,
    locator: &SessionLocator,
    tasks: [&str; N],
) -> Vec<String> {
    let mut ids = Vec::new();
    for task in tasks {
        let sent = hub
            .send_message(
                locator,
                SendMessageInput {
                    parts: vec![IncomingPart::Text(task.to_owned())],
                    input_id: None,
                    delivery: MessageDelivery::FollowUp,
                },
            )
            .await
            .unwrap();
        let SendMessageOutcome::Scheduled { input_id, .. } = sent else {
            panic!("expected a scheduled task");
        };
        ids.push(input_id);
    }
    let mut late = hub
        .subscribe_events(locator, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(
        matches!(late.recv().await, Some(Frame::Snapshot { scheduled_ids, .. }) if scheduled_ids == ids)
    );
    ids
}
