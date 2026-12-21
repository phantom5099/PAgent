use std::{
    collections::VecDeque,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use agent::{
    AgentDeliveryKind, AgentError, ChildSessionStatus, EndOutcome, Frame, PendingInteractionNotice,
    SendMessageOutcome, SessionHub, SessionRuntimeState, SpawnSubagentInput, SubscriberKind,
    TreeAgentStatus, TurnDeps, TurnDepsInit, TurnFrame, WaitOutcome, WeakSessionHub,
};
use approval::ApprovalOutcome;
use hook::HookRunner;
use llm::{
    CompletionRequest, CompletionResponse, ContentPart, DeltaSink, LlmError, ModelCatalog,
    ModelClient, ModelMessage, StreamDelta, ToolCallRequest,
};
use session::{
    CreateSessionInput, PermissionMode, SessionLocator, SessionStore, SettlementKind,
    TranscriptRecord, WorkspacePath,
};
use tempfile::tempdir;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tool::{PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistry, ToolSpec};

use super::auto_message;
use crate::interactions::{self, InteractionAnswer};

#[tokio::test]
async fn shutdown_invalidates_pending_commands_on_resident_and_cold_sessions() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let hub = build_hub(data.path(), Arc::new(QueueModel::new(vec![])), |_, _| {});
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let child = seed_offline_subagent(
        &SessionStore::new(data.path()),
        &root,
        root.session_id(),
        "review",
        PermissionMode::ReadOnly,
    );
    let resident = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let _observer = hub
        .subscribe_events(&resident, SubscriberKind::Headless)
        .await
        .unwrap();
    let rename = hub.rename_session(&resident, "late".to_owned());
    let delivery = hub.send_agent_message(&child, "lead", "report".to_owned());
    let interrupt = hub.interrupt_subagent(&root, "review");
    let rollback = hub.rollback_context(&child, session::TurnId::FIRST, "test".to_owned());
    let spawn = hub.spawn_subagent(
        &root,
        SpawnSubagentInput {
            name: None,
            description: "analysis".to_owned(),
            prompt: "review".to_owned(),
            model: None,
        },
    );
    tokio::pin!(rename, delivery, interrupt, rollback, spawn);
    // 各请求只轮询一次。嵌入方尚未继续等待结果，停机仍须能独立完成。
    tokio::select! {
        biased;
        _ = &mut rename => panic!(),
        _ = &mut delivery => panic!(),
        _ = &mut interrupt => panic!(),
        _ = &mut rollback => panic!(),
        _ = &mut spawn => panic!(),
        () = std::future::ready(()) => {}
    }
    tokio::time::timeout(Duration::from_secs(2), hub.shutdown_all())
        .await
        .unwrap();
    for session in [&child, &resident] {
        hub.subscribe_events(session, SubscriberKind::Headless)
            .await
            .unwrap();
    }
    let old_reply = rename.await;
    assert!(
        matches!(old_reply, Err(AgentError::Cancelled)),
        "{old_reply:?}"
    );
    assert!(matches!(delivery.await, Err(AgentError::Cancelled)));
    assert!(matches!(interrupt.await, Err(AgentError::Cancelled)));
    assert!(matches!(rollback.await, Err(AgentError::Cancelled)));
    assert!(matches!(spawn.await, Err(AgentError::Cancelled)));
    hub.shutdown_all().await;
}

#[tokio::test]
async fn shutdown_with_a_child_waiter_does_not_wake_the_parent() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(QueueModel::new(vec![ScriptStep::WaitThenReply(
        Arc::new(Notify::new()),
        CompletionResponse {
            text: "unused".to_owned(),
            reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        },
    )]));
    let hub = build_hub(data.path(), model.clone(), |_, _| {});
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let spawned = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("review".to_owned()),
                description: "review".to_owned(),
                prompt: "work".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    let child = SessionLocator::for_session(
        root.cwd().clone(),
        root.session_id().clone(),
        spawned.session_id,
    );
    let mut sub = hub
        .subscribe_events(&child, SubscriberKind::Headless)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        while model.seen_messages.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        let cancel = CancellationToken::new();
        let waiter = agent::wait_for_input(&hub, &child, Duration::from_secs(60), &cancel);
        tokio::pin!(waiter);
        // 让等待请求持有子会话发送端，直到子回合结算完成。
        tokio::select! {
            biased;
            result = &mut waiter => panic!("early wait result: {result:?}"),
            () = std::future::ready(()) => {}
        }
        hub.shutdown_all().await;
        loop {
            if let Frame::End { outcome, .. } = sub.recv().await.unwrap() {
                assert_eq!(outcome, EndOutcome::Interrupted);
                break;
            }
        }
        assert_eq!(waiter.await, WaitOutcome::Cancelled);
    })
    .await
    .unwrap();
    // 等所有已派发的后台投递释放最后的 Hub 引用，再检查父会话。
    let weak = hub.downgrade();
    drop(hub);
    tokio::time::timeout(Duration::from_secs(5), async {
        while weak.upgrade().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        SessionStore::new(data.path())
            .reader()
            .read_ui_turns(&root)
            .unwrap(),
        []
    );
    assert_eq!(model.seen_messages.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn subagent_auto_settlement_wakes_idle_parent_and_list_agents_persists_after_finish() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(QueueModel::new(vec![
        text_reply("child-final-conclusion"),
        text_reply("root-acknowledged-settlement"),
    ]));

    let hub = build_hub(data.path(), model.clone(), |_, _| {});
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let mut root_sub = hub
        .subscribe_events(&root, SubscriberKind::Headless)
        .await
        .unwrap();
    let _snap = root_sub.recv().await.unwrap();

    let spawned = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("researcher".to_owned()),
                description: "inspect logs".to_owned(),
                prompt: "find root cause".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(spawned.full_path.as_str(), "researcher");

    let (mut saw_spawned, mut saw_idle, mut saw_end) = (false, false, false);
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), root_sub.recv())
        .await
        .unwrap()
    {
        if matches!(
            frame,
            Frame::ChildSession {
                status: ChildSessionStatus::Spawned,
                ..
            }
        ) {
            saw_spawned = true;
        } else if matches!(
            frame,
            Frame::ChildSession {
                status: ChildSessionStatus::Idle {
                    outcome: SettlementKind::Completed
                },
                ..
            }
        ) {
            saw_idle = true;
        } else if matches!(
            frame,
            Frame::End {
                outcome: EndOutcome::Completed,
                ..
            }
        ) {
            saw_end = true;
            break;
        }
    }
    assert!(saw_spawned && saw_idle && saw_end);

    let loaded_root = SessionStore::new(data.path()).load_session(&root).unwrap();
    assert!(loaded_root.records.iter().any(|rec| matches!(
        rec,
        TranscriptRecord::AgentSettlement {
            from_path,
            outcome: SettlementKind::Completed,
            closing_text: Some(text),
            ..
        } if from_path.as_str() == "researcher" && text == "child-final-conclusion"
    )));

    let listed = hub.list_tree_agents(&root, None).await.unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0].full_path.as_str(), "lead");
    assert!(listed[0].is_self);
    assert_eq!(listed[1].full_path.as_str(), "researcher");
    assert_eq!(listed[1].status, TreeAgentStatus::Idle);
    assert_eq!(listed[1].last_outcome, Some(SettlementKind::Completed));

    let filtered = hub
        .list_tree_agents(&root, Some("researcher"))
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);
    assert_eq!(filtered[0].full_path.as_str(), "researcher");
    hub.shutdown_all().await;
}

#[tokio::test]
async fn child_empty_reply_after_send_message_to_parent_succeeds_while_unexcused_empty_fails() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(QueueModel::for_model(
        "deepseek/deepseek-flash",
        vec![
            tool_reply(
                "tc-msg-empty",
                "send_message",
                r#"{"agent":"lead","message":"direct-report"}"#,
            ),
            text_reply(""),
            text_reply(""),
        ],
    ));
    let hub = build_hub(
        data.path(),
        Arc::clone(&model) as Arc<dyn ModelClient>,
        subagent::register_subagent_tools,
    );
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);

    let ok_child = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("worker-empty".to_owned()),
                description: "empty reply ok".to_owned(),
                prompt: "go".to_owned(),
                model: Some("deepseek/deepseek-flash".to_owned()),
            },
        )
        .await
        .unwrap();
    let ok_loc = SessionLocator::for_session(
        root.cwd().clone(),
        root.session_id().clone(),
        ok_child.session_id,
    );
    wait_until_idle(&hub, &ok_loc).await;
    wait_until_idle(&hub, &root).await;

    let bad_child = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("worker-unexcused-empty".to_owned()),
                description: "fail empty".to_owned(),
                prompt: "go".to_owned(),
                model: Some("deepseek/deepseek-flash".to_owned()),
            },
        )
        .await
        .unwrap();
    let bad_loc = SessionLocator::for_session(
        root.cwd().clone(),
        root.session_id().clone(),
        bad_child.session_id,
    );
    wait_until_idle(&hub, &bad_loc).await;

    let mut verified = false;
    for _ in 0..60 {
        let loaded = SessionStore::new(data.path()).load_session(&root).unwrap();
        let has_empty_ok = loaded.records.iter().any(|rec| {
            matches!(
                rec,
                TranscriptRecord::AgentSettlement {
                    from_path,
                    outcome: SettlementKind::Completed,
                    closing_text: None,
                    ..
                } if from_path.as_str() == "worker-empty"
            )
        });
        let has_empty_fail = loaded.records.iter().any(|rec| {
            matches!(
                rec,
                TranscriptRecord::AgentSettlement {
                    from_path,
                    outcome: SettlementKind::Failed { .. },
                    closing_text: None,
                    ..
                } if from_path.as_str() == "worker-unexcused-empty"
            )
        });
        if has_empty_ok && has_empty_fail {
            verified = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(verified);
    hub.shutdown_all().await;
}

#[tokio::test]
async fn child_non_empty_closing_is_retained_with_parent_message_for_distinct_and_identical_bodies()
{
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(QueueModel::for_model(
        "deepseek/deepseek-flash",
        vec![
            tool_reply(
                "tc-prog",
                "send_message",
                r#"{"agent":"lead","message":"progress-50-percent"}"#,
            ),
            text_reply("new-final-conclusion"),
            tool_reply(
                "tc-same",
                "send_message",
                r#"{"agent":"lead","message":"verbatim-identical-body"}"#,
            ),
            text_reply("verbatim-identical-body"),
        ],
    ));
    let hub = build_hub(
        data.path(),
        Arc::clone(&model) as Arc<dyn ModelClient>,
        subagent::register_subagent_tools,
    );
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);

    for name in ["worker-progress", "worker-same"] {
        let spawned = hub
            .spawn_subagent(
                &root,
                SpawnSubagentInput {
                    name: Some(name.to_owned()),
                    description: "dual event test".to_owned(),
                    prompt: "go".to_owned(),
                    model: Some("deepseek/deepseek-flash".to_owned()),
                },
            )
            .await
            .unwrap();
        let child_loc = SessionLocator::for_session(
            root.cwd().clone(),
            root.session_id().clone(),
            spawned.session_id,
        );
        wait_until_idle(&hub, &child_loc).await;
        wait_until_idle(&hub, &root).await;
    }

    let mut verified = false;
    for _ in 0..60 {
        let loaded = SessionStore::new(data.path()).load_session(&root).unwrap();
        let prog_both = has_parent_msg_and_closing(
            &loaded.records,
            "worker-progress",
            "progress-50-percent",
            "new-final-conclusion",
        );
        let same_both = has_parent_msg_and_closing(
            &loaded.records,
            "worker-same",
            "verbatim-identical-body",
            "verbatim-identical-body",
        );
        let seen = model.seen_messages.lock().unwrap().clone();
        let model_distinct = seen.iter().any(|m| {
            m.contains("[AGENT_MESSAGE from=worker-progress to=lead]\\nprogress-50-percent")
                && m.contains(
                    "[AGENT_SETTLEMENT from=worker-progress outcome=completed]\\nnew-final-conclusion",
                )
        });
        let model_identical = seen.iter().any(|m| {
            m.contains("[AGENT_MESSAGE from=worker-same to=lead]\\nverbatim-identical-body")
                && m.contains(
                    "[AGENT_SETTLEMENT from=worker-same outcome=completed]\\nverbatim-identical-body",
                )
        });
        if prog_both && same_both && model_distinct && model_identical {
            verified = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(verified);
    hub.shutdown_all().await;
}

#[tokio::test]
async fn per_parent_four_child_limit_allows_nested_depth_and_forbids_non_ancestor_interrupt() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let release = Arc::new(Notify::new());
    let steps = (0..8)
        .map(|_| {
            ScriptStep::WaitThenReply(
                Arc::clone(&release),
                CompletionResponse {
                    text: "done".to_owned(),
                    reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                },
            )
        })
        .collect();
    let model = Arc::new(QueueModel::new(steps));
    let hub = build_hub(data.path(), model, |_, _| {});
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);

    let mut children = Vec::new();
    for idx in 1..=4 {
        let spawned = hub
            .spawn_subagent(
                &root,
                SpawnSubagentInput {
                    name: None,
                    description: format!("task {idx}"),
                    prompt: "wait".to_owned(),
                    model: None,
                },
            )
            .await
            .unwrap();
        assert_eq!(spawned.full_path.as_str(), format!("agent-{idx}"));
        children.push(spawned);
    }

    // 第 5 个直接子代被每父级 4 上限拒绝且不写盘
    let err = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("fifth".to_owned()),
                description: "too many".to_owned(),
                prompt: "should fail".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        AgentError::SubagentCapacityExceeded { limit: 4, .. }
    ));
    let store = SessionStore::new(data.path());
    let metas = store
        .list_subagent_metas(root.cwd(), root.root_session_id())
        .unwrap();
    assert_eq!(metas.len(), 4);

    // 不限深度：子代 agent-1 可继续派生孙代 agent-1/grandchild
    let child1_loc = SessionLocator::for_session(
        root.cwd().clone(),
        root.root_session_id().clone(),
        children[0].session_id.clone(),
    );
    let grandchild = hub
        .spawn_subagent(
            &child1_loc,
            SpawnSubagentInput {
                name: Some("grandchild".to_owned()),
                description: "depth 2".to_owned(),
                prompt: "nested work".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(grandchild.full_path.as_str(), "agent-1/grandchild");

    // 同级兄弟无权中止对方
    let forbid_err = hub
        .interrupt_subagent(&child1_loc, "agent-2")
        .await
        .unwrap_err();
    assert!(matches!(forbid_err, AgentError::Forbidden { .. }));

    assert_wake_paths_share_capacity(&hub, &store, &root, children[1].session_id.clone()).await;

    // 级联删除整棵树：全部子孙与根会话均被清理
    hub.delete_session(&root).await.unwrap();
    let remaining = store
        .list_subagent_metas(root.cwd(), root.root_session_id())
        .unwrap();
    assert_eq!(remaining.len(), 0);
    assert!(matches!(
        hub.send_agent_message(&child1_loc, "lead", "late".to_owned())
            .await,
        Err(AgentError::SessionDeleted { .. } | AgentError::SessionNotFound { .. })
    ));
    hub.shutdown_all().await;
}

#[tokio::test]
async fn subagent_approval_forwards_to_idle_root_and_hot_permission_clamps_descendants() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let arguments = r#"{ "path": "子项目/src/main.rs" }"#;
    let model = Arc::new(QueueModel::new(vec![
        tool_reply("tc-app", "need_approval", arguments),
        text_reply("approved-finished"),
        text_reply("root-ok"),
    ]));

    let hub = build_hub(data.path(), model, |builder, _| {
        builder.register(NeedApprovalTestTool);
    });
    let root = create_root(&hub, ws.path(), PermissionMode::Workspace);

    let mut root_ui = hub
        .subscribe_events(&root, SubscriberKind::Interactive)
        .await
        .unwrap();
    let _snap = root_ui.recv().await.unwrap();

    let child = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("editor".to_owned()),
                description: "edit file".to_owned(),
                prompt: "request approval".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    let child_loc = SessionLocator::for_session(
        root.cwd().clone(),
        root.root_session_id().clone(),
        child.session_id,
    );

    let mut resolved = false;
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), root_ui.recv())
        .await
        .unwrap()
    {
        if let Frame::InteractionRequested(PendingInteractionNotice::Approval(req)) = frame {
            assert_eq!(req.call.id, "tc-app");
            assert_eq!(req.call.name, "need_approval");
            assert_eq!(req.call.arguments_json, arguments);
            interactions::resolve(
                &hub,
                &root,
                req.id,
                InteractionAnswer::Approval(ApprovalOutcome::AllowedOnce),
            )
            .await
            .unwrap();
            resolved = true;
        } else if resolved
            && matches!(
                frame,
                Frame::ChildSession {
                    status: ChildSessionStatus::Idle { .. },
                    ..
                }
            )
        {
            break;
        }
    }
    assert!(resolved);

    let store = SessionStore::new(data.path());
    let child_loaded = store.load_session(&child_loc).unwrap();
    assert!(child_loaded.records.iter().any(|r| matches!(
        r,
        TranscriptRecord::ToolResult { output, .. } if output == "tc-app"
    )));

    let strict = PermissionMode::ReadOnly;
    hub.set_permission_mode(&root, strict).await.unwrap();

    let mut clamped_on_disk = false;
    for _ in 0..40 {
        if store.load_session(&child_loc).unwrap().meta.permission_mode == strict {
            clamped_on_disk = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(clamped_on_disk);
    hub.shutdown_all().await;
}

#[tokio::test]
async fn wait_for_input_wakes_immediately_on_agent_message_delivery() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(QueueModel::new(vec![
        tool_reply("tc-wait", "wait_agent", "{}"),
        text_reply("woke-up-and-done"),
        text_reply("child-ok"),
    ]));

    let hub = build_hub(data.path(), model, subagent::register_subagent_tools);
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let SendMessageOutcome::Started {
        subscription: Some(mut root_sub),
        ..
    } = hub
        .send_message(
            &root,
            auto_message("wait for input", Some(SubscriberKind::Headless)),
        )
        .await
        .unwrap()
    else {
        panic!("expected started turn");
    };

    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), root_sub.recv())
        .await
        .unwrap()
    {
        if matches!(
            frame,
            Frame::Turn(TurnFrame::ToolCall { ref call }) if call.name == "wait_agent"
        ) {
            break;
        }
    }

    let (child_loc, opened_child) = SessionStore::new(data.path())
        .create_subagent_first_turn(
            session::CreateSubagentSessionInput {
                interaction: session::SessionInteraction::Interactive,
                session_id: session::SessionId::generate(),
                cwd: root.cwd().clone(),
                root_session_id: root.root_session_id().clone(),
                parent_session_id: root.session_id().clone(),
                full_path: session::AgentPath::parse("helper").unwrap(),
                description: "helper".to_owned(),
                model: "openai/gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            session::AgentPath::lead(),
            "helper seed".to_owned(),
        )
        .unwrap();
    drop(opened_child);

    let delivery = hub
        .send_agent_message(&child_loc, "lead", "ping from helper".to_owned())
        .await
        .unwrap();
    assert_eq!(delivery.delivery, AgentDeliveryKind::Queued);

    let mut saw_wait_input = false;
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), root_sub.recv())
        .await
        .unwrap()
    {
        if let Frame::Turn(TurnFrame::ToolResult {
            call_id, output, ..
        }) = &frame
            && call_id == "tc-wait"
        {
            assert_eq!(output, r#"{"outcome":"input"}"#);
            saw_wait_input = true;
        } else if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
    assert!(saw_wait_input);
    hub.shutdown_all().await;
}

#[tokio::test]
async fn agent_path_invariants_and_ancestor_message_exemption_and_transitive_clamping() {
    // 1. AgentPath 严格拒绝段内空白/换行/Windows 保留名，SessionLocator 拒绝 root == session
    assert!(session::AgentPath::parse("a / b").is_err());
    assert!(session::AgentPath::parse("a\n/b").is_err());
    assert!(session::AgentPath::parse("con").is_err());
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let same_id = session::SessionId::generate();
    assert!(SessionLocator::subagent(cwd.clone(), same_id.clone(), same_id).is_err());

    // 2. 跨未加载中间祖先的传递权限夹紧 & 发给空闲祖先不受 4 上限约束
    let release = Arc::new(Notify::new());
    let mut steps: Vec<ScriptStep> = (0..4)
        .map(|_| {
            ScriptStep::WaitThenReply(
                Arc::clone(&release),
                CompletionResponse {
                    text: "hold".to_owned(),
                    reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                },
            )
        })
        .collect();
    steps.push(text_reply("ancestor-woken-ok"));
    let model = Arc::new(QueueModel::new(steps));
    let deleted_checkpoints = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook: Arc<dyn agent::SessionLifecycleHook> = Arc::new(RecordingLifecycleHook {
        deleted: Arc::clone(&deleted_checkpoints),
    });
    let hub = build_hub_with_lifecycle(data.path(), model, Some(hook), |_, _| {});
    let full = PermissionMode::FullAccess;
    let root = create_root(&hub, ws.path(), full);

    // 离线预建未加载的中间祖先 mid 与孙代 mid/leaf
    let store = SessionStore::new(data.path());
    let mid_loc = seed_offline_subagent(&store, &root, root.session_id(), "mid", full);
    let leaf_loc = seed_offline_subagent(&store, &root, mid_loc.session_id(), "mid/leaf", full);

    // 在根会话占满 4 个运行中子代后，孙代 mid/leaf 仍可向空闲祖先 mid 发消息唤醒（不受 4 上限拦截）
    for idx in 1..=4 {
        let _ = hub
            .spawn_subagent(
                &root,
                SpawnSubagentInput {
                    name: Some(format!("busy-{idx}")),
                    description: "busy".to_owned(),
                    prompt: "hold".to_owned(),
                    model: None,
                },
            )
            .await
            .unwrap();
    }
    let delivery = hub
        .send_agent_message(&leaf_loc, "mid", "wake ancestor".to_owned())
        .await
        .unwrap();
    assert!(matches!(delivery.delivery, AgentDeliveryKind::Woken { .. }));

    // 收紧根会话权限为 ReadOnly，未加载中间节点或直接调孙代 set_permission_mode 均不得越过根天花板
    let strict = PermissionMode::ReadOnly;
    hub.set_permission_mode(&root, strict).await.unwrap();
    let effective_leaf = hub.set_permission_mode(&leaf_loc, full).await.unwrap();
    assert_eq!(effective_leaf, strict);
    let _ = mid_loc;

    // 根会话 delete_session 必须通知快照端口级联清理后代与根会话产物
    hub.delete_session(&root).await.unwrap();
    {
        let deleted = deleted_checkpoints.lock().unwrap();
        assert!(
            deleted
                .iter()
                .any(|id| id == leaf_loc.session_id().as_str())
        );
        assert!(deleted.iter().any(|id| id == root.session_id().as_str()));
    }
    hub.shutdown_all().await;
}

#[tokio::test]
async fn cold_child_inherits_only_ancestor_limits_and_keeps_them_on_fork() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let hub = build_hub(data.path(), Arc::new(QueueModel::new(vec![])), |_, _| {});
    let store = SessionStore::new(data.path());
    let full = PermissionMode::FullAccess;
    let root = create_root(&hub, ws.path(), full);
    let parent = seed_offline_subagent(
        &store,
        &root,
        root.session_id(),
        "team",
        PermissionMode::Workspace,
    );
    let child = seed_offline_subagent(&store, &root, parent.session_id(), "team/a", full);
    let sibling = seed_offline_subagent(&store, &root, parent.session_id(), "team/b", full);
    // 同级会话损坏不应阻塞当前会话加载或修改权限。
    let sibling_file = store
        .project_root_dir(root.cwd())
        .join("sessions")
        .join(root.session_id().as_str())
        .join("subagents")
        .join(format!("{}.jsonl", sibling.session_id()));
    std::fs::write(sibling_file, "{").unwrap();
    assert!(matches!(
        store.load_session(&sibling),
        Err(session::SessionError::Codec { .. })
    ));

    hub.set_permission_mode(&root, PermissionMode::ReadOnly)
        .await
        .unwrap();
    let mut observer = hub
        .subscribe_events(&child, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(matches!(
        observer.recv().await,
        Some(Frame::Snapshot {
            permission_mode: PermissionMode::ReadOnly,
            ..
        })
    ));
    hub.set_permission_mode(&root, full).await.unwrap();
    let fork = hub.fork_session(&child, None).await.unwrap();
    assert_eq!(fork.meta.permission_mode, PermissionMode::ReadOnly);
    assert_eq!(
        store.load_session(&child).unwrap().meta.permission_mode,
        PermissionMode::ReadOnly
    );
    assert_eq!(
        hub.set_permission_mode(&child, full).await.unwrap(),
        PermissionMode::Workspace
    );
    hub.shutdown_all().await;
}

#[tokio::test]
async fn headless_subscription_keeps_child_resident_and_idle_eviction_preserves_permission_cuts() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let hook = Arc::new(RecordingLifecycleHook {
        deleted: Arc::default(),
    });
    let hub = build_hub_with_lifecycle(
        data.path(),
        Arc::new(QueueModel::new(Vec::new())),
        Some(hook.clone()),
        |_, _| {},
    );
    let store = SessionStore::new(data.path());
    let root = create_root(&hub, ws.path(), PermissionMode::FullAccess);
    let seed = |name| {
        seed_offline_subagent(
            &store,
            &root,
            root.session_id(),
            name,
            PermissionMode::FullAccess,
        )
    };
    let child = seed("idle");
    let offline = seed("offline");
    // 生命周期钩子由 Hub 和驻留中的 Actor 各自持有，原始计数不含任何会话。
    let baseline = Arc::strong_count(&hook);
    let mut observer = hub
        .subscribe_events(&child, SubscriberKind::Headless)
        .await
        .unwrap();
    let offline_observer = hub
        .subscribe_events(&offline, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(matches!(
        observer.recv().await,
        Some(Frame::Snapshot { .. })
    ));
    let resident = Arc::strong_count(&hook);
    assert!(resident > baseline);
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(90)).await;
    tokio::task::yield_now().await;
    assert_eq!(Arc::strong_count(&hook), resident);
    drop(observer);
    drop(offline_observer);
    tokio::task::yield_now().await;
    tokio::time::advance(Duration::from_secs(90)).await;
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(2), async {
        while Arc::strong_count(&hook) > baseline {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(hook.deleted.lock().unwrap().is_empty());

    hub.set_permission_mode(&root, PermissionMode::ReadOnly)
        .await
        .unwrap();
    hub.set_permission_mode(&root, PermissionMode::FullAccess)
        .await
        .unwrap();
    let fork = hub.fork_session(&child, None).await.unwrap();
    assert_eq!(fork.meta.permission_mode, PermissionMode::ReadOnly);
    hub.shutdown_all().await;
    // 另一个子级自收紧后未重新加载，停机也必须提交其实际权限。
    assert_eq!(
        store.load_session(&offline).unwrap().meta.permission_mode,
        PermissionMode::ReadOnly
    );
    let mut reloaded = hub
        .subscribe_events(&offline, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(matches!(
        reloaded.recv().await,
        Some(Frame::Snapshot {
            permission_mode: PermissionMode::ReadOnly,
            ..
        })
    ));
    hub.shutdown_all().await;
}

#[tokio::test]
async fn direct_sdk_wake_of_unloaded_child_applies_current_ancestor_limit_before_first_tool() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = QueueModel::new(vec![
        tool_reply("write", "write_file", r#"{"path":"private","content":"x"}"#),
        text_reply("child done"),
        text_reply("root done"),
    ]);
    let hub = build_hub(data.path(), Arc::new(model), |builder, _| {
        tools_fs::register_fs_tools(builder);
    });
    let store = SessionStore::new(data.path());
    let root = create_root(&hub, ws.path(), PermissionMode::FullAccess);
    let child = seed_offline_subagent(
        &store,
        &root,
        root.session_id(),
        "child",
        PermissionMode::FullAccess,
    );
    hub.set_permission_mode(&root, PermissionMode::ReadOnly)
        .await
        .unwrap();

    run_turn_to_end(&hub, &child, "attempt write").await;
    let loaded = store.load_session(&child).unwrap();
    assert_eq!(loaded.meta.permission_mode, PermissionMode::ReadOnly);
    assert!(loaded.records.iter().any(
        |r| matches!(r, TranscriptRecord::ToolResult { tool_call_id, .. } if tool_call_id == "write")
    ));
    assert!(!ws.path().join("private").exists());
    hub.shutdown_all().await;
}

#[tokio::test]
async fn live_ancestor_limit_survives_queued_rename_and_late_persistence() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let hub = build_hub(
        data.path(),
        Arc::new(QueueModel::new(Vec::new())),
        |_, _| {},
    );
    let store = SessionStore::new(data.path());
    let full = PermissionMode::FullAccess;
    let read = PermissionMode::ReadOnly;
    let root = create_root(&hub, ws.path(), full);
    let mid = seed_offline_subagent(&store, &root, root.session_id(), "mid", full);
    let leaf = seed_offline_subagent(&store, &root, mid.session_id(), "mid/leaf", full);
    let mut events = hub
        .subscribe_events(&mid, SubscriberKind::Headless)
        .await
        .unwrap();
    let _initial = events.recv().await.unwrap();
    let _leaf_events = hub
        .subscribe_events(&leaf, SubscriberKind::Headless)
        .await
        .unwrap();
    // 父级收紧权限时，子级应沿用空闲期间更新的标题。
    let mut renamed = store.load_session(&leaf).unwrap().meta;
    renamed.title = "offline title".to_owned();
    store
        .open_writer(&leaf)
        .unwrap()
        .append(&TranscriptRecord::SessionMeta(renamed))
        .unwrap();
    let (entered, ready) = tokio::sync::oneshot::channel();
    let (release, blocked) = tokio::sync::oneshot::channel();
    let rollback = agent::rollback_context_with(
        &hub,
        &mid,
        session::TurnId::FIRST,
        "test".to_owned(),
        move |_, _| async move {
            entered.send(()).unwrap();
            blocked.await.unwrap();
            Ok::<_, ()>(())
        },
    );
    let (rolled_back, mut late) = tokio::join!(rollback, async {
        ready.await.unwrap();
        // 新订阅和重命名先排队。回滚释放前父级已完成两次收紧，只有原订阅能收到这两帧。
        let subscribe = hub.subscribe_events(&mid, SubscriberKind::Headless);
        let rename = hub.rename_session(&mid, "renamed".to_owned());
        tokio::pin!(subscribe, rename);
        tokio::select! {
            biased;
            _ = &mut subscribe => panic!("rollback must still hold the actor"),
            _ = &mut rename => panic!("rollback must still hold the actor"),
            result = hub.set_permission_mode(&root, PermissionMode::Workspace) => { result.unwrap(); }
        }
        hub.set_permission_mode(&root, read).await.unwrap();
        let fork = hub.fork_session(&leaf, None).await.unwrap();
        assert_eq!(fork.meta.permission_mode, read);
        hub.set_permission_mode(&root, full).await.unwrap();
        assert_eq!(hub.set_permission_mode(&leaf, full).await.unwrap(), read);
        release.send(()).unwrap();
        rename.await.unwrap();
        subscribe.await.unwrap()
    });
    rolled_back.unwrap();
    assert!(
        matches!(late.recv().await, Some(Frame::Snapshot { permission_mode, .. }) if permission_mode == read)
    );
    hub.set_permission_mode(&mid, full).await.unwrap();
    assert!(
        matches!(late.recv().await, Some(Frame::PermissionChanged { permission_mode }) if permission_mode == full)
    );
    let leaf_meta = store.load_session(&leaf).unwrap().meta;
    assert_eq!(leaf_meta.permission_mode, read);
    assert_eq!(leaf_meta.title, "offline title");
    let mut changes = Vec::new();
    while let Some(event) = tokio::time::timeout(Duration::from_secs(3), events.recv())
        .await
        .unwrap()
    {
        if let Frame::PermissionChanged { permission_mode } = event {
            changes.push(permission_mode);
            if permission_mode == full {
                break;
            }
        }
    }
    assert_eq!(changes, [PermissionMode::Workspace, read, full]);
    let mut persisted = Vec::new();
    for record in store.load_session(&mid).unwrap().records {
        if let TranscriptRecord::SessionMeta(meta) = record {
            persisted.push(meta.permission_mode);
        }
    }
    persisted.dedup();
    assert_eq!(persisted, [full, PermissionMode::Workspace, read, full]);
    hub.shutdown_all().await;
}

#[tokio::test]
async fn failed_child_metadata_write_cannot_restore_a_revoked_grant() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = QueueModel::new(vec![
        tool_reply(
            "blocked",
            "write_file",
            r#"{"path":"blocked","content":"x"}"#,
        ),
        text_reply("done"),
        text_reply("settled"),
    ]);
    let hub = build_hub(data.path(), Arc::new(model), |builder, _| {
        tools_fs::register_fs_tools(builder);
    });
    let store = SessionStore::new(data.path());
    let root = create_root(&hub, ws.path(), PermissionMode::FullAccess);
    let child = seed_offline_subagent(
        &store,
        &root,
        root.session_id(),
        "worker",
        PermissionMode::FullAccess,
    );
    let mut events = hub
        .subscribe_events(&child, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(matches!(
        events.recv().await,
        Some(Frame::Snapshot {
            permission_mode: PermissionMode::FullAccess,
            ..
        })
    ));

    // 另一把写锁让权限元数据追加失败。分叉仍须读到实际权限，祖先放宽也不能恢复旧授权。
    let writer = store.open_writer(&child).unwrap();
    hub.set_permission_mode(&root, PermissionMode::ReadOnly)
        .await
        .unwrap();
    let fork = hub.fork_session(&child, None).await.unwrap();
    assert_eq!(fork.meta.permission_mode, PermissionMode::ReadOnly);
    let mut fresh = hub
        .subscribe_events(&child, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(matches!(
        fresh.recv().await,
        Some(Frame::Snapshot {
            permission_mode: PermissionMode::ReadOnly,
            ..
        })
    ));
    let changed = tokio::time::timeout(Duration::from_secs(3), events.recv())
        .await
        .unwrap();
    assert!(matches!(
        changed,
        Some(Frame::PermissionChanged {
            permission_mode: PermissionMode::ReadOnly
        })
    ));
    assert_eq!(
        store.load_session(&child).unwrap().meta.permission_mode,
        PermissionMode::FullAccess
    );
    drop(writer);
    hub.set_permission_mode(&root, PermissionMode::FullAccess)
        .await
        .unwrap();
    run_turn_to_end(&hub, &child, "try writing").await;
    let loaded = store.load_session(&child).unwrap();
    assert!(loaded.records.iter().any(
        |r| matches!(r, TranscriptRecord::ToolResult { tool_call_id, .. } if tool_call_id == "blocked")
    ));
    assert_eq!(loaded.meta.permission_mode, PermissionMode::ReadOnly);
    assert!(!ws.path().join("blocked").exists());
    hub.shutdown_all().await;
}

#[tokio::test]
async fn changing_mode_does_not_approve_a_pending_write_and_applies_to_the_next_one() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = QueueModel::new(vec![
        tool_reply("first", "write_file", r#"{"path":"pending","content":"x"}"#),
        tool_reply("second", "write_file", r#"{"path":"next","content":"y"}"#),
        text_reply("done"),
    ]);
    let hub = build_hub(data.path(), Arc::new(model), |builder, _| {
        tools_fs::register_fs_tools(builder);
    });
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let mut events = hub
        .subscribe_events(&root, SubscriberKind::Interactive)
        .await
        .unwrap();
    hub.send_message(&root, auto_message("test", None))
        .await
        .unwrap();
    let mut approvals = 0;
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), events.recv())
        .await
        .unwrap()
    {
        if let Frame::InteractionRequested(PendingInteractionNotice::Approval(req)) = frame {
            approvals += 1;
            hub.set_permission_mode(&root, PermissionMode::FullAccess)
                .await
                .unwrap();
            interactions::resolve(
                &hub,
                &root,
                req.id,
                InteractionAnswer::Approval(ApprovalOutcome::Rejected),
            )
            .await
            .unwrap();
        } else if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
    assert_eq!(approvals, 1);
    assert!(!ws.path().join("pending").exists());
    assert_eq!(
        std::fs::read_to_string(ws.path().join("next")).unwrap(),
        "y"
    );
    hub.shutdown_all().await;
}

#[tokio::test]
async fn interactive_observer_cannot_authorize_an_unattended_run() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = QueueModel::new(vec![
        tool_reply(
            "attempt",
            "write_file",
            r#"{"path":"denied","content":"x"}"#,
        ),
        text_reply("done"),
    ]);
    let hub = build_hub(data.path(), Arc::new(model), |builder, _| {
        tools_fs::register_fs_tools(builder);
    });
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = hub
        .create_session_with_interaction(
            CreateSessionInput {
                cwd: cwd.clone(),
                title: "job".to_owned(),
                model: "openai/gpt-5.4".to_owned(),
                permission_mode: PermissionMode::ReadOnly,
            },
            session::SessionInteraction::Unattended,
        )
        .unwrap();
    let root = SessionLocator::root(cwd, meta.session_id);
    let mut observer = hub
        .subscribe_events(&root, SubscriberKind::Interactive)
        .await
        .unwrap();
    hub.send_message(&root, auto_message("test", None))
        .await
        .unwrap();
    let mut attempted = false;
    while let Some(frame) = tokio::time::timeout(Duration::from_secs(5), observer.recv())
        .await
        .unwrap()
    {
        assert!(!matches!(frame, Frame::InteractionRequested(_)));
        attempted |= matches!(frame, Frame::Turn(TurnFrame::ToolResult { .. }));
        if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
    assert!(attempted);
    assert!(!ws.path().join("denied").exists());
    hub.shutdown_all().await;
}

#[tokio::test]
async fn aborting_subagent_with_concurrent_forwarded_approvals_clears_all_on_root() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(QueueModel::new(vec![
        ScriptStep::Reply(CompletionResponse {
            text: String::new(),
            reasoning: None,
            tool_calls: vec![
                ToolCallRequest {
                    id: "c-app-1".to_owned(),
                    name: "parallel_child_approval".to_owned(),
                    arguments_json: "{}".to_owned(),
                },
                ToolCallRequest {
                    id: "c-app-2".to_owned(),
                    name: "parallel_child_approval".to_owned(),
                    arguments_json: "{}".to_owned(),
                },
            ],
            usage: None,
        }),
        text_reply("root-done"),
    ]));

    let hub = build_hub(data.path(), model, |builder, _| {
        builder.register(ParallelChildApprovalTool);
    });
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let mut root_ui = hub
        .subscribe_events(&root, SubscriberKind::Interactive)
        .await
        .unwrap();
    let _snap = root_ui.recv().await.unwrap();

    let _child = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("parallel-child".to_owned()),
                description: "concurrent approvals".to_owned(),
                prompt: "ask twice in parallel".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();

    let mut requested_ids = Vec::new();
    while requested_ids.len() < 2 {
        let frame = tokio::time::timeout(Duration::from_secs(5), root_ui.recv())
            .await
            .unwrap()
            .unwrap();
        if let Frame::InteractionRequested(PendingInteractionNotice::Approval(req)) = frame {
            requested_ids.push(req.id);
        }
    }
    assert_ne!(requested_ids[0], requested_ids[1]);

    hub.interrupt_subagent(&root, "parallel-child")
        .await
        .unwrap();

    let mut resolved_ids = Vec::new();
    while resolved_ids.len() < 2 {
        let frame = tokio::time::timeout(Duration::from_secs(5), root_ui.recv())
            .await
            .unwrap()
            .unwrap();
        if let Frame::InteractionResolved { id } = frame {
            resolved_ids.push(id);
        }
    }
    requested_ids.sort();
    resolved_ids.sort();
    assert_eq!(resolved_ids, requested_ids);

    let mut fresh_sub = hub
        .subscribe_events(&root, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(matches!(
        fresh_sub.recv().await,
        Some(Frame::Snapshot {
            pending_interaction: None,
            ..
        })
    ));
    hub.shutdown_all().await;
}

#[tokio::test]
async fn concurrent_parent_and_child_mode_changes_persist_only_effective_transitions() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let store = SessionStore::new(data.path());
    let full = PermissionMode::FullAccess;
    let workspace = PermissionMode::Workspace;
    let read = PermissionMode::ReadOnly;
    for (initial, requested, expected) in [(full, read, read), (read, full, workspace)] {
        let hub = build_hub(data.path(), Arc::new(QueueModel::new(vec![])), |_, _| {});
        let root = create_root(&hub, ws.path(), full);
        let child = seed_offline_subagent(&store, &root, root.session_id(), "worker", initial);
        let mut events = hub
            .subscribe_events(&child, SubscriberKind::Headless)
            .await
            .unwrap();
        let (child_result, parent_result) = tokio::join!(
            hub.set_permission_mode(&child, requested),
            hub.set_permission_mode(&root, workspace),
        );
        child_result.unwrap();
        assert_eq!(parent_result.unwrap(), workspace);
        // 再次请求同一模式，确保已经处理完父级异步传播的变化。
        assert_eq!(
            hub.set_permission_mode(&child, requested).await.unwrap(),
            expected
        );
        hub.shutdown_all().await;
        let mut observed = Vec::new();
        while let Some(frame) = events.recv().await {
            if let Frame::Snapshot {
                permission_mode, ..
            }
            | Frame::PermissionChanged { permission_mode } = frame
            {
                observed.push(permission_mode);
            }
        }
        let mut persisted = Vec::new();
        for record in store.load_session(&child).unwrap().records {
            if let TranscriptRecord::SessionMeta(meta) = record {
                persisted.push(meta.permission_mode);
            }
        }
        assert_eq!(persisted, observed);
        assert_eq!(persisted.last(), Some(&expected));
    }
}

#[tokio::test]
async fn interrupted_inbox_stays_before_idle_permission_change_after_reload() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(MidInferenceGatedModel {
        entered_first: Arc::new(Notify::new()),
        release_first: Arc::new(Notify::new()),
        calls: Mutex::new(Vec::new()),
    });
    let hub = build_hub(data.path(), model.clone(), |_, _| {});
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let child = seed_offline_subagent(
        &SessionStore::new(data.path()),
        &root,
        root.session_id(),
        "worker",
        PermissionMode::ReadOnly,
    );

    tokio::join!(run_turn_to_end(&hub, &root, "begin"), async {
        model.entered_first.notified().await;
        let delivery = hub
            .send_agent_message(&child, "lead", "inbox".to_owned())
            .await
            .unwrap();
        assert_eq!(delivery.delivery, AgentDeliveryKind::Queued);
        hub.abort_turn(&root).await.unwrap();
    });
    hub.set_permission_mode(&root, PermissionMode::Workspace)
        .await
        .unwrap();
    run_turn_to_end(&hub, &root, "resume").await;
    hub.shutdown_all().await;
    let cold = build_hub(data.path(), model.clone(), |_, _| {});
    run_turn_to_end(&cold, &root, "reload").await;
    cold.shutdown_all().await;
    let calls = model.calls.lock().unwrap();
    let [
        ModelMessage::System {
            name: Some(initial),
            ..
        },
        ModelMessage::User { parts },
        ModelMessage::System {
            name: Some(changed),
            ..
        },
        ModelMessage::User { .. },
    ] = calls[1].as_slice()
    else {
        panic!("expected initial mode, received messages, changed mode and resume input");
    };
    assert_eq!(initial, "permission_mode");
    assert_eq!(changed, initial);
    assert!(matches!(parts.as_slice(), [_, ContentPart::Text(text)] if text.ends_with("inbox")));
    assert!(calls[2].starts_with(&calls[1]));
}

#[tokio::test]
async fn inbox_arriving_mid_inference_preserves_step_order_across_resident_and_cold_hubs() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let entered_step1 = Arc::new(Notify::new());
    let release_step1 = Arc::new(Notify::new());
    let hot_model = Arc::new(MidInferenceGatedModel {
        entered_first: Arc::clone(&entered_step1),
        release_first: Arc::clone(&release_step1),
        calls: Mutex::new(Vec::new()),
    });
    let hub = build_hub(
        data.path(),
        Arc::clone(&hot_model) as Arc<dyn ModelClient>,
        |_, _| {},
    );
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let store = SessionStore::new(data.path());
    let child_loc = seed_offline_subagent(
        &store,
        &root,
        root.session_id(),
        "worker",
        PermissionMode::ReadOnly,
    );

    let SendMessageOutcome::Started {
        subscription: Some(mut first_stream),
        ..
    } = hub
        .send_message(
            &root,
            auto_message("control wake", Some(SubscriberKind::Headless)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };
    entered_step1.notified().await;

    // 第一步推理在途（助手答复尚未落盘）时子智能体发来消息
    let delivery = hub
        .send_agent_message(&child_loc, "lead", "mid-inference ping".to_owned())
        .await
        .unwrap();
    assert_eq!(delivery.delivery, AgentDeliveryKind::Queued);

    release_step1.notify_one();
    while let Some(frame) = first_stream.recv().await {
        if let Frame::End { outcome, .. } = frame {
            assert_eq!(outcome, EndOutcome::Completed);
            break;
        }
    }

    // 冷重建新 Hub 先读第 1 回合结束后的同一磁盘映像，再分别在冷/热 Hub 发同一条下一轮消息比对完整模型请求
    let cold_model = Arc::new(QueueModel::new(vec![text_reply("cold-done")]));
    let cold_hub = build_hub(
        data.path(),
        Arc::clone(&cold_model) as Arc<dyn ModelClient>,
        |_, _| {},
    );
    run_turn_to_end(&cold_hub, &root, "turn 2 check").await;
    cold_hub.shutdown_all().await;

    // 对比驻留第 1 回合内实际观察序列 vs 冷 Hub 第 2 回合看到的完整第 1 回合历史
    {
        let calls = hot_model.calls.lock().unwrap();
        assert!(matches!(calls[1].as_slice(), [
            ModelMessage::System { name: Some(name), .. },
            ModelMessage::User { .. },
            ModelMessage::Assistant { text, .. },
            ModelMessage::User { .. },
        ] if name == "permission_mode" && text == "assistant-before-inbox"));
    }
    let cold_seen_str = cold_model.seen_messages.lock().unwrap()[0].clone();
    assert!(cold_seen_str.contains("assistant-before-inbox"));
    assert!(cold_seen_str.contains("mid-inference ping"));
    assert!(cold_seen_str.contains("assistant-after-inbox"));
    // 两条独立 Assistant 之间被来信分隔，绝未被合并成 assistant-before-inbox\nassistant-after-inbox
    assert!(!cold_seen_str.contains("assistant-before-inbox\\nassistant-after-inbox"));
    hub.shutdown_all().await;
}

#[tokio::test]
async fn subagent_birth_commits_first_new_task_before_any_concurrent_message_can_preempt() {
    const TASK: &str = "initial-delegated-task";
    const MESSAGE: &str = "immediate-followup-msg";
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let child_model = Arc::new(MidInferenceGatedModel {
        entered_first: Arc::new(Notify::new()),
        release_first: Arc::new(Notify::new()),
        calls: Mutex::new(Vec::new()),
    });
    let hub = build_hub(data.path(), child_model.clone(), |_, _| {});
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);

    // 派生返回后立即发信，保留来信与第一步取输入的竞争。
    let spawned = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("racer".to_owned()),
                description: "birth ordering".to_owned(),
                prompt: TASK.to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    let delivery = hub
        .send_agent_message(&root, "racer", MESSAGE.to_owned())
        .await
        .unwrap();
    assert_eq!(delivery.delivery, AgentDeliveryKind::Queued);
    let child_loc = SessionLocator::for_session(
        root.cwd().clone(),
        root.session_id().clone(),
        spawned.session_id,
    );
    let mut sub = hub
        .subscribe_events(&child_loc, SubscriberKind::Headless)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        child_model.entered_first.notified().await;
        child_model.release_first.notify_one();
        loop {
            if let Frame::End { turn_id, outcome } = sub.recv().await.unwrap() {
                assert_eq!(turn_id, session::TurnId::FIRST);
                assert_eq!(outcome, EndOutcome::Completed);
                break;
            }
        }
    })
    .await
    .unwrap();
    hub.shutdown_all().await;

    let disk_records = SessionStore::new(data.path())
        .load_session(&child_loc)
        .unwrap()
        .records;
    assert!(matches!(
        disk_records.get(1),
        Some(TranscriptRecord::NewTask { turn_id: session::TurnId::FIRST, prompt, .. }) if prompt == TASK
    ));
    let deliveries: Vec<_> = disk_records
        .iter()
        .filter(|record| matches!(record, TranscriptRecord::AgentMessage { .. }))
        .collect();
    assert!(matches!(deliveries.as_slice(), [
        TranscriptRecord::AgentMessage { turn_id: session::TurnId::FIRST, content, queued_in_turn: true, .. }
    ] if content == MESSAGE));

    // 首次取输入前到达会合并为两个内容块，之后到达则在下一步交付。父级结算也会使用同一模型。
    let calls = child_model.calls.lock().unwrap();
    assert!(matches!(calls[0].as_slice(), [
        ModelMessage::System { name: Some(name), .. },
        ModelMessage::User { parts },
    ] if name == "permission_mode" && matches!(parts.first(), Some(ContentPart::Text(text)) if text.ends_with(TASK))));
    let last = calls
        .iter()
        .rev()
        .find_map(|call| {
            let inputs: Vec<_> = call
                .iter()
                .filter_map(|msg| match msg {
                    ModelMessage::User { parts } => Some(parts),
                    ModelMessage::System { .. }
                    | ModelMessage::Assistant { .. }
                    | ModelMessage::Tool { .. } => None,
                })
                .flatten()
                .collect();
            inputs.iter().any(|part| matches!(part, ContentPart::Text(text) if text.ends_with(TASK) || text.ends_with(MESSAGE))).then_some(inputs)
        })
        .unwrap();
    assert!(
        matches!(last.as_slice(), [ContentPart::Text(task), ContentPart::Text(message)] if task.ends_with(TASK) && message.ends_with(MESSAGE))
    );
}

#[tokio::test]
async fn shared_tool_gets_the_current_caller_and_closes_only_sessions_that_ran() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let shared_closed = Arc::new(Mutex::new(Vec::new()));
    let model = Arc::new(QueueModel::new(vec![
        tool_reply("c1", "shared_probe", "{}"),
        text_reply("root-t1"),
        tool_reply("c2", "shared_probe", "{}"),
        text_reply("child-t1"),
        text_reply("root-settled-child"),
        tool_reply("c3", "shared_probe", "{}"),
        text_reply("root-t3"),
    ]));
    let store = SessionStore::new(data.path());
    let hub = build_hub(data.path(), model, |builder, _| {
        builder.register(ProbeTool {
            closed: Arc::clone(&shared_closed),
            ..ProbeTool::default()
        });
    });
    let cold = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    hub.delete_session(&cold).await.unwrap();
    assert!(shared_closed.lock().unwrap().is_empty());

    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let root_id = root.session_id().as_str().to_owned();
    run_turn_to_end(&hub, &root, "turn 1").await;
    let other = tempdir().unwrap();
    let wrong_workspace = WorkspacePath::parse(other.path().to_str().unwrap()).unwrap();
    hub.delete_session(&SessionLocator::root(
        wrong_workspace,
        root.session_id().clone(),
    ))
    .await
    .unwrap();
    assert!(shared_closed.lock().unwrap().is_empty());

    let mut root_sub = hub
        .subscribe_events(&root, SubscriberKind::Headless)
        .await
        .unwrap();
    let child = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("sub".to_owned()),
                description: "probe".to_owned(),
                prompt: "go".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    let child_id = child.session_id.as_str().to_owned();
    let child_loc = SessionLocator::for_session(
        root.cwd().clone(),
        root.session_id().clone(),
        child.session_id,
    );
    wait_child_and_root_settlement_end(&mut root_sub).await;

    let probes = |loc: &SessionLocator| {
        store
            .load_session(loc)
            .unwrap()
            .records
            .into_iter()
            .filter_map(|record| {
                if let TranscriptRecord::ToolResult { output, .. } = record {
                    Some(output)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(probes(&child_loc), vec![format!("{root_id}:{child_id}")]);
    hub.delete_session(&child_loc).await.unwrap();
    assert_eq!(*shared_closed.lock().unwrap(), vec![child_id.clone()]);

    run_turn_to_end(&hub, &root, "turn 3").await;
    assert_eq!(probes(&root), vec![format!("{root_id}:{root_id}"); 2]);
    hub.shutdown_all().await;
    assert_eq!(*shared_closed.lock().unwrap(), vec![child_id, root_id]);
}

#[tokio::test]
async fn shutdown_drains_tools_even_when_the_first_caller_leaves() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let tool = ProbeTool::default();
    let closed = Arc::clone(&tool.closed);
    let in_flight = Arc::clone(&tool.in_flight);
    let finish = Arc::clone(&tool.finish);
    let model = Arc::new(QueueModel::new(vec![
        tool_reply("slow", "shared_probe", "{}"),
        text_reply("done"),
    ]));
    let hub = build_hub(data.path(), model, |builder, _| {
        builder.register(tool);
    });
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    hub.send_message(&root, auto_message("go", None))
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(5), async {
        in_flight.notified().await;
        tokio::select! {
            biased;
            () = hub.shutdown_all() => panic!("shutdown finished before tool exit"),
            () = std::future::ready(()) => {}
        }
        assert!(matches!(
            hub.subscribe_events(&root, SubscriberKind::Headless).await,
            Err(AgentError::Cancelled)
        ));
        let second = hub.shutdown_all();
        tokio::pin!(second);
        tokio::select! {
            biased;
            () = &mut second => panic!("second caller skipped draining"),
            () = std::future::ready(()) => {}
        }
        assert!(closed.lock().unwrap().is_empty());
        finish.notify_one();
        second.await;
        let id = root.session_id().as_str();
        assert_eq!(*closed.lock().unwrap(), ["finished", id]);
        run_turn_to_end(&hub, &root, "resume").await;
        hub.shutdown_all().await;
        assert_eq!(*closed.lock().unwrap(), ["finished", id, id]);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn replacing_single_wait_for_input_slot_resolves_displaced_waiter_as_cancelled() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let model: Arc<dyn ModelClient> = Arc::new(MidInferenceGatedModel {
        entered_first: Arc::clone(&entered),
        release_first: Arc::clone(&release),
        calls: Mutex::new(Vec::new()),
    });
    let hub = build_hub(data.path(), model, |_, _| {});
    let root = create_root(&hub, ws.path(), PermissionMode::ReadOnly);
    let _started = hub
        .send_message(&root, auto_message("park", Some(SubscriberKind::Headless)))
        .await
        .unwrap();
    entered.notified().await;

    let hub_first = hub.clone();
    let root_first = root.clone();
    let first_waiter = tokio::spawn(async move {
        agent::wait_for_input(
            &hub_first,
            &root_first,
            Duration::from_secs(60),
            &CancellationToken::new(),
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(25)).await;

    let second_cancel = CancellationToken::new();
    let second_trigger = second_cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(25)).await;
        second_trigger.cancel();
    });
    let second_out =
        agent::wait_for_input(&hub, &root, Duration::from_secs(60), &second_cancel).await;
    let first_out = first_waiter.await.unwrap();

    assert_eq!(first_out, WaitOutcome::Cancelled);
    assert_eq!(second_out, WaitOutcome::Cancelled);

    release.notify_one();
    hub.shutdown_all().await;
}

struct QueueModel {
    steps: Mutex<VecDeque<ScriptStep>>,
    scripted_model: Option<&'static str>,
    seen_messages: Mutex<Vec<String>>,
}

impl QueueModel {
    fn new(steps: Vec<ScriptStep>) -> Self {
        Self {
            steps: Mutex::new(VecDeque::from(steps)),
            scripted_model: None,
            seen_messages: Mutex::new(Vec::new()),
        }
    }

    fn for_model(model_id: &'static str, steps: Vec<ScriptStep>) -> Self {
        Self {
            steps: Mutex::new(VecDeque::from(steps)),
            scripted_model: Some(model_id),
            seen_messages: Mutex::new(Vec::new()),
        }
    }
}

impl ModelClient for QueueModel {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let joined = format!("{:?}", request.messages);
        self.seen_messages.lock().unwrap().push(joined);
        let step = if self
            .scripted_model
            .is_none_or(|target| request.model_id == target)
        {
            self.steps.lock().unwrap().pop_front()
        } else {
            None
        }
        .unwrap_or_else(|| {
            ScriptStep::Reply(CompletionResponse {
                text: "default-done".to_owned(),
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
        });
        Box::pin(async move {
            let resp = match step {
                ScriptStep::Reply(r) => r,
                ScriptStep::WaitThenReply(notify, r) => {
                    tokio::select! {
                        () = cancel.cancelled() => return Err(LlmError::Cancelled),
                        () = notify.notified() => r,
                    }
                }
            };
            if !resp.text.is_empty() {
                on_delta(StreamDelta::Text(resp.text.clone()));
            }
            Ok(resp)
        })
    }
}

struct NeedApprovalTestTool;

impl Tool for NeedApprovalTestTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "need_approval",
            description: "Request user approval.",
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

fn build_hub(
    data_dir: &std::path::Path,
    model: Arc<dyn ModelClient>,
    extra_tools: impl FnOnce(&mut tool::ToolRegistryBuilder, WeakSessionHub),
) -> SessionHub {
    build_hub_with_lifecycle(data_dir, model, None, extra_tools)
}

fn build_hub_with_lifecycle(
    data_dir: &std::path::Path,
    model: Arc<dyn ModelClient>,
    lifecycle: Option<Arc<dyn agent::SessionLifecycleHook>>,
    extra_tools: impl FnOnce(&mut tool::ToolRegistryBuilder, WeakSessionHub),
) -> SessionHub {
    let store = SessionStore::new(data_dir);
    let catalog = Arc::new(ModelCatalog::load_builtin().unwrap());
    SessionHub::new_cyclic(store.clone(), lifecycle, move |weak_hub| {
        let mut builder = ToolRegistry::builder();
        extra_tools(&mut builder, weak_hub);
        TurnDeps::new(TurnDepsInit {
            model_client: model,
            catalog,
            store,
            compaction_model: None,
            tools: builder.build(),
            hooks: HookRunner::default(),
            max_stop_continuations: 0,
            prompt_contributors: Vec::new(),
        })
    })
}

fn create_root(hub: &SessionHub, ws: &std::path::Path, perms: PermissionMode) -> SessionLocator {
    let cwd = WorkspacePath::parse(ws.to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: "lead-session".to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: perms,
        })
        .unwrap();
    SessionLocator::root(cwd, meta.session_id)
}

fn text_reply(text: &str) -> ScriptStep {
    ScriptStep::Reply(CompletionResponse {
        text: text.to_owned(),
        reasoning: None,
        tool_calls: Vec::new(),
        usage: None,
    })
}

fn tool_reply(id: &str, name: &str, args: &str) -> ScriptStep {
    ScriptStep::Reply(CompletionResponse {
        text: String::new(),
        reasoning: None,
        tool_calls: vec![ToolCallRequest {
            id: id.to_owned(),
            name: name.to_owned(),
            arguments_json: args.to_owned(),
        }],
        usage: None,
    })
}

enum ScriptStep {
    Reply(CompletionResponse),
    WaitThenReply(Arc<Notify>, CompletionResponse),
}

fn has_parent_msg_and_closing(
    records: &[TranscriptRecord],
    sender: &str,
    msg_body: &str,
    closing_body: &str,
) -> bool {
    let has_msg = records.iter().any(|rec| {
        matches!(
            rec,
            TranscriptRecord::AgentMessage {
                from_path,
                content,
                ..
            } if from_path.as_str() == sender && content == msg_body
        )
    });
    let has_settle = records.iter().any(|rec| {
        matches!(
            rec,
            TranscriptRecord::AgentSettlement {
                from_path,
                outcome: SettlementKind::Completed,
                closing_text: Some(text),
                ..
            } if from_path.as_str() == sender && text == closing_body
        )
    });
    has_msg && has_settle
}

async fn assert_wake_paths_share_capacity(
    hub: &SessionHub,
    store: &SessionStore,
    root: &SessionLocator,
    running: session::SessionId,
) {
    let standby = |name| {
        seed_offline_subagent(
            store,
            root,
            root.session_id(),
            name,
            PermissionMode::ReadOnly,
        )
    };
    let idle = standby("standby");
    let wake = || auto_message("wake", None);
    let before = store.load_session(&idle).unwrap().records;
    // 第一次冷加载，第二次直接命中驻留实例。两次被拒都不应产生转录。
    for _ in 0..2 {
        assert!(matches!(
            hub.send_message(&idle, wake()).await,
            Err(AgentError::SubagentCapacityExceeded { .. })
        ));
    }
    assert_eq!(store.load_session(&idle).unwrap().records, before);

    // 释放一个名额后，两条入口并发竞争，只有一个调用可以真正启动。
    let active =
        SessionLocator::for_session(root.cwd().clone(), root.root_session_id().clone(), running);
    hub.abort_turn(&active).await.unwrap();
    wait_until_idle(hub, &active).await;
    let peer = standby("peer");
    let peer_before = store.load_session(&peer).unwrap().records;
    let (sdk, tree) = tokio::join!(
        hub.send_message(&idle, wake()),
        hub.send_agent_message(root, "peer", "wake".to_owned())
    );
    assert!(
        matches!(
            (&sdk, &tree),
            (
                Ok(SendMessageOutcome::Started { .. }),
                Err(AgentError::SubagentCapacityExceeded { .. })
            ) | (Err(AgentError::SubagentCapacityExceeded { .. }), Ok(_))
        ),
        "{sdk:?}, {tree:?}"
    );
    let (loser, original) = if sdk.is_err() {
        (&idle, before)
    } else {
        (&peer, peer_before)
    };
    assert_eq!(store.load_session(loser).unwrap().records, original);
}

struct RecordingLifecycleHook {
    deleted: Arc<Mutex<Vec<String>>>,
}

impl agent::SessionLifecycleHook for RecordingLifecycleHook {
    fn on_turn_start<'a>(
        &'a self,
        _locator: &'a SessionLocator,
        _turn_id: session::TurnId,
    ) -> Pin<Box<dyn Future<Output = Option<agent::TurnEndFuture>> + Send + 'a>> {
        Box::pin(async { None })
    }

    fn on_session_deleted<'a>(
        &'a self,
        locator: &'a SessionLocator,
    ) -> Pin<Box<dyn Future<Output = Result<(), agent::LifecycleError>> + Send + 'a>> {
        self.deleted
            .lock()
            .unwrap()
            .push(locator.session_id().as_str().to_owned());
        Box::pin(async { Ok(()) })
    }
}

fn seed_offline_subagent(
    store: &SessionStore,
    root: &SessionLocator,
    parent_id: &session::SessionId,
    path: &str,
    permission_mode: PermissionMode,
) -> SessionLocator {
    let (loc, opened) = store
        .create_subagent_first_turn(
            session::CreateSubagentSessionInput {
                interaction: session::SessionInteraction::Interactive,
                session_id: session::SessionId::generate(),
                cwd: root.cwd().clone(),
                root_session_id: root.root_session_id().clone(),
                parent_session_id: parent_id.clone(),
                full_path: session::AgentPath::parse(path).unwrap(),
                description: path.to_owned(),
                model: "openai/gpt-5.4".to_owned(),
                permission_mode,
            },
            session::AgentPath::lead(),
            format!("seed {path}"),
        )
        .unwrap();
    drop(opened);
    loc
}

struct ParallelChildApprovalTool;

impl Tool for ParallelChildApprovalTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "parallel_child_approval",
            description: "ParallelSafe child tool requesting forwarded approval.",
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

struct MidInferenceGatedModel {
    entered_first: Arc<Notify>,
    release_first: Arc<Notify>,
    calls: Mutex<Vec<Vec<ModelMessage>>>,
}

impl ModelClient for MidInferenceGatedModel {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let idx = {
            let mut guard = self.calls.lock().unwrap();
            guard.push(request.messages.clone());
            guard.len() - 1
        };
        let entered = Arc::clone(&self.entered_first);
        let release = Arc::clone(&self.release_first);
        Box::pin(async move {
            let text = match idx {
                0 => {
                    entered.notify_one();
                    tokio::select! {
                        () = release.notified() => {}
                        () = cancel.cancelled() => return Err(LlmError::Cancelled),
                    }
                    "assistant-before-inbox".to_owned()
                }
                1 => "assistant-after-inbox".to_owned(),
                _ => "followup-done".to_owned(),
            };
            on_delta(StreamDelta::Text(text.clone()));
            Ok(CompletionResponse {
                text,
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
        })
    }
}

#[derive(Default)]
struct ProbeTool {
    in_flight: Arc<Notify>,
    finish: Arc<Notify>,
    closed: Arc<Mutex<Vec<String>>>,
}

impl Tool for ProbeTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "shared_probe",
            description: "lifecycle probe",
            parameters_schema_json: r#"{"type":"object"}"#,
            parallel_safe: true,
            modifies_files: false,
            accesses_network: false,
        }
    }

    fn prepare<'a>(
        &'a self,
        _arguments_json: &'a str,
        ctx: &'a ToolContext<'a>,
    ) -> PrepareFuture<'a> {
        let out = format!("{}:{}", ctx.root_session_id(), ctx.session_id());
        PreparedCall::plain(move |ctx| async move {
            if ctx.call_id() == "slow" {
                self.in_flight.notify_one();
                ctx.cancel().cancelled().await;
                self.finish.notified().await;
                self.closed.lock().unwrap().push("finished".into());
            }
            ToolOutcome::ok(out)
        })
    }

    fn on_session_closed(&self, session_id: &str) {
        self.closed.lock().unwrap().push(session_id.to_owned());
    }
}

async fn wait_child_and_root_settlement_end(root_sub: &mut agent::Subscription) {
    let mut child_idle = false;
    let mut root_ended = false;
    while !(child_idle && root_ended) {
        let frame = tokio::time::timeout(Duration::from_secs(5), root_sub.recv())
            .await
            .expect("timed out waiting for child settlement turn on root")
            .expect("root subscription closed before settlement turn ended");
        match frame {
            Frame::ChildSession {
                status: ChildSessionStatus::Idle { .. },
                ..
            } => child_idle = true,
            Frame::End { .. } => root_ended = true,
            Frame::Snapshot { .. }
            | Frame::Start { .. }
            | Frame::InputScheduled { .. }
            | Frame::Turn(_)
            | Frame::InteractionRequested(_)
            | Frame::InteractionResolved { .. }
            | Frame::UserInput { .. }
            | Frame::InputDiscarded { .. }
            | Frame::PermissionChanged { .. }
            | Frame::ChildSession {
                status: ChildSessionStatus::Spawned | ChildSessionStatus::Running,
                ..
            } => {}
        }
    }
}

async fn run_turn_to_end(hub: &SessionHub, locator: &SessionLocator, text: &str) {
    let SendMessageOutcome::Started {
        subscription: Some(mut sub),
        ..
    } = hub
        .send_message(locator, auto_message(text, Some(SubscriberKind::Headless)))
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };
    while let Some(frame) = sub.recv().await {
        if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
}

async fn wait_until_idle(hub: &SessionHub, locator: &SessionLocator) {
    let mut sub = hub
        .subscribe_events(locator, SubscriberKind::Headless)
        .await
        .unwrap();
    while let Some(frame) = sub.recv().await {
        if matches!(
            frame,
            Frame::Snapshot {
                state: SessionRuntimeState::Idle,
                ..
            } | Frame::End { .. }
        ) {
            break;
        }
    }
}
