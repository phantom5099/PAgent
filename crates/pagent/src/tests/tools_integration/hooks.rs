//! 通过真实脚本、会话转录和模型输入检查钩子的业务边界。

use std::{fmt::Write, fs, path::Path, time::Duration};

use agent::{
    AgentError, EndOutcome, Frame, IncomingPart, MessageDelivery, SendMessageInput,
    SendMessageOutcome, SpawnSubagentInput, SubscriberKind,
};
use llm::{ContentPart, ModelMessage};
use session::{
    AgentPath, PermissionMode, SessionLocator, SessionStore, SettlementKind, StoredPart,
    TranscriptRecord, TurnId, UiTurnItemView, UserSource,
};
use tempfile::tempdir;
use tools_ask_user::AskUserReply;

use super::{
    ScriptedModel, auto_message, build_assembled_for_tools, create_root_session,
    run_interactive_turn, start_interactive_turn, text_step, tool_step, wait_child_idle_on_root,
    wait_external_interaction_frame, wait_for_wait_agent_call, wait_turn_ended,
};
use crate::interactions::{self, InteractionAnswer};

#[tokio::test]
async fn rejected_prompt_is_not_written_or_delivered() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    configure(
        data.path(),
        &[(
            "user_prompt_submit",
            &reply(r#"{"decision":"block","reason":"blocked"}"#),
        )],
    );
    let model = ScriptedModel::new(vec![]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    let locator = create_root_session(rt.hub(), ws.path(), "admission");
    for delivery in [
        MessageDelivery::Auto { subscribe: None },
        MessageDelivery::FollowUp,
    ] {
        let message = SendMessageInput {
            parts: vec![IncomingPart::Text("secret".to_owned())],
            input_id: None,
            delivery,
        };
        assert!(matches!(
            rt.hub().send_message(&locator, message).await,
            Err(AgentError::Forbidden { .. })
        ));
    }
    assert_eq!(rt.sessions().read_ui_turns(&locator).unwrap(), []);
    assert!(model.last_messages.lock().unwrap().is_empty());
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn stop_continues_the_same_turn_and_only_the_final_outcome_is_settled() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    fs::write(data.path().join("config.yaml"), "maxStopContinuations: 1\n").unwrap();
    let again = reply(r#"{"decision":"continue","reason":"retry"}"#);
    let once = if cfg!(windows) {
        format!("if not exist checked (echo once>checked & {again})")
    } else {
        format!("if [ ! -f checked ]; then touch checked; {again}; fi")
    };
    configure(
        data.path(),
        &[
            ("session_start", &reply(r#"{"additionalContext":"start"}"#)),
            (
                "user_prompt_submit",
                &reply(r#"{"additionalContext":"prompt"}"#),
            ),
            ("stop", &once),
            ("turn_end", "echo end >> ends"),
        ],
    );
    let model = ScriptedModel::new(vec![text_step("first"), text_step("second")]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    let loc = create_root_session(rt.hub(), ws.path(), "stop");
    assert_eq!(
        run_interactive_turn(rt.hub(), &loc, "task").await,
        EndOutcome::Completed
    );
    let messages = context(&model);
    assert_eq!(messages.last().unwrap(), "retry");
    assert!(messages.iter().any(|s| s == "start"));
    assert!(messages.iter().any(|s| s == "prompt"));
    let turns = rt.sessions().read_ui_turns(&loc).unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(
        turns[0]
            .items
            .iter()
            .filter(|i| matches!(i, UiTurnItemView::UserMessage { .. }))
            .count(),
        1
    );
    assert!(
        matches!(turns[0].items.last(), Some(UiTurnItemView::AssistantMessage {content}) if content=="second")
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("ends"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn repeated_stop_feedback_is_bounded_per_turn_across_tool_calls() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    fs::write(data.path().join("config.yaml"), "maxStopContinuations: 1\n").unwrap();
    configure(
        data.path(),
        &[(
            "stop",
            &reply(r#"{"decision":"continue","reason":"retry"}"#),
        )],
    );
    let model = ScriptedModel::new(vec![
        text_step("first"),
        tool_step(vec![("inspect", "list_dir", r#"{"path":"."}"#)]),
        text_step("revised"),
        text_step("next"),
        text_step("revised again"),
        text_step("unused"),
    ]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    let loc = create_root_session(rt.hub(), ws.path(), "bounded stop");
    for (turn_id, pending) in [(TurnId::FIRST, 3), (TurnId::FIRST.next(), 1)] {
        let outcome = tokio::time::timeout(
            Duration::from_secs(10),
            run_interactive_turn(rt.hub(), &loc, "review"),
        )
        .await
        .unwrap();
        assert!(matches!(outcome, EndOutcome::Error(_)));
        assert_eq!(model.steps.lock().unwrap().len(), pending);
        let records = SessionStore::new(data.path())
            .load_session(&loc)
            .unwrap()
            .records;
        assert_eq!(
            records
                .iter()
                .filter(|r| matches!(r,
                    TranscriptRecord::AdditionalContext { turn_id: id, .. } if *id == turn_id
                ))
                .count(),
            1
        );
    }
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn tool_feedback_follows_all_results_and_a_blocked_call_has_no_post_event() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    fs::write(data.path().join("hooks.yaml"), format!(
        "hooks:\n  - event: pre_tool_use\n    matcher: write_file\n    command: exit 2\n  - event: post_tool_use\n    command: |\n      {}\n",
        reply(r#"{"additionalContext":"tool note"}"#)
    )).unwrap();
    let model = ScriptedModel::new(vec![
        tool_step(vec![
            ("a", "list_dir", r#"{"path":"."}"#),
            ("b", "list_dir", r#"{"path":"."}"#),
            (
                "c",
                "write_file",
                r#"{"path":"blocked.txt","content":"forbidden"}"#,
            ),
        ]),
        text_step("done"),
    ]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    let loc = create_root_session(rt.hub(), ws.path(), "batch");
    assert_eq!(
        run_interactive_turn(rt.hub(), &loc, "tools").await,
        EndOutcome::Completed
    );
    assert!(!ws.path().join("blocked.txt").exists());
    assert!(matches!(
        model.last_messages.lock().unwrap().as_slice(),
        [
            ..,
            ModelMessage::Tool { call_id: first, .. },
            ModelMessage::Tool { call_id: second, .. },
            ModelMessage::Tool { call_id: third, .. },
            ModelMessage::System { .. },
            ModelMessage::System { .. }
        ] if first == "a" && second == "b" && third == "c"
    ));
    assert_eq!(context(&model), ["tool note", "tool note"]);
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn only_committed_summary_restores_context_even_after_restart() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    configure(
        data.path(),
        &[
            ("pre_compact", "echo start >> compacted"),
            ("post_compact", &reply(r#"{"additionalContext":"resume"}"#)),
            ("session_start", "echo start >> starts"),
        ],
    );
    let model = ScriptedModel::new(vec![
        text_step("one"),
        text_step("two"),
        text_step("summary"),
    ]);
    let rt = build_assembled_for_tools(data.path(), model);
    let loc = create_root_session(rt.hub(), ws.path(), "compact");
    for (turn_id, task) in [(TurnId::FIRST, "first"), (TurnId::FIRST.next(), "second")] {
        assert_eq!(
            run_interactive_turn(rt.hub(), &loc, task).await,
            EndOutcome::Completed
        );
        if turn_id != TurnId::FIRST {
            // 模拟中断时已落盘、尚未到达收件吸收点的来信。
            SessionStore::new(data.path())
                .open_writer(&loc)
                .unwrap()
                .append(&TranscriptRecord::AgentMessage {
                    turn_id,
                    from_path: AgentPath::parse("review").unwrap(),
                    to_path: AgentPath::lead(),
                    content: "pending".to_owned(),
                    queued_in_turn: true,
                })
                .unwrap();
        }
        rt.hub().compact_session(&loc).await.unwrap();
    }
    assert_eq!(
        fs::read_to_string(ws.path().join("compacted"))
            .unwrap()
            .lines()
            .count(),
        1
    );
    rt.hub().shutdown_all().await;
    drop(rt);
    let model = ScriptedModel::new(vec![]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    assert_eq!(
        run_interactive_turn(rt.hub(), &loc, "more").await,
        EndOutcome::Completed
    );
    assert_eq!(context(&model), ["summary", "resume"]);
    assert!(matches!(
        model.last_messages.lock().unwrap().as_slice(),
        [.., ModelMessage::User { parts }, ModelMessage::System { text, .. }, ModelMessage::User { .. }]
            if text == "resume" && parts.iter().any(|part| matches!(part, ContentPart::Text(t) if t.contains("pending")))
    ));
    let fork = rt.hub().fork_session(&loc, None).await.unwrap();
    let forked = SessionLocator::root(fork.meta.cwd, fork.meta.session_id);
    assert_eq!(
        run_interactive_turn(rt.hub(), &forked, "forked").await,
        EndOutcome::Completed
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("starts"))
            .unwrap()
            .lines()
            .count(),
        2
    );
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn abort_runs_interrupt_and_turn_end_but_never_stop() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    configure(
        data.path(),
        &[
            ("interrupt", "echo interrupt >> events"),
            ("turn_end", "echo end >> events"),
            ("stop", "echo stop >> events"),
        ],
    );
    let model = ScriptedModel::new(vec![tool_step(vec![(
        "wait",
        "wait_agent",
        r#"{"timeout_ms":60000}"#,
    )])]);
    let rt = build_assembled_for_tools(data.path(), model);
    let loc = create_root_session(rt.hub(), ws.path(), "abort");
    let mut sub = start_interactive_turn(rt.hub(), &loc, "wait").await;
    wait_for_wait_agent_call(&mut sub).await;
    rt.hub().abort_turn(&loc).await.unwrap();
    assert_eq!(wait_turn_ended(&mut sub).await, EndOutcome::Interrupted);
    assert_eq!(
        fs::read_to_string(ws.path().join("events"))
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>(),
        ["interrupt", "end"]
    );
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn child_starts_once_and_reports_each_failed_stop_to_parent() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    fs::write(data.path().join("config.yaml"), "maxStopContinuations: 0\n").unwrap();
    configure(
        data.path(),
        &[
            ("subagent_start", "echo start >> child.log"),
            ("subagent_stop", "echo stop >> child.log"),
            ("user_prompt_submit", "exit 2"),
            (
                "stop",
                &reply(r#"{"decision":"continue","reason":"retry"}"#),
            ),
        ],
    );
    let rt = build_assembled_for_tools(data.path(), ScriptedModel::new(vec![]));
    let hub = rt.hub();
    let root = create_root_session(hub, ws.path(), "parent");
    let mut sub = hub
        .subscribe_events(&root, SubscriberKind::Interactive)
        .await
        .unwrap();
    let child = hub
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("review".to_owned()),
                description: "check".to_owned(),
                prompt: "first".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    for follow_up in [None, Some("second")] {
        if let Some(message) = follow_up {
            hub.send_agent_message(&root, "review", message.to_owned())
                .await
                .unwrap();
        }
        wait_child_idle_on_root(&mut sub, child.session_id.as_str()).await;
        assert!(matches!(
            wait_turn_ended(&mut sub).await,
            EndOutcome::Error(_)
        ));
    }
    let records = SessionStore::new(data.path())
        .load_session(&root)
        .unwrap()
        .records;
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(
                r,
                TranscriptRecord::AgentSettlement {
                    outcome: SettlementKind::Failed { .. },
                    closing_text: None,
                    ..
                }
            ))
            .count(),
        2
    );
    assert!(
        !records
            .iter()
            .any(|r| matches!(r, TranscriptRecord::AdditionalContext { .. }))
    );
    assert_eq!(
        fs::read_to_string(ws.path().join("child.log"))
            .unwrap()
            .split_whitespace()
            .collect::<Vec<_>>(),
        ["start", "stop", "stop"]
    );
    hub.shutdown_all().await;
}

#[tokio::test]
async fn steer_cannot_cross_a_turn_boundary_during_admission() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (rt, loc, mut first, question) = paused_at_question(data.path(), ws.path()).await;
    let hub = rt.hub();
    let pending = hub.send_message(
        &loc,
        SendMessageInput {
            parts: vec![IncomingPart::Text("only for the first turn".to_owned())],
            input_id: None,
            delivery: MessageDelivery::Steer {
                expected_turn_id: TurnId::FIRST,
            },
        },
    );
    let advance = async {
        wait_until_paused(ws.path()).await;
        dismiss_question(hub, &loc, question).await;
        assert_eq!(wait_turn_ended(&mut first).await, EndOutcome::Completed);
        let mut second = start_interactive_turn(hub, &loc, "second").await;
        let (id, _) = wait_external_interaction_frame(&mut second).await;
        fs::write(ws.path().join("release"), "").unwrap();
        (second, id)
    };
    let (result, (mut second, id)) = tokio::join!(pending, advance);
    assert!(matches!(
        result,
        Err(AgentError::TurnMismatch {
            expected_turn_id: TurnId::FIRST
        })
    ));
    dismiss_question(hub, &loc, id).await;
    assert_eq!(wait_turn_ended(&mut second).await, EndOutcome::Completed);
    for turn in rt.sessions().read_ui_turns(&loc).unwrap() {
        assert_eq!(
            turn.items
                .iter()
                .filter(|item| matches!(item, UiTurnItemView::UserMessage { .. }))
                .count(),
            1
        );
    }
    hub.shutdown_all().await;
}

#[tokio::test]
async fn abort_during_follow_up_admission_discards_the_head_and_waiting_tasks() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let (rt, loc, mut events, question) = paused_at_question(data.path(), ws.path()).await;
    let hub = rt.hub();
    let queue = |name: &str| {
        hub.send_message(
            &loc,
            SendMessageInput {
                parts: vec![IncomingPart::Text(name.to_owned())],
                input_id: Some(name.to_owned()),
                delivery: MessageDelivery::FollowUp,
            },
        )
    };
    assert!(matches!(
        queue("head").await,
        Ok(SendMessageOutcome::Scheduled { .. })
    ));
    assert!(!ws.path().join("ready").exists());
    dismiss_question(hub, &loc, question).await;
    assert_eq!(wait_turn_ended(&mut events).await, EndOutcome::Completed);
    wait_until_paused(ws.path()).await;
    assert!(matches!(
        hub.send_message(&loc, auto_message("race", None)).await,
        Err(AgentError::AdmissionPending)
    ));
    assert!(matches!(
        queue("tail").await,
        Ok(SendMessageOutcome::Scheduled { .. })
    ));
    let mut observer = hub
        .subscribe_events(&loc, SubscriberKind::Headless)
        .await
        .unwrap();
    assert!(
        matches!(observer.recv().await, Some(Frame::Snapshot { scheduled_ids, .. }) if scheduled_ids == ["head", "tail"])
    );
    hub.abort_turn(&loc).await.unwrap();
    let mut discarded = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while discarded.len() < 2 {
            let Frame::InputDiscarded { ids } = observer.recv().await.unwrap() else {
                panic!("only pending inputs may be discarded");
            };
            discarded.extend(ids);
        }
    })
    .await
    .unwrap();
    assert_eq!(discarded, ["head", "tail"]);
    fs::write(ws.path().join("release"), "").unwrap();
    hub.shutdown_all().await;
    assert_eq!(rt.sessions().read_ui_turns(&loc).unwrap().len(), 1);
}

#[tokio::test]
async fn renaming_during_follow_up_admission_preserves_offline_input() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    pause_hook(data.path(), ws.path(), "user_prompt_submit", "");
    let model = ScriptedModel::new(vec![text_step("done")]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    let hub = rt.hub();
    let loc = create_root_session(hub, ws.path(), "admission");
    hub.set_permission_mode(&loc, PermissionMode::FullAccess)
        .await
        .unwrap();
    let mut events = hub
        .subscribe_events(&loc, SubscriberKind::Headless)
        .await
        .unwrap();

    // 空闲实例仍持有旧窗口。改名写入的新指纹不能掩盖此前追加的输入。
    SessionStore::new(data.path())
        .open_writer(&loc)
        .unwrap()
        .append(&TranscriptRecord::User {
            turn_id: TurnId::FIRST,
            content: vec![StoredPart::Text {
                text: "offline".to_owned(),
            }],
            source: UserSource::User,
        })
        .unwrap();
    let pending = hub.send_message(
        &loc,
        SendMessageInput {
            parts: vec![IncomingPart::Text("next".to_owned())],
            input_id: None,
            delivery: MessageDelivery::FollowUp,
        },
    );
    let rename = async {
        wait_until_paused(ws.path()).await;
        hub.rename_session(&loc, "renamed".to_owned())
            .await
            .unwrap();
        fs::write(ws.path().join("release"), "").unwrap();
    };
    let (result, ()) = tokio::join!(pending, rename);
    assert!(
        matches!(result, Ok(SendMessageOutcome::Started { turn_id, .. }) if turn_id == TurnId::FIRST.next())
    );
    assert_eq!(wait_turn_ended(&mut events).await, EndOutcome::Completed);
    hub.shutdown_all().await;
    let messages = model.last_messages.lock().unwrap();
    let Some(ModelMessage::User { parts }) = messages.last() else {
        panic!("missing user input");
    };
    assert!(
        matches!(parts.as_slice(), [ContentPart::Text(first), ContentPart::Text(next)]
        if first == "offline" && next == "next")
    );
}

#[tokio::test]
async fn shutdown_cancels_prompt_admission_without_recreating_the_session_actor() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    pause_hook(data.path(), ws.path(), "user_prompt_submit", "");
    let model = ScriptedModel::new(vec![]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    let loc = create_root_session(rt.hub(), ws.path(), "shutdown");
    let hub = rt.hub();
    hub.set_permission_mode(&loc, PermissionMode::FullAccess)
        .await
        .unwrap();
    let mut sub = hub
        .subscribe_events(&loc, SubscriberKind::Interactive)
        .await
        .unwrap();
    let sending = hub.send_message(&loc, auto_message("held", None));
    let shutdown = async {
        wait_until_paused(ws.path()).await;
        hub.shutdown_all().await;
        while sub.recv().await.is_some() {}
    };
    let (result, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(sending, shutdown)
    })
    .await
    .unwrap();
    assert!(matches!(result, Err(AgentError::Cancelled)));
    assert_eq!(rt.sessions().read_ui_turns(&loc).unwrap(), []);
    assert!(model.last_messages.lock().unwrap().is_empty());
}

#[tokio::test]
async fn abort_during_post_tool_retains_the_completed_write() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    pause_hook(data.path(), ws.path(), "post_tool_use", "");
    let model = ScriptedModel::new(vec![
        tool_step(vec![
            ("saved", "write_file", r#"{"path":"result","content":"ok"}"#),
            (
                "later",
                "write_file",
                r#"{"path":"unwanted","content":"no"}"#,
            ),
        ]),
        text_step("unused"),
    ]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    let loc = create_root_session(rt.hub(), ws.path(), "write");
    rt.hub()
        .set_permission_mode(&loc, PermissionMode::FullAccess)
        .await
        .unwrap();
    let mut sub = start_interactive_turn(rt.hub(), &loc, "write").await;
    wait_until_paused(ws.path()).await;
    rt.hub().abort_turn(&loc).await.unwrap();
    assert_eq!(wait_turn_ended(&mut sub).await, EndOutcome::Interrupted);
    assert_eq!(fs::read_to_string(ws.path().join("result")).unwrap(), "ok");
    assert!(!ws.path().join("unwanted").exists());
    let records = SessionStore::new(data.path())
        .load_session(&loc)
        .unwrap()
        .records;
    assert!(records.iter().any(|r| matches!(r,
        TranscriptRecord::ToolResult { tool_call_id, .. } if tool_call_id == "saved"
    )));
    assert_eq!(model.steps.lock().unwrap().len(), 1);
    assert_eq!(
        run_interactive_turn(rt.hub(), &loc, "inspect").await,
        EndOutcome::Completed
    );
    assert!(matches!(
        model.last_messages.lock().unwrap().as_slice(),
        [.., ModelMessage::Assistant { tool_calls, .. }, ModelMessage::Tool { call_id, .. }, ModelMessage::User { .. }]
            if call_id == "saved" && tool_calls.len() == 1 && tool_calls[0].id == *call_id
    ));
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn messages_arriving_during_stop_supersede_the_old_feedback() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    fs::write(data.path().join("config.yaml"), "maxStopContinuations: 0\n").unwrap();
    let feedback = reply(r#"{"decision":"continue","reason":"outdated"}"#);
    pause_hook(data.path(), ws.path(), "stop", &feedback);
    let model = ScriptedModel::new(vec![text_step("first"), text_step("second")]);
    let rt = build_assembled_for_tools(data.path(), model);
    let loc = create_root_session(rt.hub(), ws.path(), "race");
    rt.hub()
        .set_permission_mode(&loc, PermissionMode::FullAccess)
        .await
        .unwrap();
    let mut sub = start_interactive_turn(rt.hub(), &loc, "first").await;
    wait_until_paused(ws.path()).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        assert!(matches!(
            rt.hub()
                .send_message(&loc, auto_message("follow up", None))
                .await
                .unwrap(),
            SendMessageOutcome::Queued { .. }
        ));
    })
    .await
    .unwrap();
    fs::write(ws.path().join("release"), "").unwrap();
    assert_eq!(wait_turn_ended(&mut sub).await, EndOutcome::Completed);
    let records = SessionStore::new(data.path())
        .load_session(&loc)
        .unwrap()
        .records;
    assert!(
        !records
            .iter()
            .any(|r| matches!(r, TranscriptRecord::AdditionalContext { .. }))
    );
    assert_eq!(
        records
            .iter()
            .filter(|r| matches!(r, TranscriptRecord::User { .. }))
            .count(),
        2
    );
    rt.hub().shutdown_all().await;
}

// 让第一轮停在真实交互上。首条消息绕过脚本等待点，下一条准入请求在脚本内暂停。
async fn paused_at_question(
    data: &Path,
    ws: &Path,
) -> (
    crate::AssembledRuntime,
    SessionLocator,
    agent::Subscription,
    String,
) {
    pause_hook(data, ws, "user_prompt_submit", "");
    fs::write(ws.join("ready"), "").unwrap();
    let ask = |id| {
        tool_step(vec![(
            id,
            "ask_user",
            r#"{"questions":[{"id":"q","prompt":"go?","questionType":"text"}]}"#,
        )])
    };
    let model = ScriptedModel::new(vec![
        ask("a"),
        text_step("done"),
        ask("b"),
        text_step("done"),
    ]);
    let rt = build_assembled_for_tools(data, model);
    let loc = create_root_session(rt.hub(), ws, "admission");
    rt.hub()
        .set_permission_mode(&loc, PermissionMode::FullAccess)
        .await
        .unwrap();
    let mut sub = start_interactive_turn(rt.hub(), &loc, "first").await;
    let (id, _) = wait_external_interaction_frame(&mut sub).await;
    fs::remove_file(ws.join("ready")).unwrap();
    (rt, loc, sub, id)
}

async fn dismiss_question(hub: &agent::SessionHub, loc: &SessionLocator, id: String) {
    interactions::resolve(
        hub,
        loc,
        id,
        InteractionAnswer::AskUser(AskUserReply::Cancelled),
    )
    .await
    .unwrap();
}

fn pause_hook(data: &Path, ws: &Path, event: &str, feedback: &str) {
    #[cfg(windows)]
    let script = format!(
        "@echo off\r\nif exist ready exit /b 0\r\necho yes>ready\r\n:wait\r\nif not exist release goto wait\r\n{feedback}\r\n"
    );
    #[cfg(not(windows))]
    let script = format!(
        "if [ -f ready ]; then exit 0; fi\ntouch ready\nwhile [ ! -f release ]; do sleep 0.05; done\n{feedback}\n"
    );
    fs::write(ws.join("check.cmd"), script).unwrap();
    configure(
        data,
        &[(
            event,
            if cfg!(windows) {
                "check.cmd"
            } else {
                "sh check.cmd"
            },
        )],
    );
}

async fn wait_until_paused(ws: &Path) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !ws.join("ready").exists() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn configure(data: &Path, rules: &[(&str, &str)]) {
    let mut yaml = String::from("hooks:\n");
    for (event, command) in rules {
        writeln!(yaml, "  - event: {event}\n    command: |\n      {command}").unwrap();
    }
    fs::write(data.join("hooks.yaml"), yaml).unwrap();
}

fn reply(json: &str) -> String {
    if cfg!(windows) {
        format!("echo {json}")
    } else {
        format!("echo '{json}'")
    }
}

fn context(model: &ScriptedModel) -> Vec<String> {
    model
        .last_messages
        .lock()
        .unwrap()
        .iter()
        .filter_map(|message| match message {
            ModelMessage::System {
                name: Some(name), ..
            } if name == "permission_mode" => None,
            ModelMessage::System { text, .. } => Some(text.clone()),
            ModelMessage::User { .. }
            | ModelMessage::Assistant { .. }
            | ModelMessage::Tool { .. } => None,
        })
        .collect()
}
