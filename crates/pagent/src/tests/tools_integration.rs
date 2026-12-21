mod hooks;

use std::{
    collections::VecDeque,
    fs,
    future::Future,
    path::Path,
    pin::Pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use agent::{
    AgentError, EndOutcome, Frame, PendingInteractionNotice, SendMessageOutcome, SessionHub,
    SpawnSubagentInput, SubscriberKind, Subscription, TurnFrame, WaitOutcome,
};
use approval::ApprovalOutcome;
use llm::{
    CompletionRequest, CompletionResponse, DeltaSink, LlmError, ModelClient, StreamDelta,
    ToolCallRequest,
};
use mcp::{McpConnectionState, McpScope};
use session::{
    CreateSessionInput, PermissionMode, SessionLocator, SessionStore, TurnId, UiTurnItemView,
    WorkspacePath,
};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use tools_ask_user::{AskAnswer, AskUserReply};

use super::auto_message;
use crate::{
    config::load_app_config,
    interactions::{self, InteractionAnswer, InteractionView},
    runtime::{AssembledRuntime, assemble_runtime_with_model},
};

#[tokio::test]
async fn temporary_write_access_is_scoped_to_the_approved_call_and_excludes_hooks() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let hook = if cfg!(windows) {
        r#"echo leak > hook-write & echo {"additionalContext":"hook-ran"} & exit /b 0"#
    } else {
        r#"echo leak > hook-write ; echo '{"additionalContext":"hook-ran"}'"#
    };
    fs::write(
        data.path().join("hooks.yaml"),
        format!("hooks:\n  - event: post_tool_use\n    matcher: execute_command\n    command: |\n      {hook}\n"),
    ).unwrap();
    let model = ScriptedModel::new(vec![
        tool_step(vec![
            (
                "file",
                "write_file",
                r#"{"path":"value","content":"initial"}"#,
            ),
            (
                "repeat",
                "write_file",
                r#"{"path":"value","content":"replaced"}"#,
            ),
            (
                "elevate",
                "execute_command",
                r#"{"command":"echo yes > allowed","sandboxPermissions":"workspace_write"}"#,
            ),
            (
                "normal",
                "execute_command",
                r#"{"command":"echo normal-started && echo no > denied"}"#,
            ),
        ]),
        text_step("done"),
        tool_step(vec![
            (
                "first",
                "execute_command",
                r#"{"command":"echo first > result"}"#,
            ),
            (
                "second",
                "execute_command",
                r#"{"command":"echo second > result"}"#,
            ),
        ]),
        text_step("done"),
    ]);
    let rt = build_assembled_for_tools(data.path(), model.clone());
    let loc = create_root_session(rt.hub(), ws.path(), "temporary grant");
    rt.hub()
        .set_permission_mode(&loc, PermissionMode::ReadOnly)
        .await
        .unwrap();
    answer_approvals(
        rt.hub(),
        &loc,
        &[
            ("file", ApprovalOutcome::AllowedOnce),
            ("repeat", ApprovalOutcome::Rejected),
            ("elevate", ApprovalOutcome::AllowedOnce),
            ("normal", ApprovalOutcome::AllowedOnce),
        ],
    )
    .await;
    verify_read_only_turn(ws.path(), data.path(), &loc, &model);
    rt.hub()
        .set_permission_mode(&loc, PermissionMode::Workspace)
        .await
        .unwrap();
    answer_approvals(
        rt.hub(),
        &loc,
        &[
            ("first", ApprovalOutcome::AllowedOnce),
            ("second", ApprovalOutcome::Rejected),
        ],
    )
    .await;
    assert_eq!(
        fs::read_to_string(ws.path().join("result")).unwrap().trim(),
        "first"
    );
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn web_browser_and_http_mcp_each_require_a_network_decision() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    fs::write(
        data.path().join("config.yaml"),
        "web:\n  search:\n    primary: deepseek\n",
    )
    .unwrap();
    fs::write(
        data.path().join("mcp.json"),
        r#"{"servers":[{"name":"docs","url":"https://example.invalid/mcp"}]}"#,
    )
    .unwrap();
    let url = r#"{"url":"https://example.invalid/test"}"#;
    let model = ScriptedModel::new(vec![
        tool_step(vec![
            ("fetch", "fetch_url", url),
            ("search", "web_search", r#"{"query":"test"}"#),
            ("nav", "browser_navigate", url),
            (
                "connect",
                "manage_mcp",
                r#"{"action":"connect","server":"docs"}"#,
            ),
            ("call", "mcp_call", r#"{"server":"docs","tool":"lookup"}"#),
        ]),
        text_step("done"),
    ]);
    let rt = build_assembled_for_tools(data.path(), model);
    let loc = create_root_session(rt.hub(), ws.path(), "network approvals");
    answer_approvals(
        rt.hub(),
        &loc,
        &[
            ("fetch", ApprovalOutcome::Rejected),
            ("search", ApprovalOutcome::Rejected),
            ("nav", ApprovalOutcome::Rejected),
            ("connect", ApprovalOutcome::Rejected),
            ("call", ApprovalOutcome::Rejected),
        ],
    )
    .await;
    let scope = McpScope::Workspace(ws.path().to_owned());
    assert_eq!(
        rt.mcp().list_servers(&scope).unwrap()[0].connection,
        McpConnectionState::Idle
    );
    rt.hub().shutdown_all().await;
}

#[tokio::test]
async fn use_skill_tool_executes_in_turn_for_project_and_missing_skills() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();

    let deploy_dir = ws.path().join(".pagent").join("skills").join("deploy");
    fs::create_dir_all(&deploy_dir).unwrap();
    fs::write(
        deploy_dir.join("SKILL.md"),
        "---\nname: deploy\ndescription: Deploy app\n---\n# Deploy Steps\nRun release.",
    )
    .unwrap();

    let model = ScriptedModel::new(vec![
        tool_step(vec![
            ("c1", "use_skill", r#"{"name":"deploy"}"#),
            ("c2", "use_skill", r#"{"name":"nonexistent"}"#),
        ]),
        text_step("done"),
    ]);
    let assembled = build_assembled_for_tools(data.path(), model);
    let store = SessionStore::new(data.path());

    let locator = create_root_session(assembled.hub(), ws.path(), "skill-workspace");
    assert_eq!(
        run_interactive_turn(assembled.hub(), &locator, "load skills").await,
        EndOutcome::Completed
    );
    let outputs = collect_tool_outputs(&store, &locator);
    assert!(outputs.iter().any(|(_, o)| o.contains("# Deploy Steps")));
    assert!(outputs.iter().any(|(_, o)| o.contains("nonexistent")));
    assembled.hub().shutdown_all().await;
}

#[tokio::test]
async fn todo_tools_execute_across_turns_and_reflect_hub_context_rollback() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = ScriptedModel::new(vec![
        tool_step(vec![(
            "c1",
            "todo_write",
            r#"{"todos":[{"id":"1","content":"keep me","status":"in_progress"}]}"#,
        )]),
        text_step("turn 1 done"),
        tool_step(vec![(
            "c2",
            "todo_write",
            r#"{"todos":[{"id":"2","content":"rolled back","status":"pending"}]}"#,
        )]),
        text_step("turn 2 done"),
        tool_step(vec![("c3", "todo_read", "{}")]),
        text_step("turn 3 done"),
    ]);
    let assembled = build_assembled_for_tools(data.path(), model);
    let store = SessionStore::new(data.path());
    let locator = create_root_session(assembled.hub(), ws.path(), "todo-turn");

    assert_eq!(
        run_interactive_turn(assembled.hub(), &locator, "t1").await,
        EndOutcome::Completed
    );
    assert_eq!(
        run_interactive_turn(assembled.hub(), &locator, "t2").await,
        EndOutcome::Completed
    );
    assembled
        .hub()
        .rollback_context(
            &locator,
            TurnId::parse(2).unwrap(),
            "undo turn 2".to_owned(),
        )
        .await
        .unwrap();
    assert_eq!(
        run_interactive_turn(assembled.hub(), &locator, "t3").await,
        EndOutcome::Completed
    );

    let read_outputs: Vec<String> = collect_tool_outputs(&store, &locator)
        .into_iter()
        .filter(|(name, _)| name == "todo_read")
        .map(|(_, out)| out)
        .collect();
    assert_eq!(read_outputs.len(), 1);
    assert!(read_outputs[0].contains("keep me"));
    assert!(!read_outputs[0].contains("rolled back"));
    assembled.hub().shutdown_all().await;
}

#[tokio::test]
async fn ask_user_tool_rejects_invalid_question_and_ties_display_to_frame() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let valid_args =
        r#"{"questions":[{"id":"why","prompt":"Explain your choice","questionType":"text"}]}"#;
    let model = ScriptedModel::new(vec![
        tool_step(vec![(
            "c1",
            "ask_user",
            r#"{"questions":[{"id":"q1","prompt":"why","questionType":"text","options":["x"]}]}"#,
        )]),
        text_step("bad schema handled"),
        tool_step(vec![("c2", "ask_user", valid_args)]),
        text_step("answered ok"),
    ]);
    let assembled = build_assembled_for_tools(data.path(), model);
    let store = SessionStore::new(data.path());
    let locator = create_root_session(assembled.hub(), ws.path(), "ask-turn");
    let other_loc = create_root_session(assembled.hub(), ws.path(), "other-root");

    // 非法题型必须在注册前失败，整轮零挂起帧
    let mut bad_sub = start_interactive_turn(assembled.hub(), &locator, "bad schema").await;
    loop {
        let frame = bad_sub.recv().await.unwrap();
        assert!(!matches!(frame, Frame::InteractionRequested(_)));
        if let Frame::End { outcome, .. } = frame {
            assert_eq!(outcome, EndOutcome::Completed);
            break;
        }
    }
    drop(bad_sub);

    let mut sub = start_interactive_turn(assembled.hub(), &locator, "ask why").await;
    let (ask_id, held_frame) = wait_external_interaction_frame(&mut sub).await;

    // 错会话归属与非法答复均不得消耗待答槽
    assert!(matches!(
        interactions::resolve(
            assembled.hub(),
            &other_loc,
            ask_id.clone(),
            InteractionAnswer::AskUser(AskUserReply::Cancelled)
        )
        .await,
        Err(AgentError::InteractionNotFound { .. })
    ));
    assert!(matches!(
        interactions::resolve(
            assembled.hub(),
            &locator,
            ask_id.clone(),
            InteractionAnswer::Approval(ApprovalOutcome::AllowedOnce)
        )
        .await,
        Err(AgentError::InvalidInput { .. })
    ));
    let invalid_reply = AskUserReply::Answered(vec![answer("why", &["   "])]);
    assert!(matches!(
        interactions::resolve(
            assembled.hub(),
            &locator,
            ask_id.clone(),
            InteractionAnswer::AskUser(invalid_reply)
        )
        .await,
        Err(AgentError::InvalidInput { .. })
    ));

    let good_reply = AskUserReply::Answered(vec![answer("why", &["because"])]);
    interactions::resolve(
        assembled.hub(),
        &locator,
        ask_id.clone(),
        InteractionAnswer::AskUser(good_reply),
    )
    .await
    .unwrap();
    assert_eq!(wait_turn_ended(&mut sub).await, EndOutcome::Completed);
    drop(sub);

    let Frame::InteractionRequested(notice) = held_frame else {
        panic!("expected a question")
    };
    let Some(InteractionView::AskUser(request)) = interactions::view(&notice) else {
        panic!("missing question")
    };
    assert_eq!(request.id, ask_id);
    assert_eq!(request.questions[0].id, "why");
    assert!(matches!(
        interactions::resolve(
            assembled.hub(),
            &locator,
            ask_id,
            InteractionAnswer::AskUser(AskUserReply::Cancelled)
        )
        .await,
        Err(AgentError::InteractionNotFound { .. })
    ));

    let outputs = collect_tool_outputs(&store, &locator);
    assert!(outputs.iter().any(|(_, o)| o.contains("because")));
    assembled.hub().shutdown_all().await;
}

#[tokio::test]
async fn ask_user_returns_unavailable_when_headless_and_cancels_on_root_delete() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let ask_q = r#"{"questions":[{"id":"q1","prompt":"confirm","questionType":"text"}]}"#;
    let assembled = build_assembled_for_tools(
        data.path(),
        Arc::new(RoleAskModel {
            ask_json: ask_q.to_owned(),
        }),
    );
    let store = SessionStore::new(data.path());

    let headless_loc = create_root_session(assembled.hub(), ws.path(), "headless-ask");
    let SendMessageOutcome::Started {
        subscription: Some(mut h_sub),
        ..
    } = assembled
        .hub()
        .send_message(
            &headless_loc,
            auto_message("ask-once", Some(SubscriberKind::Headless)),
        )
        .await
        .unwrap()
    else {
        panic!("expected Started");
    };
    assert_eq!(wait_turn_ended(&mut h_sub).await, EndOutcome::Completed);
    drop(h_sub);
    assert!(
        collect_tool_outputs(&store, &headless_loc)
            .iter()
            .any(|(n, o)| n == "ask_user" && o.contains("ask_user unavailable"))
    );

    let lost = create_root_session(assembled.hub(), ws.path(), "disconnect");
    let mut observer = assembled
        .hub()
        .subscribe_events(&lost, SubscriberKind::Headless)
        .await
        .unwrap();
    let mut live = start_interactive_turn(assembled.hub(), &lost, "ask-once").await;
    let (id, _frame) = wait_external_interaction_frame(&mut live).await;
    drop(live);
    let mut resolved = Vec::new();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), observer.recv())
            .await
            .unwrap()
            .unwrap();
        if let Frame::InteractionResolved { id } = frame {
            resolved.push(id);
        } else if matches!(frame, Frame::End { .. }) {
            break;
        }
    }
    assert_eq!(resolved, [id]);
    assert_eq!(
        collect_tool_outputs(&store, &lost),
        collect_tool_outputs(&store, &headless_loc)
    );

    let root2 = create_root_session(assembled.hub(), ws.path(), "root-delete");
    let mut sub2 = start_interactive_turn(assembled.hub(), &root2, "ask-once").await;
    let (del_ask_id, r2_frame) = wait_external_interaction_frame(&mut sub2).await;
    drop(r2_frame);
    assembled.hub().delete_session(&root2).await.unwrap();
    drop(sub2);
    assert!(matches!(
        interactions::resolve(
            assembled.hub(),
            &root2,
            del_ask_id,
            InteractionAnswer::AskUser(AskUserReply::Cancelled)
        )
        .await,
        Err(AgentError::SessionDeleted { .. })
    ));

    assembled.hub().shutdown_all().await;
}

#[tokio::test]
async fn ask_user_records_cancelled_for_stopped_child_and_keeps_ancestor_answerable_on_child_close()
{
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let ask_q = r#"{"questions":[{"id":"q1","prompt":"confirm","questionType":"text"}]}"#;
    let assembled = build_assembled_for_tools(
        data.path(),
        Arc::new(RoleAskModel {
            ask_json: ask_q.to_owned(),
        }),
    );
    let store = SessionStore::new(data.path());

    let root = create_root_session(assembled.hub(), ws.path(), "ancestor-ask");
    let mut root_sub = start_interactive_turn(assembled.hub(), &root, "ask-once").await;
    let (root_ask_id, root_frame) = wait_external_interaction_frame(&mut root_sub).await;
    drop(root_frame);

    let stopped_child = assembled
        .hub()
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("asker-stop".to_owned()),
                description: "stop cancelled".to_owned(),
                prompt: "ask-once".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    let (stopped_ask_id, stopped_frame) = wait_external_interaction_frame(&mut root_sub).await;
    drop(stopped_frame);
    let stopped_loc = SessionLocator::for_session(
        root.cwd().clone(),
        root.root_session_id().clone(),
        stopped_child.session_id,
    );
    assert_reconnected_questions(assembled.hub(), &root, &root_ask_id, &stopped_ask_id).await;
    interactions::resolve(
        assembled.hub(),
        &root,
        stopped_ask_id,
        InteractionAnswer::AskUser(AskUserReply::Cancelled),
    )
    .await
    .unwrap();
    wait_child_idle_on_root(&mut root_sub, stopped_loc.session_id().as_str()).await;
    assert!(
        collect_tool_outputs(&store, &stopped_loc)
            .iter()
            .any(|(n, o)| n == "ask_user" && o.contains("ask_user cancelled by user"))
    );

    let deleted_child = assembled
        .hub()
        .spawn_subagent(
            &root,
            SpawnSubagentInput {
                name: Some("asker-del".to_owned()),
                description: "delete child".to_owned(),
                prompt: "ask-once".to_owned(),
                model: None,
            },
        )
        .await
        .unwrap();
    let (deleted_ask_id, deleted_frame) = wait_external_interaction_frame(&mut root_sub).await;
    drop(deleted_frame);
    let deleted_loc = SessionLocator::for_session(
        root.cwd().clone(),
        root.root_session_id().clone(),
        deleted_child.session_id,
    );
    assembled.hub().delete_session(&deleted_loc).await.unwrap();

    assert!(matches!(
        interactions::resolve(
            assembled.hub(),
            &root,
            deleted_ask_id,
            InteractionAnswer::AskUser(AskUserReply::Cancelled)
        )
        .await,
        Err(AgentError::InteractionNotFound { .. })
    ));
    interactions::resolve(
        assembled.hub(),
        &root,
        root_ask_id,
        InteractionAnswer::AskUser(AskUserReply::Answered(vec![answer("q1", &["ancestor-ok"])])),
    )
    .await
    .unwrap();
    assert_eq!(wait_turn_ended(&mut root_sub).await, EndOutcome::Completed);
    drop(root_sub);
    assert!(
        collect_tool_outputs(&store, &root)
            .iter()
            .any(|(n, o)| n == "ask_user" && o.contains("ancestor-ok"))
    );
    assembled.hub().shutdown_all().await;
}

#[tokio::test]
async fn wait_agent_tool_distinguishes_pre_and_mid_cancel_from_timeout_and_input() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let lead_entered_wait = Arc::new(tokio::sync::Notify::new());
    let assembled = build_assembled_for_tools(
        data.path(),
        Arc::new(WaitAgentModel {
            lead_entered_wait: Arc::clone(&lead_entered_wait),
        }),
    );
    let store = SessionStore::new(data.path());

    let loc_timeout = create_root_session(assembled.hub(), ws.path(), "wait-timeout");
    assert_eq!(
        run_interactive_turn(assembled.hub(), &loc_timeout, "timeout-check").await,
        EndOutcome::Completed
    );
    assert!(
        collect_tool_outputs(&store, &loc_timeout)
            .iter()
            .any(|(n, o)| n == "wait_agent" && o.contains("timed_out"))
    );

    let loc_wake = create_root_session(assembled.hub(), ws.path(), "wait-wake");
    let mut wake_sub = start_interactive_turn(assembled.hub(), &loc_wake, "spawn-and-wait").await;
    wait_for_wait_agent_call(&mut wake_sub).await;
    lead_entered_wait.notify_one();
    assert_eq!(wait_turn_ended(&mut wake_sub).await, EndOutcome::Completed);
    assert!(
        collect_tool_outputs(&store, &loc_wake)
            .iter()
            .any(|(n, o)| n == "wait_agent" && o.contains("input"))
    );

    // 调用前已取消与等待中取消均立即收敛为 Cancelled（且工具侧记录 wait_agent cancelled 错误而非 timed_out）
    let loc_cancel = create_root_session(assembled.hub(), ws.path(), "wait-cancel-err");
    let mut cancel_sub = start_interactive_turn(assembled.hub(), &loc_cancel, "long-wait").await;
    wait_for_wait_agent_call(&mut cancel_sub).await;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let pre_cancelled = CancellationToken::new();
    pre_cancelled.cancel();
    assert_eq!(
        agent::wait_for_input(
            assembled.hub(),
            &loc_cancel,
            Duration::from_secs(60),
            &pre_cancelled
        )
        .await,
        WaitOutcome::Cancelled
    );

    let mid_cancel = CancellationToken::new();
    let trigger = mid_cancel.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        trigger.cancel();
    });
    assert_eq!(
        agent::wait_for_input(
            assembled.hub(),
            &loc_cancel,
            Duration::from_secs(60),
            &mid_cancel
        )
        .await,
        WaitOutcome::Cancelled
    );
    assert_eq!(
        wait_turn_ended(&mut cancel_sub).await,
        EndOutcome::Completed
    );
    assert!(
        collect_tool_outputs(&store, &loc_cancel)
            .iter()
            .any(|(n, o)| n == "wait_agent" && o.contains("wait_agent cancelled"))
    );

    // 在途长等待收到 abort_turn 时立即以 Interrupted 结束回合而非挂满 60 秒
    let loc_abort = create_root_session(assembled.hub(), ws.path(), "wait-abort");
    let mut sub = start_interactive_turn(assembled.hub(), &loc_abort, "long-wait").await;
    wait_for_wait_agent_call(&mut sub).await;
    assembled.hub().abort_turn(&loc_abort).await.unwrap();
    assert_eq!(wait_turn_ended(&mut sub).await, EndOutcome::Interrupted);
    assembled.hub().shutdown_all().await;
}

fn build_assembled_for_tools(data_dir: &Path, model: Arc<dyn ModelClient>) -> AssembledRuntime {
    let cfg = load_app_config(Some(data_dir)).unwrap();
    assemble_runtime_with_model(&cfg, model).unwrap()
}

fn create_root_session(hub: &SessionHub, ws: &Path, title: &str) -> SessionLocator {
    let cwd = WorkspacePath::parse(ws.to_str().unwrap()).unwrap();
    let meta = hub
        .create_session(CreateSessionInput {
            cwd: cwd.clone(),
            title: title.to_owned(),
            model: "openai/gpt-5.4".to_owned(),
            permission_mode: PermissionMode::Workspace,
        })
        .unwrap();
    SessionLocator::root(cwd, meta.session_id)
}

async fn run_interactive_turn(
    hub: &SessionHub,
    locator: &SessionLocator,
    text: &str,
) -> EndOutcome {
    let mut sub = start_interactive_turn(hub, locator, text).await;
    wait_turn_ended(&mut sub).await
}

async fn wait_turn_ended(sub: &mut Subscription) -> EndOutcome {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("timed out waiting for turn end frame")
            .expect("subscription closed before turn ended");
        if let Frame::End { outcome, .. } = frame {
            return outcome;
        }
    }
}

async fn wait_external_interaction_frame(sub: &mut Subscription) -> (String, Frame) {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("timed out waiting for InteractionRequested")
            .expect("subscription closed before InteractionRequested");
        if let Frame::InteractionRequested(PendingInteractionNotice::External { ref id, .. }) =
            frame
        {
            return (id.clone(), frame);
        }
    }
}

fn answer(id: &str, values: &[&str]) -> AskAnswer {
    AskAnswer {
        id: id.to_owned(),
        values: values.iter().map(|s| (*s).to_owned()).collect(),
    }
}

async fn answer_approvals(
    hub: &SessionHub,
    locator: &SessionLocator,
    decisions: &[(&str, ApprovalOutcome)],
) {
    let mut sub = start_interactive_turn(hub, locator, "run").await;
    let mut expected = decisions.iter();
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(10), sub.recv())
            .await
            .unwrap()
            .unwrap();
        if let Frame::InteractionRequested(PendingInteractionNotice::Approval(request)) = frame {
            let (call, decision) = expected.next().expect("unexpected approval");
            assert_eq!(request.call.id, *call);
            interactions::resolve(
                hub,
                locator,
                request.id,
                InteractionAnswer::Approval(*decision),
            )
            .await
            .unwrap();
        } else if let Frame::End { outcome, .. } = frame {
            assert_eq!(outcome, EndOutcome::Completed);
            assert_eq!(expected.len(), 0);
            return;
        }
    }
}

async fn start_interactive_turn(
    hub: &SessionHub,
    locator: &SessionLocator,
    text: &str,
) -> Subscription {
    let outcome = hub
        .send_message(
            locator,
            auto_message(text, Some(SubscriberKind::Interactive)),
        )
        .await
        .unwrap();
    let SendMessageOutcome::Started {
        subscription: Some(sub),
        ..
    } = outcome
    else {
        panic!("expected SendMessageOutcome::Started with subscription");
    };
    sub
}

fn verify_read_only_turn(ws: &Path, data: &Path, loc: &SessionLocator, model: &ScriptedModel) {
    assert_eq!(fs::read_to_string(ws.join("value")).unwrap(), "initial");
    assert_eq!(
        fs::read_to_string(ws.join("allowed")).unwrap().trim(),
        "yes"
    );
    assert!(!ws.join("denied").exists());
    assert!(!ws.join("hook-write").exists());
    let messages = model.last_messages.lock().unwrap();
    assert_eq!(
        messages
            .iter()
            .filter(
                |msg| matches!(msg, llm::ModelMessage::System { text, .. } if text == "hook-ran")
            )
            .count(),
        2
    );

    let outputs = collect_tool_outputs(&SessionStore::new(data), loc);
    assert!(
        outputs
            .last()
            .is_some_and(|(_, output)| output.contains("normal-started"))
    );
}

struct ScriptedModel {
    steps: Mutex<VecDeque<CompletionResponse>>,
    last_messages: Mutex<Vec<llm::ModelMessage>>,
}

impl ScriptedModel {
    fn new(steps: Vec<CompletionResponse>) -> Arc<Self> {
        Arc::new(Self {
            steps: Mutex::new(steps.into()),
            last_messages: Mutex::new(Vec::new()),
        })
    }
}

impl ModelClient for ScriptedModel {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        _cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        self.last_messages
            .lock()
            .unwrap()
            .clone_from(&request.messages);
        let next = self
            .steps
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| CompletionResponse {
                text: "done".to_owned(),
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            });
        if !next.text.is_empty() {
            on_delta(StreamDelta::Text(next.text.clone()));
        }
        Box::pin(async move { Ok(next) })
    }
}

fn collect_tool_outputs(store: &SessionStore, locator: &SessionLocator) -> Vec<(String, String)> {
    store
        .reader()
        .read_ui_turns(locator)
        .unwrap()
        .into_iter()
        .flat_map(|t| t.items)
        .filter_map(|item| match item {
            UiTurnItemView::ToolResult { name, output, .. } => Some((name, output)),
            UiTurnItemView::UserMessage { .. }
            | UiTurnItemView::Reasoning { .. }
            | UiTurnItemView::AssistantMessage { .. }
            | UiTurnItemView::ToolCall { .. }
            | UiTurnItemView::Summary { .. } => None,
        })
        .collect()
}

async fn assert_reconnected_questions(
    hub: &SessionHub,
    root: &SessionLocator,
    root_ask_id: &str,
    stopped_ask_id: &str,
) {
    let mut late = hub
        .subscribe_events(root, SubscriberKind::Interactive)
        .await
        .unwrap();
    let Some(Frame::Snapshot {
        pending_interaction: Some(first),
        ..
    }) = late.recv().await
    else {
        panic!("missing first question")
    };
    assert_eq!(first.id(), root_ask_id);
    let Some(Frame::InteractionRequested(second)) = late.recv().await else {
        panic!("missing second question")
    };
    assert_eq!(second.id(), stopped_ask_id);
}

struct RoleAskModel {
    ask_json: String,
}

impl ModelClient for RoleAskModel {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        _cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let has_tool = request
            .messages
            .iter()
            .any(|m| matches!(m, llm::ModelMessage::Tool { .. }));
        let resp = if has_tool {
            text_step("done after ask")
        } else {
            tool_step(vec![("c_ask", "ask_user", &self.ask_json)])
        };
        if !resp.text.is_empty() {
            on_delta(StreamDelta::Text(resp.text.clone()));
        }
        Box::pin(async move { Ok(resp) })
    }
}

async fn wait_child_idle_on_root(sub: &mut Subscription, child_session_id: &str) {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("timed out waiting for ChildSession Idle")
            .expect("subscription closed before ChildSession Idle");
        if matches!(
            frame,
            Frame::ChildSession {
                ref session_id,
                status: agent::ChildSessionStatus::Idle { .. },
                ..
            } if session_id.as_str() == child_session_id
        ) {
            return;
        }
    }
}

struct WaitAgentModel {
    lead_entered_wait: Arc<tokio::sync::Notify>,
}

impl ModelClient for WaitAgentModel {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let first_user = request
            .messages
            .iter()
            .find_map(|m| match m {
                llm::ModelMessage::User { parts } => parts.iter().find_map(|p| match p {
                    llm::ContentPart::Text(t) => Some(t.clone()),
                    llm::ContentPart::Media { .. } => None,
                }),
                llm::ModelMessage::System { .. }
                | llm::ModelMessage::Assistant { .. }
                | llm::ModelMessage::Tool { .. } => None,
            })
            .unwrap_or_default();
        let tool_count = request
            .messages
            .iter()
            .filter(|m| matches!(m, llm::ModelMessage::Tool { .. }))
            .count();
        let gate = Arc::clone(&self.lead_entered_wait);

        Box::pin(async move {
            let resp = if first_user.contains("child-ping-task") {
                if tool_count == 0 {
                    tokio::select! {
                        () = cancel.cancelled() => return Err(LlmError::Cancelled),
                        () = gate.notified() => {}
                    }
                    tool_step(vec![(
                        "m1",
                        "send_message",
                        r#"{"agent":"lead","message":"ping from child tool"}"#,
                    )])
                } else {
                    text_step("")
                }
            } else if first_user.contains("spawn-and-wait") {
                if tool_count == 0 {
                    tool_step(vec![(
                        "s1",
                        "spawn_agent",
                        r#"{"name":"pinger","description":"ping lead","prompt":"child-ping-task"}"#,
                    )])
                } else if tool_count == 1 {
                    tool_step(vec![("w3", "wait_agent", r#"{"timeout_ms":5000}"#)])
                } else {
                    text_step("received child ping")
                }
            } else if tool_count > 0 {
                text_step("finished")
            } else if first_user.contains("timeout-check") {
                tool_step(vec![("w1", "wait_agent", r#"{"timeout_ms":20}"#)])
            } else if first_user.contains("long-wait") {
                tool_step(vec![("w2", "wait_agent", r#"{"timeout_ms":60000}"#)])
            } else {
                text_step("done")
            };
            if !resp.text.is_empty() {
                on_delta(StreamDelta::Text(resp.text.clone()));
            }
            Ok(resp)
        })
    }
}

fn tool_step(calls: Vec<(&str, &str, &str)>) -> CompletionResponse {
    CompletionResponse {
        text: String::new(),
        reasoning: None,
        tool_calls: calls
            .into_iter()
            .map(|(id, name, args)| ToolCallRequest {
                id: id.to_owned(),
                name: name.to_owned(),
                arguments_json: args.to_owned(),
            })
            .collect(),
        usage: None,
    }
}

fn text_step(text: &str) -> CompletionResponse {
    CompletionResponse {
        text: text.to_owned(),
        reasoning: None,
        tool_calls: Vec::new(),
        usage: None,
    }
}

async fn wait_for_wait_agent_call(sub: &mut Subscription) {
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), sub.recv())
            .await
            .expect("timed out waiting for wait_agent ToolCall")
            .expect("subscription closed before wait_agent ToolCall");
        if matches!(
            frame,
            Frame::Turn(TurnFrame::ToolCall { ref call }) if call.name == "wait_agent"
        ) {
            return;
        }
    }
}
