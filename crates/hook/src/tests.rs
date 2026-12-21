use std::{fs, path::Path, time::Duration};

use sandbox::{ExecutionPolicy, NetworkAccess, SandboxMode};
use serde_json::{Value, json};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

use crate::{
    CompactOutcome, CompactTrigger, HookContext, HookError, HookRunner, PromptDecision,
    StopDecision, ToolDecision,
};

fn rules(cwd: &Path, entries: Value) -> HookRunner {
    let mut config = json!({});
    config["hooks"] = entries;
    fs::write(cwd.join("hooks.yaml"), config.to_string()).unwrap();
    HookRunner::load_from_data_dir(cwd).unwrap()
}

fn policy(dir: &Path) -> ExecutionPolicy {
    ExecutionPolicy::new(dir, SandboxMode::FullAccess, NetworkAccess::Disabled)
}

fn context<'a>(policy: &'a ExecutionPolicy, cancel: &'a CancellationToken) -> HookContext<'a> {
    HookContext {
        session_id: "s1",
        turn_id: Some(5),
        policy,
        cancel,
    }
}

fn print_file(name: &str) -> String {
    if cfg!(windows) {
        format!("type {name}")
    } else {
        format!("cat {name}")
    }
}

#[test]
fn load_rejects_unknown_events_invalid_matchers_and_empty_commands() {
    let dir = tempdir().unwrap();
    let yaml = dir.path().join("hooks.yaml");
    for contents in [
        "hook:\n  - event: pre_tool_use\n    command: exit 1\n",
        "hooks: [unclosed",
        "hooks:\n  - event: unknown_event\n    command: echo hi\n",
        "hooks:\n  - event: pre_compact\n    matcher: other\n    command: echo hi\n",
        "hooks:\n  - event: stop\n    matcher: write_file\n    command: echo hi\n",
    ] {
        fs::write(&yaml, contents).unwrap();
        assert!(matches!(
            HookRunner::load_from_data_dir(dir.path()),
            Err(HookError::InvalidYaml { .. })
        ));
    }
    fs::write(&yaml, "hooks:\n  - event: turn_end\n    command: '   '\n").unwrap();
    assert!(matches!(
        HookRunner::load_from_data_dir(dir.path()),
        Err(HookError::EmptyCommand)
    ));
}

#[tokio::test]
async fn pre_tool_script_uses_the_current_workspace_policy() {
    let ws = tempdir().unwrap();
    let restricted =
        ExecutionPolicy::new(ws.path(), SandboxMode::ReadOnly, NetworkAccess::Disabled);
    let allowed = policy(ws.path());
    let cancel = CancellationToken::new();
    let runner = rules(
        ws.path(),
        json!([
            {"event":"pre_tool_use","command":"echo changed > marker"}
        ]),
    );
    let outcome = runner
        .pre_tool_use(&context(&restricted, &cancel), "tool", "{}")
        .await;
    assert!(matches!(outcome, ToolDecision::Block { .. }));
    assert!(!ws.path().join("marker").exists());
    let outcome = runner
        .pre_tool_use(&context(&allowed, &cancel), "tool", "{}")
        .await;
    assert_eq!(outcome, ToolDecision::Allow);
    assert!(ws.path().join("marker").exists());
}

#[tokio::test]
async fn oversized_input_never_executes_and_excess_output_cannot_be_used_as_a_decision() {
    let ws = tempdir().unwrap();
    let policy = policy(ws.path());
    let cancel = CancellationToken::new();
    let ctx = context(&policy, &cancel);
    fs::write(
        ws.path().join("response.json"),
        format!("{{}}{}", " ".repeat(100_000)),
    )
    .unwrap();
    let runner = rules(
        ws.path(),
        json!([
            {"event":"user_prompt_submit","command":"echo called > marker"},
            {"event":"pre_tool_use","command":print_file("response.json")}
        ]),
    );
    let huge = "字".repeat(1_500_000);
    assert!(matches!(
        runner.user_prompt_submit(&ctx, &huge).await,
        PromptDecision::Block { .. }
    ));
    assert!(!ws.path().join("marker").exists());
    assert!(matches!(
        runner.pre_tool_use(&ctx, "tool", "{}").await,
        ToolDecision::Block { .. }
    ));
}

#[tokio::test]
async fn matching_tool_can_deny_and_nonzero_does_not_expose_command_output() {
    let ws = tempdir().unwrap();
    let policy = policy(ws.path());
    let cancel = CancellationToken::new();
    let ctx = context(&policy, &cancel);
    fs::write(
        ws.path().join("block.json"),
        r#"{"decision":"block","reason":"request denied"}"#,
    )
    .unwrap();
    let runner = rules(
        ws.path(),
        json!([
            {"event":"pre_tool_use","matcher":"write_file","command": print_file("block.json")},
            {"event":"pre_tool_use","matcher":"write_file","command":"echo called>late"},
            {"event":"pre_tool_use","matcher":"other","command":"echo hidden && exit 2"}
        ]),
    );
    assert_eq!(
        runner.pre_tool_use(&ctx, "read_file", "{}").await,
        ToolDecision::Allow
    );
    assert!(
        matches!(runner.pre_tool_use(&ctx,"write_file","{}").await, ToolDecision::Block{reason} if reason=="request denied")
    );
    assert!(!ws.path().join("late").exists());
    assert!(
        matches!(runner.pre_tool_use(&ctx,"other","{}").await, ToolDecision::Block{reason} if !reason.contains("hidden"))
    );
}

#[tokio::test]
async fn context_merges_in_order_only_for_matching_commits() {
    let ws = tempdir().unwrap();
    let policy = policy(ws.path());
    let cancel = CancellationToken::new();
    let ctx = context(&policy, &cancel);
    fs::write(
        ws.path().join("one.json"),
        r#"{"additionalContext":"内容一"}"#,
    )
    .unwrap();
    fs::write(
        ws.path().join("two.json"),
        r#"{"additionalContext":"内容二"}"#,
    )
    .unwrap();
    let runner = rules(
        ws.path(),
        json!([
            {"event":"post_compact","matcher":"auto","command": format!("{} && echo diagnostic 1>&2",print_file("one.json"))},
            {"event":"post_compact","command": print_file("two.json")}
        ]),
    );
    assert_eq!(
        runner
            .post_compact(&ctx, CompactTrigger::Auto, CompactOutcome::Committed)
            .await
            .as_deref(),
        Some("内容一\n内容二")
    );
    assert_eq!(
        runner
            .post_compact(&ctx, CompactTrigger::Manual, CompactOutcome::Committed)
            .await
            .as_deref(),
        Some("内容二")
    );
    assert_eq!(
        runner
            .post_compact(&ctx, CompactTrigger::Auto, CompactOutcome::Skipped)
            .await,
        None
    );
}

#[tokio::test]
async fn stop_needs_an_explicit_reason_and_invalid_prompt_scripts_cannot_allow() {
    let ws = tempdir().unwrap();
    let policy = policy(ws.path());
    let cancel = CancellationToken::new();
    let ctx = context(&policy, &cancel);
    let runner = rules(
        ws.path(),
        json!([
            {"event":"stop","command": print_file("decision.json")},
            {"event":"user_prompt_submit","command": print_file("decision.json")}
        ]),
    );
    let file = ws.path().join("decision.json");
    for invalid in [
        "continue",
        "[]",
        r#"["supplement"]"#,
        r#"{"decision":"continue","reason":" "}"#,
        r#"{"decision":"continue","reason":"check","args":{}}"#,
    ] {
        fs::write(&file, invalid).unwrap();
        assert_eq!(runner.stop(&ctx, "done").await, StopDecision::Finish);
        assert!(matches!(
            runner.user_prompt_submit(&ctx, "hello").await,
            PromptDecision::Block { .. }
        ));
    }
    fs::write(&file, r#"{"decision":"continue","reason":"check"}"#).unwrap();
    assert!(
        matches!(runner.stop(&ctx,"done").await,StopDecision::Continue{reason} if reason=="check")
    );
}

#[tokio::test]
async fn scripts_receive_the_event_on_stdin_and_cancellation_stops_new_scripts() {
    let ws = tempdir().unwrap();
    let policy = policy(ws.path());
    let cancel = CancellationToken::new();
    let ctx = context(&policy, &cancel);
    let reader = if cfg!(windows) {
        "more >event.json"
    } else {
        "cat >event.json"
    };
    let runner = rules(
        ws.path(),
        json!([
            {"event":"user_prompt_submit","command":reader},
            {"event":"session_start","command":"echo called>cancelled"}
        ]),
    );
    let prompt = "multi\nline with \"quotes\"";
    assert!(matches!(
        runner.user_prompt_submit(&ctx, prompt).await,
        PromptDecision::Allow { .. }
    ));
    let event: Value =
        serde_json::from_slice(&fs::read(ws.path().join("event.json")).unwrap()).unwrap();
    assert_eq!(event["prompt"], prompt);
    assert_eq!(event["turn_id"], 5);
    cancel.cancel();
    runner.session_start(&ctx).await;
    assert!(!ws.path().join("cancelled").exists());
}

fn prepare_leader_exit_with_pipe_holding_descendant(ws: &std::path::Path) -> String {
    #[cfg(windows)]
    {
        fs::write(
            ws.join("descendant.cmd"),
            "@echo off\r\necho started>descendant_started.txt\r\nping -n 3 127.0.0.1 >nul\r\necho survived>descendant_survived.txt\r\n",
        )
        .unwrap();
        "echo leader>leader_exited.txt & start /B cmd /C descendant.cmd & exit /B 0".to_owned()
    }
    #[cfg(not(windows))]
    {
        fs::write(
            ws.join("descendant.sh"),
            "echo started > descendant_started.txt\nsleep 2\necho survived > descendant_survived.txt\n",
        )
        .unwrap();
        "echo leader > leader_exited.txt; sh ./descendant.sh & exit 0".to_owned()
    }
}

#[tokio::test]
async fn timeout_kills_descendant_holding_inherited_stdout_after_leader_exits() {
    let cancel = CancellationToken::new();
    for (timeout_ms, should_finish) in [(8000, true), (450, false)] {
        let ws = tempdir().unwrap();
        let policy = policy(ws.path());
        let cmd = prepare_leader_exit_with_pipe_holding_descendant(ws.path());
        let runner = rules(
            ws.path(),
            json!([
                {"event":"pre_tool_use","command":cmd,"timeout_ms":timeout_ms}
            ]),
        );
        let started = std::time::Instant::now();
        let result = runner
            .pre_tool_use(&context(&policy, &cancel), "bash", "{}")
            .await;
        assert!(ws.path().join("leader_exited.txt").exists());
        assert!(ws.path().join("descendant_started.txt").exists());
        if should_finish {
            assert_eq!(result, ToolDecision::Allow);
        } else {
            assert!(matches!(result, ToolDecision::Block { .. }));
            assert!(started.elapsed() < Duration::from_millis(1600));
            tokio::time::sleep(Duration::from_millis(2300)).await;
        }
        assert_eq!(
            ws.path().join("descendant_survived.txt").exists(),
            should_finish
        );
    }
}

#[test]
fn dropping_the_runtime_terminates_a_script_waiting_on_inherited_pipes() {
    let ws = tempdir().unwrap();
    let policy = policy(ws.path());
    let cmd = prepare_leader_exit_with_pipe_holding_descendant(ws.path());
    let runner = rules(ws.path(), json!([{"event":"pre_tool_use","command":cmd}]));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let running = runtime.spawn(async move {
        let cancel = CancellationToken::new();
        runner
            .pre_tool_use(&context(&policy, &cancel), "tool", "{}")
            .await
    });
    runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !ws.path().join("descendant_started.txt").exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    });
    assert!(!running.is_finished());
    drop(runtime);
    std::thread::sleep(Duration::from_millis(2_300));
    assert!(!ws.path().join("descendant_survived.txt").exists());
}
