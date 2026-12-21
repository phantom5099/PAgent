use std::{
    collections::VecDeque,
    fs,
    future::Future,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{Arc, Mutex},
};

use approval::{ApprovalOutcome, ExecutionGrant};
use context::{ContextError, ContextWindow};
use hook::{HookRunner, StopDecision};
use llm::{
    CompletionRequest, CompletionResponse, DeltaSink, LlmError, ModelCatalog, ModelClient,
    StreamDelta, TokenUsage, ToolCallRequest,
};
use session::{
    SessionId, SessionLocator, SessionStore, StoredPart, StoredToolCall, TranscriptRecord, TurnId,
    UserSource, WorkspacePath,
};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;
use tool::{PrepareFuture, PreparedCall, Tool, ToolContext, ToolOutcome, ToolRegistry, ToolSpec};

use crate::{
    compaction::map_context_error,
    error::{PortError, TurnFailureClass, map_llm_error},
    event::TurnEvent,
    port::{FinishDecision, TurnDeps, TurnDepsInit, TurnInput, TurnInputs, TurnOutcome, TurnPort},
    prompt::build_frozen_system_prompt,
    turn::run_turn,
};

struct ScriptedModel {
    replies: Mutex<VecDeque<Result<CompletionResponse, LlmError>>>,
    seen_systems: Mutex<Vec<String>>,
}

impl ScriptedModel {
    fn new(replies: Vec<Result<CompletionResponse, LlmError>>) -> Self {
        Self {
            replies: Mutex::new(VecDeque::from(replies)),
            seen_systems: Mutex::new(Vec::new()),
        }
    }

    fn remaining_replies(&self) -> usize {
        self.replies.lock().unwrap().len()
    }
}

impl ModelClient for ScriptedModel {
    fn stream_completion<'a>(
        &'a self,
        request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        self.seen_systems
            .lock()
            .unwrap()
            .push(request.system.clone());
        let next = self.replies.lock().unwrap().pop_front().unwrap();
        if let Ok(ref resp) = next
            && !resp.text.is_empty()
        {
            on_delta(StreamDelta::Text(resp.text.clone()));
        }
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(LlmError::Cancelled);
            }
            next
        })
    }
}

#[derive(Default)]
struct FakePort {
    appended: Vec<TranscriptRecord>,
    events: Vec<TurnEvent>,
    finish_queue: VecDeque<FinishDecision>,
    cancel_on_finish: Option<CancellationToken>,
    mutate_rules_on_first_finish: Option<PathBuf>,
}

impl TurnPort for FakePort {
    fn append(
        &mut self,
        record: TranscriptRecord,
    ) -> impl Future<Output = Result<Vec<TranscriptRecord>, PortError>> + Send {
        self.appended.push(record);
        std::future::ready(Ok(Vec::new()))
    }

    fn take_permission_changes(
        &mut self,
    ) -> impl Future<Output = Result<Vec<TranscriptRecord>, PortError>> + Send {
        std::future::ready(Ok(Vec::new()))
    }

    fn emit(&mut self, event: TurnEvent) -> impl Future<Output = ()> + Send {
        self.events.push(event);
        std::future::ready(())
    }

    fn take_inputs(&mut self) -> impl Future<Output = Result<TurnInputs, PortError>> + Send {
        std::future::ready(Ok(TurnInputs::default()))
    }

    fn request_finish(
        &mut self,
        _decision: StopDecision,
    ) -> impl Future<Output = Result<FinishDecision, PortError>> + Send {
        if let Some(rules_path) = self.mutate_rules_on_first_finish.take() {
            fs::write(rules_path, "MUTATED RULE AFTER START").unwrap();
        }
        let decision = self
            .finish_queue
            .pop_front()
            .unwrap_or(FinishDecision::Finish);
        if let Some(cancel) = self.cancel_on_finish.take() {
            cancel.cancel();
        }
        std::future::ready(Ok(decision))
    }

    fn request_approval(
        &self,
        _call: &StoredToolCall,
    ) -> impl Future<Output = ApprovalOutcome> + Send {
        std::future::ready(ApprovalOutcome::AllowedOnce)
    }

    fn execution_policy(&self, cwd: &std::path::Path) -> ExecutionGrant {
        ExecutionGrant::read_only(cwd)
    }
}

fn make_deps(model: Arc<dyn ModelClient>, data_dir: &Path, tools: ToolRegistry) -> TurnDeps {
    let catalog = Arc::new(ModelCatalog::load_builtin().unwrap());
    let store = SessionStore::new(data_dir);
    TurnDeps::new(TurnDepsInit {
        model_client: model,
        catalog,
        store,
        compaction_model: None,
        tools,
        hooks: HookRunner::default(),
        max_stop_continuations: 0,
        prompt_contributors: Vec::new(),
    })
}

fn test_locator(ws: &Path) -> SessionLocator {
    SessionLocator::root(
        WorkspacePath::parse(ws.to_str().unwrap()).unwrap(),
        SessionId::parse("sess-turn-test").unwrap(),
    )
}

#[tokio::test]
async fn run_turn_absorbs_late_steer_at_finish_and_freezes_system_prompt() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let project_rules_path = ws.path().join("AGENTS.md");
    fs::write(&project_rules_path, "project rule B").unwrap();

    let model = Arc::new(ScriptedModel::new(vec![
        Ok(CompletionResponse {
            text: "first reply".to_owned(),
            reasoning: None,
            tool_calls: Vec::new(),
            usage: Some(TokenUsage {
                input_tokens: 10,
                output_tokens: 4,
                cached_input_tokens: 0,
            }),
        }),
        Ok(CompletionResponse {
            text: "second reply after steer".to_owned(),
            reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        }),
    ]));

    let deps = make_deps(model.clone(), data.path(), ToolRegistry::default());
    let mut window = ContextWindow::default();
    window.absorb(TranscriptRecord::User {
        turn_id: TurnId::FIRST,
        content: vec![StoredPart::Text {
            text: "initial question".to_owned(),
        }],
        source: UserSource::User,
    });

    let mut port = FakePort {
        finish_queue: VecDeque::from([FinishDecision::Continue(TurnInputs {
            absorbed_records: vec![TranscriptRecord::User {
                turn_id: TurnId::FIRST,
                content: vec![StoredPart::Text {
                    text: "follow-up steer".to_owned(),
                }],
                source: UserSource::User,
            }],
            force_compact: false,
            allow_empty_reply: false,
        })]),
        mutate_rules_on_first_finish: Some(project_rules_path),
        ..Default::default()
    };

    let outcome = run_turn(
        window,
        TurnInput {
            locator: test_locator(ws.path()),
            turn_id: TurnId::FIRST,
            model_id: "openai/gpt-5.4".to_owned(),
        },
        &deps,
        &mut port,
        CancellationToken::new(),
    )
    .await;

    assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    assert_eq!(model.remaining_replies(), 0);
    assert_eq!(port.appended.len(), 2);
    assert!(matches!(
        &port.appended[1],
        TranscriptRecord::Assistant { content, .. } if content == "second reply after steer"
    ));
    assert!(
        port.events
            .contains(&TurnEvent::TextDelta("second reply after steer".to_owned()))
    );

    let systems = model.seen_systems.lock().unwrap();
    assert_eq!(systems.len(), 2);
    assert_eq!(systems[0], systems[1]);
    assert!(systems[0].contains("project rule B"));
    assert!(!systems[1].contains("MUTATED RULE AFTER START"));
}

#[test]
fn model_selection_and_host_credentials_have_distinct_failure_classes() {
    let unknown = LlmError::ModelNotFound {
        model_id: "unknown".to_owned(),
    };
    assert_eq!(
        map_llm_error(unknown).classify(),
        TurnFailureClass::InvalidModelInput
    );

    let missing = || LlmError::MissingApiKey {
        provider: "example".to_owned(),
        api_key_env: "EXAMPLE_API_KEY".to_owned(),
    };
    for error in [
        map_llm_error(missing()),
        map_llm_error(LlmError::InvalidApiKey),
        map_context_error(ContextError::Llm(missing())),
        map_context_error(ContextError::Llm(LlmError::InvalidApiKey)),
    ] {
        assert_eq!(error.classify(), TurnFailureClass::Upstream);
    }
}

#[tokio::test]
async fn run_turn_maps_in_flight_cancelled_model_to_interrupted_and_returns_window() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(ScriptedModel::new(vec![Err(LlmError::Cancelled)]));
    let deps = make_deps(model.clone(), data.path(), ToolRegistry::default());

    let mut window = ContextWindow::default();
    window.absorb(TranscriptRecord::User {
        turn_id: TurnId::FIRST,
        content: vec![StoredPart::Text {
            text: "preserve me".to_owned(),
        }],
        source: UserSource::User,
    });
    let expected_tokens = window.estimate_tokens();

    let mut port = FakePort::default();
    let outcome = run_turn(
        window,
        TurnInput {
            locator: test_locator(ws.path()),
            turn_id: TurnId::FIRST,
            model_id: "openai/gpt-5.4".to_owned(),
        },
        &deps,
        &mut port,
        CancellationToken::new(),
    )
    .await;

    assert_eq!(model.remaining_replies(), 0);
    let TurnOutcome::Interrupted { window: returned } = outcome else {
        panic!("expected Interrupted outcome");
    };
    assert_eq!(returned.estimate_tokens(), expected_tokens);
    assert_eq!(port.appended, Vec::new());
}

#[tokio::test]
async fn committed_feedback_survives_cancellation_before_the_next_step() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let locator = test_locator(ws.path());
    let model = Arc::new(ScriptedModel::new(vec![Ok(CompletionResponse {
        text: "candidate".to_owned(),
        reasoning: None,
        tool_calls: Vec::new(),
        usage: None,
    })]));
    let deps = make_deps(model, data.path(), ToolRegistry::default());
    let cancel = CancellationToken::new();
    let feedback = TranscriptRecord::AdditionalContext {
        turn_id: TurnId::FIRST,
        text: "review the result".to_owned(),
    };
    let mut port = FakePort {
        finish_queue: VecDeque::from([FinishDecision::Continue(TurnInputs {
            absorbed_records: vec![feedback.clone()],
            ..Default::default()
        })]),
        cancel_on_finish: Some(cancel.clone()),
        ..Default::default()
    };
    let outcome = run_turn(
        ContextWindow::default(),
        TurnInput {
            locator: locator.clone(),
            turn_id: TurnId::FIRST,
            model_id: "openai/gpt-5.4".to_owned(),
        },
        &deps,
        &mut port,
        cancel,
    )
    .await;
    let TurnOutcome::Interrupted { window } = outcome else {
        panic!("expected cancellation after receiving feedback")
    };
    port.appended.push(feedback);
    assert_eq!(
        window.estimate_tokens(),
        ContextWindow::from_records(port.appended).estimate_tokens()
    );
}

#[tokio::test]
async fn finish_compact_only_does_not_trigger_extra_llm_inference_step() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let model = Arc::new(ScriptedModel::new(vec![Ok(CompletionResponse {
        text: "done".to_owned(),
        reasoning: None,
        tool_calls: Vec::new(),
        usage: None,
    })]));
    let deps = make_deps(model.clone(), data.path(), ToolRegistry::default());

    let mut window = ContextWindow::default();
    window.absorb(TranscriptRecord::User {
        turn_id: TurnId::FIRST,
        content: vec![StoredPart::Text {
            text: "hi".to_owned(),
        }],
        source: UserSource::User,
    });

    let mut port = FakePort {
        finish_queue: VecDeque::from([
            FinishDecision::CompactOnly(StopDecision::Finish),
            FinishDecision::Finish,
        ]),
        ..Default::default()
    };

    let outcome = run_turn(
        window,
        TurnInput {
            locator: test_locator(ws.path()),
            turn_id: TurnId::FIRST,
            model_id: "openai/gpt-5.4".to_owned(),
        },
        &deps,
        &mut port,
        CancellationToken::new(),
    )
    .await;

    assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    assert_eq!(model.remaining_replies(), 0);
    assert_eq!(port.appended.len(), 1);
}

struct StubEchoTool;

impl Tool for StubEchoTool {
    fn spec(&self) -> ToolSpec {
        ToolSpec {
            name: "stub_echo",
            description: "Echo",
            parameters_schema_json: r#"{"type":"object"}"#,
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
        PreparedCall::plain(move |_ctx| async move {
            ToolOutcome::ok(format!("echoed:{arguments_json}"))
        })
    }
}

#[tokio::test]
async fn react_loop_executes_tool_calls_records_results_and_continues_to_final_answer() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let mut builder = ToolRegistry::builder();
    builder.register(StubEchoTool);
    let model = Arc::new(ScriptedModel::new(vec![
        Ok(CompletionResponse {
            text: String::new(),
            reasoning: None,
            tool_calls: vec![ToolCallRequest {
                id: "tc-1".to_owned(),
                name: "stub_echo".to_owned(),
                arguments_json: r#"{"v":42}"#.to_owned(),
            }],
            usage: None,
        }),
        Ok(CompletionResponse {
            text: "final answer using 42".to_owned(),
            reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        }),
    ]));
    let deps = make_deps(model.clone(), data.path(), builder.build());
    let locator = test_locator(ws.path());

    let mut window = ContextWindow::default();
    window.absorb(TranscriptRecord::User {
        turn_id: TurnId::FIRST,
        content: vec![StoredPart::Text {
            text: "run tool".to_owned(),
        }],
        source: UserSource::User,
    });
    let mut port = FakePort::default();
    let outcome = run_turn(
        window,
        TurnInput {
            locator: locator.clone(),
            turn_id: TurnId::FIRST,
            model_id: "openai/gpt-5.4".to_owned(),
        },
        &deps,
        &mut port,
        CancellationToken::new(),
    )
    .await;

    assert!(matches!(outcome, TurnOutcome::Completed { .. }));
    assert_eq!(model.remaining_replies(), 0);
    // Assistant(tool_call) + ToolResult + Assistant(final)
    assert_eq!(port.appended.len(), 3);
    assert!(matches!(
        &port.appended[1],
        TranscriptRecord::ToolResult { tool_call_id, output, .. }
            if tool_call_id == "tc-1" && output == r#"echoed:{"v":42}"#
    ));
    assert!(
        port.events
            .iter()
            .any(|e| matches!(e, TurnEvent::ToolResult { call_id, .. } if call_id == "tc-1"))
    );
}

#[test]
fn project_rules_truncate_at_128kib_without_splitting_utf8() {
    let ws = tempdir().unwrap();
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

    let baseline = build_frozen_system_prompt(&cwd, &[]);
    fs::write(ws.path().join("AGENTS.md"), "  \n").unwrap();
    assert_eq!(build_frozen_system_prompt(&cwd, &[]), baseline);

    let prefix_131071 = "a".repeat(131_071);
    for suffix in ["中", "中尾"] {
        let straddling = format!("{prefix_131071}{suffix}");
        fs::write(ws.path().join("AGENTS.md"), straddling.as_bytes()).unwrap();
        let truncated = build_frozen_system_prompt(&cwd, &[]);
        assert!(truncated.ends_with(&prefix_131071));
    }

    // 恰 131072 字节处紧跟真实 EOF 的孤立 0xE4 或首字节非法序列均整份跳过项目规则
    let mut eof_corrupt_131072 = vec![b'a'; 131_071];
    eof_corrupt_131072.push(0xE4);
    fs::write(ws.path().join("AGENTS.md"), &eof_corrupt_131072).unwrap();
    assert_eq!(build_frozen_system_prompt(&cwd, &[]), baseline);

    fs::write(ws.path().join("AGENTS.md"), [0xFF, 0xFE, b'x']).unwrap();
    assert_eq!(build_frozen_system_prompt(&cwd, &[]), baseline);
}

#[test]
fn project_rules_distinguish_invalid_utf8_from_window_straddling_chars() {
    let ws = tempdir().unwrap();
    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();

    let rejected_baseline = build_frozen_system_prompt(&cwd, &[]);
    fs::write(ws.path().join("AGENTS.md"), vec![b'a'; 131_072]).unwrap();
    let accepted_baseline = build_frozen_system_prompt(&cwd, &[]);
    assert_ne!(accepted_baseline, rejected_baseline);

    for bad_tail in [
        &[0xFF][..],
        &[0x80][..],
        &[0xE4][..],
        &[0xE4, 0x20][..],
        &[0xE4, 0xB8][..],
    ] {
        let mut bytes = vec![b'a'; 131_075];
        bytes.extend_from_slice(bad_tail);
        fs::write(ws.path().join("AGENTS.md"), &bytes).unwrap();
        assert_eq!(build_frozen_system_prompt(&cwd, &[]), rejected_baseline);
    }

    let mut before_end_ff = vec![b'a'; 131_074];
    before_end_ff.extend_from_slice(&[0xFF, b'a']);
    fs::write(ws.path().join("AGENTS.md"), &before_end_ff).unwrap();
    assert_eq!(build_frozen_system_prompt(&cwd, &[]), rejected_baseline);

    let prefix_131075 = "a".repeat(131_075);
    for suffix in ["中", "🦀", "中尾"] {
        let cross_valid = format!("{prefix_131075}{suffix}");
        fs::write(ws.path().join("AGENTS.md"), cross_valid.as_bytes()).unwrap();
        assert_eq!(build_frozen_system_prompt(&cwd, &[]), accepted_baseline);
    }

    for trailing_outside in [0xFFu8, 0xE4u8] {
        let mut plain_outside = vec![b'a'; 131_075];
        plain_outside.extend_from_slice(&[b'b', b'a', trailing_outside]);
        fs::write(ws.path().join("AGENTS.md"), &plain_outside).unwrap();
        let res_plain = build_frozen_system_prompt(&cwd, &[]);

        let mut cross_outside = vec![b'a'; 131_075];
        cross_outside.extend_from_slice(&[0xC3, 0xA9, trailing_outside]);
        fs::write(ws.path().join("AGENTS.md"), &cross_outside).unwrap();
        let res_cross = build_frozen_system_prompt(&cwd, &[]);

        assert_eq!(res_plain, accepted_baseline);
        assert_eq!(res_cross, accepted_baseline);
    }
}
