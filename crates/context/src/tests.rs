use std::{future::Future, io, pin::Pin};

use llm::{
    CompletionRequest, CompletionResponse, ContentPart, DeltaSink, LlmError, ModelClient,
    ModelMessage,
};
use session::{
    CreateSessionInput, PermissionMode, SessionInteraction, SessionStore, StoredPart,
    StoredToolCall, TranscriptRecord, TurnId, UserSource, WorkspacePath,
};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

use crate::{
    error::{ContextError, PersistError},
    host::{CompactionHost, CompactionTrigger, PersistOutcome, SummaryOutcome},
    project::{permission_message, project_records_slice},
    window::{CompactionCommit, CompactionRecord, ContextBudget, ContextWindow, HistoryRequest},
};

struct StubModel {
    reply: String,
}

fn full_access_meta() -> session::SessionMetaRecord {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let (_, meta) = store
        .create_session(
            CreateSessionInput {
                cwd: WorkspacePath::parse("/repo/permissions").unwrap(),
                title: "initial".to_owned(),
                model: "model".to_owned(),
                permission_mode: PermissionMode::FullAccess,
            },
            SessionInteraction::Interactive,
        )
        .unwrap();
    meta
}

#[test]
fn permission_changes_follow_tool_pairs_and_survive_summary_replay() {
    let read = PermissionMode::ReadOnly;
    let write = PermissionMode::Workspace;
    let full = PermissionMode::FullAccess;
    let mut meta = full_access_meta();
    let mut records = vec![TranscriptRecord::SessionMeta(meta.clone())];
    meta.permission_mode = write;
    records.push(TranscriptRecord::SessionMeta(meta.clone()));
    records.extend(make_long_turn(TurnId::FIRST, "old"));
    let mut recent = make_long_turn(TurnId::FIRST.next(), "recent");
    meta.permission_mode = read;
    recent.insert(2, TranscriptRecord::SessionMeta(meta.clone()));
    records.extend(recent);
    let mut window = ContextWindow::from_records(records.clone());
    let mut projected = project_records_slice(&window.records, &window.compacted, None);
    assert_eq!(projected.first(), Some(&permission_message(None, full)));
    assert!(
        matches!(projected.as_slice(), [.., ModelMessage::Assistant {..}, ModelMessage::Tool {..}, event] if *event == permission_message(Some(write), read))
    );
    meta.title = "renamed".to_owned();
    let mut changes = vec![TranscriptRecord::SessionMeta(meta.clone())];
    meta.permission_mode = write;
    changes.push(TranscriptRecord::SessionMeta(meta.clone()));
    meta.permission_mode = read;
    changes.push(TranscriptRecord::SessionMeta(meta));
    records.extend_from_slice(&changes);
    window.extend_permissions(changes, &mut projected);
    let summary = TranscriptRecord::Summary {
        uuid: "old".to_owned(),
        start_turn_id: TurnId::FIRST,
        end_turn_id: TurnId::FIRST,
        summary_text: "summary".to_owned(),
    };
    records.push(summary.clone());
    window.absorb(summary);
    let reloaded = ContextWindow::from_records(records);
    assert_eq!(window.records, reloaded.records);
    let after = project_records_slice(&window.records, &window.compacted, None);
    assert!(matches!(after.as_slice(), [
        ModelMessage::System {..}, initial, ModelMessage::User {..}, ModelMessage::Assistant {..},
        ModelMessage::Tool {..}, first, second, third,
    ] if *initial == permission_message(None, write)
        && *first == permission_message(Some(write), read)
        && *second == permission_message(Some(read), write)
        && *third == permission_message(Some(write), read)));
    assert!(projected.ends_with(&after[5..]));
}

impl ModelClient for StubModel {
    fn stream_completion<'a>(
        &'a self,
        _request: &'a CompletionRequest,
        _on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        let reply = self.reply.clone();
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(LlmError::Cancelled);
            }
            Ok(CompletionResponse {
                text: reply,
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
        })
    }
}

#[derive(Default)]
struct RecordingHost {
    events: Vec<&'static str>,
    persisted: Vec<TranscriptRecord>,
    fail_persist: bool,
    additional_context: Option<String>,
    outcomes: Vec<(CompactionTrigger, SummaryOutcome)>,
    cancel_on_start: Option<CancellationToken>,
}

impl CompactionHost for RecordingHost {
    fn compaction_started(
        &mut self,
        _trigger: CompactionTrigger,
    ) -> impl Future<Output = ()> + Send {
        self.events.push("started");
        if let Some(cancel) = &self.cancel_on_start {
            cancel.cancel();
        }
        std::future::ready(())
    }

    async fn persist_record(
        &mut self,
        window: &mut ContextWindow,
        commit: CompactionCommit,
    ) -> Result<PersistOutcome, PersistError> {
        self.events.push("persist");
        let fail_persist = self.fail_persist;
        let persisted = &mut self.persisted;
        window
            .commit_in_locked_turn(commit, |rec| async move {
                if fail_persist {
                    return Err(PersistError::new(
                        "disk full",
                        Box::new(io::Error::other("disk full")),
                    ));
                }
                persisted.push(rec);
                Ok(Vec::new())
            })
            .await
    }

    fn compaction_finished(
        &mut self,
        trigger: CompactionTrigger,
        outcome: SummaryOutcome,
    ) -> impl Future<Output = Option<String>> + Send {
        self.events.push("finished");
        self.outcomes.push((trigger, outcome));
        std::future::ready(self.additional_context.take())
    }
}

fn make_long_turn(turn_id: TurnId, label: &str) -> Vec<TranscriptRecord> {
    vec![
        TranscriptRecord::User {
            turn_id,
            content: vec![StoredPart::Text {
                text: format!("user-{label}: {}", "x".repeat(200)),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::Assistant {
            turn_id,
            content: format!("assistant-{label}"),
            reasoning: None,
            tool_calls: vec![StoredToolCall {
                id: format!("call-{label}"),
                name: "read_file".to_owned(),
                arguments_json: "{}".to_owned(),
            }],
            usage: None,
        },
        TranscriptRecord::ToolResult {
            turn_id,
            tool_call_id: format!("call-{label}"),
            tool_name: "read_file".to_owned(),
            output: "y".repeat(300),
        },
    ]
}

#[tokio::test]
async fn compaction_persists_before_applying_and_emits_started_persist_finished() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/ctx").unwrap();
    let t1 = TurnId::FIRST;
    let t2 = t1.next();
    let t3 = t2.next();

    let mut records = Vec::new();
    records.extend(make_long_turn(t1, "1"));
    records.extend(make_long_turn(t2, "2"));
    records.extend(make_long_turn(t3, "3"));

    let mut window = ContextWindow::from_records(records);
    let model = StubModel {
        reply: "concise summary of t1-t2".to_owned(),
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100,
    };
    let cancel = CancellationToken::new();
    let mut host = RecordingHost::default();

    let messages = window
        .history(
            HistoryRequest {
                model: &model,
                assets: store.reader(),
                cwd: &cwd,
                budget: &budget,
                trigger: CompactionTrigger::Auto,
                cancel: &cancel,
            },
            &mut host,
        )
        .await
        .unwrap();

    // 先微压缩落盘（覆盖 t1..=t2），再开始摘要 -> 摘要落盘 -> 结束
    assert_eq!(
        host.events,
        vec!["persist", "started", "persist", "finished"]
    );
    assert!(matches!(
        host.persisted[0],
        TranscriptRecord::Compact {
            start_turn_id,
            end_turn_id,
            ..
        } if start_turn_id == t1 && end_turn_id == t2
    ));
    assert!(matches!(
        host.persisted[1],
        TranscriptRecord::Summary { .. }
    ));
    assert!(matches!(
        &messages[0],
        ModelMessage::System { name: Some(n), text } if n == "compacted_history" && text == "concise summary of t1-t2"
    ));
}

#[tokio::test]
async fn failed_persist_leaves_memory_window_unchanged_and_calls_finished() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/ctx").unwrap();
    let t1 = TurnId::FIRST;
    let t2 = t1.next();

    let records = vec![
        TranscriptRecord::User {
            turn_id: t1,
            content: vec![StoredPart::Text {
                text: "first turn".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "second turn".to_owned(),
            }],
            source: UserSource::User,
        },
    ];

    let mut window = ContextWindow::from_records(records);
    let before = window.estimate_tokens();
    let model = StubModel {
        reply: "summary".to_owned(),
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100_000,
    };
    let cancel = CancellationToken::new();
    let mut host = RecordingHost {
        fail_persist: true,
        ..Default::default()
    };

    let err = window
        .history(
            HistoryRequest {
                model: &model,
                assets: store.reader(),
                cwd: &cwd,
                budget: &budget,
                trigger: CompactionTrigger::Forced,
                cancel: &cancel,
            },
            &mut host,
        )
        .await
        .unwrap_err();
    assert!(matches!(err, ContextError::Persist(_)));
    assert_eq!(host.events, vec!["started", "persist", "finished"]);
    assert_eq!(
        host.outcomes,
        [(CompactionTrigger::Forced, SummaryOutcome::Failed)]
    );
    assert_eq!(window.estimate_tokens(), before);
}

#[tokio::test]
async fn only_a_committed_summary_adds_context_and_reload_preserves_it_once() {
    let data = tempdir().unwrap();
    let store = SessionStore::new(data.path());
    let cwd = WorkspacePath::parse("/repo/compact").unwrap();
    let cancel = CancellationToken::new();
    let model = StubModel {
        reply: "summary".to_owned(),
    };
    let mut budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100,
    };
    let mut records = make_long_turn(TurnId::FIRST, "old");
    records.extend(make_long_turn(TurnId::FIRST.next(), "recent"));
    let mut window = ContextWindow::from_records(records.clone());
    let mut host = RecordingHost {
        additional_context: Some("preserved".to_owned()),
        ..Default::default()
    };
    let messages = window
        .history(
            HistoryRequest {
                model: &model,
                assets: store.reader(),
                cwd: &cwd,
                budget: &budget,
                trigger: CompactionTrigger::Auto,
                cancel: &cancel,
            },
            &mut host,
        )
        .await
        .unwrap();
    assert_eq!(
        host.outcomes,
        [(CompactionTrigger::Auto, SummaryOutcome::Committed)]
    );
    assert!(matches!(
        messages.last(),
        Some(ModelMessage::System { name: Some(name), text }) if name == "additional_context" && text == "preserved"
    ));
    records.append(&mut host.persisted);
    let mut reloaded = ContextWindow::from_records(records);
    budget.context_window = 100_000;
    let restored = reloaded
        .history(
            HistoryRequest {
                model: &model,
                assets: store.reader(),
                cwd: &cwd,
                budget: &budget,
                trigger: CompactionTrigger::Auto,
                cancel: &cancel,
            },
            &mut host,
        )
        .await
        .unwrap();
    assert_eq!(messages, restored);
    assert_eq!(window.estimate_tokens(), reloaded.estimate_tokens());
    assert_eq!(host.outcomes.len(), 1);
}

#[tokio::test]
async fn micro_compaction_that_frees_enough_space_does_not_start_a_summary() {
    let mut records = make_long_turn(TurnId::FIRST, "old");
    records.extend(make_long_turn(TurnId::FIRST.next(), "recent"));
    let mut window = ContextWindow::from_records(records);
    let data = tempdir().unwrap();
    let mut host = RecordingHost::default();
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: window.estimate_tokens(),
    };
    window
        .history(
            HistoryRequest {
                model: &StubModel {
                    reply: "unused".to_owned(),
                },
                assets: SessionStore::new(data.path()).reader(),
                cwd: &WorkspacePath::parse("/repo/compact").unwrap(),
                budget: &budget,
                trigger: CompactionTrigger::Auto,
                cancel: &CancellationToken::new(),
            },
            &mut host,
        )
        .await
        .unwrap();
    assert!(window.estimate_tokens() < budget.context_window);
    assert_eq!(host.events, ["persist"]);
}

#[tokio::test]
async fn cancelled_and_empty_summaries_report_outcome_without_injecting_context() {
    let model = StubModel {
        reply: String::new(),
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100_000,
    };
    for outcome in [SummaryOutcome::Cancelled, SummaryOutcome::Skipped] {
        let cancel = CancellationToken::new();
        let mut host = RecordingHost {
            cancel_on_start: (outcome == SummaryOutcome::Cancelled).then(|| cancel.clone()),
            additional_context: Some("should not reach the model".to_owned()),
            ..Default::default()
        };
        let mut window = ContextWindow::from_records(vec![
            TranscriptRecord::AdditionalContext {
                turn_id: TurnId::FIRST,
                text: "earlier".to_owned(),
            },
            TranscriptRecord::AdditionalContext {
                turn_id: TurnId::FIRST.next(),
                text: "latest".to_owned(),
            },
        ]);
        let before = window.estimate_tokens();
        let result = window
            .compact_now(&model, &budget, &mut host, &cancel)
            .await;
        assert_eq!(host.outcomes, [(CompactionTrigger::Forced, outcome)]);
        assert_eq!(host.persisted, []);
        assert_eq!(window.estimate_tokens(), before);
        assert_eq!(
            matches!(result, Err(ContextError::Cancelled)),
            cancel.is_cancelled()
        );
    }
}

#[test]
fn post_summary_context_is_discarded_if_another_turn_arrives_while_host_runs() {
    let t2 = TurnId::FIRST.next();
    let mut records = make_long_turn(t2, "current");
    records.push(TranscriptRecord::Summary {
        uuid: "committed".to_owned(),
        start_turn_id: TurnId::FIRST,
        end_turn_id: TurnId::FIRST,
        summary_text: "older".to_owned(),
    });
    let source = ContextWindow::from_records(records.clone());
    records.extend(make_long_turn(t2.next(), "arrived"));
    let commit = CompactionCommit(CompactionRecord::AdditionalContext {
        turn_id: t2,
        text: "stale".to_owned(),
    });
    let (live, result) = source.commit_reconciled_with_disk(commit, records, |_| Err(()));
    assert_eq!(result, Ok(PersistOutcome::SkippedStale));
    assert_eq!(live.max_turn_id(), Some(t2.next()));
}

#[tokio::test]
async fn rollback_with_reused_turn_id_and_positional_tool_pairing_work_correctly() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/ctx").unwrap();
    let t1 = TurnId::FIRST;
    let t2 = t1.next();

    let records = vec![
        TranscriptRecord::User {
            turn_id: t1,
            content: vec![StoredPart::Text {
                text: "keep".to_owned(),
            }],
            source: UserSource::User,
        },
        // Turn 1 正常配对 call_1
        TranscriptRecord::Assistant {
            turn_id: t1,
            content: String::new(),
            reasoning: None,
            tool_calls: vec![StoredToolCall {
                id: "call_1".to_owned(),
                name: "read".to_owned(),
                arguments_json: "{}".to_owned(),
            }],
            usage: None,
        },
        TranscriptRecord::ToolResult {
            turn_id: t1,
            tool_call_id: "call_1".to_owned(),
            tool_name: "read".to_owned(),
            output: "ok".to_owned(),
        },
        // 被回滚的旧 Turn 2
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "old rolled back t2".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::Rollback {
            through_turn_id: t2,
            reason: "undo".to_owned(),
        },
        // 回滚后复用 Turn 2 写入的新消息 + 同 ID "call_1" 的未配对孤立工具调用
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "fresh new t2".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::Assistant {
            turn_id: t2,
            content: "dangling reused id".to_owned(),
            reasoning: None,
            tool_calls: vec![StoredToolCall {
                id: "call_1".to_owned(),
                name: "read".to_owned(),
                arguments_json: "{}".to_owned(),
            }],
            usage: None,
        },
    ];

    let mut window = ContextWindow::from_records(records);
    let model = StubModel {
        reply: String::new(),
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100_000,
    };
    let cancel = CancellationToken::new();
    let mut host = RecordingHost::default();

    let msgs = window
        .history(
            HistoryRequest {
                model: &model,
                assets: store.reader(),
                cwd: &cwd,
                budget: &budget,
                trigger: CompactionTrigger::Auto,
                cancel: &cancel,
            },
            &mut host,
        )
        .await
        .unwrap();

    // 应保留 Turn 1 的 User + Assistant(call_1) + Tool(call_1) 以及回滚后的新 Turn 2 User；
    // 必须剔除旧 Turn 2 以及 Turn 2 复用 call_1 但无紧邻 ToolResult 的孤立 Assistant
    assert_eq!(msgs.len(), 4);
    assert!(matches!(
        &msgs[3],
        ModelMessage::User { parts } if parts == &vec![ContentPart::Text("fresh new t2".to_owned())]
    ));
}

#[tokio::test]
async fn multi_round_summaries_preserve_chronological_order_and_max_turn_id() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/ctx").unwrap();
    let t1 = TurnId::FIRST;
    let t2 = t1.next();
    let t3 = t2.next();

    let mut window = ContextWindow::from_records(vec![
        TranscriptRecord::Summary {
            uuid: "sum-1".to_owned(),
            start_turn_id: t1,
            end_turn_id: t1,
            summary_text: "first summary".to_owned(),
        },
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "turn 2".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::User {
            turn_id: t3,
            content: vec![StoredPart::Text {
                text: "turn 3".to_owned(),
            }],
            source: UserSource::User,
        },
    ]);

    let model = StubModel {
        reply: "second summary".to_owned(),
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100_000,
    };
    let cancel = CancellationToken::new();
    let mut host = RecordingHost::default();

    let msgs = window
        .history(
            HistoryRequest {
                model: &model,
                assets: store.reader(),
                cwd: &cwd,
                budget: &budget,
                trigger: CompactionTrigger::Forced,
                cancel: &cancel,
            },
            &mut host,
        )
        .await
        .unwrap();

    assert!(matches!(
        &msgs[0],
        ModelMessage::System { text, .. } if text == "first summary"
    ));
    assert!(matches!(
        &msgs[1],
        ModelMessage::System { text, .. } if text == "second summary"
    ));

    // 仅剩 Summary 时 max_turn_id 仍必须返回 Summary::end_turn_id
    let summary_only = ContextWindow::from_records(vec![TranscriptRecord::Summary {
        uuid: "s".to_owned(),
        start_turn_id: t1,
        end_turn_id: t2,
        summary_text: "sum".to_owned(),
    }]);
    assert_eq!(summary_only.max_turn_id(), Some(t2));
}

#[tokio::test]
async fn reloading_summary_persisted_after_new_turn_user_places_summary_first() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/ctx").unwrap();
    let t1 = TurnId::FIRST;
    let t2 = t1.next();

    // 模拟真实 JSONL 落盘顺序：[Turn 1, User(2), Summary(1..=1), Assistant(2)]
    let mut reloaded = ContextWindow::from_records(vec![
        TranscriptRecord::User {
            turn_id: t1,
            content: vec![StoredPart::Text {
                text: "old t1".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "new t2".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::Summary {
            uuid: "sum-after-user".to_owned(),
            start_turn_id: t1,
            end_turn_id: t1,
            summary_text: "summary of t1".to_owned(),
        },
        TranscriptRecord::Assistant {
            turn_id: t2,
            content: "reply t2".to_owned(),
            reasoning: None,
            tool_calls: Vec::new(),
            usage: None,
        },
    ]);
    let model = StubModel {
        reply: String::new(),
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100_000,
    };
    let cancel = CancellationToken::new();
    let mut host = RecordingHost::default();

    let reloaded_msgs = reloaded
        .history(
            HistoryRequest {
                model: &model,
                assets: store.reader(),
                cwd: &cwd,
                budget: &budget,
                trigger: CompactionTrigger::Auto,
                cancel: &cancel,
            },
            &mut host,
        )
        .await
        .unwrap();
    assert_eq!(reloaded_msgs.len(), 3);
    assert!(matches!(
        &reloaded_msgs[0],
        ModelMessage::System { text, .. } if text == "summary of t1"
    ));
    assert!(matches!(&reloaded_msgs[1], ModelMessage::User { .. }));
    assert!(matches!(&reloaded_msgs[2], ModelMessage::Assistant { .. }));
}

#[tokio::test]
async fn cold_projection_preserves_tool_pair_across_interleaved_inbox_and_dedups_summary_uuid() {
    let dir = tempdir().unwrap();
    let store = SessionStore::new(dir.path());
    let cwd = WorkspacePath::parse("/repo/ctx-interleaved").unwrap();
    let t1 = TurnId::FIRST;
    let t2 = t1.next();

    let mut reloaded = ContextWindow::from_records(vec![
        TranscriptRecord::Summary {
            uuid: "dup-sum-1".to_owned(),
            start_turn_id: t1,
            end_turn_id: t1,
            summary_text: "earlier summary".to_owned(),
        },
        TranscriptRecord::Summary {
            uuid: "dup-sum-1".to_owned(),
            start_turn_id: t1,
            end_turn_id: t1,
            summary_text: "earlier summary".to_owned(),
        },
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "wait for worker".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::Assistant {
            turn_id: t2,
            content: String::new(),
            reasoning: None,
            tool_calls: vec![StoredToolCall {
                id: "call_wait".to_owned(),
                name: "wait_agent".to_owned(),
                arguments_json: "{}".to_owned(),
            }],
            usage: None,
        },
        TranscriptRecord::AgentMessage {
            turn_id: t2,
            from_path: session::AgentPath::parse("worker").unwrap(),
            to_path: session::AgentPath::lead(),
            content: "worker ping".to_owned(),
            queued_in_turn: false,
        },
        TranscriptRecord::ToolResult {
            turn_id: t2,
            tool_call_id: "call_wait".to_owned(),
            tool_name: "wait_agent".to_owned(),
            output: "woken".to_owned(),
        },
    ]);

    let model = StubModel {
        reply: String::new(),
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100_000,
    };
    let cancel = CancellationToken::new();
    let mut host = RecordingHost::default();
    let msgs = reloaded
        .history(
            HistoryRequest {
                model: &model,
                assets: store.reader(),
                cwd: &cwd,
                budget: &budget,
                trigger: CompactionTrigger::Auto,
                cancel: &cancel,
            },
            &mut host,
        )
        .await
        .unwrap();

    // 1 个去重后的 Summary + 1 个 User + 1 个 Assistant(tool_call) + 1 个 ToolResult + 1 个穿插来信 User
    assert_eq!(msgs.len(), 5);
    assert!(matches!(
        &msgs[0],
        ModelMessage::System { text, .. } if text == "earlier summary"
    ));
    assert!(matches!(&msgs[1], ModelMessage::User { .. }));
    assert!(matches!(
        &msgs[2],
        ModelMessage::Assistant { tool_calls, .. } if tool_calls.len() == 1 && tool_calls[0].id == "call_wait"
    ));
    assert!(matches!(
        &msgs[3],
        ModelMessage::Tool { call_id, output, .. } if call_id == "call_wait" && output == "woken"
    ));
    assert!(matches!(
        &msgs[4],
        ModelMessage::User { parts } if matches!(parts.first(), Some(llm::ContentPart::Text(t)) if t.contains("worker ping"))
    ));
}

#[tokio::test]
async fn two_stage_compaction_deducts_summary_expansion_over_microcompact_placeholder() {
    let t1 = TurnId::FIRST;
    let t2 = t1.next();

    // 摘要替换第一回合和旧权限，保留新的工作区模式。净释放量须计入摘要膨胀与旧权限占用。
    let mut meta = full_access_meta();
    let initial = TranscriptRecord::SessionMeta(meta.clone());
    meta.permission_mode = PermissionMode::Workspace;
    let mut window = ContextWindow::from_records(vec![
        initial,
        TranscriptRecord::User {
            turn_id: t1,
            content: vec![StoredPart::Text {
                text: "inspect report".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::SessionMeta(meta),
        TranscriptRecord::Assistant {
            turn_id: t1,
            content: "reading".to_owned(),
            reasoning: None,
            tool_calls: vec![StoredToolCall {
                id: "c-big".to_owned(),
                name: "read_file".to_owned(),
                arguments_json: "{\"path\":\"report.log\"}".to_owned(),
            }],
            usage: None,
        },
        TranscriptRecord::ToolResult {
            turn_id: t1,
            tool_call_id: "c-big".to_owned(),
            tool_name: "read_file".to_owned(),
            output: "R".repeat(7_280),
        },
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "continue".to_owned(),
            }],
            source: UserSource::User,
        },
    ]);

    let before_total = window.estimate_tokens();
    let model = StubModel {
        reply: "S".repeat(736), // 4 + 184 = 188 tokens，大于微压缩后的 Turn 1 体积
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100_000,
    };
    let mut host = RecordingHost {
        additional_context: Some("saved user decision".to_owned()),
        ..Default::default()
    };
    let outcome = window
        .compact_now(&model, &budget, &mut host, &CancellationToken::new())
        .await
        .unwrap();

    assert!(outcome.did_compress);
    assert_eq!(host.persisted.len(), 3);
    assert_eq!(
        outcome.released_tokens,
        before_total - outcome.prompt_estimate
    );
}

#[tokio::test]
async fn tier2_summary_projection_preserves_tool_call_arguments_while_compressing_long_outputs() {
    struct CapturingSummaryModel {
        seen_prompts: std::sync::Mutex<Vec<String>>,
    }

    impl ModelClient for CapturingSummaryModel {
        fn stream_completion<'a>(
            &'a self,
            request: &'a CompletionRequest,
            _on_delta: DeltaSink<'a>,
            _cancel: &'a CancellationToken,
        ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>>
        {
            let rendered = request
                .messages
                .iter()
                .filter_map(|msg| match msg {
                    ModelMessage::User { parts } => Some(
                        parts
                            .iter()
                            .filter_map(|p| match p {
                                ContentPart::Text(t) => Some(t.as_str()),
                                ContentPart::Media { .. } => None,
                            })
                            .collect::<Vec<_>>()
                            .join("\n"),
                    ),
                    ModelMessage::System { .. }
                    | ModelMessage::Assistant { .. }
                    | ModelMessage::Tool { .. } => None,
                })
                .collect::<Vec<_>>()
                .join("\n");
            self.seen_prompts.lock().unwrap().push(rendered);
            Box::pin(async {
                Ok(CompletionResponse {
                    text: "summary mentioning docs/user-guide.md".to_owned(),
                    reasoning: None,
                    tool_calls: Vec::new(),
                    usage: None,
                })
            })
        }
    }

    let t1 = TurnId::FIRST;
    let t2 = t1.next();
    let long_body = "G".repeat(320);
    let mut window = ContextWindow::from_records(vec![
        TranscriptRecord::User {
            turn_id: t1,
            content: vec![StoredPart::Text {
                text: "check user guide".to_owned(),
            }],
            source: UserSource::User,
        },
        TranscriptRecord::Assistant {
            turn_id: t1,
            content: String::new(),
            reasoning: None,
            tool_calls: vec![StoredToolCall {
                id: "call-guide".to_owned(),
                name: "read_file".to_owned(),
                arguments_json: r#"{"path":"docs/user-guide.md"}"#.to_owned(),
            }],
            usage: None,
        },
        TranscriptRecord::ToolResult {
            turn_id: t1,
            tool_call_id: "call-guide".to_owned(),
            tool_name: "read_file".to_owned(),
            output: long_body.clone(),
        },
        TranscriptRecord::User {
            turn_id: t2,
            content: vec![StoredPart::Text {
                text: "next step".to_owned(),
            }],
            source: UserSource::User,
        },
    ]);

    let model = CapturingSummaryModel {
        seen_prompts: std::sync::Mutex::new(Vec::new()),
    };
    let budget = ContextBudget {
        model_id: "gpt-5.4".to_owned(),
        compaction_model_id: None,
        context_window: 100_000,
    };
    let mut host = RecordingHost::default();
    let outcome = window
        .compact_now(&model, &budget, &mut host, &CancellationToken::new())
        .await
        .unwrap();
    assert!(outcome.did_compress);

    let prompts = model.seen_prompts.lock().unwrap();
    assert_eq!(prompts.len(), 1);
    assert!(prompts[0].contains("read_file"));
    assert!(prompts[0].contains("docs/user-guide.md"));
    assert!(!prompts[0].contains(&long_body));
}
