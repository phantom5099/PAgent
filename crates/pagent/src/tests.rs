mod agent_hub;
mod agent_subagent;
mod scheduler_hub;
mod tools_integration;

use std::{fs, future::Future, pin::Pin, sync::Arc};

use agent::{
    EndOutcome, Frame, IncomingPart, MessageDelivery, SendMessageInput, SendMessageOutcome,
    SubscriberKind, TurnFrame,
};
use llm::{CompletionRequest, CompletionResponse, DeltaSink, LlmError, ModelClient, StreamDelta};
use session::{StoredPart, TurnId, UiTurnItemView, WorkspacePath};
use tempfile::tempdir;
use tokio_util::sync::CancellationToken;

use crate::{
    config::{LogFilterConfig, load_app_config},
    runtime::{assemble_runtime, assemble_runtime_with_model},
    telemetry::{FilterFallback, resolve_env_filter},
};

#[test]
fn telemetry_filter_falls_back_cleanly_on_invalid_directives() {
    let (_, fallback) = resolve_env_filter(&LogFilterConfig::Default);
    assert_eq!(fallback, None);

    let (_, bad) = resolve_env_filter(&LogFilterConfig::Configured("pagent=[[[bad".to_owned()));
    assert!(matches!(bad, Some(FilterFallback::InvalidDirective(_))));

    let (_, utf8) = resolve_env_filter(&LogFilterConfig::InvalidEnvUtf8);
    assert_eq!(utf8, Some(FilterFallback::InvalidEnvUtf8));
}

#[tokio::test]
async fn restoring_checkpoints_commits_only_after_file_restore_and_never_revives_hidden_turns() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let cfg = load_app_config(Some(data.path())).unwrap();
    let assembled = assemble_runtime(&cfg).unwrap();

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = assembled
        .hub()
        .create_session(session::CreateSessionInput {
            cwd: cwd.clone(),
            title: "ckpt-host".to_owned(),
            model: assembled.default_model().to_owned(),
            permission_mode: session::PermissionMode::Workspace,
        })
        .unwrap();
    let locator = session::SessionLocator::root(cwd, meta.session_id);
    let store = session::SessionStore::new(data.path());
    let ckpt_store = checkpoint::CheckpointStore::new(store.clone());

    let t1 = session::TurnId::FIRST;
    let t2 = t1.next();
    let t3 = t2.next();
    let tracked = ws.path().join("app.txt");
    fs::write(&tracked, "v0\n").unwrap();

    for (tid, body) in [(t1, "v1\n"), (t2, "v2\n"), (t3, "v3\n")] {
        let mut writer = store.open_writer(&locator).unwrap();
        writer
            .append(&session::TranscriptRecord::User {
                turn_id: tid,
                content: vec![session::StoredPart::Text {
                    text: body.trim().to_owned(),
                }],
                source: session::UserSource::User,
            })
            .unwrap();
        drop(writer);

        let baseline = ckpt_store.begin_turn(&locator, tid).await.unwrap().unwrap();
        fs::write(&tracked, body).unwrap();
        assert!(baseline.finish().await.unwrap());
    }

    let checkpoints = assembled.checkpoints(&locator);
    let lock = store.open_writer(&locator).unwrap();
    assert!(matches!(
        checkpoints.restore(t2).await,
        Err(crate::checkpoints::RestoreError::Prepare(
            agent::AgentError::SessionLocked { .. }
        ))
    ));
    drop(lock);
    assert!(matches!(
        checkpoints.restore(t3.next()).await,
        Err(crate::checkpoints::RestoreError::Checkpoint(
            checkpoint::CheckpointError::NotFound(_)
        ))
    ));
    assert_eq!(fs::read_to_string(&tracked).unwrap(), "v3\n");
    assert_eq!(
        assembled.sessions().read_ui_turns(&locator).unwrap().len(),
        3
    );

    let restored_t2 = checkpoints.restore(t2).await.unwrap();
    assert_eq!(restored_t2.turn_id, t2);
    assert_eq!(fs::read_to_string(&tracked).unwrap(), "v1\n");

    let tags = checkpoints.list().await.unwrap();
    assert_eq!(
        tags.iter().map(|entry| entry.turn_id).collect::<Vec<_>>(),
        [t1, t2, t3]
    );
    let diff_t3 = checkpoints.diff(t3).await.unwrap();
    assert_eq!(diff_t3.turn_id, t3);
    assert_ne!(diff_t3.diff, "");

    let restored_t3 = checkpoints.restore(t3).await.unwrap();
    assert_eq!(restored_t3.turn_id, t3);
    assert_eq!(fs::read_to_string(&tracked).unwrap(), "v2\n");
    let turns = assembled.sessions().read_ui_turns(&locator).unwrap();
    assert_eq!(
        turns.iter().map(|turn| turn.turn_id).collect::<Vec<_>>(),
        [t1]
    );

    assembled.hub().shutdown_all().await;
}

struct StreamingGreetingModel;

impl ModelClient for StreamingGreetingModel {
    fn stream_completion<'a>(
        &'a self,
        _request: &'a CompletionRequest,
        on_delta: DeltaSink<'a>,
        cancel: &'a CancellationToken,
    ) -> Pin<Box<dyn Future<Output = Result<CompletionResponse, LlmError>> + Send + 'a>> {
        if !cancel.is_cancelled() {
            on_delta(StreamDelta::Text("hello ".to_owned()));
            on_delta(StreamDelta::Text("world".to_owned()));
        }
        Box::pin(async move {
            if cancel.is_cancelled() {
                return Err(LlmError::Cancelled);
            }
            Ok(CompletionResponse {
                text: "hello world".to_owned(),
                reasoning: None,
                tool_calls: Vec::new(),
                usage: None,
            })
        })
    }
}

#[tokio::test]
async fn assembled_runtime_streams_positive_text_deltas_completed_end_and_persists_ui_history() {
    let data = tempdir().unwrap();
    let ws = tempdir().unwrap();
    let cfg = load_app_config(Some(data.path())).unwrap();
    let rt = assemble_runtime_with_model(&cfg, Arc::new(StreamingGreetingModel)).unwrap();

    let cwd = WorkspacePath::parse(ws.path().to_str().unwrap()).unwrap();
    let meta = rt
        .hub()
        .create_session(session::CreateSessionInput {
            cwd: cwd.clone(),
            title: "positive-turn".to_owned(),
            model: rt.default_model().to_owned(),
            permission_mode: session::PermissionMode::ReadOnly,
        })
        .unwrap();
    let locator = session::SessionLocator::root(cwd, meta.session_id);

    let SendMessageOutcome::Started {
        turn_id,
        subscription: Some(mut sub),
        ..
    } = rt
        .hub()
        .send_message(
            &locator,
            auto_message("greet me", Some(SubscriberKind::Interactive)),
        )
        .await
        .unwrap()
    else {
        panic!("expected started turn with subscription");
    };
    assert_eq!(turn_id, TurnId::FIRST);

    let mut deltas = Vec::new();
    let mut end_outcome = None;
    while let Some(frame) = sub.recv().await {
        match frame {
            Frame::Turn(TurnFrame::TextDelta(chunk)) => deltas.push(chunk),
            Frame::End {
                turn_id: ended,
                outcome,
            } => {
                assert_eq!(ended, TurnId::FIRST);
                end_outcome = Some(outcome);
                break;
            }
            Frame::Snapshot { .. }
            | Frame::Start { .. }
            | Frame::InputScheduled { .. }
            | Frame::Turn(_)
            | Frame::InteractionRequested(_)
            | Frame::InteractionResolved { .. }
            | Frame::UserInput { .. }
            | Frame::InputDiscarded { .. }
            | Frame::PermissionChanged { .. }
            | Frame::ChildSession { .. } => {}
        }
    }
    assert_eq!(deltas, vec!["hello ".to_owned(), "world".to_owned()]);
    assert_eq!(end_outcome, Some(EndOutcome::Completed));

    let turns = rt.sessions().read_ui_turns(&locator).unwrap();
    assert_eq!(turns.len(), 1);
    assert_eq!(turns[0].turn_id, TurnId::FIRST);
    assert_eq!(
        turns[0].items,
        vec![
            UiTurnItemView::UserMessage {
                parts: vec![StoredPart::Text {
                    text: "greet me".to_owned(),
                }],
            },
            UiTurnItemView::AssistantMessage {
                content: "hello world".to_owned(),
            },
        ]
    );
    rt.hub().shutdown_all().await;
}

fn auto_message(text: &str, subscribe: Option<SubscriberKind>) -> SendMessageInput {
    SendMessageInput {
        parts: vec![IncomingPart::Text(text.to_owned())],
        input_id: None,
        delivery: MessageDelivery::Auto { subscribe },
    }
}
