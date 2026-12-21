use pagent::sessions::{
    AgentPath, ApprovalRequest, ChildSessionStatus, EndOutcome, Frame, PendingInteractionNotice,
    PermissionMode, SessionId, SessionRuntimeState, SettlementKind, StoredToolCall, TurnFrame,
    TurnId,
};
use serde_json::{Value, json};

use super::translate_frame;

#[test]
fn approval_frames_preserve_the_same_arguments_in_live_events_and_snapshots() {
    let arguments = r#"{ "path": "示例.txt", "content": "one\ntwo" }"#;
    let notice = PendingInteractionNotice::Approval(ApprovalRequest {
        id: "request-1".to_owned(),
        call: StoredToolCall {
            id: "call-1".to_owned(),
            name: "write_file".to_owned(),
            arguments_json: arguments.to_owned(),
        },
    });
    let encode = |frame| serde_json::to_value(translate_frame(frame).unwrap()).unwrap();
    let live = encode(Frame::InteractionRequested(notice.clone()));
    let snapshot = encode(Frame::Snapshot {
        permission_mode: PermissionMode::ReadOnly,
        state: SessionRuntimeState::Running {
            turn_id: TurnId::FIRST,
        },
        pending_interaction: Some(notice),
        scheduled_ids: Vec::new(),
    });
    assert_eq!(
        live["interaction"],
        json!({
            "kind": "approval",
            "id": "request-1",
            "callId": "call-1",
            "toolName": "write_file",
            "argumentsJson": arguments,
        })
    );
    assert_eq!(snapshot["pendingInteraction"], live["interaction"]);
}

#[test]
fn frame_translation_preserves_text_and_turn_and_child_outcomes() {
    let delta_json: Value = serde_json::to_value(
        translate_frame(Frame::Turn(TurnFrame::TextDelta("echo:gpt-5.4".to_owned()))).unwrap(),
    )
    .unwrap();
    assert_eq!(delta_json["type"], "text_delta");
    assert_eq!(delta_json["text"], "echo:gpt-5.4");

    let end_json: Value = serde_json::to_value(
        translate_frame(Frame::End {
            turn_id: TurnId::FIRST,
            outcome: EndOutcome::Completed,
        })
        .unwrap(),
    )
    .unwrap();
    assert_eq!(end_json["type"], "end");
    assert_eq!(end_json["turnId"], 1);
    assert_eq!(end_json["outcome"]["kind"], "completed");

    let child_json: Value = serde_json::to_value(
        translate_frame(Frame::ChildSession {
            session_id: SessionId::parse("child-1").unwrap(),
            full_path: AgentPath::parse("reviewer/checker").unwrap(),
            parent_session_id: SessionId::parse("parent-1").unwrap(),
            status: ChildSessionStatus::Idle {
                outcome: SettlementKind::Failed {
                    reason: "boom".to_owned(),
                },
            },
        })
        .unwrap(),
    )
    .unwrap();
    assert_eq!(child_json["type"], "child_session");
    assert_eq!(child_json["status"]["outcome"]["kind"], "failed");
    assert_eq!(child_json["status"]["outcome"]["reason"], "boom");
}
