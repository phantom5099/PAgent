//! 将会话帧转换成 SSE。每条连接独立编号，重连时用快照恢复状态，序号不用于重放。

#[cfg(test)]
mod tests;

use std::{convert::Infallible, time::Duration};

use axum::response::sse::{Event, KeepAlive, Sse};
use futures_util::Stream;
use pagent::{
    interactions::{self, AskQuestion, InteractionView, QuestionKind},
    sessions::{
        ChildSessionStatus, EndOutcome, Frame, PendingInteractionNotice, PermissionMode,
        SessionRuntimeState, SettlementKind, StoredPart, StoredTokenUsage, Subscription, TurnFrame,
        TurnId,
    },
};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

/// 单连接 SSE 封套（由 `app-server` 统一盖戳 `seq`）。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireFrameEnvelope {
    /// 单连接内从 1 单调递增的帧序号。
    seq: u64,
    /// 结构化事件载荷。
    body: WireFrameBody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WirePermissionMode {
    ReadOnly,
    Workspace,
    FullAccess,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "state",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireRuntimeState {
    Idle,
    Running { turn_id: u64 },
    Stopping { turn_id: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WireUsage {
    #[serde(rename = "inputTokens")]
    input: u64,
    #[serde(rename = "outputTokens")]
    output: u64,
    #[serde(rename = "cachedInputTokens")]
    cached_input: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum WireEndOutcome {
    Completed,
    Interrupted,
    Error { message: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireSettlementKind {
    Completed,
    Interrupted,
    Failed { reason: String },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireChildSessionStatus {
    Spawned,
    Running,
    Idle { outcome: WireSettlementKind },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub(crate) enum WireStoredPart {
    Text {
        text: String,
    },
    Media {
        asset: String,
        mime_type: String,
        bytes: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        filename: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "questionType",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireQuestionKind {
    Single { options: Vec<String> },
    Multiple { options: Vec<String> },
    Text,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireAskQuestion {
    id: String,
    prompt: String,
    #[serde(flatten)]
    kind: WireQuestionKind,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireInteraction {
    Approval {
        id: String,
        call_id: String,
        tool_name: String,
        arguments_json: String,
    },
    AskUser {
        id: String,
        call_id: String,
        questions: Vec<WireAskQuestion>,
    },
}

#[derive(Debug, thiserror::Error)]
#[error("unknown external interaction display")]
struct FrameMappingError;

/// 对外 SSE 帧载荷闭合枚举。
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireFrameBody {
    Snapshot {
        permission_mode: WirePermissionMode,
        runtime: WireRuntimeState,
        #[serde(skip_serializing_if = "Option::is_none")]
        pending_interaction: Option<WireInteraction>,
        scheduled_ids: Vec<String>,
    },
    InputScheduled {
        id: String,
    },
    Start {
        turn_id: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        input_id: Option<String>,
    },
    Executing {
        #[serde(skip_serializing_if = "Option::is_none")]
        usage: Option<WireUsage>,
    },
    Compress,
    ReasoningDelta {
        text: String,
    },
    TextDelta {
        text: String,
    },
    ToolCall {
        id: String,
        name: String,
        arguments_json: String,
    },
    ToolResult {
        call_id: String,
        name: String,
        output: String,
    },
    InteractionRequested {
        interaction: WireInteraction,
    },
    InteractionResolved {
        id: String,
    },
    UserInput {
        id: String,
        turn_id: u64,
        content: Vec<WireStoredPart>,
    },
    InputDiscarded {
        ids: Vec<String>,
    },
    PermissionChanged {
        permission_mode: WirePermissionMode,
    },
    ChildSession {
        session_id: String,
        full_path: String,
        parent_session_id: String,
        status: WireChildSessionStatus,
    },
    End {
        turn_id: u64,
        outcome: WireEndOutcome,
    },
}

/// 将内核 RAII [`Subscription`] 转为 SSE 流；若指定 `stop_after_turn` 则在对应回合 `End` 帧后关闭流，停机时立即结束。
pub(crate) fn into_sse_response(
    sub: Subscription,
    stop_after_turn: Option<TurnId>,
    shutdown: CancellationToken,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let stream = futures_util::stream::unfold(
        (sub, 0u64, false, stop_after_turn, shutdown),
        |(mut sub, mut seq, done, target_turn, shutdown)| async move {
            if done || shutdown.is_cancelled() {
                return None;
            }
            let frame = tokio::select! {
                biased;
                () = shutdown.cancelled() => return None,
                maybe = sub.recv() => maybe?,
            };
            let is_end = matches!(
                (&frame, target_turn),
                (Frame::End { turn_id, .. }, Some(expected)) if *turn_id == expected
            );
            seq = seq.saturating_add(1);
            let body = match translate_frame(frame) {
                Ok(body) => body,
                Err(err) => {
                    tracing::error!(
                        module = "server",
                        seq,
                        error = %err,
                        "failed to translate SSE frame"
                    );
                    return None;
                }
            };
            let envelope = WireFrameEnvelope { seq, body };
            let json = match serde_json::to_string(&envelope) {
                Ok(serialized) => serialized,
                Err(err) => {
                    tracing::error!(
                        module = "server",
                        seq,
                        error = %err,
                        "failed to serialize SSE frame envelope"
                    );
                    return None;
                }
            };
            let event = Event::default().id(seq.to_string()).data(json);
            Some((Ok(event), (sub, seq, is_end, target_turn, shutdown)))
        },
    );

    Sse::new(stream).keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
}

fn translate_frame(frame: Frame) -> Result<WireFrameBody, FrameMappingError> {
    let body = match frame {
        Frame::Snapshot {
            permission_mode,
            state,
            pending_interaction,
            scheduled_ids,
        } => WireFrameBody::Snapshot {
            scheduled_ids,
            permission_mode: permission_mode.into(),
            runtime: match state {
                SessionRuntimeState::Idle => WireRuntimeState::Idle,
                SessionRuntimeState::Running { turn_id } => WireRuntimeState::Running {
                    turn_id: turn_id.get(),
                },
                SessionRuntimeState::Stopping { turn_id } => WireRuntimeState::Stopping {
                    turn_id: turn_id.get(),
                },
            },
            pending_interaction: pending_interaction
                .as_ref()
                .map(map_interaction)
                .transpose()?,
        },
        Frame::InputScheduled { id } => WireFrameBody::InputScheduled { id },
        Frame::Start { turn_id, input_id } => WireFrameBody::Start {
            turn_id: turn_id.get(),
            input_id,
        },
        Frame::Turn(turn_event) => match turn_event {
            TurnFrame::Executing { usage } => WireFrameBody::Executing {
                usage: usage.map(map_usage),
            },
            TurnFrame::Compress => WireFrameBody::Compress,
            TurnFrame::ReasoningDelta(text) => WireFrameBody::ReasoningDelta { text },
            TurnFrame::TextDelta(text) => WireFrameBody::TextDelta { text },
            TurnFrame::ToolCall { call } => WireFrameBody::ToolCall {
                id: call.id,
                name: call.name,
                arguments_json: call.arguments_json,
            },
            TurnFrame::ToolResult {
                call_id,
                name,
                output,
            } => WireFrameBody::ToolResult {
                call_id,
                name,
                output,
            },
        },
        Frame::InteractionRequested(interaction) => WireFrameBody::InteractionRequested {
            interaction: map_interaction(&interaction)?,
        },
        Frame::InteractionResolved { id } => WireFrameBody::InteractionResolved { id },
        Frame::UserInput {
            id,
            turn_id,
            content,
        } => WireFrameBody::UserInput {
            id,
            turn_id: turn_id.get(),
            content: content.into_iter().map(WireStoredPart::from).collect(),
        },
        Frame::InputDiscarded { ids } => WireFrameBody::InputDiscarded { ids },
        Frame::PermissionChanged { permission_mode } => WireFrameBody::PermissionChanged {
            permission_mode: permission_mode.into(),
        },
        Frame::ChildSession {
            session_id,
            full_path,
            parent_session_id,
            status,
        } => WireFrameBody::ChildSession {
            session_id: session_id.as_str().to_owned(),
            full_path: full_path.as_str().to_owned(),
            parent_session_id: parent_session_id.as_str().to_owned(),
            status: map_child_session_status(status),
        },
        Frame::End { turn_id, outcome } => WireFrameBody::End {
            turn_id: turn_id.get(),
            outcome: match outcome {
                EndOutcome::Completed => WireEndOutcome::Completed,
                EndOutcome::Interrupted => WireEndOutcome::Interrupted,
                EndOutcome::Error(message) => WireEndOutcome::Error { message },
            },
        },
    };
    Ok(body)
}

fn map_child_session_status(status: ChildSessionStatus) -> WireChildSessionStatus {
    match status {
        ChildSessionStatus::Spawned => WireChildSessionStatus::Spawned,
        ChildSessionStatus::Running => WireChildSessionStatus::Running,
        ChildSessionStatus::Idle { outcome } => WireChildSessionStatus::Idle {
            outcome: match outcome {
                SettlementKind::Completed => WireSettlementKind::Completed,
                SettlementKind::Interrupted => WireSettlementKind::Interrupted,
                SettlementKind::Failed { reason } => WireSettlementKind::Failed { reason },
            },
        },
    }
}

fn map_usage(usage: StoredTokenUsage) -> WireUsage {
    WireUsage {
        input: usage.input_tokens,
        output: usage.output_tokens,
        cached_input: usage.cached_input_tokens,
    }
}

fn map_interaction(
    notice: &PendingInteractionNotice,
) -> Result<WireInteraction, FrameMappingError> {
    Ok(match interactions::view(notice).ok_or(FrameMappingError)? {
        InteractionView::Approval(req) => WireInteraction::Approval {
            id: req.id.clone(),
            call_id: req.call.id.clone(),
            tool_name: req.call.name.clone(),
            arguments_json: req.call.arguments_json.clone(),
        },
        InteractionView::AskUser(req) => WireInteraction::AskUser {
            id: req.id.clone(),
            call_id: req.call_id.clone(),
            questions: req.questions.iter().map(map_question).collect(),
        },
    })
}

fn map_question(q: &AskQuestion) -> WireAskQuestion {
    let kind = match &q.kind {
        QuestionKind::Single { options } => WireQuestionKind::Single {
            options: options.clone(),
        },
        QuestionKind::Multiple { options } => WireQuestionKind::Multiple {
            options: options.clone(),
        },
        QuestionKind::Text => WireQuestionKind::Text,
    };
    WireAskQuestion {
        id: q.id.clone(),
        prompt: q.prompt.clone(),
        kind,
    }
}

impl Default for WirePermissionMode {
    fn default() -> Self {
        Self::from(PermissionMode::default())
    }
}

impl From<PermissionMode> for WirePermissionMode {
    fn from(mode: PermissionMode) -> Self {
        match mode {
            PermissionMode::ReadOnly => Self::ReadOnly,
            PermissionMode::Workspace => Self::Workspace,
            PermissionMode::FullAccess => Self::FullAccess,
        }
    }
}

impl From<WirePermissionMode> for PermissionMode {
    fn from(mode: WirePermissionMode) -> Self {
        match mode {
            WirePermissionMode::ReadOnly => Self::ReadOnly,
            WirePermissionMode::Workspace => Self::Workspace,
            WirePermissionMode::FullAccess => Self::FullAccess,
        }
    }
}

impl From<StoredPart> for WireStoredPart {
    fn from(part: StoredPart) -> Self {
        match part {
            StoredPart::Text { text } => Self::Text { text },
            StoredPart::Media(m) => Self::Media {
                asset: m.asset.as_str().to_owned(),
                mime_type: m.mime_type,
                bytes: m.bytes,
                filename: m.filename,
            },
        }
    }
}
