//! 会话路由的请求、响应与历史记录转换。

#[cfg(test)]
mod tests;

use pagent::sessions::{UiTurnItemView, UiTurnView};
use serde::{Deserialize, Serialize};

use crate::sse::{WirePermissionMode, WireStoredPart};

#[derive(Deserialize)]
pub(in crate::routes) struct CwdQuery {
    pub(super) cwd: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct CreateSessionRequest {
    pub(super) cwd: String,
    pub(super) model: String,
    #[serde(default)]
    pub(super) title: Option<String>,
    #[serde(default)]
    pub(super) permission_mode: WirePermissionMode,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct SessionSummaryResponse {
    pub(super) session_id: String,
    pub(super) cwd: String,
    pub(super) title: String,
    pub(super) model: String,
    pub(super) permission_mode: WirePermissionMode,
    pub(super) created_at_ms: u64,
    pub(super) updated_at_ms: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct CreateSessionResponse {
    pub(super) session_id: String,
    pub(super) title: String,
    pub(super) model: String,
    pub(super) permission_mode: WirePermissionMode,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct UiTurnResponse {
    turn_id: u64,
    items: Vec<UiTurnItemResponse>,
}

#[derive(Serialize)]
#[serde(
    tag = "type",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum UiTurnItemResponse {
    UserMessage {
        parts: Vec<WireStoredPart>,
    },
    Reasoning {
        content: String,
    },
    AssistantMessage {
        content: String,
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
    Summary {
        uuid: String,
        start_turn_id: u64,
        end_turn_id: u64,
        content: String,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct RenameRequest {
    pub(super) cwd: String,
    pub(super) title: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct RenameResponse {
    pub(super) title: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct SetModelRequest {
    pub(super) cwd: String,
    pub(super) model: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct SetModelResponse {
    pub(super) model: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct SetPermissionsRequest {
    pub(super) cwd: String,
    pub(super) permission_mode: WirePermissionMode,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct SetPermissionsResponse {
    pub(super) permission_mode: WirePermissionMode,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct ForkRequest {
    pub(super) cwd: String,
    #[serde(default)]
    pub(super) at_turn_id: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct ForkResponse {
    pub(super) session_id: String,
    pub(super) prompt_estimate: u64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct CompactRequest {
    pub(super) cwd: String,
}

#[derive(Serialize)]
#[serde(
    tag = "status",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
pub(in crate::routes) enum CompactResponse {
    Completed {
        did_compress: bool,
        released_tokens: u64,
        prompt_estimate: u64,
    },
    Scheduled {
        turn_id: u64,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct RollbackRequest {
    pub(super) cwd: String,
    pub(super) through_turn_id: u64,
    #[serde(default)]
    pub(super) reason: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct RollbackResponse {
    pub(super) prompt_estimate: u64,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(in crate::routes) struct OkResponse {
    pub(super) ok: bool,
}

pub(super) fn map_ui_turn(turn: UiTurnView) -> UiTurnResponse {
    UiTurnResponse {
        turn_id: turn.turn_id.get(),
        items: turn
            .items
            .into_iter()
            .map(|item| match item {
                UiTurnItemView::UserMessage { parts } => UiTurnItemResponse::UserMessage {
                    parts: parts.into_iter().map(WireStoredPart::from).collect(),
                },
                UiTurnItemView::Reasoning { content } => UiTurnItemResponse::Reasoning { content },
                UiTurnItemView::AssistantMessage { content } => {
                    UiTurnItemResponse::AssistantMessage { content }
                }
                UiTurnItemView::ToolCall { call } => UiTurnItemResponse::ToolCall {
                    id: call.id,
                    name: call.name,
                    arguments_json: call.arguments_json,
                },
                UiTurnItemView::ToolResult {
                    call_id,
                    name,
                    output,
                } => UiTurnItemResponse::ToolResult {
                    call_id,
                    name,
                    output,
                },
                UiTurnItemView::Summary {
                    uuid,
                    start_turn_id,
                    end_turn_id,
                    content,
                } => UiTurnItemResponse::Summary {
                    uuid,
                    start_turn_id: start_turn_id.get(),
                    end_turn_id: end_turn_id.get(),
                    content,
                },
            })
            .collect(),
    }
}
