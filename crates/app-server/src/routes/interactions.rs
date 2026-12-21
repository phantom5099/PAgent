//! 人机交互（审批 / 结构化提问）答复路由（严格闭合枚举，零 `bool + Vec` 状态拼盘）。

use axum::{
    Extension, Json,
    extract::{Path, State, rejection::JsonRejection},
};
use pagent::{
    AssembledRuntime,
    interactions::{self, ApprovalOutcome, AskAnswer, AskUserReply, InteractionAnswer},
};
use serde::{Deserialize, Serialize};

use crate::{error::ApiError, middleware::RequestId, routes::parse_locator};

/// 审批决议 wire 枚举（前端仅可提交单次批准、拒绝或取消）。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum WireApprovalDecision {
    AllowedOnce,
    Rejected,
    Cancelled,
}

/// 单题提问答复项 wire 结构。
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireAskAnswer {
    question_id: String,
    values: Vec<String>,
}

/// 交互答复闭合枚举（反序列化期杜绝「既取消又携带答案」的非法组合）。
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "snake_case",
    rename_all_fields = "camelCase"
)]
enum WireInteractionAnswer {
    Approval { decision: WireApprovalDecision },
    AskUserAnswered { answers: Vec<WireAskAnswer> },
    AskUserCancelled,
}

/// `POST /api/sessions/{id}/interactions/{interaction_id}` 请求体。
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ResolveInteractionRequest {
    cwd: String,
    answer: WireInteractionAnswer,
}

/// `POST /api/sessions/{id}/interactions/{interaction_id}` 响应体。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct ResolveInteractionResponse {
    ok: bool,
}

pub(super) async fn resolve_interaction(
    State(deps): State<AssembledRuntime>,
    Path((session_id, interaction_id)): Path<(String, String)>,
    Extension(req_id): Extension<RequestId>,
    input: Result<Json<ResolveInteractionRequest>, JsonRejection>,
) -> axum::response::Result<Json<ResolveInteractionResponse>> {
    // 默认反序列化错误可能包含用户提交的答案原文。
    let Json(body) = input.map_err(|err| (err.status(), "Invalid interaction request"))?;
    let locator = parse_locator(&body.cwd, &session_id, &req_id)?;
    let answer = match body.answer {
        WireInteractionAnswer::Approval { decision } => {
            let outcome = match decision {
                WireApprovalDecision::AllowedOnce => ApprovalOutcome::AllowedOnce,
                WireApprovalDecision::Rejected => ApprovalOutcome::Rejected,
                WireApprovalDecision::Cancelled => ApprovalOutcome::Cancelled,
            };
            InteractionAnswer::Approval(outcome)
        }
        WireInteractionAnswer::AskUserAnswered { answers } => {
            let mapped = answers
                .into_iter()
                .map(|a| AskAnswer {
                    id: a.question_id,
                    values: a.values,
                })
                .collect();
            InteractionAnswer::AskUser(AskUserReply::Answered(mapped))
        }
        WireInteractionAnswer::AskUserCancelled => {
            InteractionAnswer::AskUser(AskUserReply::Cancelled)
        }
    };
    interactions::resolve(deps.hub(), &locator, interaction_id, answer)
        .await
        .map_err(|err| ApiError::from_agent(&err, req_id))?;
    Ok(Json(ResolveInteractionResponse { ok: true }))
}
